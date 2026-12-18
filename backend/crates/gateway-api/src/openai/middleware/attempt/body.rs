//! Encode only events already observed by the owning Core attempt.
use crate::openai::responses::{
    OpenAiResponsesEncoder, response_connection_options, response_header_is_forwardable,
};
use bytes::Bytes;
use futures::future::BoxFuture;
use gateway_core::{
    engine::{attempt_middleware::AttemptSource, middleware::*},
    event::{GatewayEvent, ProviderEvent},
};
use std::collections::VecDeque;
const MAX_DOCUMENT_BYTES: usize = 8 * 1024 * 1024;
const MAX_DOCUMENT_EVENTS: usize = 16384;

pub(super) struct SourceBody {
    source: AttemptSource,
    encoder: OpenAiResponsesEncoder,
    pending: VecDeque<MiddlewareFrame>,
    exhausted: bool,
    streaming: bool,
    format: super::super::WireFormat,
}
impl SourceBody {
    pub(super) async fn response(
        source: AttemptSource,
        format: super::super::WireFormat,
    ) -> Result<MiddlewareResponse, MiddlewareError> {
        let streaming = format.streaming();
        let metadata = source.metadata().clone();
        let mut body = Self {
            source,
            encoder: OpenAiResponsesEncoder::new(),
            pending: VecDeque::new(),
            exhausted: false,
            streaming,
            format,
        };
        let mut headers = vec![];
        let mut status = 200;
        let mut events = vec![];
        let mut size = 0usize;
        loop {
            let Some(event) = body.source.next_event().await? else {
                body.exhausted = true;
                break;
            };
            if let Some(observation) = event.response_observation() {
                status = observation
                    .status_code()
                    .filter(|status| (200..300).contains(status))
                    .unwrap_or(status);
                let response_headers = observation.client_headers();
                let options = response_connection_options(response_headers);
                headers = response_headers
                    .iter()
                    .filter(|header| response_header_is_forwardable(header.name(), &options))
                    .map(|h| MiddlewareHeader::new(h.name(), h.value().clone()))
                    .collect();
            }
            if streaming {
                let visible = event.wire_event().is_some();
                body.encode(event)?;
                if visible {
                    break;
                }
                if body.pending.len() > MAX_DOCUMENT_EVENTS {
                    return Err(MiddlewareError::InvalidState);
                }
            } else {
                if let Some(raw) = event
                    .wire_event()
                    .and_then(|wire| wire.raw_json_body().or_else(|| wire.raw_body_chunk()))
                {
                    size = size.saturating_add(raw.len());
                } else if !format.raw_json() && format.protocol() == "openai" {
                    for frame in body.encoder.push_sse(&event) {
                        size = size.saturating_add(frame.len());
                    }
                }
                if size > MAX_DOCUMENT_BYTES || events.len() >= MAX_DOCUMENT_EVENTS {
                    return Err(MiddlewareError::InvalidState);
                }
                events.push(event);
            }
        }
        if !streaming {
            let raw = crate::openai::endpoint::protocol_json_body(&events, format.protocol())
                .map_err(|_| MiddlewareError::InvalidState)?;
            let encoded = if let Some(raw) = raw {
                raw
            } else if format.raw_json() || format.protocol() != "openai" {
                return Err(MiddlewareError::InvalidState);
            } else {
                Bytes::from(
                    serde_json::to_vec(
                        &std::mem::take(&mut body.encoder)
                            .finish()
                            .map_err(|_| MiddlewareError::InvalidState)?,
                    )
                    .map_err(|_| MiddlewareError::InvalidState)?,
                )
            };
            if encoded.len() > MAX_DOCUMENT_BYTES {
                return Err(MiddlewareError::InvalidState);
            }
            let last = events.pop().ok_or(MiddlewareError::InvalidState)?;
            let frame = MiddlewareFrame::from_provider_event(
                encoded,
                MiddlewareFraming::JsonDocument,
                true,
                last,
            );
            let (bytes, framing, terminal, envelope) = frame.into_parts();
            body.pending.push_back(
                MiddlewareFrame::new(bytes, framing, terminal).with_envelope(
                    envelope
                        .ok_or(MiddlewareError::InvalidState)?
                        .with_preceding_events(events),
                ),
            );
        }
        Ok(
            MiddlewareResponse::new(format.protocol().into(), status, headers, Box::new(body))
                .with_provider_metadata(metadata),
        )
    }
    fn encode(&mut self, event: ProviderEvent) -> Result<(), MiddlewareError> {
        let mut frames = if self.format.websocket() {
            self.encoder
                .push_websocket(&event)
                .into_iter()
                .map(Bytes::from)
                .collect()
        } else if self.format.images()
            && let Some(json) = event.wire_event().and_then(|w| w.raw_json_body())
        {
            vec![json.clone()]
        } else if !self.format.images() && self.format.protocol() == "openai" {
            self.encoder.push_sse(&event)
        } else {
            super::super::body::native_sse_payload(&event, self.format.protocol())?
                .into_iter()
                .collect()
        };
        let wire_framing = if self.format.websocket()
            || (self.format.images()
                && event
                    .wire_event()
                    .is_some_and(|w| w.raw_json_body().is_some()))
        {
            MiddlewareFraming::JsonDocument
        } else {
            MiddlewareFraming::SseEvent
        };
        if frames.iter().map(Bytes::len).sum::<usize>()
            > super::super::stream_batch_limit(self.format.images())
        {
            return Err(MiddlewareError::InvalidState);
        }
        let terminal = if self.format.protocol() == "openai" && !self.format.images() {
            self.encoder.is_completed() || self.encoder.has_wire_failure()
        } else {
            event
                .canonical_facts()
                .iter()
                .any(|fact| matches!(fact, GatewayEvent::Completed(_)))
        };
        let last = frames.pop().unwrap_or_default();
        for frame in frames {
            self.pending
                .push_back(MiddlewareFrame::new(frame, wire_framing, false).with_transformed(true));
        }
        let framing = if last.is_empty() {
            MiddlewareFraming::RawBytes
        } else {
            wire_framing
        };
        self.pending.push_back(MiddlewareFrame::from_provider_event(
            last, framing, terminal, event,
        ));
        Ok(())
    }
}
impl MiddlewareBody for SourceBody {
    fn next_frame(&mut self) -> BoxFuture<'_, Result<Option<MiddlewareFrame>, MiddlewareError>> {
        Box::pin(async move {
            if let Some(frame) = self.pending.pop_front() {
                return Ok(Some(frame));
            }
            if self.exhausted {
                return Ok(None);
            }
            if !self.streaming {
                return Err(MiddlewareError::InvalidState);
            }
            match self.source.next_event().await? {
                Some(event) => {
                    self.encode(event)?;
                    Ok(self.pending.pop_front())
                }
                None => {
                    self.exhausted = true;
                    Ok(None)
                }
            }
        })
    }
    fn close(self: Box<Self>) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            drop(self);
        })
    }
}
