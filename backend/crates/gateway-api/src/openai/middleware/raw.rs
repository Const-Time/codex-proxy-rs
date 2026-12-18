//! Images and standalone Search retain their raw JSON and fixed provider route.
use crate::openai::{
    error::{gateway_error_response, runtime_unavailable_response},
    responses::request::forwarded_request_headers,
    service::OpenAiService,
};
use axum::{
    body::Bytes,
    http::{HeaderMap, HeaderValue},
    response::{IntoResponse, Response},
};
use gateway_admin::plugins::middleware::PluginMiddlewareRegistry;
use gateway_core::{
    engine::{
        execution::{AuthenticatedClient, ClientTransport},
        middleware::*,
    },
    operation::{Operation, RawJsonPayload},
};

pub(in crate::openai) struct Ingress {
    pub client: AuthenticatedClient,
    pub operation: Operation,
    pub headers: HeaderMap,
    pub client_ip: Option<std::net::IpAddr>,
    pub user_agent: Option<String>,
    pub endpoint: &'static str,
}
pub(in crate::openai) fn image_stream(operation: &Operation) -> bool {
    matches!(operation, Operation::GenerateImage(image)
        if image.kind() == gateway_core::operation::ImageRequestKind::Generation
        && gateway_protocol::openai::image_generation_stream(image.payload().body()))
}

pub(in crate::openai) async fn deliver(
    started: gateway_core::engine::execution::StartedExecution,
    stream: bool,
) -> Response {
    if !stream {
        return crate::openai::endpoint::collect_raw_json_response(started).await;
    }
    let mut response = match super::body::ExecutionBody::response(
        started.session,
        super::WireFormat::Images,
    )
    .await
    {
        Ok(response) => {
            super::delivery::deliver_format(response, super::WireFormat::Images, None).await
        }
        Err(error) => super::delivery::error_response(&error),
    };
    if let Ok(id) = HeaderValue::from_str(started.request_id.as_str()) {
        response.headers_mut().insert("x-gateway-request-id", id);
    }
    response
}

pub(in crate::openai) async fn respond(
    service: OpenAiService,
    registry: PluginMiddlewareRegistry,
    input: Ingress,
) -> Response {
    let prepared = match service.prepare_execution(input.client) {
        Ok(value) => value,
        Err(error) => return gateway_error_response(&error),
    };
    if let Err(error) = prepared.client().check_group_permissions(&input.operation) {
        service
            .record_provider_endpoint_rejection(
                &prepared,
                input.client_ip,
                input.user_agent,
                input.endpoint,
                &error,
            )
            .await;
        return gateway_error_response(&error);
    }
    let stream = image_stream(&input.operation);
    let format = if stream {
        super::WireFormat::Images
    } else {
        super::WireFormat::RawJson
    };
    let context = super::root::context(
        &prepared,
        &input.operation,
        input.endpoint,
        if stream {
            ClientTransport::HttpSse
        } else {
            ClientTransport::HttpJson
        },
        None,
    );
    let root = match super::root::bind(prepared, registry, context) {
        Ok(root) => root,
        Err(_) => return runtime_unavailable_response().into_response(),
    };
    let super::root::RootPlan {
        prepared,
        plan,
        has_attempts,
        revocation,
    } = root;
    let request_id = prepared.request_id().as_str().to_owned();
    let access = prepared
        .client()
        .bound_access()
        .map(|guard| guard.with_revocation(revocation));
    let mut response = if plan.is_empty() && !has_attempts {
        match service
            .start_prepared_provider_endpoint(
                prepared,
                input.operation,
                input.client_ip,
                input.user_agent,
                input.endpoint,
            )
            .await
        {
            Ok(started) => deliver(started, stream).await,
            Err(error) => gateway_error_response(&error),
        }
    } else {
        let request = match request(&input.operation, &input.headers) {
            Ok(request) => request
                .with_settings(prepared.settings().clone())
                .with_execution_context(prepared.nested_context()),
            Err(error) => return super::delivery::error_response(&error),
        };
        let next = gateway_core::middleware::compose(vec![], move |request: MiddlewareRequest| {
            Box::pin(async move {
                let prepared = prepared.with_settings(
                    request
                        .settings()
                        .ok_or(MiddlewareError::InvalidState)?
                        .clone(),
                )?;
                let operation = rewrite(&input.operation, &request)?;
                let started = service
                    .start_prepared_provider_endpoint(
                        prepared,
                        operation,
                        input.client_ip,
                        input.user_agent,
                        input.endpoint,
                    )
                    .await?;
                super::body::ExecutionBody::response(started.session, format).await
            })
        });
        match plan.run(request, next).await {
            Ok(response) => super::delivery::deliver_format(response, format, None).await,
            Err(error) => super::delivery::error_response(&error),
        }
    };
    if let Ok(id) = HeaderValue::from_str(&request_id) {
        response.headers_mut().insert("x-gateway-request-id", id);
    }
    if let Some(access) = access {
        response = crate::openai::revocation::protect(response, access);
    }
    response
}
pub(super) fn payload(operation: &Operation) -> Result<&RawJsonPayload, MiddlewareError> {
    let payload = match operation {
        Operation::GenerateImage(image) => image.payload(),
        Operation::Search(search) => search.payload(),
        Operation::CountTokens(count) => return Ok(count.payload()),
        _ => return Err(MiddlewareError::InvalidState),
    };
    if payload.protocol() != "openai" {
        return Err(MiddlewareError::InvalidState);
    }
    Ok(payload)
}
pub(super) fn request(
    operation: &Operation,
    headers: &HeaderMap,
) -> Result<MiddlewareRequest, MiddlewareError> {
    let payload = payload(operation)?;
    Ok(MiddlewareRequest::new(
        payload.protocol(),
        forwarded_request_headers(headers)
            .map(|(name, value)| {
                MiddlewareHeader::new(name.as_str(), Bytes::copy_from_slice(value.as_bytes()))
            })
            .collect(),
        payload.body().clone(),
    ))
}
pub(super) fn rewrite(
    original: &Operation,
    request: &MiddlewareRequest,
) -> Result<Operation, MiddlewareError> {
    if request.protocol() != payload(original)?.protocol() || request.has_capability_declaration() {
        return Err(MiddlewareError::InvalidState);
    }
    let headers = super::headers::filtered_headers(request.headers())?;
    // Keep the endpoint kind and frozen routing facts when re-decoding attempt bytes.
    match original {
        Operation::GenerateImage(image) => {
            if image.kind() == gateway_core::operation::ImageRequestKind::Generation
                && image_stream(original)
                    != gateway_protocol::openai::image_generation_stream(request.body())
            {
                return Err(MiddlewareError::InvalidState);
            }
            crate::openai::images::image_operation(request.body().clone(), &headers, image.kind())
                .map_err(Into::into)
        }
        Operation::Search(_) => {
            crate::openai::search::search_operation(request.body().clone(), &headers)
                .map_err(Into::into)
        }
        Operation::CountTokens(count) => {
            use crate::openai::responses::http::GenerationProtocol;
            let original_payload = count.payload();
            let model = original_payload
                .context()
                .get("requested_model")
                .and_then(serde_json::Value::as_str)
                .ok_or(MiddlewareError::InvalidState)?;
            let generation = match original_payload.protocol() {
                gateway_protocol::genai::GENAI_PROTOCOL => GenerationProtocol::GenAiCount {
                    model: model.to_owned(),
                },
                gateway_protocol::anthropic::ANTHROPIC_PROTOCOL => {
                    GenerationProtocol::Messages { count: true }
                }
                _ => return Err(MiddlewareError::InvalidState),
            };
            let decoded = generation
                .decode(request.body(), &headers, |_| Ok(()))
                .map_err(|_| MiddlewareError::InvalidState)?;
            if decoded.metadata().requested_model() != model {
                return Err(MiddlewareError::InvalidState);
            }
            if original_payload.protocol() == gateway_protocol::genai::GENAI_PROTOCOL
                && count_reasoning_level(original_payload)?
                    != count_reasoning_level(payload(decoded.operation())?)?
            {
                return Err(MiddlewareError::InvalidState);
            }
            Ok(decoded.into_parts().0)
        }
        _ => Err(MiddlewareError::InvalidState),
    }
}

// Raw endpoints have a deliberately smaller header contract than Responses.
// Reconstruct only the semantic headers their Provider already consumes.
pub(super) fn context_headers(payload: &RawJsonPayload) -> Result<HeaderMap, MiddlewareError> {
    if payload.protocol() != "openai" {
        return super::headers::from_context(payload.context());
    }
    let mut headers = HeaderMap::new();
    for (field, name) in [
        ("session_id", "session-id"),
        ("thread_id", "thread-id"),
        ("turn_metadata", "x-codex-turn-metadata"),
        ("image_turn_id", "x-codex-image-turn-id"),
    ] {
        if let Some(value) = payload.context().get(field) {
            let value = value.as_str().ok_or(MiddlewareError::InvalidState)?;
            headers.insert(
                name,
                HeaderValue::from_str(value).map_err(|_| MiddlewareError::InvalidState)?,
            );
        }
    }
    Ok(headers)
}

fn count_reasoning_level(payload: &RawJsonPayload) -> Result<Option<String>, MiddlewareError> {
    let body = serde_json::from_slice(payload.body()).map_err(|_| MiddlewareError::InvalidState)?;
    Ok(gateway_protocol::request::token_count_observation(
        payload.protocol(),
        &body,
        payload.context(),
    )
    .reasoning_effort)
}
