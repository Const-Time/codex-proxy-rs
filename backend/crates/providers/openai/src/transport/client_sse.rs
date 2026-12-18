use gateway_core::diagnostics::{StreamCapture, StreamFormat, TraceContext, diagnostic_json};

use std::{sync::Arc, time::Instant};

use futures::{StreamExt, TryStreamExt};
use gateway_protocol::openai::{
    X_OPENAI_MEMGEN_REQUEST_HEADER,
    events::{self, retry_after_seconds_from_body},
    sse::{SseEventDecoder, SseFrame},
};
use reqwest::{
    Client, Response as ReqwestResponse,
    header::{CONTENT_ENCODING, CONTENT_TYPE, HeaderMap, HeaderValue},
};
use tokio_tungstenite::tungstenite::handshake::client::generate_key;

use crate::transport::{
    catalog::{CodexModelCatalogSnapshot, catalog_etag, parse_codex_model_catalog},
    diagnostics::CodexUpstreamSendPhase,
    endpoints::{CODEX_RESPONSES_PATH, endpoint_url},
    headers::websocket_header_pairs,
    profile::CodexWireProfileState,
    protocol::{
        responses::{CodexResponsesRequest, TransportRequirement, transport_requirement},
        websocket::{
            websocket_audit_artifact_from_attempt, websocket_connection_limit,
            websocket_payload_audit_snapshot,
        },
    },
    response_meta,
    websocket::{
        CodexWebSocketConnection, CodexWebSocketExchangeError, CodexWebSocketPool,
        CodexWebSocketPoolKey, DEFAULT_STREAM_IDLE_TIMEOUT, PreviousResponseUnavailableReason,
        WEBSOCKET_FAST_PATH_BUDGET, WebSocketFastPath, WebSocketOriginBreaker,
        execute_prepared_response_create_request_stream, post_send_ambiguous,
        prepare_response_create_request_with_pool, websocket_audit_dir,
        write_websocket_audit_artifact_from_env,
    },
};

use super::client::*;

impl CodexBackendClient {
    /// 构造客户端。
    pub fn new(
        client: Client,
        base_url: impl Into<String>,
        profile: CodexWireProfileState,
    ) -> Self {
        let base_url = base_url.into().trim_end_matches('/').to_string();
        Self {
            routing_affinity: None,
            response_control: None,
            connection_budget: None,
            direct_client: client.clone(),
            client,
            websocket_origin_key: websocket_origin_key(&base_url),
            outbound_proxy: None,
            egress_key: String::new(),
            base_url,
            protocol: OpenAiUpstreamProtocol::Codex,
            profile,
            websocket_pool: None,
            websocket_origin_breaker: WebSocketOriginBreaker::default(),
        }
    }

    /// 为 Responses WebSocket 请求启用连接池。
    pub fn with_websocket_pool(mut self, pool: Arc<CodexWebSocketPool>) -> Self {
        self.websocket_pool = Some(pool);
        self
    }

    /// 驱逐指定账号的 Responses WebSocket 池连接。
    pub async fn evict_websocket_account(&self, account_id: &str) {
        if let Some(pool) = &self.websocket_pool {
            pool.evict_account(account_id).await;
        }
    }

    /// 发送 Responses SSE 请求并返回 live SSE 流（HTTP SSE fallback）。
    pub(crate) async fn create_response_stream_http_sse(
        &self,
        upstream_request: &CodexResponsesRequest,
        context: CodexRequestContext<'_>,
    ) -> CodexClientResult<CodexBackendStreamingResponse> {
        if let (Some(pool), Some(connection_id)) = (
            &self.websocket_pool,
            upstream_request
                .downstream_websocket_connection_id
                .as_deref(),
        ) {
            pool.release_downstream_connections(connection_id).await;
        }
        let mut headers = self.request_headers_for_http_response(upstream_request, context)?;
        if let Some(affinity) = &self.routing_affinity {
            affinity.apply(
                &endpoint_url(&self.base_url, self.protocol.responses_path()),
                &mut headers,
            );
        }
        let headers_started_at = Instant::now();
        // OAuth 请求遵循 Codex 压缩合同；API Key 上游使用普通 JSON。
        // Codex 上游只交付 SSE；即使下游请求 `stream: false`，也要上游流式执行，
        // 再由 API 层收集 canonical events 并返回完整 JSON。不能把下游的传输偏好
        // 直接透传给 Codex，否则上游会以 400 拒绝非流式请求。
        let mut upstream_body = upstream_request.body().clone();
        if self.protocol == OpenAiUpstreamProtocol::Codex {
            super::projection::normalize_codex_outbound_input(&mut upstream_body, None);
        }
        upstream_body.insert("stream".to_owned(), serde_json::Value::Bool(true));
        let body =
            serde_json::to_vec(&upstream_body).map_err(CodexClientError::RequestBodyEncode)?;
        let endpoint = endpoint_url(&self.base_url, self.protocol.responses_path());
        let trace = context
            .trace
            .cloned()
            .unwrap_or_default()
            .exchange("http_sse");
        trace.headers(
            "upstream.request.headers",
            serde_json::json!({
                "method": "POST", "endpoint": CODEX_RESPONSES_PATH,
            }),
            headers
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_bytes())),
        );
        trace.capture("upstream.request.body", &body);
        super::request_profile::record_request_profile(
            &trace,
            "http_sse",
            if self.protocol == OpenAiUpstreamProtocol::Codex {
                "zstd"
            } else {
                "identity"
            },
            self.outbound_proxy.as_ref(),
            headers
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_bytes())),
            Some(&upstream_body),
        );
        let mut outbound = self.http_opening_client()?.post(endpoint).headers(headers);
        let body = if self.protocol == OpenAiUpstreamProtocol::Codex {
            outbound = outbound.header(CONTENT_ENCODING, HeaderValue::from_static("zstd"));
            zstd::stream::encode_all(std::io::Cursor::new(body), 3)
                .map_err(CodexClientError::RequestCompression)?
        } else {
            body
        };
        let response = outbound.body(body).send().await?;
        let upstream_headers_ms = elapsed_duration_millis(headers_started_at.elapsed());
        let http_version = http_version_name(response.version()).to_string();
        let status = response.status();
        trace.headers(
            "upstream.response.headers",
            serde_json::json!({
                "status": status.as_u16(), "httpVersion": http_version,
                "headersMs": upstream_headers_ms,
            }),
            response
                .headers()
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_bytes())),
        );
        let diagnostics = response_meta::diagnostics(Some(status.as_u16()), response.headers());
        let turn_state = response_meta::turn_state(response.headers());
        let set_cookie_headers = response_meta::set_cookie_headers(response.headers());
        let rate_limit_headers = response_meta::rate_limit_headers(response.headers());
        let response_metadata = response_meta::response_metadata(response.headers());
        let retry_after_seconds = retry_after_seconds(response.headers(), None);

        if !status.is_success() {
            let content_type = response
                .headers()
                .get(CONTENT_TYPE)
                .map(|value| value.as_bytes().to_vec());
            let client_headers = response_meta::client_headers(response.headers());
            let raw_body = read_error_response_body(response).await?;
            trace.capture("upstream.error.body", &raw_body);
            let body = String::from_utf8_lossy(&raw_body).into_owned();
            let retry_after_seconds =
                retry_after_seconds.or_else(|| retry_after_seconds_from_body(&body));
            return Err(CodexClientError::Upstream {
                status,
                body,
                client_response: Some(Box::new(CodexClientVisibleUpstreamResponse::new(
                    status,
                    content_type,
                    client_headers,
                    raw_body,
                ))),
                retry_after_seconds,
                diagnostics: Box::new(diagnostics),
                set_cookie_headers,
                rate_limit_headers,
                transport: CodexBackendTransport::HttpSse,
                transport_metrics: Box::new(CodexTransportMetrics {
                    upstream_headers_ms: Some(upstream_headers_ms),
                    http_version: Some(http_version),
                    ..CodexTransportMetrics::default()
                }),
                send_phase: CodexUpstreamSendPhase::AfterPayload,
            });
        }

        let rate_limit_updates = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        Ok(CodexBackendStreamingResponse {
            routing_affinity: None,
            body: http_sse_stream(response, Arc::clone(&rate_limit_updates), trace),
            transport: CodexBackendTransport::HttpSse,
            websocket_connection_id: None,
            turn_state,
            set_cookie_headers,
            rate_limit_headers,
            rate_limit_updates: Some(rate_limit_updates),
            response_metadata_updates: None,
            websocket_pool_decision: None,
            diagnostics,
            response_metadata,
            transport_metrics: CodexTransportMetrics {
                upstream_headers_ms: Some(upstream_headers_ms),
                http_version: Some(http_version),
                ..CodexTransportMetrics::default()
            },
            connection_local_continuation: false,
        })
    }

    pub async fn create_response_stream_with_pool_account(
        &self,
        request: &mut CodexResponsesRequest,
        context: CodexRequestContext<'_>,
        pool_account_id: Option<&str>,
    ) -> CodexClientResult<CodexBackendStreamingResponse> {
        let prepared = self
            .prepare_response_transport_with_pool_account(request, context, pool_account_id)
            .await?;
        self.create_response_stream_with_prepared(request, context.with_request(request), prepared)
            .await
    }

    /// 在发送 payload 前完成 transport 选择和可取消的 WebSocket opening。
    #[doc(hidden)]
    pub(crate) async fn prepare_response_transport_with_pool_account(
        &self,
        request: &mut CodexResponsesRequest,
        context: CodexRequestContext<'_>,
        pool_account_id: Option<&str>,
    ) -> CodexClientResult<PreparedResponseTransport> {
        let requirement = transport_requirement(request);
        context.trace.cloned().unwrap_or_default().record(
            "transport.preparing",
            serde_json::json!({
                "requirement": requirement.as_str(),
            }),
        );
        if requirement == TransportRequirement::HttpRequired {
            return Ok(PreparedResponseTransport {
                requirement,
                route: PreparedResponseRoute::Http,
                metrics: CodexTransportMetrics {
                    decision: Some(CodexTransportDecision::HttpRequired),
                    ..CodexTransportMetrics::default()
                },
            });
        }

        let projection = super::projection::WebSocketProjection::new(
            request,
            self.protocol == OpenAiUpstreamProtocol::Codex,
        );
        let websocket_request = &*projection.frame;
        let projected_context = context.with_request(websocket_request);
        let mut headers =
            self.request_headers_for_websocket_response(websocket_request, projected_context)?;
        if let Some(affinity) = &self.routing_affinity {
            affinity.apply(
                &endpoint_url(&self.base_url, self.protocol.responses_path()),
                &mut headers,
            );
        }
        let mut websocket_create = CodexWebSocketConnection::responses_create_request_for_path(
            &self.base_url,
            self.protocol.responses_path(),
            &generate_key(),
            websocket_header_pairs(&headers),
            websocket_request,
        )
        .map_err(CodexClientError::WebSocketEncode)?;
        websocket_create.connection.outbound_proxy = self.outbound_proxy.clone();
        super::request_profile::record_request_profile(
            &context.trace.cloned().unwrap_or_default(),
            "websocket",
            "permessage-deflate_requested",
            self.outbound_proxy.as_ref(),
            websocket_create
                .connection()
                .headers()
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_bytes())),
            Some(websocket_request.body()),
        );
        websocket_create.connection.connection_budget = self.connection_budget.clone();
        context.trace.cloned().unwrap_or_default().headers(
            "upstream.request.headers",
            serde_json::json!({"transport": "websocket", "phase": "prepared_opening"}),
            websocket_create
                .connection()
                .headers()
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_bytes())),
        );
        // 审计未启用时跳过 artifact 构造：payload 快照会深拷贝整个请求 body，
        // 且位于首字节前的关键路径上。
        if websocket_audit_dir().is_some() {
            let artifact = websocket_audit_artifact_from_attempt(
                websocket_request,
                websocket_create.connection().opening_audit_snapshot(),
                websocket_payload_audit_snapshot(websocket_request),
            );
            if let Err(error) = write_websocket_audit_artifact_from_env(&artifact).await {
                tracing::warn!(error = %error, "Failed to write Codex WebSocket audit artifact");
            }
        }
        drop(projection);
        let context = context.with_request(request);
        let connection_profile = websocket_connection_profile(&headers);
        let pool_key = self.websocket_pool_key(
            request,
            context,
            pool_account_id,
            &connection_profile,
            websocket_create.connection().headers(),
        );
        let pool_log_context = pool_key.as_ref().map(WebSocketPoolLogContext::from_key);
        let response_control = context.response_control.or(self.response_control.as_ref());
        let downstream_cancellation = response_control.and_then(
            gateway_core::engine::response_control::ResponseControl::connection_cancellation,
        );
        if pool_key.is_none()
            && let (Some(pool), Some(connection_id)) = (
                &self.websocket_pool,
                request.downstream_websocket_connection_id.as_deref(),
            )
        {
            pool.release_downstream_connections(connection_id).await;
        }
        let pool = self
            .websocket_pool
            .as_deref()
            .map(|pool| (pool, pool_key, downstream_cancellation));
        let fast_path_budget = match requirement {
            TransportRequirement::PersistedContinuation | TransportRequirement::NewChain => {
                Some(WEBSOCKET_FAST_PATH_BUDGET)
            }
            TransportRequirement::ExplicitWebSocketWarmup
            | TransportRequirement::WebSocketNewChain
            | TransportRequirement::ExactWebSocketContinuation
            | TransportRequirement::ExternalUnknown => None,
            TransportRequirement::HttpRequired => None,
        };
        let prepare_started_at = Instant::now();
        let prepared = prepare_response_create_request_with_pool(
            &websocket_create,
            pool,
            &self.websocket_origin_breaker,
            &self.websocket_origin_key,
            fast_path_budget,
            requirement.requires_websocket(),
            Some(DEFAULT_STREAM_IDLE_TIMEOUT),
        )
        .await;
        let prepared = match prepared {
            Ok(WebSocketFastPath::Ready(prepared)) => prepared,
            Ok(WebSocketFastPath::Missed) => {
                let decision = CodexTransportDecision::Http2WebSocketBudgetExhausted;
                let wait_ms = elapsed_duration_millis(prepare_started_at.elapsed());
                context.trace.cloned().unwrap_or_default().record(
                    "transport.fallback",
                    serde_json::json!({
                        "to": "http_sse", "reason": "websocket_fast_path_budget",
                        "requirement": requirement.as_str(), "decision": decision.as_str(),
                        "waitMs": wait_ms, "preconnectContinues": pool_log_context.is_some(),
                    }),
                );
                return Ok(PreparedResponseTransport {
                    requirement,
                    route: PreparedResponseRoute::Http,
                    metrics: CodexTransportMetrics {
                        decision: Some(decision),
                        ws_connect_ms: None,
                        transport_decision_wait_ms: Some(wait_ms),
                        ..CodexTransportMetrics::default()
                    },
                });
            }
            Err(error)
                if requirement.allows_pre_send_http_fallback()
                    && let Some(decision) = local_http_fallback_decision(&error) =>
            {
                let wait_ms = elapsed_duration_millis(prepare_started_at.elapsed());
                context.trace.cloned().unwrap_or_default().record(
                    "transport.fallback", serde_json::json!({
                        "to": "http_sse", "reason": "websocket_pre_send_failure",
                        "requirement": requirement.as_str(), "decision": decision.as_str(),
                        "waitMs": wait_ms,
                        "detail": diagnostic_json(&serde_json::json!({"message": error.to_string()})),
                    }),
                );
                return Ok(PreparedResponseTransport {
                    requirement,
                    route: PreparedResponseRoute::Http,
                    metrics: CodexTransportMetrics {
                        decision: Some(decision),
                        ws_connect_ms: None,
                        transport_decision_wait_ms: Some(wait_ms),
                        ..CodexTransportMetrics::default()
                    },
                });
            }
            Err(error) => return Err(websocket_exchange_error_to_client_error(error)),
        };
        // 按最终出站帧的 UTF-8 字节数判断，握手上限只属于当前物理连接
        if let Some(limit) = prepared.max_message_bytes()
            && websocket_create.payload_text().len() > limit
        {
            let metrics = CodexTransportMetrics {
                decision: Some(CodexTransportDecision::Http2WebSocketMessageTooLarge),
                ws_connect_ms: prepared.connect_elapsed().map(elapsed_duration_millis),
                transport_decision_wait_ms: Some(elapsed_duration_millis(
                    prepared.decision_wait_elapsed(),
                )),
                ..CodexTransportMetrics::default()
            };
            prepared.discard().await;
            check_oversized_websocket_fallback(
                requirement,
                CodexWebSocketExchangeError::MessageTooLarge,
            )?;
            context.trace.cloned().unwrap_or_default().record(
                "transport.fallback",
                serde_json::json!({
                    "to": "http_sse", "reason": "websocket_message_too_large",
                    "requirement": requirement.as_str(), "limitBytes": limit,
                    "payloadBytes": websocket_create.payload_text().len(),
                }),
            );
            return Ok(PreparedResponseTransport {
                requirement,
                route: PreparedResponseRoute::Http,
                metrics,
            });
        }
        let decision = websocket_success_decision(requirement, &prepared);
        context.trace.cloned().unwrap_or_default().record(
            "transport.prepared",
            serde_json::json!({
                "decision": decision.as_str(),
                "requirement": requirement.as_str(),
                "connectMs": prepared.connect_elapsed().map(elapsed_duration_millis),
                "waitMs": elapsed_duration_millis(prepared.decision_wait_elapsed()),
            }),
        );
        let metrics = CodexTransportMetrics {
            decision: Some(decision),
            ws_connect_ms: prepared.connect_elapsed().map(elapsed_duration_millis),
            transport_decision_wait_ms: Some(elapsed_duration_millis(
                prepared.decision_wait_elapsed(),
            )),
            upstream_headers_ms: prepared.connect_elapsed().map(elapsed_duration_millis),
            first_event_ms: None,
            http_version: Some("HTTP/1.1".to_string()),
        };
        log_websocket_pool_decision(
            context,
            pool_account_id,
            pool_log_context.as_ref(),
            prepared.pool_decision(),
        );
        Ok(PreparedResponseTransport {
            requirement,
            route: PreparedResponseRoute::WebSocket(Box::new(PreparedWebSocketRoute {
                request: websocket_create,
                prepared,
            })),
            metrics,
        })
    }

    async fn http_stream_with_metrics(
        &self,
        request: &CodexResponsesRequest,
        context: CodexRequestContext<'_>,
        metrics: CodexTransportMetrics,
    ) -> CodexClientResult<CodexBackendStreamingResponse> {
        let mut response = self
            .create_response_stream_http_sse(request, context)
            .await?;
        merge_preparation_metrics(&mut response.transport_metrics, metrics);
        Ok(response)
    }

    #[doc(hidden)]
    pub(crate) async fn create_response_stream_with_prepared(
        &self,
        request: &CodexResponsesRequest,
        context: CodexRequestContext<'_>,
        prepared: PreparedResponseTransport,
    ) -> CodexClientResult<CodexBackendStreamingResponse> {
        let PreparedResponseTransport {
            requirement,
            route,
            metrics,
        } = prepared;
        context.trace.cloned().unwrap_or_default().record(
            "transport.selected",
            serde_json::json!({
                "decision": metrics.decision.map(|decision| decision.as_str()),
                "requirement": requirement.as_str(), "waitMs": metrics.transport_decision_wait_ms,
            }),
        );
        match route {
            PreparedResponseRoute::Http => {
                self.http_stream_with_metrics(request, context, metrics)
                    .await
            }
            PreparedResponseRoute::WebSocket(route) => {
                let PreparedWebSocketRoute {
                    request: websocket_request,
                    prepared,
                } = *route;
                let exchange = execute_prepared_response_create_request_stream(
                    &websocket_request,
                    prepared,
                    context
                        .response_control
                        .or(self.response_control.as_ref())
                        .cloned()
                        .map(|control| {
                            if self.protocol == OpenAiUpstreamProtocol::ResponsesApi {
                                control.with_interrupt_policy(
                                    crate::compat::interrupt::responses_api_interrupt_policy(
                                        &endpoint_url(
                                            &self.base_url,
                                            self.protocol.responses_path(),
                                        ),
                                    ),
                                )
                            } else {
                                control
                            }
                        }),
                    context
                        .trace
                        .cloned()
                        .unwrap_or_default()
                        .exchange("websocket"),
                )
                .await;
                let mut exchange = match exchange {
                    Err(error) if error.message_too_big_close() => {
                        // 上游已回复本次上传，HTTP 恢复不再占用发送前的建连窗口
                        if let Some(budget) = &self.connection_budget {
                            budget.complete();
                        }
                        check_oversized_websocket_fallback(requirement, error)?;
                        context.trace.cloned().unwrap_or_default().record(
                            "transport.fallback", serde_json::json!({
                                "to": "http_sse", "reason": "websocket_message_too_large", "closeCode": 1009,
                                "requirement": requirement.as_str(), "payloadBytes": websocket_request.payload_text().len(),
                            }),
                        );
                        let mut metrics = metrics;
                        metrics.decision =
                            Some(CodexTransportDecision::Http2WebSocketMessageTooLarge);
                        return self
                            .http_stream_with_metrics(request, context, metrics)
                            .await;
                    }
                    result => result.map_err(websocket_exchange_error_to_client_error)?,
                };
                if requirement.allows_connection_restart() {
                    let mut boundary_reached = false;
                    exchange.body = Box::pin(exchange.body.map(move |frame| {
                        let frame = frame?;
                        if !boundary_reached && !is_websocket_replayable_prelude(&frame) {
                            boundary_reached = true;
                            if let Some(error) = websocket_connection_limit(&frame) {
                                return Err(error);
                            }
                        }
                        Ok(frame)
                    }));
                }
                Ok(CodexBackendStreamingResponse {
                    routing_affinity: (self.protocol == OpenAiUpstreamProtocol::Codex)
                        .then_some(exchange.routing_affinity)
                        .flatten(),
                    body: Box::pin(
                        exchange
                            .body
                            .map_err(post_send_ambiguous)
                            .map_err(websocket_exchange_error_to_client_error),
                    ),
                    transport: CodexBackendTransport::WebSocket,
                    websocket_connection_id: Some(exchange.websocket_connection_id),
                    turn_state: exchange.turn_state,
                    set_cookie_headers: exchange.set_cookie_headers,
                    rate_limit_headers: exchange.rate_limit_headers,
                    rate_limit_updates: Some(exchange.rate_limit_updates),
                    response_metadata_updates: Some(exchange.response_metadata_updates),
                    websocket_pool_decision: exchange.pool_decision,
                    diagnostics: exchange.diagnostics,
                    response_metadata: exchange.response_metadata,
                    transport_metrics: metrics,
                    connection_local_continuation: exchange.connection_local_continuation,
                })
            }
        }
    }

    fn websocket_pool_key(
        &self,
        request: &CodexResponsesRequest,
        context: CodexRequestContext<'_>,
        pool_account_id: Option<&str>,
        connection_profile: &str,
        opening_headers: &[(String, String)],
    ) -> Option<CodexWebSocketPoolKey> {
        let account_id = pool_account_id.or(context.account_id)?;
        let conversation_id = request
            .local_conversation_id
            .as_deref()
            .or(request.previous_response_id())?;
        let mut key = CodexWebSocketPoolKey::new(&self.base_url, account_id, conversation_id)
            .with_egress_key(&self.egress_key)
            .with_outbound_proxy(self.outbound_proxy.as_ref())
            .with_connection_profile(connection_profile)
            .with_response_exclusions(opening_headers);
        key = key.with_routing_affinity(self.routing_affinity.as_ref().map(|pin| pin.id()));
        if let Some(connection_id) = request.downstream_websocket_connection_id.as_deref() {
            key = key.with_downstream_connection_id(connection_id);
        }
        Some(key)
    }

    /// 客户端目录按调用方版本协商；后台目录仍使用经过核验的服务端画像版本。
    pub async fn fetch_models_with_context(
        &self,
        context: CodexRequestContext<'_>,
        client_version: Option<&str>,
    ) -> CodexClientResult<CodexModelCatalogSnapshot> {
        if let OpenAiUpstreamProtocol::MessagesApi { native_count } = self.protocol {
            return self.fetch_messages_models(context, native_count).await;
        }
        let path = match self.protocol {
            OpenAiUpstreamProtocol::Codex => "codex/models",
            OpenAiUpstreamProtocol::ResponsesApi | OpenAiUpstreamProtocol::MessagesApi { .. } => {
                "models"
            }
        };
        let profile = self.profile.snapshot();
        let headers = self.model_request_headers(&profile, context)?;
        let mut request = self
            .client
            .get(endpoint_url(&self.base_url, path))
            .headers(headers);
        if self.protocol == OpenAiUpstreamProtocol::Codex {
            request = request.query(&[(
                "client_version",
                client_version.unwrap_or(profile.codex_version.as_str()),
            )]);
        }
        let response = request.send().await?;
        let status = response.status();
        let diagnostics = response_meta::diagnostics(Some(status.as_u16()), response.headers());
        let set_cookie_headers = response_meta::set_cookie_headers(response.headers());
        let retry_after_seconds = retry_after_seconds(response.headers(), None);
        let etag = status
            .is_success()
            .then(|| catalog_etag(response.headers()))
            .transpose()?
            .flatten();
        let body = response.bytes().await?;
        if !status.is_success() {
            let body = String::from_utf8_lossy(&body).into_owned();
            return Err(CodexClientError::Upstream {
                status,
                retry_after_seconds: retry_after_seconds
                    .or_else(|| retry_after_seconds_from_body(&body)),
                body,
                client_response: None,
                diagnostics: Box::new(diagnostics),
                set_cookie_headers,
                rate_limit_headers: Vec::new(),
                transport: CodexBackendTransport::HttpSse,
                transport_metrics: Box::default(),
                send_phase: CodexUpstreamSendPhase::AfterPayload,
            });
        }
        Ok(match self.protocol {
            OpenAiUpstreamProtocol::Codex => parse_codex_model_catalog(&body, etag.as_deref())?,
            OpenAiUpstreamProtocol::ResponsesApi | OpenAiUpstreamProtocol::MessagesApi { .. } => {
                super::catalog::parse_api_model_catalog(&body, etag.as_deref())?
            }
        })
    }
}

fn check_oversized_websocket_fallback(
    requirement: TransportRequirement,
    cause: CodexWebSocketExchangeError,
) -> CodexClientResult<()> {
    let error = match requirement {
        TransportRequirement::ExactWebSocketContinuation => {
            CodexWebSocketExchangeError::ContinuationUnavailable {
                reason: PreviousResponseUnavailableReason::PayloadTooLarge,
                source: cause.message_too_big_close().then(|| Box::new(cause)),
            }
        }
        TransportRequirement::ExplicitWebSocketWarmup => cause,
        TransportRequirement::HttpRequired
        | TransportRequirement::WebSocketNewChain
        | TransportRequirement::PersistedContinuation
        | TransportRequirement::ExternalUnknown
        | TransportRequirement::NewChain => return Ok(()),
    };
    Err(websocket_exchange_error_to_client_error(error))
}

fn is_websocket_replayable_prelude(frame: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(frame)
        .ok()
        .is_some_and(|value| {
            value
                .get("type")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|event_type| {
                    crate::transport::protocol::responses::is_replaceable_response_prelude(
                        event_type, &value,
                    )
                })
        })
}

fn websocket_connection_profile(headers: &HeaderMap) -> String {
    ["originator", "user-agent", X_OPENAI_MEMGEN_REQUEST_HEADER]
        .map(|name| {
            headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
        })
        .join("\0")
}

fn http_sse_stream(
    response: ReqwestResponse,
    rate_limit_updates: CodexRateLimitUpdates,
    trace: TraceContext,
) -> CodexBackendSseStream {
    observe_http_sse_rate_limits(raw_http_stream(response, trace), rate_limit_updates)
}

pub(super) fn raw_http_stream(
    response: ReqwestResponse,
    trace: TraceContext,
) -> CodexBackendSseStream {
    let stream: CodexBackendSseStream =
        Box::pin(response.bytes_stream().map_err(CodexClientError::Http));
    let stream: CodexBackendSseStream =
        Box::pin(futures::stream::unfold(Some(stream), |stream| async move {
            let mut stream = stream?;
            match tokio::time::timeout(UPSTREAM_STREAM_IDLE_TIMEOUT, stream.next()).await {
                Ok(Some(chunk)) => Some((chunk, Some(stream))),
                Ok(None) => None,
                Err(_) => Some((
                    Err(CodexClientError::StreamIdleTimeout {
                        timeout: UPSTREAM_STREAM_IDLE_TIMEOUT,
                    }),
                    None,
                )),
            }
        }));
    Box::pin(async_stream::stream! {
        let mut stream = stream;
        let mut capture = StreamCapture::new(trace.clone(), StreamFormat::Sse);
        while let Some(chunk) = stream.next().await {
            match &chunk {
                Ok(bytes) => capture.push(bytes),
                Err(error) => trace.record("upstream.read.failed", diagnostic_json(&serde_json::json!({"error": error.to_string()}))),
            }
            let failed = chunk.is_err();
            yield chunk;
            if failed { return; }
        }
        capture.finish();
    })
}

fn observe_http_sse_rate_limits(
    stream: CodexBackendSseStream,
    updates: CodexRateLimitUpdates,
) -> CodexBackendSseStream {
    Box::pin(futures::stream::unfold(
        (stream, SseEventDecoder::default(), updates),
        |(mut stream, mut decoder, updates)| async move {
            match stream.next().await {
                Some(chunk) => {
                    if let Ok(bytes) = &chunk {
                        append_http_sse_rate_limit_updates(decoder.push_frames(bytes), &updates)
                            .await;
                    }
                    Some((chunk, (stream, decoder, updates)))
                }
                None => {
                    append_http_sse_rate_limit_updates(decoder.finish_frames(), &updates).await;
                    None
                }
            }
        },
    ))
}

async fn append_http_sse_rate_limit_updates(
    frames: Vec<SseFrame>,
    updates: &CodexRateLimitUpdates,
) {
    let mut observations = Vec::new();
    for frame in frames {
        for event in frame.events() {
            if event
                .event
                .as_deref()
                .is_some_and(|event| event != "codex.rate_limits")
            {
                continue;
            }
            let Some(rate_limits) = events::parse_rate_limits_event_raw(&event.data) else {
                continue;
            };
            observations.push(rate_limits);
        }
    }
    if !observations.is_empty() {
        updates.lock().await.extend(observations);
    }
}
