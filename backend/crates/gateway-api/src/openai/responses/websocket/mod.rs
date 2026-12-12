//! OpenAI Responses WebSocket 的升级、连接与串行 session 编排。

pub mod connection;
pub(in crate::openai) mod forward;
pub(in crate::openai) mod protocol;

use std::{
    net::{IpAddr, SocketAddr},
    sync::Arc,
};

use axum::{
    extract::{Extension, State, connect_info::ConnectInfo},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use gateway_core::{
    diagnostics::{TraceContext, diagnostic_json},
    engine::execution::{AuthenticatedClient, ClientTransport},
    lifecycle::{ConnectionGuard, ConnectionLifecycle},
};

use crate::{
    ApiState,
    openai::{
        auth::{authenticate_client, client_access_error_response},
        error::runtime_unavailable_response,
        service::OpenAiService,
    },
};

use super::{http::request_client_context, request::OpenAiRequestHeaders};
use connection::{
    ConnectionEvent, FramePhase, ResponsesWebSocketConnection, Socket, Upgrade, WriteContext,
};
use forward::{
    ConnectionReplaySnapshot, ForwardOutcome, forward_execution, send_gateway_error,
    send_protocol_error,
};
use protocol::connection_limit_event;
pub use protocol::{ResponseCreateFrameError, decode_response_create_with_context};

const TEXT_FRAMES_ONLY: &str = "Responses WebSocket accepts text frames only";
const CONNECTION_LIMIT_CLOSE_REASON: &str = "Responses websocket connection limit reached";

/// 将已认证的 `GET /v1/responses` 升级为 Responses WebSocket。
pub(crate) async fn responses_websocket(
    State(state): State<ApiState>,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    websocket: Upgrade,
) -> Response {
    let service = state.openai().clone();
    let client = match authenticate_client(&service, &headers).await {
        Ok(client) => client,
        Err(error) => return client_access_error_response(error),
    };
    let (client_ip, user_agent) = request_client_context(
        &headers,
        connect_info.map(|Extension(ConnectInfo(address))| address),
    );
    let request_headers = OpenAiRequestHeaders::from_headers(&headers);
    ResponsesWebSocketAdapter::new(service).upgrade_with_client_context(
        websocket,
        client,
        client_ip,
        user_agent,
        request_headers,
        headers,
    )
}

/// 已鉴权 Responses WebSocket 升级边界。
#[derive(Clone)]
pub(crate) struct ResponsesWebSocketAdapter {
    service: OpenAiService,
}

impl ResponsesWebSocketAdapter {
    /// 绑定应用提供的唯一 OpenAI 客户端服务端口。
    #[must_use]
    pub const fn new(service: OpenAiService) -> Self {
        Self { service }
    }

    fn upgrade_with_client_context(
        &self,
        websocket: Upgrade,
        client: AuthenticatedClient,
        client_ip: Option<IpAddr>,
        user_agent: Option<String>,
        request_headers: OpenAiRequestHeaders,
        raw_headers: HeaderMap,
    ) -> Response {
        let connection_guard = match self.service.try_register_connection() {
            Ok(guard) => guard,
            Err(_) => return runtime_unavailable_response().into_response(),
        };
        let connection_id = self.service.next_request_id().replacen("req_", "ws_", 1);
        TraceContext::new(&connection_id).headers(
            "client.connection.headers",
            serde_json::json!({"transport": "websocket", "method": "GET", "path": "/v1/responses"}),
            raw_headers
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_bytes())),
        );
        let session = ResponsesWebSocketSession {
            raw_headers: crate::middleware::websocket::headers(&raw_headers),
            service: self.service.clone(),
            client,
            connection_id,
            client_ip,
            user_agent,
            request_headers,
            lifecycle: self.service.lifecycle(),
            connection_guard,
        };
        let origin = crate::middleware::current();
        if let Some(origin) = origin {
            let (send, receive) = tokio::sync::oneshot::channel();
            let mut response = websocket.on_upgrade(move |socket| async move {
                let _ = send.send(socket);
            });
            let task = Box::pin(async move {
                let socket = tokio::select! {biased;()=origin.context.cancellation.cancelled()=>return Err(gateway_core::engine::middleware::MiddlewareError::Fault),socket=receive=>socket.map_err(|_|gateway_core::engine::middleware::MiddlewareError::Fault)?};
                crate::middleware::scope(Some(origin), serve_responses_websocket(socket, session))
                    .await;
                Ok(())
            });
            let upgraded = gateway_core::engine::middleware::http::upgrade::Upgraded::new(
                response.status(),
                task,
            )
            .expect("validated transport handshake");
            response.extensions_mut().insert(upgraded);
            return response;
        }
        websocket
            // 覆盖 axum/tungstenite 的私有 64 MiB message 与 16 MiB frame 默认值。
            // Responses JSON 的协议可接受性由上游决定，代理不另设 wire 长度上限。
            .on_upgrade(move |socket| async move {
                serve_responses_websocket(socket, session).await;
            })
    }
}

struct ResponsesWebSocketSession {
    raw_headers: Arc<[gateway_core::engine::middleware::MiddlewareHeader]>,
    service: OpenAiService,
    client: AuthenticatedClient,
    connection_id: String,
    client_ip: Option<IpAddr>,
    user_agent: Option<String>,
    request_headers: OpenAiRequestHeaders,
    lifecycle: Arc<dyn ConnectionLifecycle>,
    connection_guard: Box<dyn ConnectionGuard>,
}

async fn serve_responses_websocket(socket: Socket, session: ResponsesWebSocketSession) {
    let ResponsesWebSocketSession {
        raw_headers,
        service,
        client,
        connection_id,
        client_ip,
        user_agent,
        request_headers,
        lifecycle,
        connection_guard,
    } = session;
    tracing::info!(
        websocket_connection_id = %connection_id,
        "Responses WebSocket connected"
    );
    let _connection_guard = connection_guard;
    let access = client.bound_access();
    let mut cancellation = match &access {
        Some(access) => gateway_core::lifecycle::CancellationToken::linked([
            lifecycle.cancellation(),
            access.cancellation(),
        ]),
        None => gateway_core::lifecycle::CancellationToken::linked([lifecycle.cancellation()]),
    };
    if let Some(origin) = crate::middleware::current() {
        cancellation = gateway_core::lifecycle::CancellationToken::linked([
            cancellation,
            origin.context.cancellation,
        ]);
    }
    let request_headers =
        request_headers.with_downstream_websocket_connection_id(connection_id.clone());
    let Ok(mut connection) =
        ResponsesWebSocketConnection::new(socket, connection_id, cancellation, raw_headers)
    else {
        return;
    };
    let mut request_count = 0_u64;
    let mut replay = ConnectionReplaySnapshot::default();

    loop {
        let Some(event) = connection.next_event().await else {
            break;
        };
        let payload = match event {
            ConnectionEvent::Text(payload) => payload,
            ConnectionEvent::Binary => {
                connection.close_policy(TEXT_FRAMES_ONLY, None).await;
                break;
            }
            ConnectionEvent::Expired => {
                expire_connection(&mut connection).await;
                break;
            }
            ConnectionEvent::Exited(_) => break,
        };
        if connection.is_expired() {
            expire_connection(&mut connection).await;
            break;
        }
        request_count = request_count.saturating_add(1);
        let correlation_id = Arc::<str>::from(service.next_request_id());
        if let Some(outcome) =
            forward::handle_control(&mut connection, &payload, None, &correlation_id).await
        {
            if outcome == ForwardOutcome::Disconnect {
                break;
            }
            continue;
        }
        let decoded = match decode_response_create_with_context(&payload, &request_headers) {
            Ok(decoded) => decoded.with_client_context(client_ip, user_agent.clone()),
            Err(error) => {
                trace_rejected_request(
                    &correlation_id,
                    connection.id(),
                    &payload,
                    "decode",
                    &error.to_string(),
                );
                if send_protocol_error(
                    &mut connection,
                    StatusCode::BAD_REQUEST,
                    error.protocol_body(),
                    &correlation_id,
                )
                .await
                    == ForwardOutcome::Disconnect
                {
                    break;
                }
                continue;
            }
        };
        connection.completed_response_id = None;
        let decoded = replay.prepare(decoded);
        // deadline 与 Text 可能同时就绪；在任何上游执行开始前再次封住该竞争窗口。
        if connection.is_expired() {
            trace_rejected_request(
                &correlation_id,
                connection.id(),
                &payload,
                "connection_expired",
                "",
            );
            expire_connection(&mut connection).await;
            break;
        }
        if let Some(registry) = service.middleware_registry() {
            let outcome = crate::openai::middleware::websocket::respond(
                &mut connection,
                &mut replay,
                service.clone(),
                registry,
                crate::openai::middleware::websocket::Ingress {
                    client: client.clone(),
                    decoded,
                    payload,
                    correlation_id: correlation_id.clone(),
                    request_index: request_count,
                },
            )
            .await;
            if outcome == ForwardOutcome::Disconnect {
                break;
            }
            if connection.is_expired() {
                expire_connection(&mut connection).await;
                break;
            }
            continue;
        }
        let start = service.start_response(
            client.clone(),
            decoded,
            ClientTransport::WebSocket,
            "/v1/responses",
        );
        let mut started = match start.await {
            Ok(started) => started,
            Err(error) => {
                trace_rejected_request(
                    &correlation_id,
                    connection.id(),
                    &payload,
                    "start",
                    &error.to_string(),
                );
                if send_gateway_error(&mut connection, &error, &correlation_id).await
                    == ForwardOutcome::Disconnect
                {
                    break;
                }
                continue;
            }
        };
        started
            .session
            .bind_downstream_connection(connection.cancellation());
        started.session.trace().record("client.connection", serde_json::json!({
            "transport": "websocket", "connectionId": connection.id(), "correlationId": correlation_id.as_ref(),
            "requestIndex": request_count,
        }));
        started
            .session
            .trace()
            .capture("client.request.body", payload.as_bytes());

        if forward_execution(&mut connection, started, &mut replay, None).await
            == ForwardOutcome::Disconnect
        {
            break;
        }
        if connection.is_expired() {
            expire_connection(&mut connection).await;
            break;
        }
    }

    connection.log_summary(request_count);
}

// 尚未建立模型请求的拒绝也保留原文入口，用返回给客户端的 correlation ID 检索。
fn trace_rejected_request(
    correlation_id: &str,
    connection_id: &str,
    payload: &str,
    phase: &'static str,
    error: &str,
) {
    let trace = TraceContext::new(correlation_id);
    trace.record(
        "client.connection",
        serde_json::json!({"connectionId": connection_id}),
    );
    trace.capture("client.request.body", payload.as_bytes());
    trace.record(
        "client.request.rejected",
        serde_json::json!({
            "phase": phase, "detail": diagnostic_json(&serde_json::json!({"message": error})),
        }),
    );
}

async fn expire_connection(connection: &mut ResponsesWebSocketConnection) {
    if connection
        .send_text(
            connection_limit_event(),
            WriteContext::connection(FramePhase::ConnectionLimit),
        )
        .await
        .is_ok()
    {
        connection
            .close_for_connection_limit(CONNECTION_LIMIT_CLOSE_REASON)
            .await;
    }
}
