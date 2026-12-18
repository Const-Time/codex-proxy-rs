//! 客户端与管理端 HTTP 协议 adapter。
//!
//! 本 crate 只负责请求解码、Core/Admin 调用和 HTTP/WS/SSE delivery。

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::str::FromStr as _;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::http::{HeaderName, HeaderValue, Method, Request};
use axum::routing::get;
use gateway_admin::AdminServices;
use gateway_core::engine::execution::ExecutionService;
use gateway_core::health::{HealthProbe, WorkerHealthSource};
use gateway_core::lifecycle::ConnectionLifecycle;
use serde::Deserialize;
use tower_http::cors::CorsLayer;
use tower_http::request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer};
use tower_http::services::{ServeDir, ServeFile};
use tower_http::trace::TraceLayer;
use url::Url;

const WEB_DIST_ENV: &str = "CPR_WEB_DIST_DIR";

use crate::health::HealthStatus;
use crate::openai::service::OpenAiService;

pub mod admin;
mod health;
mod middleware;
pub mod openai;
pub use openai::ingress::IngressConfig;
mod t3_usage;
pub use t3_usage::T3UsageConfig;

/// API-owned HTTP 与静态资源配置。
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct ApiConfig {
    #[serde(default)]
    pub ingress: IngressConfig,
    pub asset_directory: PathBuf,
    pub cors_allowed_origins: Vec<String>,
    pub request_timeout_seconds: Option<u64>,
    pub request_id_header: String,
    #[serde(default)]
    pub t3_usage: Option<T3UsageConfig>,
}

impl ApiConfig {
    /// 解析静态资源相对路径并校验全部 HTTP 配置。
    ///
    /// # Errors
    ///
    /// 路径为空、origin/header 非法或 timeout 为零时返回脱敏错误。
    pub fn resolve_and_validate(&mut self, source_dir: &Path) -> Result<(), ApiConfigError> {
        match std::env::var(WEB_DIST_ENV) {
            Ok(value) if value.trim().is_empty() => {
                return Err(ApiConfigError::InvalidAssetDirectory);
            }
            Ok(value) => self.asset_directory = PathBuf::from(value),
            Err(std::env::VarError::NotPresent) => {}
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err(ApiConfigError::InvalidAssetDirectory);
            }
        }
        self.validate()?;
        if self.asset_directory.is_relative() {
            self.asset_directory = source_dir.join(&self.asset_directory);
        }
        Ok(())
    }

    fn validate(&mut self) -> Result<(), ApiConfigError> {
        if !self.ingress.valid() {
            return Err(ApiConfigError::InvalidIngressBudget);
        }
        if self.asset_directory.as_os_str().is_empty() {
            return Err(ApiConfigError::InvalidAssetDirectory);
        }
        if self.request_timeout_seconds == Some(0) {
            return Err(ApiConfigError::InvalidRequestTimeout);
        }
        if let Some(t3_usage) = &self.t3_usage {
            t3_usage.validate()?;
        }
        let header = HeaderName::from_str(&self.request_id_header)
            .map_err(|_| ApiConfigError::InvalidRequestIdHeader)?;
        self.request_id_header = header.as_str().to_owned();

        let mut origins = Vec::with_capacity(self.cors_allowed_origins.len());
        let mut unique = BTreeSet::new();
        for origin in &self.cors_allowed_origins {
            let origin = validate_origin(origin)?;
            if !unique.insert(origin.clone()) {
                return Err(ApiConfigError::DuplicateCorsOrigin);
            }
            origins.push(origin);
        }
        self.cors_allowed_origins = origins;
        Ok(())
    }
}

/// API 配置非法的稳定分类。
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ApiConfigError {
    #[error("API ingress resource budget is invalid")]
    InvalidIngressBudget,
    #[error("API asset directory is invalid")]
    InvalidAssetDirectory,
    #[error("API CORS origin is invalid")]
    InvalidCorsOrigin,
    #[error("API CORS origin is duplicated")]
    DuplicateCorsOrigin,
    #[error("API request timeout is invalid")]
    InvalidRequestTimeout,
    #[error("API request ID header is invalid")]
    InvalidRequestIdHeader,
    #[error("API T3 usage configuration is invalid")]
    InvalidT3Usage,
}

/// 完成组装的唯一 API router。
pub struct ApiBundle {
    router: Router,
    dispatcher: Arc<dyn gateway_core::engine::middleware::http::Dispatcher>,
}

impl ApiBundle {
    /// The composition root owns this strong reference; plugin processes retain only Weak.
    pub fn dispatcher(&self) -> Arc<dyn gateway_core::engine::middleware::http::Dispatcher> {
        self.dispatcher.clone()
    }
    pub fn router(self) -> Router {
        self.router
    }
}

/// 组装客户端、管理端、健康检查和静态资源路由。
pub fn initialize(
    mut config: ApiConfig,
    execution: Arc<dyn ExecutionService>,
    admin: AdminServices,
    probes: Vec<Arc<dyn HealthProbe>>,
    worker_health: Arc<dyn WorkerHealthSource>,
    lifecycle: Arc<dyn ConnectionLifecycle>,
) -> Result<ApiBundle, ApiError> {
    // 配置加载已解析环境变量与相对路径，初始化只校验，避免覆盖最终目录。
    config.validate().map_err(ApiError::Config)?;
    let request_id_header = HeaderName::from_str(&config.request_id_header)
        .map_err(|_| ApiError::Config(ApiConfigError::InvalidRequestIdHeader))?;
    let settings = {
        let execution = execution.clone();
        Arc::new(move || execution.request_settings())
    };
    let plugins = {
        let admin = admin.clone();
        Arc::new(move || {
            admin
                .plugins()
                .ok()
                .and_then(|plugins| plugins.middleware_registry())
        })
    };
    let openai = OpenAiService::new(execution, lifecycle.clone())
        .with_administration(admin.clone())
        .with_ingress(&config.ingress);
    let state = ApiState {
        admin,
        openai,
        health: HealthStatus::new(probes, worker_health),
        t3_usage: config.t3_usage.take().map(Arc::new),
    };
    let index = config.asset_directory.join("index.html");
    let static_files = Router::new()
        // A missing versioned chunk must be a 404, never the SPA document.
        .nest_service(
            "/assets",
            ServeDir::new(config.asset_directory.join("assets")),
        )
        .fallback_service(ServeDir::new(config.asset_directory).fallback(ServeFile::new(index)))
        .layer(axum::middleware::from_fn(static_cache_headers));
    let mut router = Router::new()
        .route("/healthz", get(health::healthz))
        .merge(openai::router::router())
        .merge(admin::router::<ApiState>())
        .merge(admin::plugin_models::router())
        .merge(t3_usage::router())
        .merge(static_files);
    if !config.cors_allowed_origins.is_empty() {
        let origins = config
            .cors_allowed_origins
            .iter()
            .map(|origin| {
                HeaderValue::from_str(origin)
                    .map_err(|_| ApiError::Config(ApiConfigError::InvalidCorsOrigin))
            })
            .collect::<Result<Vec<_>, _>>()?;
        // credentials 模式禁止通配 allow_headers；显式列出鉴权与内容协商头。
        router = router.layer(
            CorsLayer::new()
                .allow_origin(origins)
                .allow_methods([Method::GET, Method::POST])
                .allow_headers([
                    axum::http::header::AUTHORIZATION,
                    axum::http::header::CONTENT_TYPE,
                    HeaderName::from_static("x-api-key"),
                    HeaderName::from_static("x-goog-api-key"),
                    HeaderName::from_static("anthropic-version"),
                    HeaderName::from_static("anthropic-beta"),
                    request_id_header.clone(),
                ])
                .allow_credentials(true),
        );
    }
    // Trace 必须在 SetRequestId 内侧，span 才能捕获本服务生成的 request_id；
    // 默认 DEBUG span 会被 info 日志过滤器丢弃，这里显式用 info_span。
    let trace_layer = TraceLayer::new_for_http().make_span_with({
        let request_id_header = request_id_header.clone();
        move |request: &Request<_>| {
            let request_id = request
                .headers()
                .get(&request_id_header)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default();
            tracing::info_span!(
                "request",
                request_id = %request_id,
                method = %request.method().as_str(),
                uri = %request.uri().path(),
            )
        }
    })
    .on_request(|_request: &Request<_>, _span: &tracing::Span| {
        tracing::info!(target: "request_trace", stage = "http.received", "HTTP request received");
    })
    .on_response(|response: &axum::http::Response<_>, latency: Duration, _span: &tracing::Span| {
        tracing::info!(target: "request_trace", stage = "http.response", status = response.status().as_u16(),
            headers_ms = latency.as_millis(), "HTTP response headers ready");
    });
    let router = router
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            admin::operations::audit_request::<ApiState>,
        ))
        .with_state(state);
    let (router, dispatcher) = middleware::wrap(
        router,
        plugins,
        config.request_timeout_seconds.map(Duration::from_secs),
        request_id_header.clone(),
        settings,
        lifecycle,
    );
    let router = router
        .layer(axum::middleware::from_fn(ingress_dump::record_ingress))
        .layer(PropagateRequestIdLayer::new(request_id_header.clone()))
        .layer(trace_layer)
        .layer(SetRequestIdLayer::new(request_id_header, MakeRequestUuid));
    Ok(ApiBundle { router, dispatcher })
}

/// API 初始化失败的脱敏分类。
#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error(transparent)]
    Config(ApiConfigError),
}

#[derive(Clone)]
pub(crate) struct ApiState {
    admin: AdminServices,
    openai: OpenAiService,
    health: HealthStatus,
    t3_usage: Option<Arc<T3UsageConfig>>,
}

impl ApiState {
    #[must_use]
    pub(crate) const fn openai(&self) -> &OpenAiService {
        &self.openai
    }

    #[must_use]
    pub(crate) const fn health(&self) -> &HealthStatus {
        &self.health
    }
}

impl admin::AdminSessionState for ApiState {
    fn admin_services(&self) -> &AdminServices {
        &self.admin
    }
}

async fn static_cache_headers(
    request: Request<axum::body::Body>,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let versioned_asset = request.uri().path().starts_with("/assets/");
    let mut response = next.run(request).await;
    let cache = if response.status().is_client_error() || response.status().is_server_error() {
        "no-store"
    } else if versioned_asset {
        "public, max-age=31536000, immutable"
    } else {
        // Revalidate the entry document on every visit so deployments cannot
        // leave a cached entry pointing at removed chunks.
        "no-cache"
    };
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        HeaderValue::from_static(cache),
    );
    response
}

fn validate_origin(raw: &str) -> Result<String, ApiConfigError> {
    let url = Url::parse(raw).map_err(|_| ApiConfigError::InvalidCorsOrigin)?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(ApiConfigError::InvalidCorsOrigin);
    }
    let origin = url.origin().ascii_serialization();
    HeaderValue::from_str(&origin).map_err(|_| ApiConfigError::InvalidCorsOrigin)?;
    Ok(origin)
}

mod ingress_dump;
mod request_context;
