//! 网关进程与操作系统能力：配置发现、日志、任务、自更新与 serve/drain。

pub mod client_distribution;
pub mod config;
mod logging;
pub mod outbound;
pub mod pricing;
pub mod process;
pub mod proxy_probe;
pub mod serve;
pub mod system_update;
pub mod workers;

use std::sync::Arc;

use axum::Router;
use gateway_admin::ports::{
    client_distribution::ClientDistributionResolver, system::SystemOperations,
};
use gateway_core::health::{HealthProbe, WorkerHealthSource};
use gateway_core::lifecycle::CancellationToken;
use gateway_core::lifecycle::ConnectionLifecycle;
use gateway_core::task::{WorkerContribution, WorkerLeaderLeasePort};

pub use config::{ConfigError, HostConfig, LoadableConfig, load_config};

use self::client_distribution::RgAdguardClientDistribution;
use self::logging::{LogGuard, initialize_logging};
use self::serve::{ConnectionTracker, serve_router};
use self::system_update::ProcessSystemOperations;
use self::workers::WorkerSupervisor;

/// Host 初始化的能力集；字段全部私有，不暴露内部监督器或进程状态。
pub struct HostBundle {
    config: HostConfig,
    log_guard: LogGuard,
    cancellation: CancellationToken,
    connections: Arc<ConnectionTracker>,
    workers: WorkerSupervisor,
    system: Arc<ProcessSystemOperations>,
    client_distribution: Arc<RgAdguardClientDistribution>,
}

/// Keep the operation result separate from the original execution graph's drain fact.
/// T may contain sensitive output, so this completion does not implement Debug.
pub struct CommandCompletion<T> {
    pub result: Option<T>,
    pub graph_drained: bool,
}

/// 在启动其他包之前初始化进程级能力。
pub async fn initialize(config: HostConfig) -> Result<HostBundle, HostError> {
    let log_guard = initialize_logging(&config.logging)?;
    let cancellation = CancellationToken::new();
    let connections = Arc::new(ConnectionTracker::new(cancellation.clone()));
    // Request cancellation begins drain. Keep Store writers and cleanup workers
    // alive until the terminal calls shutdown after its original graph drains.
    let workers = WorkerSupervisor::new(CancellationToken::new());
    let mut system =
        ProcessSystemOperations::new(cancellation.clone(), config.system_update.clone());
    system.log_metrics = log_guard.metrics_source();
    let client_distribution = Arc::new(RgAdguardClientDistribution::new());
    Ok(HostBundle {
        config,
        log_guard,
        cancellation,
        connections,
        workers,
        system: Arc::new(system),
        client_distribution,
    })
}

impl HostBundle {
    /// A CLI terminal owns signal handling and worker shutdown without binding HTTP.
    /// The operation must use this bundle's cancellation token and the same root graph.
    /// Finalization stops extension work before the original writers and logging close.
    pub async fn command<T>(
        self,
        operation: impl std::future::Future<Output = T>,
        graph: gateway_core::engine::nested::ExtensionCallScope,
        finalize: impl std::future::Future<Output = ()>,
    ) -> CommandCompletion<T> {
        let mut operation = Box::pin(operation);
        let mut deadline = None;
        let result = tokio::select! { biased;
            result = &mut operation => Some(result),
            () = serve::wait_for_shutdown(&self.cancellation) => {
                let drain_at = tokio::time::Instant::now() + self.config.drain_timeout();
                deadline = Some(drain_at);
                tokio::time::timeout_at(drain_at, &mut operation).await.ok()
            },
        };
        // Native command guards revoke callbacks on return/drop. Retain the
        // same Core graph until settlement releases its real permits.
        self.cancellation.cancel();
        drop(operation);
        let drain_at =
            deadline.unwrap_or_else(|| tokio::time::Instant::now() + self.config.drain_timeout());
        let graph_drained = tokio::time::timeout_at(drain_at, graph.wait_until_idle())
            .await
            .is_ok();
        self.shutdown(finalize).await;
        CommandCompletion {
            result,
            graph_drained,
        }
    }
    /// 向启动控制台报告一个组装阶段已就绪。
    pub fn report_startup_ready(&self, service: &'static str) {
        tracing::info!(target: "gateway_startup", service, "服务启动正常");
    }

    #[must_use]
    pub fn cancellation(&self) -> CancellationToken {
        self.cancellation.clone()
    }

    #[must_use]
    pub fn system_operations(&self) -> Arc<dyn SystemOperations> {
        self.system.clone()
    }

    #[must_use]
    /// 返回惰性下载解析能力；网络请求只会在管理 API 调用时发生。
    pub fn client_distribution_resolver(&self) -> Arc<dyn ClientDistributionResolver> {
        self.client_distribution.clone()
    }

    #[must_use]
    pub fn proxy_probe<E>(
        &self,
        build_client: impl Fn(reqwest::ClientBuilder) -> Result<reqwest::Client, E>
        + Send
        + Sync
        + 'static,
        websocket: Arc<dyn gateway_admin::ports::proxy::ProxyWebSocketProbe>,
    ) -> Arc<dyn gateway_admin::ports::proxy::ProxyProbe> {
        Arc::new(
            proxy_probe::HttpProxyProbe::default()
                .with_client_builder(build_client)
                .with_websocket_probe(websocket),
        )
    }

    #[must_use]
    pub fn connection_lifecycle(&self) -> Arc<dyn ConnectionLifecycle> {
        self.connections.clone()
    }

    /// 报告文件日志写入或归档失败，避免将缺失日志误报为完整。
    #[must_use]
    pub fn logging_health_probe(&self) -> Arc<dyn HealthProbe> {
        self.log_guard.health_probe()
    }

    #[must_use]
    pub fn worker_health(&self) -> Arc<dyn WorkerHealthSource> {
        self.workers.health_source()
    }

    pub fn start_workers(
        &self,
        plan: Vec<WorkerContribution>,
        lease: Arc<dyn WorkerLeaderLeasePort>,
    ) -> Result<(), HostError> {
        self.workers.start(plan, lease)?;
        Ok(())
    }

    /// 进程唯一阻塞点；返回前完成 HTTP drain、扩展收尾与 worker join。
    pub async fn serve(
        self,
        router: Router,
        finalize: impl std::future::Future<Output = ()>,
    ) -> Result<(), HostError> {
        let result = serve_router(
            router,
            &self.config.listen.host,
            self.config.listen.port,
            self.cancellation.clone(),
            Arc::clone(&self.connections),
            self.config.drain_timeout(),
        )
        .await;
        self.shutdown(finalize).await;
        result?;
        Ok(())
    }
    /// Also closes a partially initialized process before any terminal starts.
    /// The finalizer must stop extension producers and retain their accepted work.
    pub async fn shutdown(self, finalize: impl std::future::Future<Output = ()>) {
        self.cancellation.cancel();
        // Extension-owned work may outlive the terminal's request graph. Stop
        // its producers and drain accepted work while writers/logging are live.
        tracing::info!(target: "gateway_shutdown", "开始等待扩展任务退出");
        finalize.await;
        self.workers
            .shutdown(self.config.worker_shutdown_timeout())
            .await;
    }
}

#[derive(Debug, thiserror::Error)]
pub enum HostError {
    #[error(transparent)]
    Logging(#[from] logging::LogError),
    #[error(transparent)]
    Workers(#[from] workers::WorkerStartError),
    #[error(transparent)]
    Serve(#[from] serve::ServeError),
}
