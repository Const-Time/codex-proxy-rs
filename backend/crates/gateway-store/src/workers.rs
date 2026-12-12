//! Worker 贡献、调度定义与健康探针。

use super::*;

pub(crate) fn recent_request_worker(
    recent_requests: gateway_core::engine::RecentRequestPersistence,
) -> StoreResult<WorkerContribution> {
    let id = WorkerId::try_new(WorkerKind::OpsFlush, "redis_account_load")
        .map_err(worker_definition_error)?;
    let restart = DaemonRestartPolicy::try_new(Duration::from_secs(1), Duration::from_secs(60))
        .map_err(worker_definition_error)?;
    let registration = WorkerRegistration::try_new(
        id,
        WorkerRunnable::Daemon {
            restart,
            task: Box::new(recent_requests),
        },
    )
    .map_err(worker_definition_error)?;
    Ok(WorkerContribution::Registration(registration))
}

pub(crate) fn store_worker_contributions(
    execution: Arc<postgres::PgExecutionStore>,
    execution_writer: postgres::ExecutionObservationWriter<postgres::PgExecutionStore>,
    client_key_usage_writer: postgres::PgClientApiKeyUsageWriter,
    admission_release_writer: redis::ClientAdmissionReleaseWriter,
    retention: Arc<postgres::PgRetentionRepository>,
    budgets: Arc<postgres::PgClientBudgetStore>,
    rollups: Arc<postgres::PgUsageRollupRepository>,
) -> StoreResult<Vec<WorkerContribution>> {
    let stale_id = WorkerId::try_new(WorkerKind::StaleModelRequestRecovery, "postgres")
        .map_err(worker_definition_error)?;
    let retention_id =
        WorkerId::try_new(WorkerKind::Retention, "postgres").map_err(worker_definition_error)?;
    let ops_flush_id =
        WorkerId::try_new(WorkerKind::OpsFlush, "postgres").map_err(worker_definition_error)?;
    let client_key_usage_flush_id =
        WorkerId::try_new(WorkerKind::OpsFlush, "postgres_client_key_usage")
            .map_err(worker_definition_error)?;
    let admission_flush_id = WorkerId::try_new(WorkerKind::OpsFlush, "redis_admission")
        .map_err(worker_definition_error)?;
    let ops_flush_restart =
        DaemonRestartPolicy::try_new(Duration::from_secs(1), Duration::from_secs(60))
            .map_err(worker_definition_error)?;
    Ok(vec![
        WorkerContribution::Registration(scheduled_worker(
            WorkerId::try_new(WorkerKind::OpsFlush, "postgres_usage_rollup")
                .map_err(worker_definition_error)?,
            Duration::from_secs(30),
            true,
            Box::new(UsageRollupTask { rollups }),
        )?),
        WorkerContribution::Registration(scheduled_worker(
            WorkerId::try_new(WorkerKind::OpsFlush, "postgres_client_budget")
                .map_err(worker_definition_error)?,
            Duration::from_secs(5),
            false, // Each replica owns a local journal; a cluster lease would skip other journals.
            Box::new(BudgetSettlementTask { budgets }),
        )?),
        WorkerContribution::Registration(scheduled_worker(
            stale_id,
            Duration::from_secs(30),
            true,
            Box::new(StaleModelRequestRecoveryTask { execution }),
        )?),
        WorkerContribution::Registration(scheduled_worker(
            retention_id,
            Duration::from_secs(60 * 60),
            true,
            Box::new(RetentionTask { retention }),
        )?),
        WorkerContribution::Registration(
            WorkerRegistration::try_new(
                ops_flush_id,
                WorkerRunnable::Daemon {
                    restart: ops_flush_restart,
                    task: Box::new(execution_writer),
                },
            )
            .map_err(worker_definition_error)?,
        ),
        WorkerContribution::Registration(
            WorkerRegistration::try_new(
                client_key_usage_flush_id,
                WorkerRunnable::Daemon {
                    restart: ops_flush_restart,
                    task: Box::new(client_key_usage_writer),
                },
            )
            .map_err(worker_definition_error)?,
        ),
        WorkerContribution::Registration(
            WorkerRegistration::try_new(
                admission_flush_id,
                WorkerRunnable::Daemon {
                    restart: ops_flush_restart,
                    task: Box::new(admission_release_writer),
                },
            )
            .map_err(worker_definition_error)?,
        ),
    ])
}

pub(crate) fn lease_cleanup_worker(
    task: impl gateway_core::task::DaemonTask + 'static,
) -> StoreResult<WorkerContribution> {
    let id = WorkerId::try_new(WorkerKind::OpsFlush, "redis_account_leases")
        .map_err(worker_definition_error)?;
    let restart = DaemonRestartPolicy::try_new(Duration::from_secs(1), Duration::from_secs(60))
        .map_err(worker_definition_error)?;
    Ok(WorkerContribution::Registration(
        WorkerRegistration::try_new(
            id,
            WorkerRunnable::Daemon {
                restart,
                task: Box::new(task),
            },
        )
        .map_err(worker_definition_error)?,
    ))
}

pub(crate) fn scheduled_worker(
    id: WorkerId,
    interval: Duration,
    cluster_wide: bool,
    task: Box<dyn ScheduledTask>,
) -> StoreResult<WorkerRegistration> {
    let schedule = WorkerSchedule::try_new(
        interval,
        Duration::from_secs(1),
        Duration::from_secs(60),
        Duration::from_secs(15 * 60),
        Duration::from_secs(5 * 60),
    )
    .map_err(worker_definition_error)?;
    let lease = cluster_wide
        .then(|| WorkerLeaseRequest::try_new(id.clone(), schedule.leader_lease_ttl()))
        .transpose()
        .map_err(worker_definition_error)?;
    WorkerRegistration::try_new(
        id,
        WorkerRunnable::Scheduled {
            schedule,
            lease,
            task,
        },
    )
    .map_err(worker_definition_error)
}

pub(crate) fn worker_definition_error(
    error: gateway_core::task::WorkerDefinitionError,
) -> StoreError {
    StoreError::InvalidData {
        entity: "store worker plan",
        message: error.to_string(),
    }
}

pub(crate) struct StaleModelRequestRecoveryTask {
    execution: Arc<postgres::PgExecutionStore>,
}

struct UsageRollupTask {
    rollups: Arc<postgres::PgUsageRollupRepository>,
}
impl ScheduledTask for UsageRollupTask {
    fn run_cycle(
        &self,
        context: WorkerCycleContext,
    ) -> futures::future::BoxFuture<'_, Result<(), WorkerTaskError>> {
        Box::pin(async move {
            tokio::select! {
                () = context.cancellation().cancelled() => Ok(()),
                result = self.rollups.refresh_batch(chrono::Utc::now()) => result.map(|_| ()).map_err(|_| WorkerTaskError::safe("usage rollup refresh failed")),
            }
        })
    }
}

struct BudgetSettlementTask {
    budgets: Arc<postgres::PgClientBudgetStore>,
}
impl ScheduledTask for BudgetSettlementTask {
    fn run_cycle(
        &self,
        context: WorkerCycleContext,
    ) -> futures::future::BoxFuture<'_, Result<(), WorkerTaskError>> {
        Box::pin(async move {
            tokio::select! {
                () = context.cancellation().cancelled() => Ok(()),
                result = self.budgets.recover_pending() => result.map_err(|_| WorkerTaskError::safe("budget settlement recovery failed")),
            }
        })
    }
}

impl ScheduledTask for StaleModelRequestRecoveryTask {
    fn run_cycle(
        &self,
        _context: WorkerCycleContext,
    ) -> futures::future::BoxFuture<'_, Result<(), WorkerTaskError>> {
        Box::pin(async move {
            gateway_core::engine::ExecutionStore::recover_expired(
                self.execution.as_ref(),
                SystemTime::now(),
            )
            .await
            .map(|_| ())
            .map_err(|_| WorkerTaskError::safe("stale request recovery failed"))
        })
    }
}

pub(crate) struct RetentionTask {
    retention: Arc<postgres::PgRetentionRepository>,
}

impl ScheduledTask for RetentionTask {
    fn run_cycle(
        &self,
        context: WorkerCycleContext,
    ) -> futures::future::BoxFuture<'_, Result<(), WorkerTaskError>> {
        Box::pin(async move {
            let settings =
                postgres::RetentionRepository::load_retention_settings(self.retention.as_ref())
                    .await
                    .map_err(|_| WorkerTaskError::safe("retention settings read failed"))?;
            let started_at = std::time::Instant::now();
            let cleanup = postgres::RetentionRepository::apply_retention(
                self.retention.as_ref(),
                chrono::Utc::now(),
                settings,
            );
            let report = tokio::select! {
                () = context.cancellation().cancelled() => return Ok(()),
                result = cleanup => result
                    .map_err(|_| WorkerTaskError::safe("retention cleanup failed"))?,
            };
            tracing::info!(
                model_requests = report.model_requests,
                ops_events = report.ops_events,
                admin_audit_events = report.admin_audit_events,
                batches = report.batches,
                budget_exhausted = report.budget_exhausted,
                elapsed_milliseconds =
                    u64::try_from(started_at.elapsed().as_millis()).unwrap_or(u64::MAX),
                "PostgreSQL retention cycle completed"
            );
            Ok(())
        })
    }
}

pub struct PostgresHealthProbe {
    pool: sqlx::PgPool,
    max_connections: u32,
}

impl PostgresHealthProbe {
    #[must_use]
    pub const fn new(pool: sqlx::PgPool, max_connections: u32) -> Self {
        Self {
            pool,
            max_connections,
        }
    }

    async fn check_once(&self) -> HealthState {
        let deadline = tokio::time::Instant::now() + POSTGRES_HEALTH_ATTEMPT_TIMEOUT;
        let mut connection = match tokio::time::timeout_at(deadline, self.pool.acquire()).await {
            Ok(Ok(connection)) => connection,
            Ok(Err(_)) => {
                return HealthState::Unhealthy("PostgreSQL is unavailable".to_owned());
            }
            Err(_) => {
                return postgres_acquire_timeout_state(
                    self.pool.size(),
                    self.pool.num_idle(),
                    self.max_connections,
                );
            }
        };
        match tokio::time::timeout_at(
            deadline,
            sqlx::query_scalar::<_, i32>("select 1").fetch_one(&mut *connection),
        )
        .await
        {
            Ok(Ok(1)) => HealthState::Healthy,
            Ok(Ok(_)) => HealthState::Unhealthy("PostgreSQL health result is invalid".to_owned()),
            Ok(Err(_)) => HealthState::Unhealthy("PostgreSQL is unavailable".to_owned()),
            Err(_) => HealthState::Unhealthy("PostgreSQL health query timed out".to_owned()),
        }
    }
}

impl HealthProbe for PostgresHealthProbe {
    fn name(&self) -> &'static str {
        "postgres"
    }

    fn check(&self) -> futures::future::BoxFuture<'_, HealthState> {
        Box::pin(health_state_with_one_retry(
            || self.check_once(),
            POSTGRES_HEALTH_RETRY_DELAY,
        ))
    }
}

async fn health_state_with_one_retry<F, Fut>(mut check: F, retry_delay: Duration) -> HealthState
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = HealthState>,
{
    let first = check().await;
    if first == HealthState::Healthy {
        return first;
    }
    tokio::time::sleep(retry_delay).await;
    check().await
}

fn postgres_acquire_timeout_state(
    pool_size: u32,
    idle_connections: usize,
    max_connections: u32,
) -> HealthState {
    if pool_size >= max_connections && idle_connections == 0 {
        HealthState::Degraded(format!(
            "PostgreSQL pool is saturated ({pool_size}/{max_connections} connections in use)"
        ))
    } else {
        HealthState::Unhealthy("PostgreSQL connection acquisition timed out".to_owned())
    }
}

pub(crate) struct RedisHealthProbe {
    pub(crate) connection: ::redis::aio::ConnectionManager,
}
impl HealthProbe for RedisHealthProbe {
    fn name(&self) -> &'static str {
        "redis"
    }

    fn check(&self) -> futures::future::BoxFuture<'_, HealthState> {
        Box::pin(async move {
            let mut connection = self.connection.clone();
            match ::redis::cmd("PING")
                .query_async::<String>(&mut connection)
                .await
            {
                Ok(response) if response == "PONG" => HealthState::Healthy,
                Ok(_) => HealthState::Unhealthy("Redis health result is invalid".to_owned()),
                Err(_) => HealthState::Unhealthy("Redis is unavailable".to_owned()),
            }
        })
    }
}
