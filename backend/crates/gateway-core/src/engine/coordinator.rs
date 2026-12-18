//! 唯一的账号重试、发送与下游 commit barrier owner。

use crate::diagnostics::TraceContext;
use serde_json::json;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use super::attempt_middleware::{
    AttemptMiddleware, AttemptResponseHead, Command as MiddlewareCommand, Invocation, NextRequest,
    Step as MiddlewareStep,
};
use super::middleware::MiddlewareError;
use super::observation::ResponseObservation;
use crate::engine::continuation::{
    ContinuationBinding, NativeContinuationPin, NativeContinuationScope, PreviousResponseId,
};

use crate::engine::provider::{Provider, ProviderCallMetadata, ProviderRequest, ProviderStream};
use crate::engine::{
    AccountAttemptContext, AttemptContext, AttemptRecord, AttemptTransport, AttemptTrigger,
    CommitRequirement, ContinuationAttempt, CoordinatedEvent, EngineError, ExecutionOutcome,
    ExecutionStore, GatewayEngine, IntermediateFailure, ModelRequestFailureObservation,
    ModelRequestFinalization, ModelRequestId, NewModelRequest, ProviderAccountStateOwner,
    ProviderAttemptOutcome, RequestAttemptContext, UpstreamSendState,
};
use crate::error::{
    ContinuationRecoveryDisposition, GatewayError, GatewayErrorKind, ProviderError,
    ProviderErrorKind, StoreError,
};
use crate::event::{
    GatewayEvent, ProviderEvent, ProviderResponseHeader, ProviderResponseObservation,
};
use crate::lifecycle::CancellationToken;
use crate::metering::Decimal;
use crate::operation::{Operation, ProviderSessionState};
use crate::routing::RoutingPlan;
use futures::future::{BoxFuture, Fuse};
use futures::{FutureExt, StreamExt, pin_mut, select_biased};
use futures_timer::Delay;

/// Request 级协调器；不会创建或写入 `request_attempts`。
pub struct AttemptCoordinator<S: ?Sized> {
    observation: Option<super::observation::RequestObservationDispatch>,
    retry_policy: Option<Arc<dyn super::retry_policy::RetryPolicy>>,
    middleware: Option<Arc<dyn AttemptMiddleware>>,
    request_settings: Option<crate::routing::RequestSettings>,
    upstream_adapters: Option<Arc<dyn super::upstream_adapter::UpstreamAdapterPlan>>,
    account_scheduler: Option<super::account_scheduling::AccountScheduling>,
    execution_context: Option<super::nested::NestedExecutionContext>,
    engine: Arc<GatewayEngine<S>>,
}

#[derive(Debug, Clone)]
enum AccountSelection {
    Scheduled(Option<crate::account::ProviderAccountId>),
    Diagnostic(crate::account::ProviderAccountId),
}

impl AccountSelection {
    fn required_account(&self) -> Option<&crate::account::ProviderAccountId> {
        match self {
            Self::Scheduled(account) => account.as_ref(),
            Self::Diagnostic(account) => Some(account),
        }
    }

    const fn is_diagnostic(&self) -> bool {
        matches!(self, Self::Diagnostic(_))
    }
}

impl<S: ?Sized> AttemptCoordinator<S>
where
    S: ExecutionStore + 'static,
{
    #[must_use]
    pub fn new(engine: GatewayEngine<S>) -> Self {
        Self {
            engine: Arc::new(engine),
            middleware: None,
            request_settings: None,
            retry_policy: None,
            upstream_adapters: None,
            account_scheduler: None,
            execution_context: None,
            observation: None,
        }
    }

    pub(super) fn with_observation(
        mut self,
        observation: Option<super::observation::RequestObservationDispatch>,
    ) -> Self {
        self.observation = observation;
        self
    }
    pub fn with_retry_policy(
        mut self,
        policy: Option<Arc<dyn super::retry_policy::RetryPolicy>>,
    ) -> Self {
        self.retry_policy = policy;
        self
    }
    pub fn with_upstream_adapters(
        mut self,
        plan: Option<Arc<dyn super::upstream_adapter::UpstreamAdapterPlan>>,
    ) -> Self {
        self.upstream_adapters = plan;
        self
    }
    pub fn with_account_scheduler(
        mut self,
        scheduler: Option<super::account_scheduling::AccountScheduling>,
    ) -> Self {
        self.account_scheduler = scheduler;
        self
    }
    pub fn with_execution_context(
        mut self,
        context: super::nested::NestedExecutionContext,
    ) -> Self {
        self.execution_context = Some(context);
        self
    }
    pub fn with_request_settings(mut self, settings: crate::routing::RequestSettings) -> Self {
        self.request_settings = Some(settings);
        self
    }

    /// Bind a root-scoped adapter before a session or Provider attempt exists.
    pub fn with_attempt_middleware(&self, middleware: Option<Arc<dyn AttemptMiddleware>>) -> Self {
        Self {
            engine: Arc::clone(&self.engine),
            middleware,
            request_settings: self.request_settings.clone(),
            retry_policy: self.retry_policy.clone(),
            upstream_adapters: self.upstream_adapters.clone(),
            account_scheduler: self.account_scheduler.clone(),
            execution_context: self.execution_context.clone(),
            observation: self.observation.clone(),
        }
    }

    /// 接纳请求并返回由 Core 完整拥有 retry/commit 的流式会话。
    ///
    /// # Errors
    ///
    /// 取消、已过 deadline 或 continuation 与路由不匹配时返回稳定错误。
    pub async fn start(
        &self,
        request: NewModelRequest,
        operation: Operation,
        plan: RoutingPlan,
        required_account: Option<crate::account::ProviderAccountId>,
        continuation: Option<ContinuationBinding>,
        cancellation: CancellationToken,
    ) -> Result<ResponseExecutionSession<S>, EngineError> {
        self.start_with_account_selection(
            request,
            operation,
            plan,
            AccountSelection::Scheduled(required_account),
            continuation,
            cancellation,
        )
        .await
    }

    /// 对固定账号执行诊断请求。
    ///
    /// 仅跳过该账号的本地可用性投影；账号租约、并发和请求间隔仍必须满足。
    pub async fn start_diagnostic(
        &self,
        request: NewModelRequest,
        operation: Operation,
        plan: RoutingPlan,
        required_account: crate::account::ProviderAccountId,
        continuation: Option<ContinuationBinding>,
        cancellation: CancellationToken,
    ) -> Result<ResponseExecutionSession<S>, EngineError> {
        self.start_with_account_selection(
            request,
            operation,
            plan,
            AccountSelection::Diagnostic(required_account),
            continuation,
            cancellation,
        )
        .await
    }

    async fn start_with_account_selection(
        &self,
        request: NewModelRequest,
        operation: Operation,
        plan: RoutingPlan,
        account_selection: AccountSelection,
        continuation: Option<ContinuationBinding>,
        cancellation: CancellationToken,
    ) -> Result<ResponseExecutionSession<S>, EngineError> {
        let cancellation = if account_selection.is_diagnostic() {
            cancellation
        } else if let Some(policy) = &self.retry_policy {
            CancellationToken::linked([cancellation, policy.cancellation()])
        } else {
            cancellation
        };
        let request_id = request.id.clone();
        let client_api_key_ref = request.client_api_key_ref.clone();
        let timing_started_at = Instant::now();
        let deadline = request.deadline_at;
        let account_state_owner = continuation
            .as_ref()
            .and_then(ContinuationBinding::pinned)
            .map(ProviderAccountStateOwner::from_continuation);
        let continuation_attempt =
            initial_continuation_attempt(&operation, &plan, continuation.as_ref());
        let candidate_index = continuation
            .as_ref()
            .and_then(ContinuationBinding::pinned)
            .map_or(Ok(0), |pin| {
                plan.candidates()
                    .iter()
                    .position(|candidate| candidate.provider() == pin.provider())
                    .ok_or(EngineError::ContinuationPinMismatch)
            })?;
        let trace = TraceContext::new(request_id.as_str());
        trace.record(
            "request.routed",
            json!({
                "endpoint": request.endpoint, "protocol": request.protocol,
                "clientTransport": request.client_transport,
                "model": request.requested_model.as_ref().map(|model| model.as_str()),
                "configRevision": format!("{:?}", request.config_revision),
                "admissionMs": request.admission_decision_ms,
                "continuation": format!("{continuation_attempt:?}"),
                "candidateCount": plan.candidates().len(),
            }),
        );
        let image_generation_requested = operation.image_generation_requested();
        let mut session = ResponseExecutionSession {
            requested_model: request.requested_model.clone(),
            client_transport: request.client_transport.clone(),
            recovery_lease: Some(self.engine.store().maintain_request(
                &request_id,
                deadline.at(),
                crate::lifecycle::REQUEST_LEASE_TTL,
            )),
            engine: Arc::clone(&self.engine),
            attempt_middleware: self.middleware.clone(),
            request_settings: self.request_settings.clone(),
            retry_policy: self.retry_policy.clone(),
            upstream_adapters: self.upstream_adapters.clone(),
            account_scheduler: self.account_scheduler.clone(),
            execution_context: self.execution_context.clone(),
            middleware_response_head: None,
            middleware_invocation: None,
            middleware_preparation: None,
            middleware_provider: None,
            middleware_reply: None,
            middleware_read: None,
            middleware_output: None,
            middleware_source_started: false,
            middleware_session_update: None,
            request_id,
            client_api_key_ref,
            connection_budget: super::connection::ConnectionBudget::default(),
            response_control: super::response_control::ResponseControl::default(),
            connection_retries: 0,
            observation: ResponseObservation::new(timing_started_at),
            observer: self.observation.clone(),
            observed_provider: None,
            websocket_sequence: 0,
            budget_scope: request.budget_scope.clone(),
            budget_prior_attempts_usd: Decimal::ZERO,
            budget_prior_components_usd: [Decimal::ZERO; 4],
            budget_attempt_already_counted: false,
            response_commit: super::execution::ResponseCommit::new(trace.clone()),
            trace,
            deadline,
            deadline_timer: deadline.wait().fuse(),
            pending_request: Some(request),
            request_persisted: false,
            operation,
            plan,
            account_selection,
            continuation,
            continuation_attempt,
            account_state_owner,
            cancellation,
            attempts: 0,
            routing_attempts: 0,
            candidate_index,
            excluded_accounts: BTreeSet::new(),
            excluded_proxy_endpoints: Vec::new(),
            credential_recovery_attempted_accounts: BTreeSet::new(),
            recovery_account: None,
            pending_retry: None,
            transient_retry_counts: BTreeMap::new(),
            current: None,
            send_state_watermark: UpstreamSendState::NotSent,
            delivery_committed: false,
            replay_barrier_reached: false,
            client_status_code: None,
            delivery_pending: false,
            upstream_complete: false,
            finalization: None,
            finalized_at: None,
            image_generation_requested,
            last_retryable_failure: None,
            last_retryable_failure_events: Vec::new(),
            provider_attempt_outcomes: Vec::new(),
            pending_terminal_failure: None,
            pending_recovery: None,
        };

        if session.cancellation.is_cancelled() {
            session.finish_interruption(&EngineError::Cancelled).await?;
            return Err(EngineError::Cancelled);
        }
        if deadline.is_elapsed() {
            session.finish_interruption(&EngineError::Deadline).await?;
            return Err(EngineError::Deadline);
        }
        Ok(session)
    }
}

#[derive(Clone)]
struct MiddlewarePreparation {
    candidate: crate::routing::ProviderCandidate,
    context: AttemptContext,
    pinned_account: Option<crate::account::ProviderAccountId>,
    next_attempt: NonZeroU32,
    attempt_transport: AttemptTransport,
    trigger: AttemptTrigger,
    is_transport_recovery: bool,
}

struct CurrentAttempt {
    stream: ProviderStream,
    _account: Option<Arc<crate::account::ProviderAccountId>>,
    metadata: ProviderCallMetadata,
    trigger: AttemptTrigger,
    transport: AttemptTransport,
    index: NonZeroU32,
    started_at: SystemTime,
    send_observed: bool,
    response_observation: Option<ProviderResponseObservation>,
}

struct FailureFinalization {
    upstream_request_id: Option<String>,
    outcome: ExecutionOutcome,
    send_state: UpstreamSendState,
    error: GatewayError,
    upstream_status_code: Option<u16>,
    provider_error_code: Option<String>,
    raw_upstream_error: Option<String>,
    retry_after_ms: Option<u64>,
    observation: ModelRequestFailureObservation,
}

#[derive(Debug, Clone)]
struct PendingAttemptRetry {
    account: crate::account::ProviderAccountId,
    transport: AttemptTransport,
    delay: Duration,
    transport_recovery: bool,
}

/// API 可逐事件消费的 Core 执行会话。
///
/// API 只能提交下游 delivery 边界；账号重试、断流终结与
/// `model_requests` 写回均留在本类型内。
pub struct ResponseExecutionSession<S: ?Sized> {
    requested_model: Option<crate::routing::PublicModelId>,
    client_transport: String,
    retry_policy: Option<Arc<dyn super::retry_policy::RetryPolicy>>,
    pending_recovery: Option<PendingRecovery>,
    recovery_lease: Option<Box<dyn super::ExecutionRecoveryLeaseGuard>>,
    attempt_middleware: Option<Arc<dyn AttemptMiddleware>>,
    request_settings: Option<crate::routing::RequestSettings>,
    upstream_adapters: Option<Arc<dyn super::upstream_adapter::UpstreamAdapterPlan>>,
    account_scheduler: Option<super::account_scheduling::AccountScheduling>,
    execution_context: Option<super::nested::NestedExecutionContext>,
    middleware_response_head: Option<AttemptResponseHead>,
    middleware_invocation: Option<Invocation>,
    middleware_preparation: Option<MiddlewarePreparation>,
    middleware_provider: Option<BoxFuture<'static, ProviderBoundary>>,
    middleware_reply: Option<NextRequest>,
    middleware_read:
        Option<futures::channel::oneshot::Sender<Result<Option<ProviderEvent>, MiddlewareError>>>,
    middleware_output: Option<ProviderEvent>,
    middleware_source_started: bool,
    middleware_session_update: Option<ProviderSessionState>,
    engine: Arc<GatewayEngine<S>>,
    request_id: ModelRequestId,
    client_api_key_ref: crate::policy::ClientApiKeyId,
    connection_budget: super::connection::ConnectionBudget,
    response_control: super::response_control::ResponseControl,
    connection_retries: u32,
    observation: ResponseObservation,
    observer: Option<super::observation::RequestObservationDispatch>,
    observed_provider: Option<super::observation::ObservedProvider>,
    websocket_sequence: u64,
    budget_scope: Option<super::budget::ClientBudgetScope>,
    budget_prior_attempts_usd: Decimal,
    budget_prior_components_usd: [Decimal; 4],
    budget_attempt_already_counted: bool,
    trace: TraceContext,
    deadline: crate::lifecycle::Deadline,
    /// 会话级 deadline 计时器；deadline 固定，帧循环内复用而非逐事件新建。
    deadline_timer: Fuse<BoxFuture<'static, ()>>,
    pending_request: Option<NewModelRequest>,
    request_persisted: bool,
    operation: Operation,
    plan: RoutingPlan,
    account_selection: AccountSelection,
    continuation: Option<ContinuationBinding>,
    continuation_attempt: ContinuationAttempt,
    account_state_owner: Option<ProviderAccountStateOwner>,
    cancellation: CancellationToken,
    /// 所有实际上游 attempt 数；包含同账号传输重试，作为持久化序号。
    attempts: u32,
    /// 路由预算只统计正常选号/账号恢复，不被 Provider-owned 传输预算消耗。
    routing_attempts: u32,
    candidate_index: usize,
    excluded_accounts: BTreeSet<crate::account::ProviderAccountId>,
    excluded_proxy_endpoints: Vec<crate::account::ProxyEndpoint>,
    credential_recovery_attempted_accounts: BTreeSet<crate::account::ProviderAccountId>,
    /// 凭据恢复后的一次性同账号钉选；只约束紧随其后的 replay attempt，
    /// attempt 建立时即被消费，后续可重试错误仍可换号消耗剩余重试预算。
    /// 与 `required_account`（外部指定、贯穿整个请求）语义不同，不可合并。
    recovery_account: Option<crate::account::ProviderAccountId>,
    /// 提交前同账号退避/传输恢复共用的等待与钉选状态；业务重试消耗路由预算。
    pending_retry: Option<PendingAttemptRetry>,
    /// 请求内按账号累计的瞬时拒绝重试次数，不能跨请求污染账号健康状态。
    transient_retry_counts: BTreeMap<crate::account::ProviderAccountId, u32>,
    current: Option<CurrentAttempt>,
    /// 请求级发送状态水位；跨 attempt 单调不降，终态写回不得低于此档。
    send_state_watermark: UpstreamSendState,
    response_commit: super::execution::ResponseCommit,
    delivery_committed: bool,
    replay_barrier_reached: bool,
    client_status_code: Option<u16>,
    delivery_pending: bool,
    upstream_complete: bool,
    finalization: Option<RequestFinalization>,
    finalized_at: Option<SystemTime>,
    image_generation_requested: bool,
    /// 最近一次为无感恢复而被丢弃的原始上游错误；只在后续空选路时成为终态。
    last_retryable_failure: Option<ProviderError>,
    /// 与 `last_retryable_failure` 同属一个 attempt 的原始失败批次。
    last_retryable_failure_events: Vec<ProviderEvent>,
    provider_attempt_outcomes: Vec<ProviderAttemptOutcome>,
    /// 原子失败批次已交给协议层、但尚待下游提交后收敛的原 Provider 错误。
    pending_terminal_failure: Option<PendingTerminalFailure>,
}

struct PendingRecovery {
    decision: BoxFuture<'static, Result<super::retry_policy::RetryDecision, EngineError>>,
    retryable: bool,
    failure: RecoveryFailure,
}
enum RecoveryFailure {
    Start {
        error: ProviderError,
        provider: crate::identity::ProviderKind,
    },
    Stream(Box<StreamRecovery>),
}
struct StreamRecovery {
    current: CurrentAttempt,
    error: ProviderError,
    atomic_client_events: Vec<ProviderEvent>,
    send_state: UpstreamSendState,
    continuation_retry: bool,
    same_account_retry: bool,
    transient_retry: Option<Duration>,
    transport_recovery: Option<(AttemptTransport, Duration)>,
    connection_dependent: bool,
}

struct PendingTerminalFailure {
    error: ProviderError,
    send_state: UpstreamSendState,
}

enum RequestFinalization {
    Pending(BoxFuture<'static, bool>),
    Complete,
}

impl<S: ?Sized> ResponseExecutionSession<S>
where
    S: ExecutionStore + 'static,
{
    /// 当前请求独有的活动响应控制入口。
    pub(super) fn with_connection_cancellation(
        mut self,
        cancellation: Option<CancellationToken>,
    ) -> Self {
        if let Some(cancellation) = cancellation {
            self.response_control = self
                .response_control
                .with_connection_cancellation(cancellation);
        }
        self
    }

    pub(super) fn bind_downstream_connection(&mut self, cancellation: CancellationToken) {
        self.response_control = self
            .response_control
            .clone()
            .with_connection_cancellation(cancellation);
    }

    pub fn response_control(&self) -> super::response_control::ResponseControl {
        self.response_control.clone()
    }

    /// 与传输层共享的首次响应提交事实。
    pub fn response_commit(&self) -> super::execution::ResponseCommit {
        self.response_commit.clone()
    }

    /// 当前请求共享的诊断上下文。
    pub fn trace(&self) -> TraceContext {
        self.trace.clone()
    }

    /// 读取下一条 canonical event；首条未提交事件会携带 commit 要求。
    ///
    /// # Errors
    ///
    /// 未提交上一条首事件、Provider 失败、取消或超时时返回错误；观测写入失败只记录告警。
    pub async fn next_event(&mut self) -> Result<Option<CoordinatedEvent>, EngineError> {
        self.resume_finalization().await;
        if self.delivery_pending {
            return Err(EngineError::DownstreamCommitRequired);
        }
        if let Some(pending) = self.pending_terminal_failure.take() {
            self.finish_provider_error_with_send_state(&pending.error, pending.send_state)
                .await?;
            return Err(provider_engine_error(pending.error));
        }
        if self.is_finalized() {
            return Ok(None);
        }
        // Standalone images have no client representation for Started or billing
        // facts. Deliver them with the first wire event, so the commit barrier
        // cannot be acknowledged before an actual image frame or JSON exists.
        let mut image_prelude = Vec::new();
        loop {
            match self.pull().await? {
                PullOutcome::Event(event) => {
                    self.replay_barrier_reached |= !event.is_replayable_prelude();
                    if self.delivery_committed {
                        return Ok(Some(CoordinatedEvent::single(
                            event,
                            CommitRequirement::AlreadyCommitted,
                        )));
                    }
                    if matches!(self.operation, Operation::GenerateImage(_))
                        && event.wire_event().is_none()
                    {
                        if image_prelude.len() >= 16
                            || event
                                .canonical_facts()
                                .iter()
                                .any(|fact| matches!(fact, GatewayEvent::Completed(_)))
                        {
                            return Err(EngineError::InvalidDeliveryState);
                        }
                        image_prelude.push(event);
                        continue;
                    }
                    self.delivery_pending = true;
                    if image_prelude.is_empty() {
                        return Ok(Some(CoordinatedEvent::single(
                            event,
                            CommitRequirement::CommitBeforeDelivery,
                        )));
                    }
                    image_prelude.push(event);
                    return CoordinatedEvent::try_batch(
                        image_prelude,
                        CommitRequirement::CommitBeforeDelivery,
                    )
                    .map(Some);
                }
                PullOutcome::AttemptDiscarded => image_prelude.clear(),
                PullOutcome::TerminalFailure {
                    mut events,
                    error,
                    send_state,
                } => {
                    // Recovery already observed the facts carried by the failure.
                    events.retain(|event| {
                        event.wire_event().is_some()
                            || event.canonical_facts().iter().any(|fact| {
                                !matches!(
                                    fact,
                                    GatewayEvent::Usage(_)
                                        | GatewayEvent::CalculatedCost(_)
                                        | GatewayEvent::CalculatedCostWithdrawn
                                        | GatewayEvent::ProviderCost(_)
                                )
                            })
                    });
                    let early_http_error = error.kind() == ProviderErrorKind::InvalidRequest
                        && error
                            .client_visible_upstream_response()
                            .is_some_and(|response| response.status() == 400)
                        && self.response_commit.claim_early_http_error();
                    if early_http_error || events.is_empty() {
                        self.finish_provider_error_with_send_state(&error, send_state)
                            .await?;
                        return Err(provider_engine_error(error));
                    }
                    let requirement = if self.delivery_committed {
                        CommitRequirement::AlreadyCommitted
                    } else {
                        self.delivery_pending = true;
                        CommitRequirement::CommitBeforeDelivery
                    };
                    self.pending_terminal_failure =
                        Some(PendingTerminalFailure { error, send_state });
                    return CoordinatedEvent::try_batch(events, requirement).map(Some);
                }
                PullOutcome::End => {
                    if self.delivery_committed {
                        self.finish_success().await?;
                    }
                    return Ok(None);
                }
            }
        }
    }

    /// 非流式协议可在任何下游提交前收集一个完整、可丢弃重试的结果。
    ///
    /// # Errors
    ///
    /// 会话已提交、已有待提交结果或执行失败时返回错误。
    pub async fn collect_uncommitted(&mut self) -> Result<Vec<ProviderEvent>, EngineError> {
        self.resume_finalization().await;
        if self.delivery_committed || self.delivery_pending {
            return Err(EngineError::InvalidDeliveryState);
        }
        if self.is_finalized() {
            return Ok(Vec::new());
        }

        let mut events = Vec::new();
        loop {
            match self.pull().await? {
                PullOutcome::Event(event) => events.push(event),
                PullOutcome::AttemptDiscarded => events.clear(),
                PullOutcome::TerminalFailure {
                    error, send_state, ..
                } => {
                    self.finish_provider_error_with_send_state(&error, send_state)
                        .await?;
                    return Err(provider_engine_error(error));
                }
                PullOutcome::End => {
                    if events.is_empty() {
                        return Err(EngineError::InvalidDeliveryState);
                    }
                    self.delivery_pending = true;
                    return Ok(events);
                }
            }
        }
    }

    /// 在协议 adapter 真正写出首字节前记录下游不可撤回边界。
    ///
    /// # Errors
    ///
    /// 没有待提交结果或重复提交时返回错误；观测 Store 失败只记服务端告警。
    pub async fn commit_downstream(
        &mut self,
        client_status_code: Option<u16>,
    ) -> Result<(), EngineError> {
        if !self.delivery_pending || self.delivery_committed || self.is_finalized() {
            return Err(EngineError::InvalidDeliveryState);
        }
        self.response_commit.record(client_status_code);
        let committed_at = self
            .response_commit
            .committed_at()
            .ok_or(EngineError::InvalidDeliveryState)?;
        let client_status_code = self.response_commit.status_code();
        if self.request_persisted {
            best_effort_store_write(
                "mark_downstream_committed",
                &self.request_id,
                self.engine.store().mark_downstream_committed(
                    &self.request_id,
                    committed_at,
                    client_status_code,
                ),
            )
            .await;
        }
        self.delivery_committed = true;
        self.client_status_code = client_status_code;
        self.delivery_pending = false;
        if self.upstream_complete {
            self.finish_success().await?;
        }
        Ok(())
    }

    /// 在 HTTP adapter 已确定首字节前错误响应后补写最终状态。
    ///
    /// # Errors
    ///
    /// 状态已经写入时返回错误；观测 Store 失败只记服务端告警。
    pub async fn record_client_status(
        &mut self,
        client_status_code: u16,
    ) -> Result<(), EngineError> {
        if self.client_status_code.is_some() {
            return Err(EngineError::InvalidDeliveryState);
        }
        let committed_status = self.response_commit.status_code();
        let client_status_code = committed_status.unwrap_or(client_status_code);
        // 保活后的失败终结已写入实际 HTTP 状态，不能再触发仅补空值的 Store 更新
        if self.request_persisted && !(self.is_finalized() && committed_status.is_some()) {
            best_effort_store_write(
                "record_client_status",
                &self.request_id,
                self.engine
                    .store()
                    .record_client_status(&self.request_id, client_status_code),
            )
            .await;
        }
        self.client_status_code = Some(client_status_code);
        if let Some(observer) = &self.observer {
            observer.record_client_status(client_status_code);
        }
        Ok(())
    }

    #[must_use]
    pub const fn is_finalized(&self) -> bool {
        matches!(self.finalization, Some(RequestFinalization::Complete))
    }

    pub(super) fn dispatch_observation(&mut self) {
        if self.is_finalized()
            && let Some(observer) = self.observer.take()
        {
            observer.finish();
        }
    }

    #[must_use]
    pub fn budget_charge(&self) -> super::budget::ClientBudgetCharge {
        // 超出数据库可表示范围时保留最大金额，避免溢出后误记为零。
        let amount_usd = self
            .budget_prior_attempts_usd
            .checked_add(self.budget_attempt_usd())
            .unwrap_or(Decimal::MAX);
        super::budget::ClientBudgetCharge {
            scope: self.budget_scope.clone(),
            key_id: self.client_api_key_ref.clone(),
            request_id: self.request_id.clone(),
            amount_usd,
            components_usd: self.budget_total_components(),
            completed_at: self.finalized_at.unwrap_or_else(SystemTime::now),
        }
    }

    fn budget_attempt_usd(&self) -> Decimal {
        if self.budget_attempt_already_counted {
            return Decimal::ZERO;
        }
        // Key 只累计已取得的 USD 费用；缺少费用的请求按零结算。
        // 发送状态仍用于判断重放是否安全并保留在诊断中，不能据此推断存在欠费。
        self.observation.known_cost_usd()
    }

    fn budget_total_components(&self) -> [Decimal; 4] {
        let current = if self.budget_attempt_already_counted {
            [Decimal::ZERO; 4]
        } else {
            self.observation.known_cost_components()
        };
        std::array::from_fn(|index| {
            self.budget_prior_components_usd[index]
                .checked_add(current[index])
                .unwrap_or(Decimal::MAX)
        })
    }

    /// 返回截至当前已完成的实际上游调用结果。
    ///
    /// 调用方可保存已消费下标；该切片在会话生命周期内只追加、不改写。
    #[must_use]
    pub fn provider_attempt_outcomes(&self) -> &[ProviderAttemptOutcome] {
        &self.provider_attempt_outcomes
    }

    /// 返回最终选中 attempt 已公开给协议层的安全响应头。
    #[must_use]
    pub fn response_headers(&self) -> &[ProviderResponseHeader] {
        if let Some(head) = &self.middleware_response_head {
            return &head.headers;
        }
        self.current
            .as_ref()
            .and_then(|current| current.response_observation.as_ref())
            .map(ProviderResponseObservation::client_headers)
            .unwrap_or_default()
    }

    pub fn middleware_response_head(&self) -> Option<&AttemptResponseHead> {
        self.middleware_response_head.as_ref()
    }

    /// 返回最终选中 attempt 观察到的上游 HTTP 状态码。
    #[must_use]
    pub fn response_status_code(&self) -> Option<u16> {
        self.current
            .as_ref()
            .and_then(|current| current.response_observation.as_ref())
            .and_then(ProviderResponseObservation::status_code)
    }

    /// 将已完成响应的账号事实与 Provider 私有状态封装为可丢失的亲和记录。
    ///
    /// Core 不读取 `state` 内容；Provider 将在后续同账号 continuation 时自行解释。
    #[must_use]
    pub fn native_continuation_pin(
        &self,
        state: &ProviderSessionState,
    ) -> Option<NativeContinuationPin> {
        let current = self.current.as_ref()?;
        let provider = current.metadata.provider().clone();
        if state.provider() != provider.as_str() {
            return None;
        }
        let account = current.metadata.provider_account_id().clone();
        let response_id = self.observation.upstream_response_id.as_deref()?;
        let previous_response_id = PreviousResponseId::new(response_id.to_owned());
        let upstream_response_id = PreviousResponseId::new(response_id.to_owned());
        Some(
            NativeContinuationPin::new(
                previous_response_id,
                upstream_response_id,
                self.client_api_key_ref.clone(),
                provider,
                account,
            )
            .with_scope(
                if state
                    .extension_owner()
                    .is_some_and(|owner| owner.connection_local)
                {
                    NativeContinuationScope::ConnectionLocal
                } else {
                    NativeContinuationScope::Persisted
                },
            )
            .with_session_state(state.clone()),
        )
    }

    /// 请求取消；实际终态在下一次会话 poll 时由 Core 持久化。
    pub fn cancel(&self) {
        self.cancellation.cancel();
    }

    /// 丢弃尚未提交的 delivery，并收敛为取消终态；已有终态写入继续保留原结果。
    ///
    /// 观测写入失败只记录告警，不改变取消结果。
    pub async fn cancel_and_finalize(&mut self) -> Result<(), EngineError> {
        self.cancellation.cancel();
        if let Some(pending) = self.pending_recovery.take() {
            self.restore_recovery(pending.failure);
        }
        self.finish_pending_middleware_error().await?;
        self.middleware_invocation = None;
        self.middleware_preparation = None;
        self.middleware_provider = None;
        self.middleware_read = None;
        self.middleware_reply = None;
        self.middleware_output = None;
        self.resume_finalization().await;
        if self.is_finalized() {
            return Ok(());
        }
        self.delivery_pending = false;
        if let Some(pending) = self.pending_terminal_failure.take() {
            return self
                .finish_provider_error_with_send_state(&pending.error, pending.send_state)
                .await;
        }
        self.finish_interruption(&EngineError::Cancelled).await
    }

    async fn pull(&mut self) -> Result<PullOutcome, EngineError> {
        loop {
            if self.pending_recovery.is_some() {
                return self
                    .resume_recovery()
                    .await
                    .map(StreamErrorOutcome::into_pull_outcome);
            }
            if self.middleware_preparation.is_some()
                || (self.current.is_none() && self.middleware_invocation.is_none())
            {
                match self.prepare_attempt().await {
                    Ok(Some(outcome)) => return Ok(outcome),
                    Ok(None) => {}
                    Err(error) => {
                        if !self.is_finalized() {
                            self.finish_interruption(&error).await?;
                        }
                        return Err(error);
                    }
                }
            }

            if self.middleware_invocation.is_some() {
                if let Some(outcome) = self.pull_middleware().await? {
                    return Ok(outcome);
                }
                continue;
            }

            let boundary = {
                let current = self.current.as_mut().ok_or(EngineError::NoActiveAttempt)?;
                poll_stream_item(
                    &mut current.stream,
                    self.cancellation.clone(),
                    self.deadline,
                    &mut self.deadline_timer,
                )
                .await
            };

            match boundary {
                PollBoundary::Cancelled => {
                    self.finish_interruption(&EngineError::Cancelled).await?;
                    return Err(EngineError::Cancelled);
                }
                PollBoundary::Deadline => {
                    // 会话 deadline 是网关自身的请求预算，不是上游超时；
                    // 真正的上游超时会作为流错误进入 `handle_stream_error` 记账。
                    // 这里不写 provider 失败，避免把本地预算到期归因为上游故障。
                    self.finish_interruption(&EngineError::Deadline).await?;
                    return Err(EngineError::Deadline);
                }
                PollBoundary::Item(Some(Ok(mut event))) => {
                    self.observe_provider_event(&mut event).await;
                    let _ = event.take_observation();
                    if !event.has_client_event() {
                        continue;
                    }
                    return Ok(PullOutcome::Event(event));
                }
                PollBoundary::Item(Some(Err(error))) => {
                    self.observe_websocket_error(&error);
                    match self.handle_stream_error(error).await? {
                        StreamErrorOutcome::AttemptDiscarded => {
                            return Ok(PullOutcome::AttemptDiscarded);
                        }
                        terminal @ StreamErrorOutcome::TerminalFailure { .. } => {
                            return Ok(terminal.into_pull_outcome());
                        }
                    }
                }
                PollBoundary::Item(None) => {
                    self.record_current_provider_success();
                    self.upstream_complete = true;
                    return Ok(PullOutcome::End);
                }
            }
        }
    }

    async fn observe_provider_event(&mut self, event: &mut ProviderEvent) {
        if let Some(wire) = event.wire_event() {
            self.trace
                .attempt(self.attempts)
                .wire_event(wire.protocol(), wire.event_type());
        }
        if let Some(state) = event.session_update() {
            self.observe_session_update(state);
        }
        if let Some(observation) = event.response_observation().cloned() {
            self.observe_response(observation);
        }
        self.observe_websocket_event(event);
        for fact in event.canonical_facts() {
            self.observation.observe_identity(fact);
        }
        // Observe all facts from the frame before yielding to the send-state store write.
        for fact in event.canonical_facts() {
            self.observation.observe_event(fact);
        }
        if event.is_response_boundary() {
            self.observation.response_boundary();
        }
        if event.has_client_event() {
            self.mark_send_observed().await;
        }
    }

    fn observe_websocket_event(&mut self, event: &ProviderEvent) {
        if let Some(observer) = &self.observer
            && let Some(wire) = event.wire_event()
            && let Some(current) = &self.current
            && current
                .response_observation
                .as_ref()
                .or(event.response_observation())
                .map_or_else(
                    || current.metadata.transport(),
                    ProviderResponseObservation::transport,
                )
                .as_str()
                == "websocket"
            && let Some(sequence) = self.websocket_sequence.checked_add(1)
        {
            self.websocket_sequence = sequence;
            observer.websocket_response(
                super::observation::WebSocketResponseAttempt::new(
                    current.metadata.provider().clone(),
                    current.metadata.provider_account_id().clone(),
                    current.index,
                ),
                sequence,
                wire.clone(),
                self.requested_model.as_ref(),
            );
        }
    }

    fn observe_websocket_error(&mut self, error: &ProviderError) {
        // Called once at the original stream boundary, including batches later
        // discarded by retries. Delivery and recovery retain the same batch.
        for event in error.atomic_client_events() {
            self.observe_websocket_event(event);
        }
    }

    fn projected_event(&mut self, mut event: ProviderEvent) -> ProviderEvent {
        let _ = event.take_session_update();
        let _ = event.take_observation();
        if let Some(state) = self.middleware_session_update.take() {
            event.attach_session_update(state);
        }
        event
    }

    async fn finish_pending_middleware_error(&mut self) -> Result<bool, EngineError> {
        let Some(mut error) = self
            .middleware_invocation
            .as_mut()
            .and_then(|inv| inv.original_error.take())
        else {
            return Ok(false);
        };
        let mut events = error.take_atomic_client_events();
        self.observe_atomic_terminal_events(&mut events);
        if let Some(provider) = self
            .current
            .as_ref()
            .map(|current| current.metadata.provider().clone())
        {
            self.record_provider_failure(provider, error.kind());
        }
        let state = escalate_send_state(self.current_send_state(), error.send_state());
        self.finish_provider_error_with_send_state(&error, state)
            .await?;
        Ok(true)
    }

    async fn middleware_failure(&mut self) -> Result<PullOutcome, EngineError> {
        self.middleware_invocation = None;
        self.middleware_preparation = None;
        self.middleware_provider = None;
        self.middleware_reply = None;
        self.middleware_read = None;
        self.middleware_output = None;
        let send_state = if self.middleware_source_started {
            escalate_send_state(self.current_send_state(), UpstreamSendState::Ambiguous)
        } else {
            self.current_send_state()
        };
        self.finish_failure(FailureFinalization {
            outcome: ExecutionOutcome::Failed,
            send_state,
            error: GatewayError::new(GatewayErrorKind::Internal, "attempt middleware failed"),
            upstream_status_code: None,
            upstream_request_id: None,
            provider_error_code: None,
            raw_upstream_error: None,
            retry_after_ms: None,
            observation: ModelRequestFailureObservation::default(),
        })
        .await?;
        self.current = None;
        Err(EngineError::Middleware)
    }

    async fn pull_middleware(&mut self) -> Result<Option<PullOutcome>, EngineError> {
        // If an observation write was interrupted, the validated cold stream is
        // still owned by Core. Resume the same continuation, never select again.
        if let Some(reply) = self.middleware_reply.take() {
            reply.accept(
                self.current
                    .as_ref()
                    .ok_or(EngineError::NoActiveAttempt)?
                    .metadata
                    .clone(),
            );
        }
        if let Some(event) = self.middleware_output.take() {
            return Ok(Some(PullOutcome::Event(self.projected_event(event))));
        }
        let boundary = {
            let invocation = self
                .middleware_invocation
                .as_mut()
                .ok_or(EngineError::InvalidDeliveryState)?;
            self.middleware_source_started |= self.middleware_read.is_some();
            let source = if self.middleware_read.is_some() {
                self.current.as_mut().map(|current| &mut current.stream)
            } else {
                None
            };
            poll_middleware(invocation, source, self.cancellation.clone(), self.deadline).await
        };
        if let Some(head) = self
            .middleware_invocation
            .as_mut()
            .and_then(|inv| inv.head.take())
        {
            self.middleware_response_head = Some(head);
        }
        let step = match boundary {
            MiddlewareBoundary::Cancelled | MiddlewareBoundary::Deadline => {
                let error = if matches!(boundary, MiddlewareBoundary::Cancelled) {
                    EngineError::Cancelled
                } else {
                    EngineError::Deadline
                };
                if !self.finish_pending_middleware_error().await? {
                    self.finish_interruption(&error).await?;
                }
                self.middleware_invocation = None;
                self.middleware_read = None;
                return Err(error);
            }
            MiddlewareBoundary::Source(item) => {
                let reply = self
                    .middleware_read
                    .take()
                    .ok_or(EngineError::InvalidDeliveryState)?;
                match item {
                    Some(Ok(mut event)) => {
                        if let Some(state) = event.session_update() {
                            self.middleware_session_update = Some(state.clone());
                        }
                        self.observe_provider_event(&mut event).await;
                        let _ = reply.send(Ok(Some(event)));
                    }
                    Some(Err(error)) => {
                        self.observe_websocket_error(&error);
                        let visible = error.clone();
                        let invocation = self
                            .middleware_invocation
                            .as_mut()
                            .ok_or(EngineError::InvalidDeliveryState)?;
                        invocation.original_error = Some(error);
                        invocation.source_complete = true;
                        let _ = reply.send(Err(MiddlewareError::Provider(visible)));
                    }
                    None => {
                        self.middleware_invocation
                            .as_mut()
                            .ok_or(EngineError::InvalidDeliveryState)?
                            .source_complete = true;
                        let _ = reply.send(Ok(None));
                    }
                }
                return Ok(None);
            }
            MiddlewareBoundary::Step(step) => step,
        };
        if let MiddlewareStep::Error(error) = &step {
            self.trace.attempt(self.attempts).record(
                "middleware.failed",
                json!({"rejected": error.is_rejected()}),
            );
        }
        match step {
            MiddlewareStep::Command(MiddlewareCommand::Read(reply)) => {
                if self.middleware_read.is_some() || self.current.is_none() {
                    return self.middleware_failure().await.map(Some);
                }
                self.middleware_read = Some(reply);
                Ok(None)
            }
            MiddlewareStep::Output(event) => {
                // Original events have already crossed observe_provider_event.
                // Projected facts are presentation only, never a second receipt.
                if self
                    .middleware_invocation
                    .as_ref()
                    .is_some_and(|inv| inv.original_error.is_some())
                {
                    return Ok(None);
                }
                Ok(Some(PullOutcome::Event(self.projected_event(event))))
            }
            MiddlewareStep::End | MiddlewareStep::Error(_) => {
                let invocation = self
                    .middleware_invocation
                    .take()
                    .ok_or(EngineError::InvalidDeliveryState)?;
                self.middleware_read = None;
                if let Some(error) = invocation.original_error {
                    return self
                        .handle_stream_error(error)
                        .await
                        .map(|result| Some(result.into_pull_outcome()));
                }
                if matches!(step, MiddlewareStep::Error(_))
                    || (self.current.is_some() && !invocation.source_complete)
                {
                    return self.middleware_failure().await.map(Some);
                }
                self.record_current_provider_success();
                self.upstream_complete = true;
                Ok(Some(PullOutcome::End))
            }
            MiddlewareStep::Command(MiddlewareCommand::Next(_)) => {
                self.middleware_failure().await.map(Some)
            }
        }
    }

    async fn prepare_attempt(&mut self) -> Result<Option<PullOutcome>, EngineError> {
        let MiddlewarePreparation {
            candidate,
            context,
            pinned_account,
            next_attempt,
            attempt_transport,
            trigger,
            is_transport_recovery,
        } = if let Some(preparation) = self.middleware_preparation.clone() {
            preparation
        } else {
            let pending_retry = self.pending_retry.take();
            let is_transport_recovery = pending_retry
                .as_ref()
                .is_some_and(|retry| retry.transport_recovery);
            if !is_transport_recovery && self.routing_attempts >= self.plan.max_attempts().get() {
                return Err(EngineError::EmptyRoutingPlan);
            }
            if let Some(recovery) = pending_retry.as_ref()
                && !recovery.delay.is_zero()
            {
                let deadline = self
                    .connection_budget
                    .startup_remaining()
                    .map_or(self.deadline, |remaining| {
                        self.deadline.cap(SystemTime::now() + remaining)
                    });
                match poll_retry_delay(recovery.delay, self.cancellation.clone(), deadline).await {
                    RetryDelayBoundary::Elapsed => {}
                    RetryDelayBoundary::Cancelled => {
                        self.finish_interruption(&EngineError::Cancelled).await?;
                        return Err(EngineError::Cancelled);
                    }
                    RetryDelayBoundary::Deadline => {
                        self.finish_interruption(&EngineError::Deadline).await?;
                        return Err(EngineError::Deadline);
                    }
                }
            }
            if self.last_retryable_failure.is_some() && self.has_descendant_effects() {
                return self.finish_last_retryable_failure().await;
            }
            let Some(candidate) = self.plan.candidates().get(self.candidate_index).cloned() else {
                let error = GatewayError::new(
                    GatewayErrorKind::NoAvailableProvider,
                    "no upstream Provider is available",
                );
                self.finish_failure(FailureFinalization {
                    outcome: ExecutionOutcome::Failed,
                    send_state: self.current_send_state(),
                    error,
                    upstream_status_code: None,
                    upstream_request_id: None,
                    provider_error_code: None,
                    raw_upstream_error: None,
                    retry_after_ms: None,
                    observation: ModelRequestFailureObservation::default(),
                })
                .await?;
                return Err(EngineError::EmptyRoutingPlan);
            };
            let next_attempt = self
                .attempts
                .checked_add(1)
                .and_then(NonZeroU32::new)
                .ok_or(EngineError::EmptyRoutingPlan)?;
            // 请求局部恢复钉选在此被一次性消费，只绑定本次 replay attempt；
            // 外部 required_account 每次 attempt 都重新生效。
            let (pinned_account, attempt_transport) = if let Some(recovery) = pending_retry {
                (Some(recovery.account), recovery.transport)
            } else {
                match &self.account_selection {
                    AccountSelection::Diagnostic(account) => {
                        (Some(account.clone()), AttemptTransport::Default)
                    }
                    AccountSelection::Scheduled(_) => (
                        self.recovery_account
                            .take()
                            .or_else(|| self.account_selection.required_account().cloned()),
                        AttemptTransport::Default,
                    ),
                }
            };
            let mut account_context = match &self.account_selection {
                AccountSelection::Diagnostic(account) => AccountAttemptContext::diagnostic(
                    self.excluded_accounts.clone(),
                    account.clone(),
                    self.account_state_owner.clone(),
                ),
                AccountSelection::Scheduled(_) => AccountAttemptContext::new(
                    self.excluded_accounts.clone(),
                    pinned_account.clone(),
                    self.account_state_owner.clone(),
                )
                .with_account_scope(Arc::clone(candidate.account_scope())),
            }
            .with_credential_recovery_attempted(pinned_account.as_ref().is_some_and(|account| {
                self.credential_recovery_attempted_accounts
                    .contains(account)
            }));
            account_context
                .excluded_proxy_endpoints
                .clone_from(&self.excluded_proxy_endpoints);
            let context = AttemptContext::new(
                RequestAttemptContext::new(
                    self.request_id.clone(),
                    self.client_api_key_ref.clone(),
                )
                .with_request_metadata(self.requested_model.clone(), self.client_transport.clone())
                .with_upstream_adapters(self.upstream_adapters.clone())
                .with_account_scheduler(self.account_scheduler.clone())
                .with_execution_context(self.execution_context.clone())
                .with_request_settings(self.request_settings.clone())
                .with_pricing(self.plan.pricing())
                .with_fast_mode(self.plan.fast_mode())
                .with_connection_budget(self.connection_budget.clone())
                .with_response_control(Some(self.response_control.clone()))
                .with_timing_started_at(self.observation.timing_started_at)
                .with_trace(self.trace.clone()),
                next_attempt,
                self.deadline,
                self.plan.account_selection_policy(),
                account_context,
                self.continuation.clone(),
                self.cancellation.clone(),
            )
            .with_continuation_attempt(self.continuation_attempt)
            .with_transport(attempt_transport);
            let trigger = if self.attempts == 0 {
                AttemptTrigger::Initial
            } else {
                AttemptTrigger::AccountRetry
            };
            let attempt_trace = self.trace.attempt(next_attempt.get());
            attempt_trace.record(
                "attempt.started",
                json!({
                    "provider": candidate.provider().as_str(),
                    "model": candidate.upstream_model().map(|model| model.as_str()),
                    "transportPolicy": format!("{attempt_transport:?}"),
                    "continuation": format!("{:?}", self.continuation_attempt),
                    "pinnedAccount": pinned_account.as_ref().map(|id| id.as_str()),
                    "transportRecovery": is_transport_recovery,
                }),
            );

            let preparation = MiddlewarePreparation {
                candidate,
                context,
                pinned_account,
                next_attempt,
                attempt_transport,
                trigger,
                is_transport_recovery,
            };
            if self.attempt_middleware.is_some() {
                self.middleware_preparation = Some(preparation.clone());
            }
            preparation
        };
        let provider = self
            .engine
            .providers()
            .get(candidate.provider())
            .cloned()
            .ok_or_else(|| EngineError::ProviderNotRegistered {
                provider: candidate.provider().as_str().to_owned(),
            })?;
        let attempt_trace = self.trace.attempt(next_attempt.get());
        let operation = if self.middleware_invocation.is_none() {
            provider.prepare_operation(self.operation.clone(), &candidate, context.fast_mode())
        } else {
            self.operation.clone()
        };
        if let Err(feature) = super::group_permissions::check(candidate.account_scope(), &operation)
        {
            let error = ProviderError::group_feature_denied(feature);
            self.finish_provider_error(&error).await?;
            return Err(EngineError::Provider(error));
        }
        let mut provider_request = ProviderRequest::new(operation, candidate.clone());
        if let Some(middleware) = self.attempt_middleware.clone() {
            if self.middleware_invocation.is_none() {
                self.middleware_response_head = None;
                self.middleware_source_started = false;
                self.middleware_session_update = None;
                self.middleware_invocation = Some(Invocation::new(
                    middleware,
                    provider_request.clone(),
                    context.clone(),
                ));
            }
            if self.middleware_reply.is_none() {
                let boundary = poll_middleware(
                    self.middleware_invocation
                        .as_mut()
                        .ok_or(EngineError::InvalidDeliveryState)?,
                    None,
                    self.cancellation.clone(),
                    self.deadline,
                )
                .await;
                if let Some(head) = self
                    .middleware_invocation
                    .as_mut()
                    .and_then(|inv| inv.head.take())
                {
                    self.middleware_response_head = Some(head);
                }
                match boundary {
                    MiddlewareBoundary::Step(MiddlewareStep::Command(MiddlewareCommand::Next(
                        request,
                    ))) => {
                        if let Err(feature) = super::group_permissions::check(
                            candidate.account_scope(),
                            &request.operation,
                        ) {
                            self.middleware_invocation = None;
                            self.middleware_preparation = None;
                            let error = ProviderError::group_feature_denied(feature);
                            self.finish_provider_error(&error).await?;
                            return Err(EngineError::Provider(error));
                        }
                        // Capability and session authority were frozen before this attempt.
                        // Protocol adapters additionally re-decode model/continuation facts.
                        if request.operation.capability_requirements()
                            != self.operation.capability_requirements()
                            || request.operation.is_native_web_search()
                                != self.operation.is_native_web_search()
                            || (candidate.uses_dedicated_web_search()
                                && request.operation.requires_web_search()
                                    != self.operation.requires_web_search())
                            || candidate.frozen_reasoning_effort().is_some_and(|expected| {
                                request.operation.requested_reasoning_effort().as_deref()
                                    != Some(expected)
                            })
                            || request.operation.image_generation_requested()
                                != self.operation.image_generation_requested()
                            || request
                                .operation
                                .provider_session_state(candidate.provider().as_str())
                                != self
                                    .operation
                                    .provider_session_state(candidate.provider().as_str())
                        {
                            return self.middleware_failure().await.map(Some);
                        }
                        self.middleware_reply = Some(request);
                    }
                    MiddlewareBoundary::Step(MiddlewareStep::Output(event)) => {
                        self.middleware_output = Some(event);
                        self.middleware_preparation = None;
                        return Ok(None);
                    }
                    MiddlewareBoundary::Step(MiddlewareStep::End) => {
                        self.middleware_invocation = None;
                        self.middleware_preparation = None;
                        self.upstream_complete = true;
                        return Ok(Some(PullOutcome::End));
                    }
                    MiddlewareBoundary::Cancelled | MiddlewareBoundary::Deadline => {
                        let error = if matches!(boundary, MiddlewareBoundary::Cancelled) {
                            EngineError::Cancelled
                        } else {
                            EngineError::Deadline
                        };
                        self.finish_interruption(&error).await?;
                        self.middleware_invocation = None;
                        return Err(error);
                    }
                    _ => return self.middleware_failure().await.map(Some),
                }
            }
            let request = self
                .middleware_reply
                .as_ref()
                .ok_or(EngineError::InvalidDeliveryState)?;
            provider_request = ProviderRequest::new(request.operation.clone(), candidate.clone());
        }
        let boundary = if self.attempt_middleware.is_some() {
            if self.middleware_provider.is_none() {
                self.middleware_provider = Some(Box::pin(poll_provider(
                    provider,
                    provider_request,
                    context,
                    self.cancellation.clone(),
                    self.deadline,
                )));
            }
            let boundary = self
                .middleware_provider
                .as_mut()
                .ok_or(EngineError::InvalidDeliveryState)?
                .await;
            self.middleware_provider = None;
            boundary
        } else {
            poll_provider(
                provider,
                provider_request,
                context,
                self.cancellation.clone(),
                self.deadline,
            )
            .await
        };
        self.middleware_preparation = None;
        let stream = match boundary {
            ProviderBoundary::Cancelled => {
                self.finish_interruption(&EngineError::Cancelled).await?;
                return Err(EngineError::Cancelled);
            }
            ProviderBoundary::Deadline => {
                // 网关预算到期是本请求的终态，不推定候选 Provider 不可用。
                self.finish_interruption(&EngineError::Deadline).await?;
                return Err(EngineError::Deadline);
            }
            ProviderBoundary::Result(result) => match *result {
                Ok(stream) => stream,
                Err(error) => {
                    self.middleware_reply = None;
                    self.middleware_invocation = None;
                    record_trace_error(&attempt_trace, &error);
                    let continuation_retry =
                        self.prepare_unavailable_native_continuation_replay(&error);
                    let candidate_retry = !continuation_retry
                        && matches!(
                            error.kind(),
                            ProviderErrorKind::AccountCapacityUnavailable
                                | ProviderErrorKind::NoEligibleAccount
                                | ProviderErrorKind::QuotaExhausted
                                | ProviderErrorKind::ProviderInfrastructureUnavailable
                                | ProviderErrorKind::Unsupported
                        )
                        && error.send_state() == UpstreamSendState::NotSent
                        && matches!(
                            self.continuation_attempt,
                            ContinuationAttempt::None | ContinuationAttempt::ReplayAny
                        )
                        && self.advance_provider_candidate();
                    let input = self.retry_input(
                        next_attempt,
                        candidate.provider().clone(),
                        candidate.upstream_model().map(|m| m.as_str().to_owned()),
                        &error,
                        error.send_state(),
                        continuation_retry || candidate_retry,
                    );
                    self.raise_send_watermark(error.send_state());
                    self.pending_recovery = Some(PendingRecovery {
                        retryable: input.retry_allowed(),
                        decision: super::retry_policy::invoke(self.active_retry_policy(), input),
                        failure: RecoveryFailure::Start {
                            error,
                            provider: candidate.provider().clone(),
                        },
                    });
                    return self
                        .resume_recovery()
                        .await
                        .map(|outcome| Some(outcome.into_pull_outcome()));
                }
            },
        };
        if !stream.metadata().confirms(&candidate) {
            drop(stream);
            self.record_provider_failure(candidate.provider().clone(), ProviderErrorKind::Protocol);
            let error = GatewayError::new(
                GatewayErrorKind::Internal,
                "provider metadata did not match the frozen candidate",
            );
            self.finish_failure(FailureFinalization {
                outcome: ExecutionOutcome::Failed,
                send_state: self.current_send_state(),
                error,
                upstream_status_code: None,
                upstream_request_id: None,
                provider_error_code: None,
                raw_upstream_error: None,
                retry_after_ms: None,
                observation: ModelRequestFailureObservation::default(),
            })
            .await?;
            return Err(EngineError::ProviderMetadataMismatch);
        }

        let metadata = stream.metadata().clone();
        attempt_trace.record("account.selected", json!({
            "provider": metadata.provider().as_str(), "accountId": metadata.provider_account_id().as_str(),
            "transport": metadata.transport().as_str(),
            "selectionMs": metadata.selection_observation().map(|o| o.account_selection_wait_ms()),
        }));
        let selection_observation = metadata.selection_observation();
        let capacity = selection_observation.and_then(|observation| observation.capacity());
        if !self.account_selection.is_diagnostic()
            && (!candidate
                .account_scope()
                .allows(metadata.provider_account_id())
                || self.execution_context.as_ref().is_some_and(|context| {
                    context
                        .ancestor_accounts()
                        .contains(metadata.provider_account_id())
                }))
        {
            drop(stream);
            let error = GatewayError::new(
                GatewayErrorKind::Internal,
                "provider selected an account outside the frozen client scope",
            );
            self.finish_failure(FailureFinalization {
                outcome: ExecutionOutcome::Failed,
                send_state: self.current_send_state(),
                error,
                upstream_status_code: None,
                upstream_request_id: None,
                provider_error_code: None,
                raw_upstream_error: None,
                retry_after_ms: None,
                observation: ModelRequestFailureObservation::default(),
            })
            .await?;
            return Err(EngineError::AccountOutsideClientScope);
        }
        if pinned_account
            .as_ref()
            .is_some_and(|required| metadata.provider_account_id() != required)
        {
            drop(stream);
            let error = GatewayError::new(
                GatewayErrorKind::Internal,
                "provider did not use the required account",
            );
            self.finish_failure(FailureFinalization {
                outcome: ExecutionOutcome::Failed,
                send_state: self.current_send_state(),
                error,
                upstream_status_code: None,
                upstream_request_id: None,
                provider_error_code: None,
                raw_upstream_error: None,
                retry_after_ms: None,
                observation: ModelRequestFailureObservation::default(),
            })
            .await?;
            return Err(EngineError::RequiredAccountMismatch);
        }
        if let Some(pin) = self
            .continuation
            .as_ref()
            .and_then(ContinuationBinding::pinned)
            && self.continuation_attempt == ContinuationAttempt::Native
            && !pin.matches(metadata.provider(), metadata.provider_account_id())
        {
            drop(stream);
            let error = GatewayError::new(
                GatewayErrorKind::Internal,
                "native continuation binding did not match selected account",
            );
            self.finish_failure(FailureFinalization {
                outcome: ExecutionOutcome::Failed,
                send_state: self.current_send_state(),
                error,
                upstream_status_code: None,
                upstream_request_id: None,
                provider_error_code: None,
                raw_upstream_error: None,
                retry_after_ms: None,
                observation: ModelRequestFailureObservation::default(),
            })
            .await?;
            return Err(EngineError::ContinuationPinMismatch);
        }
        if self.account_state_owner.is_none() {
            self.account_state_owner = Some(ProviderAccountStateOwner::new(
                metadata.provider().clone(),
                metadata.provider_account_id().clone(),
            ));
        }
        let attempt_record = AttemptRecord {
            request_id: self.request_id.clone(),
            attempt_count: next_attempt,
            trigger,
            provider_kind: metadata.provider().clone(),
            provider_account_id: Some(metadata.provider_account_id().clone()),
            provider_account_ref: Some(metadata.provider_account_id().clone()),
            upstream_model_id: metadata.upstream_model().cloned(),
            upstream_transport: metadata.transport().as_str().to_owned(),
            http_version: None,
            account_selection_wait_ms: selection_observation
                .map(|observation| observation.account_selection_wait_ms()),
            capacity_used_slots: capacity.map(|snapshot| snapshot.used_slots()),
            capacity_total_slots: capacity.map(|snapshot| snapshot.total_slots()),
        };
        // 合法冷流在可取消的观测写入前归会话所有，首写等待中断也不能退回零次或重新选号。
        self.attempts = next_attempt.get();
        if !is_transport_recovery {
            self.routing_attempts = self.routing_attempts.saturating_add(1);
        }
        let account = self
            .execution_context
            .as_ref()
            .and_then(|context| context.bind_account(metadata.provider_account_id()));
        self.observed_provider = self.observer.as_ref().map(|_| (&metadata).into());
        self.current = Some(CurrentAttempt {
            stream,
            _account: account,
            metadata,
            trigger,
            transport: attempt_transport,
            index: next_attempt,
            started_at: SystemTime::now(),
            send_observed: false,
            response_observation: None,
        });
        if self.request_persisted {
            best_effort_store_write(
                "record_attempt",
                &self.request_id,
                self.engine.store().record_attempt(attempt_record),
            )
            .await;
        } else {
            let request = self
                .pending_request
                .as_ref()
                .ok_or(EngineError::InvalidDeliveryState)?;
            if best_effort_store_write(
                "create_model_request_with_attempt",
                &self.request_id,
                self.engine
                    .store()
                    .create_model_request_with_attempt(request.clone(), attempt_record),
            )
            .await
            .is_some()
            {
                self.pending_request = None;
                self.request_persisted = true;
            }
        }
        if let Some(reply) = self.middleware_reply.take() {
            reply.accept(
                self.current
                    .as_ref()
                    .ok_or(EngineError::NoActiveAttempt)?
                    .metadata
                    .clone(),
            );
        }
        Ok(None)
    }

    fn advance_provider_candidate(&mut self) -> bool {
        if self.has_descendant_effects() {
            return false;
        }
        let Some(next) = self.candidate_index.checked_add(1) else {
            return false;
        };
        if next >= self.plan.candidates().len() {
            return false;
        }
        self.candidate_index = next;
        true
    }
    fn has_descendant_effects(&self) -> bool {
        self.execution_context
            .as_ref()
            .is_some_and(|context| context.scope().has_descendant_effects())
    }

    async fn finish_last_retryable_failure(&mut self) -> Result<Option<PullOutcome>, EngineError> {
        let error = self
            .last_retryable_failure
            .take()
            .ok_or(EngineError::InvalidDeliveryState)?;
        let send_state = self.current_send_state();
        let mut events = std::mem::take(&mut self.last_retryable_failure_events);
        if !events.is_empty() {
            self.observe_atomic_terminal_events(&mut events);
            self.budget_attempt_already_counted = true;
            return Ok(Some(PullOutcome::TerminalFailure {
                events,
                error,
                send_state,
            }));
        }
        self.finish_provider_error(&error).await?;
        Err(provider_engine_error(error))
    }

    fn observe_session_update(&mut self, state: &ProviderSessionState) {
        let Some(current) = self.current.as_mut() else {
            return;
        };
        if state.provider() != current.metadata.provider().as_str() {
            return;
        }
        self.operation.set_provider_session_state(state.clone());
    }

    async fn mark_send_observed(&mut self) {
        let Some(current) = self.current.as_mut() else {
            return;
        };
        if !current.send_observed {
            current.send_observed = true;
            self.send_state_watermark = UpstreamSendState::Sent;
            if let Some(context) = &self.execution_context {
                context.scope().observe_upstream_effect();
            }
            if self.request_persisted {
                best_effort_store_write(
                    "mark_send_state",
                    &self.request_id,
                    self.engine
                        .store()
                        .mark_send_state(&self.request_id, UpstreamSendState::Sent),
                )
                .await;
            }
        }
    }

    fn observe_response(&mut self, observation: ProviderResponseObservation) {
        let Some(current) = self.current.as_mut() else {
            return;
        };
        if current
            .response_observation
            .as_ref()
            .is_some_and(|existing| existing.transport() != observation.transport())
        {
            return;
        }
        self.observation.observe_response(&observation);
        current.response_observation = Some(observation);
    }

    /// 失败可重试时要求丢弃本 attempt；预算耗尽时可返回最后一批原始失败事件。
    async fn handle_stream_error(
        &mut self,
        mut error: ProviderError,
    ) -> Result<StreamErrorOutcome, EngineError> {
        // 原始 wire 只活在 request-local 决策状态；clone、attempt 记录与持久化终态
        // 均只接触已剥离的稳定错误字段。
        record_trace_error(&self.trace.attempt(self.attempts), &error);
        let atomic_client_events = error.take_atomic_client_events();
        for event in &atomic_client_events {
            if let Some(observation) = event.response_observation() {
                self.observe_response(observation.clone());
            }
        }
        let current = self.current.take().ok_or(EngineError::NoActiveAttempt)?;
        self.record_provider_failure(current.metadata.provider().clone(), error.kind());
        // attempt_send_state 是本 attempt 自身的发送事实，驱动重试门；
        // 持久化与终态用请求级水位，二者不可混用（水位会把早先 attempt 的
        // sent 传染给本 attempt，从而错误放行/拦截重试）。
        let attempt_send_state = if current.send_observed {
            UpstreamSendState::Sent
        } else {
            error.send_state()
        };
        if attempt_send_state != UpstreamSendState::NotSent {
            // 已发送的容量拒绝、凭据恢复沿用原策略，不再受首次建连窗口限制。
            self.connection_budget.complete();
        }
        let send_state = self.raise_send_watermark(attempt_send_state);
        let provider_proved_replay_safe = provider_proved_replay_safe(&error);
        let continuation_retry = self.prepare_continuation_retry(
            &current,
            &error,
            attempt_send_state,
            provider_proved_replay_safe,
        );
        let account_rotation_retry = self.account_selection.required_account().is_none()
            && self.continuation_attempt == ContinuationAttempt::None
            && !self.replay_barrier_reached
            && !self.delivery_pending
            && attempt_send_state != UpstreamSendState::Ambiguous
            && matches!(
                error.pre_delivery_retry(),
                Some(crate::error::PreDeliveryRetry::AccountRotation)
            )
            && self.routing_attempts < self.plan.max_attempts().get();
        // 只有尚未发送的逻辑请求进入新增策略；已有发送后安全恢复保持原有路由规则。
        let connection_retry_requested = self.current_send_state() == UpstreamSendState::NotSent
            && matches!(
                error.pre_delivery_retry(),
                Some(crate::error::PreDeliveryRetry::SameAccountConnectionRetry { .. })
            );
        let retry_after_exceeds_limit = error
            .retry_after()
            .is_some_and(|delay| delay > self.plan.max_retry_after());
        let same_account_retry_blocked = error.same_account_retry_blocked();
        let transport_recovery = match error.pre_delivery_retry() {
            Some(crate::error::PreDeliveryRetry::SameAccountConnectionRetry { transport })
                if !same_account_retry_blocked
                    && !self.connection_budget.exhausted()
                    && !self.replay_barrier_reached
                    && !self.delivery_pending
                    && attempt_send_state == UpstreamSendState::NotSent
                    && self.current_send_state() == UpstreamSendState::NotSent
                    && self.continuation_attempt == ContinuationAttempt::None =>
            {
                self.connection_budget
                    .retry_delay(self.connection_retries, self.request_id.as_str())
                    .map(|delay| {
                        self.connection_retries += 1;
                        (transport, delay)
                    })
            }
            Some(crate::error::PreDeliveryRetry::SameAccountTransportRetry {
                retry_index,
                delay,
            }) if !same_account_retry_blocked
                && !retry_after_exceeds_limit
                && !self.connection_budget.exhausted()
                && !self.replay_barrier_reached
                && !self.delivery_pending
                && attempt_send_state != UpstreamSendState::Ambiguous =>
            {
                Some((AttemptTransport::Retry(retry_index), delay))
            }
            Some(crate::error::PreDeliveryRetry::SameAccountTransportFallback)
                if !same_account_retry_blocked
                    && !retry_after_exceeds_limit
                    && !self.connection_budget.exhausted()
                    && !self.replay_barrier_reached
                    && !self.delivery_pending
                    && attempt_send_state != UpstreamSendState::Ambiguous =>
            {
                Some((
                    AttemptTransport::Fallback,
                    error.retry_after().unwrap_or_default(),
                ))
            }
            _ => None,
        };
        let ordinary_retry = !self.connection_budget.exhausted()
            && !connection_retry_requested
            && self.account_selection.required_account().is_none()
            && self.continuation_attempt == ContinuationAttempt::None
            && !self.replay_barrier_reached
            && !self.delivery_pending
            && attempt_send_state != UpstreamSendState::Ambiguous
            && provider_proved_replay_safe
            && self.routing_attempts < self.plan.max_attempts().get();
        let transient_retry = match error.pre_delivery_retry() {
            Some(crate::error::PreDeliveryRetry::SameAccountTransientRetry {
                max_retries,
                initial_delay,
                max_delay,
            }) if !same_account_retry_blocked && ordinary_retry && !retry_after_exceeds_limit => {
                let retries = self
                    .transient_retry_counts
                    .entry(current.metadata.provider_account_id().clone())
                    .or_default();
                if *retries < max_retries.get() {
                    let multiplier = 1_u32.checked_shl(*retries).unwrap_or(u32::MAX);
                    // 服务器建议优先于本地退避，不能被本地上限缩短或再次指数放大
                    let delay = error
                        .retry_after()
                        .unwrap_or_else(|| initial_delay.saturating_mul(multiplier).min(max_delay));
                    *retries = retries.saturating_add(1);
                    Some(delay)
                } else {
                    None
                }
            }
            _ => None,
        };
        let same_account_retry = !same_account_retry_blocked
            && error.retries_same_account()
            && provider_proved_replay_safe
            && !self.replay_barrier_reached
            && !self.delivery_pending
            && attempt_send_state != UpstreamSendState::Ambiguous
            && self.routing_attempts < self.plan.max_attempts().get()
            && !self
                .credential_recovery_attempted_accounts
                .contains(current.metadata.provider_account_id());
        let retryable = !self.has_descendant_effects()
            && !error.retry_is_prohibited()
            && (continuation_retry
                || same_account_retry
                || ordinary_retry
                || account_rotation_retry
                || transport_recovery.is_some());

        self.trace.attempt(current.index.get()).record("retry.prepared", json!({
            "retryable": retryable, "continuationRetry": continuation_retry,
            "sameAccountRetry": same_account_retry, "accountRotationRetry": account_rotation_retry,
            "ordinaryRetry": ordinary_retry, "transportRecovery": transport_recovery.is_some(),
            "transientRetry": transient_retry.is_some(),
            "retryAfterExceeded": retry_after_exceeds_limit,
            "sameAccountRetryBlocked": same_account_retry_blocked,
            "maxRetryAfterSeconds": self.plan.max_retry_after().as_secs(),
            "connectionRetry": connection_retry_requested,
            "connectionRetries": self.connection_retries,
            "connectionBudgetRemainingMs": self.connection_budget.remaining().map(duration_ms),
            "delayMs": transient_retry.or(transport_recovery.map(|(_, delay)| delay)).map(duration_ms),
            "downstreamCommitted": self.response_commit.committed_at().is_some(),
            "replayBarrierReached": self.replay_barrier_reached,
            "sendState": format!("{attempt_send_state:?}"),
        }));
        let input = self.retry_input(
            current.index,
            current.metadata.provider().clone(),
            current
                .metadata
                .upstream_model()
                .map(|m| m.as_str().to_owned()),
            &error,
            attempt_send_state,
            retryable,
        );
        self.pending_recovery = Some(PendingRecovery {
            retryable: input.retry_allowed(),
            decision: super::retry_policy::invoke(self.active_retry_policy(), input),
            failure: RecoveryFailure::Stream(Box::new(StreamRecovery {
                current,
                error,
                atomic_client_events,
                send_state,
                continuation_retry,
                same_account_retry,
                transient_retry,
                transport_recovery,
                connection_dependent: !same_account_retry
                    && !continuation_retry
                    && !account_rotation_retry,
            })),
        });
        // Retain terminal events for cancellation even if the send-state write is dropped.
        if self.request_persisted {
            best_effort_store_write(
                "mark_send_state",
                &self.request_id,
                self.engine
                    .store()
                    .mark_send_state(&self.request_id, send_state),
            )
            .await;
        }
        self.resume_recovery().await
    }

    fn active_retry_policy(&self) -> Option<Arc<dyn super::retry_policy::RetryPolicy>> {
        (!self.account_selection.is_diagnostic())
            .then(|| self.retry_policy.clone())
            .flatten()
    }
    fn retry_input(
        &self,
        attempt_index: NonZeroU32,
        provider: crate::identity::ProviderKind,
        model: Option<String>,
        error: &ProviderError,
        send_state: UpstreamSendState,
        retry_allowed: bool,
    ) -> super::retry_policy::RetryInput {
        super::retry_policy::RetryInput {
            service_factory: self
                .execution_context
                .as_ref()
                .and_then(|context| context.service_factory()),
            call_scope: self
                .execution_context
                .as_ref()
                .map(|context| context.scope().clone())
                .unwrap_or_default(),
            request_id: self.request_id.clone(),
            client_key_id: self.client_api_key_ref.clone(),
            account_group_ids: self
                .plan
                .account_scope()
                .routing_snapshot()
                .groups_snapshot()
                .iter()
                .map(|group| group.id().clone())
                .collect(),
            excluded_instances: self
                .execution_context
                .as_ref()
                .map(|context| context.scope().excluded_instances().clone())
                .unwrap_or_default(),
            attempt_index,
            provider,
            model,
            error_kind: error.kind(),
            upstream_status: error.upstream_status(),
            send_state,
            remaining_routing_attempts: self
                .plan
                .max_attempts()
                .get()
                .saturating_sub(self.routing_attempts),
            retry_allowed: retry_allowed
                && !error.retry_is_prohibited()
                && !self.has_descendant_effects()
                && !self.cancellation.is_cancelled()
                && !self.deadline.is_elapsed(),
            deadline: self.deadline,
            cancellation: self.cancellation.clone(),
        }
    }
    fn restore_recovery(&mut self, failure: RecoveryFailure) {
        if let RecoveryFailure::Stream(recovery) = failure {
            let StreamRecovery {
                current,
                mut atomic_client_events,
                ..
            } = *recovery;
            self.current = Some(current);
            self.observe_atomic_terminal_events(&mut atomic_client_events);
        }
    }
    async fn resume_recovery(&mut self) -> Result<StreamErrorOutcome, EngineError> {
        let decision = self
            .pending_recovery
            .as_mut()
            .ok_or(EngineError::NoActiveAttempt)?
            .decision
            .as_mut()
            .await;
        let pending = self
            .pending_recovery
            .take()
            .ok_or(EngineError::NoActiveAttempt)?;
        let decision = match decision {
            Ok(decision) => decision,
            Err(error) => {
                self.restore_recovery(pending.failure);
                self.finish_interruption(&error).await?;
                return Err(error);
            }
        };
        let retryable = pending.retryable
            && decision != super::retry_policy::RetryDecision::Stop
            && !self.has_descendant_effects()
            && !self.cancellation.is_cancelled()
            && !self.deadline.is_elapsed();
        self.trace.attempt(self.attempts).record(
            "retry.decided",
            json!({ "retryable": retryable, "policy": format!("{decision:?}") }),
        );
        match pending.failure {
            RecoveryFailure::Stream(recovery) => {
                let retryable = retryable
                    && (!recovery.connection_dependent || !self.connection_budget.exhausted());
                self.finish_stream_recovery(*recovery, retryable).await
            }
            RecoveryFailure::Start { error, provider } => {
                if retryable {
                    return Ok(StreamErrorOutcome::AttemptDiscarded);
                }
                if matches!(
                    error.kind(),
                    ProviderErrorKind::AccountCapacityUnavailable
                        | ProviderErrorKind::NoEligibleAccount
                        | ProviderErrorKind::SessionPolicyRestricted
                        | ProviderErrorKind::QuotaExhausted
                ) && self.last_retryable_failure.is_some()
                {
                    return self
                        .finish_last_retryable_failure()
                        .await?
                        .map(|outcome| match outcome {
                            PullOutcome::TerminalFailure {
                                events,
                                error,
                                send_state,
                            } => StreamErrorOutcome::TerminalFailure {
                                events,
                                error,
                                send_state,
                            },
                            _ => unreachable!("last retry failure only returns an atomic terminal"),
                        })
                        .ok_or(EngineError::NoActiveAttempt);
                }
                if !(matches!(
                    error.kind(),
                    ProviderErrorKind::AccountCapacityUnavailable
                        | ProviderErrorKind::NoEligibleAccount
                        | ProviderErrorKind::SessionPolicyRestricted
                        | ProviderErrorKind::QuotaExhausted
                        | ProviderErrorKind::ProviderInfrastructureUnavailable
                ) && error.send_state() == UpstreamSendState::NotSent)
                {
                    self.record_provider_failure(provider, error.kind());
                }
                self.finish_provider_error(&error).await?;
                Err(provider_engine_error(error))
            }
        }
    }
    async fn finish_stream_recovery(
        &mut self,
        recovery: StreamRecovery,
        retryable: bool,
    ) -> Result<StreamErrorOutcome, EngineError> {
        let StreamRecovery {
            current,
            error,
            mut atomic_client_events,
            send_state,
            continuation_retry,
            same_account_retry,
            transient_retry,
            transport_recovery,
            ..
        } = recovery;
        if retryable {
            for event in &atomic_client_events {
                for fact in event.canonical_facts() {
                    self.observation.observe_event(fact);
                }
            }
            // 普通 clone 只保留稳定事实；原始 wire/HTTP response 由 request-local
            // 所有权保留到下一次 attempt 成功，或最终空选路时返回客户端。
            let persistence_error = self.request_persisted.then(|| error.clone());
            if same_account_retry {
                let account = current.metadata.provider_account_id().clone();
                self.credential_recovery_attempted_accounts
                    .insert(account.clone());
                // 只钉住紧随其后的 replay attempt；replay 再遇可重试错误时，
                // ordinary/continuation 重试门不受影响，仍可换号。
                self.recovery_account = Some(account);
            } else if let Some(delay) = transient_retry {
                self.pending_retry = Some(PendingAttemptRetry {
                    account: current.metadata.provider_account_id().clone(),
                    transport: current.transport,
                    delay,
                    transport_recovery: false,
                });
            } else if let Some((transport, delay)) = transport_recovery {
                self.pending_retry = Some(PendingAttemptRetry {
                    account: current.metadata.provider_account_id().clone(),
                    transport,
                    delay,
                    transport_recovery: true,
                });
            } else if !continuation_retry {
                if let Some(endpoint) = error.unreachable_proxy()
                    && !self.excluded_proxy_endpoints.contains(endpoint)
                {
                    self.excluded_proxy_endpoints.push(endpoint.clone());
                }
                self.excluded_accounts
                    .insert(current.metadata.provider_account_id().clone());
            }
            self.last_retryable_failure_events = atomic_client_events;
            self.last_retryable_failure = Some(error);
            if let Some(error) = persistence_error {
                best_effort_store_write(
                    "record_intermediate_failure",
                    &self.request_id,
                    self.engine
                        .store()
                        .record_intermediate_failure(IntermediateFailure {
                            request_id: self.request_id.clone(),
                            attempt_index: current.index,
                            trigger: current.trigger,
                            provider_kind: current.metadata.provider().clone(),
                            account_id: Some(current.metadata.provider_account_id().clone()),
                            upstream_model_id: current.metadata.upstream_model().cloned(),
                            upstream_status_code: current
                                .response_observation
                                .as_ref()
                                .and_then(ProviderResponseObservation::status_code),
                            upstream_request_id: current
                                .response_observation
                                .as_ref()
                                .and_then(ProviderResponseObservation::request_id)
                                .map(|value| value.as_str().to_owned()),
                            latency: current.started_at.elapsed().unwrap_or_default(),
                            error,
                        }),
                )
                .await;
            }
            self.reset_uncommitted_observations();
            return Ok(StreamErrorOutcome::AttemptDiscarded);
        }

        self.current = Some(current);
        if !atomic_client_events.is_empty() {
            self.observe_atomic_terminal_events(&mut atomic_client_events);
            return Ok(StreamErrorOutcome::TerminalFailure {
                events: atomic_client_events,
                error,
                send_state,
            });
        }
        self.finish_provider_error_with_send_state(&error, send_state)
            .await?;
        Err(provider_engine_error(error))
    }

    fn observe_atomic_terminal_events(&mut self, events: &mut [ProviderEvent]) {
        for event in events {
            if let Some(observation) = event.take_observation() {
                self.observe_response(observation);
            }
            for fact in event.canonical_facts() {
                self.observation.observe_identity(fact);
                self.observation.observe_event(fact);
            }
        }
    }

    fn prepare_continuation_retry(
        &mut self,
        current: &CurrentAttempt,
        error: &ProviderError,
        send_state: UpstreamSendState,
        provider_proved_replay_safe: bool,
    ) -> bool {
        if self.has_descendant_effects()
            || self.account_selection.required_account().is_some()
            || self.continuation_attempt == ContinuationAttempt::None
            || self.replay_barrier_reached
            || self.delivery_pending
            || send_state == UpstreamSendState::Ambiguous
            || !provider_proved_replay_safe
            || self.routing_attempts >= self.plan.max_attempts().get()
            || self
                .operation
                .provider_session_state(current.metadata.provider().as_str())
                .is_none()
        {
            return false;
        }

        match self.continuation_attempt {
            ContinuationAttempt::Native => match error.continuation_recovery_disposition() {
                Some(ContinuationRecoveryDisposition::RetryExactConnection) => {
                    self.recovery_account = Some(current.metadata.provider_account_id().clone());
                }
                Some(ContinuationRecoveryDisposition::ProviderReplayAllowed) => {
                    self.continuation_attempt = ContinuationAttempt::ReplayOwner;
                }
                Some(ContinuationRecoveryDisposition::ClientReplayRequired) | None => return false,
            },
            ContinuationAttempt::ReplayOwner | ContinuationAttempt::ReplayAny
                if matches!(
                    error.continuation_recovery_disposition(),
                    Some(
                        ContinuationRecoveryDisposition::RetryExactConnection
                            | ContinuationRecoveryDisposition::ClientReplayRequired
                    )
                ) =>
            {
                return false;
            }
            ContinuationAttempt::ReplayOwner => {
                self.continuation_attempt = ContinuationAttempt::ReplayAny;
                self.excluded_accounts
                    .insert(current.metadata.provider_account_id().clone());
            }
            ContinuationAttempt::ReplayAny => {
                self.excluded_accounts
                    .insert(current.metadata.provider_account_id().clone());
            }
            ContinuationAttempt::None => return false,
        }
        true
    }

    /// 原生续写的原账号在本地调度阶段已不可用时，交给 Provider 执行跨账号恢复。
    ///
    /// 这不是强制 Smart：下一次 attempt 仍使用请求配置的调度策略。只有网关持有
    /// 对应 Provider 的会话状态时才进入恢复；是否保留 native handle、执行 probe
    /// 或使用完整 transcript，由 Provider 自己的协议边界决定。
    fn prepare_unavailable_native_continuation_replay(&mut self, error: &ProviderError) -> bool {
        if self.has_descendant_effects()
            || self.account_selection.required_account().is_some()
            || self.continuation_attempt != ContinuationAttempt::Native
            || !matches!(
                error.kind(),
                ProviderErrorKind::NoEligibleAccount | ProviderErrorKind::QuotaExhausted
            )
        {
            return false;
        }
        let Some(pin) = self
            .continuation
            .as_ref()
            .and_then(ContinuationBinding::pinned)
        else {
            return false;
        };
        if self
            .operation
            .provider_session_state(pin.provider().as_str())
            .is_none()
        {
            return false;
        }

        self.continuation_attempt = ContinuationAttempt::ReplayAny;
        self.excluded_accounts.insert(pin.account().clone());
        true
    }

    fn reset_uncommitted_observations(&mut self) {
        // 响应观测按尝试隔离；被丢弃尝试中已取得的费用仍计入 Key。
        self.budget_prior_attempts_usd = self
            .budget_prior_attempts_usd
            .checked_add(self.budget_attempt_usd())
            .unwrap_or(Decimal::MAX);
        self.budget_prior_components_usd = self.budget_total_components();
        self.budget_attempt_already_counted = false;
        self.observation.reset_for_attempt();
        self.upstream_complete = false;
    }

    async fn finish_success(&mut self) -> Result<(), EngineError> {
        if self.is_finalized() {
            return Ok(());
        }
        let completed_at = SystemTime::now();
        self.observation.finish();
        let upstream_request_id = self.current.as_ref().and_then(|current| {
            current
                .response_observation
                .as_ref()
                .and_then(|observation| {
                    observation
                        .request_id()
                        .map(|value| value.as_str().to_owned())
                })
                .or_else(|| {
                    current
                        .metadata
                        .upstream_request_id()
                        .map(|value| value.as_str().to_owned())
                })
        });
        let upstream_status_code = self
            .current
            .as_ref()
            .and_then(|current| current.response_observation.as_ref())
            .and_then(ProviderResponseObservation::status_code);
        let (upstream_transport, http_version, websocket_pool) =
            self.current_transport_observation();
        let service_tier = self.current_service_tier();
        let provider_metadata_json = self.current_provider_metadata_json();
        self.trace.record(
            "request.finished",
            json!({"outcome": "succeeded", "attempts": self.attempts}),
        );
        self.persist_finalization(ModelRequestFinalization {
            request_id: self.request_id.clone(),
            outcome: ExecutionOutcome::Succeeded,
            send_state: if self.current.is_none() {
                self.current_send_state()
            } else {
                UpstreamSendState::Sent
            },
            attempt_count: self.attempts,
            downstream_committed_at: self.response_commit.committed_at(),
            client_status_code: self
                .response_commit
                .status_code()
                .or(self.client_status_code),
            upstream_status_code,
            client_response_id: self.observation.client_response_id.clone(),
            upstream_request_id,
            upstream_response_id: self.observation.upstream_response_id.clone(),
            upstream_transport,
            http_version,
            websocket_pool,
            service_tier,
            upstream_response_model: self
                .current
                .as_ref()
                .and_then(|current| current.response_observation.as_ref())
                .and_then(ProviderResponseObservation::upstream_response_model)
                .map(str::to_owned),
            provider_metadata_json,
            diagnostic_trace_json: self.trace.snapshot().map(|value| value.to_string()),
            error: None,
            provider_error_code: None,
            raw_upstream_error: None,
            failure_observation: ModelRequestFailureObservation::default(),
            retry_after_ms: None,
            usage: self.observation.usage.clone(),
            image_generation_succeeded: self.image_generation_succeeded(),
            cost: self.observation.cost.clone(),
            timings: self.observation.timings.clone(),
            completed_at,
        })
        .await;
        Ok(())
    }

    async fn finish_provider_error(&mut self, error: &ProviderError) -> Result<(), EngineError> {
        self.finish_provider_error_with_send_state(
            error,
            escalate_send_state(self.current_send_state(), error.send_state()),
        )
        .await
    }

    async fn finish_provider_error_with_send_state(
        &mut self,
        error: &ProviderError,
        send_state: UpstreamSendState,
    ) -> Result<(), EngineError> {
        let send_state = self.raise_send_watermark(send_state);
        let outcome = if error.kind() == ProviderErrorKind::Cancelled {
            ExecutionOutcome::Cancelled
        } else if self.response_commit.committed_at().is_some() {
            ExecutionOutcome::Incomplete
        } else {
            ExecutionOutcome::Failed
        };
        self.finish_failure(FailureFinalization {
            outcome,
            send_state,
            error: GatewayError::from_provider(error),
            upstream_status_code: error.upstream_status(),
            upstream_request_id: error.upstream_request_id().map(|id| id.as_str().to_owned()),
            provider_error_code: error.upstream_code().map(|code| code.as_str().to_owned()),
            raw_upstream_error: error
                .raw_upstream_error()
                .map(|raw| raw.as_str().to_owned()),
            retry_after_ms: error.retry_after().map(duration_ms),
            observation: ModelRequestFailureObservation {
                continuation_unavailable_reason: error
                    .continuation_unavailable_reason()
                    .map(str::to_owned),
                upstream_connection: error.connection_observation().cloned(),
            },
        })
        .await
    }

    async fn finish_interruption(&mut self, error: &EngineError) -> Result<(), EngineError> {
        if let Some(current) = self.current.as_mut() {
            current.stream.abort();
        }
        self.middleware_provider = None;
        // 结算 I/O 可能继续等待，先冻结交付事实以保持终态与实际 HTTP 状态一致
        self.response_commit.finish();
        let (outcome, gateway_error) = match error {
            EngineError::Cancelled => (
                ExecutionOutcome::Cancelled,
                GatewayError::new(GatewayErrorKind::Cancelled, "request was cancelled"),
            ),
            EngineError::Deadline => (
                if self.response_commit.committed_at().is_some() {
                    ExecutionOutcome::Incomplete
                } else {
                    ExecutionOutcome::Failed
                },
                GatewayError::new(GatewayErrorKind::Timeout, "request deadline elapsed"),
            ),
            _ => (
                ExecutionOutcome::Failed,
                GatewayError::new(GatewayErrorKind::Internal, "request execution failed"),
            ),
        };
        let send_state = if self.attempts == 0 {
            UpstreamSendState::NotSent
        } else if self.delivery_committed
            || self
                .current
                .as_ref()
                .is_some_and(|current| current.send_observed)
        {
            UpstreamSendState::Sent
        } else {
            UpstreamSendState::Ambiguous
        };
        let send_state = self.raise_send_watermark(send_state);
        if self.attempts > 0 && self.request_persisted {
            best_effort_store_write(
                "mark_send_state",
                &self.request_id,
                self.engine
                    .store()
                    .mark_send_state(&self.request_id, send_state),
            )
            .await;
        }
        self.finish_failure(FailureFinalization {
            outcome,
            send_state,
            error: gateway_error,
            upstream_status_code: None,
            upstream_request_id: None,
            provider_error_code: None,
            raw_upstream_error: None,
            retry_after_ms: None,
            observation: ModelRequestFailureObservation::default(),
        })
        .await
    }

    async fn finish_failure(
        &mut self,
        finalization: FailureFinalization,
    ) -> Result<(), EngineError> {
        if self.is_finalized() {
            return Ok(());
        }
        self.middleware_invocation = None;
        self.middleware_preparation = None;
        self.middleware_provider = None;
        self.middleware_reply = None;
        self.middleware_read = None;
        self.middleware_output = None;
        self.middleware_session_update = None;
        self.trace.record(
            "request.finished",
            json!({
                "outcome": format!("{:?}", finalization.outcome),
                "errorKind": finalization.error.kind().as_str(),
                "sendState": format!("{:?}", finalization.send_state), "attempts": self.attempts,
            }),
        );
        let completed_at = SystemTime::now();
        self.observation.finish();
        let upstream_request_id = self.current.as_ref().and_then(|current| {
            current
                .response_observation
                .as_ref()
                .and_then(|observation| {
                    observation
                        .request_id()
                        .map(|value| value.as_str().to_owned())
                })
                .or_else(|| {
                    current
                        .metadata
                        .upstream_request_id()
                        .map(|value| value.as_str().to_owned())
                })
        });
        let observed_status_code = self
            .current
            .as_ref()
            .and_then(|current| current.response_observation.as_ref())
            .and_then(ProviderResponseObservation::status_code);
        let (upstream_transport, http_version, websocket_pool) =
            self.current_transport_observation();
        let service_tier = self.current_service_tier();
        let provider_metadata_json = self.current_provider_metadata_json();
        self.persist_finalization(ModelRequestFinalization {
            request_id: self.request_id.clone(),
            outcome: finalization.outcome,
            send_state: finalization.send_state,
            attempt_count: self.attempts,
            downstream_committed_at: self.response_commit.committed_at(),
            client_status_code: self
                .response_commit
                .status_code()
                .or(self.client_status_code),
            upstream_status_code: finalization.upstream_status_code.or(observed_status_code),
            client_response_id: self.observation.client_response_id.clone(),
            upstream_request_id: finalization.upstream_request_id.or(upstream_request_id),
            upstream_response_id: self.observation.upstream_response_id.clone(),
            upstream_transport,
            http_version,
            websocket_pool,
            service_tier,
            upstream_response_model: self
                .current
                .as_ref()
                .and_then(|current| current.response_observation.as_ref())
                .and_then(ProviderResponseObservation::upstream_response_model)
                .map(str::to_owned),
            provider_metadata_json,
            diagnostic_trace_json: self.trace.snapshot().map(|value| value.to_string()),
            error: Some(finalization.error),
            provider_error_code: finalization.provider_error_code,
            raw_upstream_error: finalization.raw_upstream_error,
            failure_observation: finalization.observation,
            retry_after_ms: finalization.retry_after_ms,
            usage: self.observation.usage.clone(),
            image_generation_succeeded: self.image_generation_succeeded(),
            cost: self.observation.cost.clone(),
            timings: self.observation.timings.clone(),
            completed_at,
        })
        .await;
        Ok(())
    }

    async fn persist_finalization(&mut self, finalization: ModelRequestFinalization) {
        self.response_commit.finish();
        if let Some(observer) = &self.observer {
            observer.record_finalization(
                &finalization,
                self.observed_provider.as_ref(),
                self.requested_model.as_ref(),
            );
        }
        self.finalized_at = Some(finalization.completed_at);
        let mut persisted = self.request_persisted;
        // 首次合并写失败后不能以零 attempt 补行；建流前也只有确定未发送的请求可按零次收敛。
        let request = if !persisted
            && finalization.attempt_count == 0
            && finalization.send_state == UpstreamSendState::NotSent
        {
            self.pending_request.take()
        } else {
            None
        };
        let store = Arc::clone(self.engine.store());
        let request_id = self.request_id.clone();
        // 终态写入由会话持有；取消事件等待只暂停同一个 future，不重建请求或覆盖原失败。
        self.finalization = Some(RequestFinalization::Pending(Box::pin(async move {
            if let Some(request) = request {
                persisted = best_effort_store_write(
                    "create_model_request",
                    &request_id,
                    store.create_model_request(request),
                )
                .await
                .is_some();
            }
            if persisted {
                best_effort_store_write(
                    "finalize_model_request",
                    &request_id,
                    store.finalize_model_request(finalization),
                )
                .await;
            }
            persisted
        })));
        self.resume_finalization().await;
    }

    async fn resume_finalization(&mut self) {
        if let Some(RequestFinalization::Pending(write)) = self.finalization.as_mut() {
            self.request_persisted = write.await;
            self.finalization = Some(RequestFinalization::Complete);
            self.recovery_lease.take();
        }
    }

    fn current_transport_observation(&self) -> (Option<String>, Option<String>, Option<String>) {
        let Some(current) = self.current.as_ref() else {
            return (None, None, None);
        };
        let Some(observation) = current.response_observation.as_ref() else {
            return (None, None, None);
        };
        (
            Some(observation.transport().as_str().to_owned()),
            observation
                .http_version()
                .map(|version| version.as_str().to_owned()),
            observation
                .websocket_pool()
                .map(|kind| kind.as_str().to_owned()),
        )
    }

    fn current_provider_metadata_json(&self) -> Option<String> {
        self.current
            .as_ref()
            .and_then(|current| current.response_observation.as_ref())
            .and_then(ProviderResponseObservation::provider_metadata)
            .map(|metadata| metadata.as_json().to_owned())
    }

    fn current_service_tier(&self) -> Option<String> {
        self.current
            .as_ref()
            .and_then(|current| current.response_observation.as_ref())
            .and_then(ProviderResponseObservation::service_tier)
            .map(str::to_owned)
    }

    fn image_generation_succeeded(&self) -> Option<bool> {
        self.image_generation_requested.then(|| {
            if matches!(self.operation, Operation::GenerateImage(_)) {
                self.upstream_complete
            } else {
                self.observation
                    .usage
                    .image_output_tokens
                    .unwrap_or_default()
                    > 0
            }
        })
    }

    pub(crate) fn current_send_state(&self) -> UpstreamSendState {
        let observed = if self
            .current
            .as_ref()
            .is_some_and(|current| current.send_observed)
        {
            UpstreamSendState::Sent
        } else {
            UpstreamSendState::NotSent
        };
        escalate_send_state(self.send_state_watermark, observed)
    }

    pub(crate) fn release_nested_permit(&self) {
        if let Some(context) = &self.execution_context {
            context.scope().release();
        }
    }
    /// 抬升并返回请求级发送水位；attempt 间切换后保留已观察到的发送事实。
    fn raise_send_watermark(&mut self, observed: UpstreamSendState) -> UpstreamSendState {
        if observed != UpstreamSendState::NotSent
            && let Some(context) = &self.execution_context
        {
            context.scope().observe_upstream_effect();
        }
        self.send_state_watermark = escalate_send_state(self.send_state_watermark, observed);
        self.send_state_watermark
    }

    fn record_current_provider_success(&mut self) {
        let provider_kind = self
            .current
            .as_ref()
            .map(|current| current.metadata.provider().clone());
        if let Some(provider_kind) = provider_kind {
            self.provider_attempt_outcomes
                .push(ProviderAttemptOutcome::Succeeded { provider_kind });
        }
    }

    fn record_provider_failure(
        &mut self,
        provider_kind: crate::identity::ProviderKind,
        error_kind: ProviderErrorKind,
    ) {
        self.provider_attempt_outcomes
            .push(ProviderAttemptOutcome::Failed {
                provider_kind,
                error_kind,
            });
    }
}

async fn best_effort_store_write<T>(
    operation: &'static str,
    request_id: &ModelRequestId,
    write: impl Future<Output = Result<T, StoreError>>,
) -> Option<T> {
    match write.await {
        Ok(value) => Some(value),
        Err(error) => {
            tracing::warn!(
                operation,
                request_id = request_id.as_str(),
                error_kind = ?error.kind(),
                "执行观测写入失败，数据面不受影响"
            );
            None
        }
    }
}

enum PullOutcome {
    Event(ProviderEvent),
    AttemptDiscarded,
    TerminalFailure {
        events: Vec<ProviderEvent>,
        error: ProviderError,
        send_state: UpstreamSendState,
    },
    End,
}

enum StreamErrorOutcome {
    AttemptDiscarded,
    TerminalFailure {
        events: Vec<ProviderEvent>,
        error: ProviderError,
        send_state: UpstreamSendState,
    },
}

impl StreamErrorOutcome {
    fn into_pull_outcome(self) -> PullOutcome {
        match self {
            Self::AttemptDiscarded => PullOutcome::AttemptDiscarded,
            Self::TerminalFailure {
                events,
                error,
                send_state,
            } => PullOutcome::TerminalFailure {
                events,
                error,
                send_state,
            },
        }
    }
}

enum PollBoundary {
    Item(Option<Result<ProviderEvent, ProviderError>>),
    Cancelled,
    Deadline,
}

async fn poll_stream_item(
    stream: &mut ProviderStream,
    cancellation: CancellationToken,
    deadline: crate::lifecycle::Deadline,
    mut deadline_timer: &mut Fuse<BoxFuture<'static, ()>>,
) -> PollBoundary {
    if deadline.is_elapsed() {
        return PollBoundary::Deadline;
    }
    let next = stream.next().fuse();
    let cancelled = cancellation.cancelled().fuse();
    pin_mut!(next, cancelled);
    select_biased! {
        _ = cancelled => PollBoundary::Cancelled,
        _ = deadline_timer => PollBoundary::Deadline,
        item = next => PollBoundary::Item(item),
    }
}

enum MiddlewareBoundary {
    Step(MiddlewareStep),
    Source(Option<Result<ProviderEvent, ProviderError>>),
    Cancelled,
    Deadline,
}
async fn poll_middleware(
    invocation: &mut Invocation,
    source: Option<&mut ProviderStream>,
    cancellation: CancellationToken,
    deadline: crate::lifecycle::Deadline,
) -> MiddlewareBoundary {
    if deadline.is_elapsed() {
        return MiddlewareBoundary::Deadline;
    }
    let step = invocation.next_step().fuse();
    let source = async move {
        match source {
            Some(stream) => stream.next().await,
            None => futures::future::pending().await,
        }
    }
    .fuse();
    let cancelled = cancellation.cancelled().fuse();
    let timeout = deadline.wait().fuse();
    pin_mut!(step, source, cancelled, timeout);
    select_biased! {
        _ = cancelled => MiddlewareBoundary::Cancelled,
        _ = timeout => MiddlewareBoundary::Deadline,
        step = step => MiddlewareBoundary::Step(step),
        source = source => MiddlewareBoundary::Source(source),
    }
}

enum ProviderBoundary {
    Result(Box<Result<ProviderStream, ProviderError>>),
    Cancelled,
    Deadline,
}

enum RetryDelayBoundary {
    Elapsed,
    Cancelled,
    Deadline,
}

async fn poll_retry_delay(
    delay: Duration,
    cancellation: CancellationToken,
    deadline: crate::lifecycle::Deadline,
) -> RetryDelayBoundary {
    if deadline.is_elapsed() {
        return RetryDelayBoundary::Deadline;
    }
    let retry_delay = Delay::new(delay).fuse();
    let cancelled = cancellation.cancelled().fuse();
    let timeout = deadline.wait().fuse();
    pin_mut!(retry_delay, cancelled, timeout);
    select_biased! {
        _ = cancelled => RetryDelayBoundary::Cancelled,
        _ = timeout => RetryDelayBoundary::Deadline,
        _ = retry_delay => RetryDelayBoundary::Elapsed,
    }
}

async fn poll_provider(
    provider: Arc<dyn Provider>,
    request: ProviderRequest,
    mut context: AttemptContext,
    cancellation: CancellationToken,
    deadline: crate::lifecycle::Deadline,
) -> ProviderBoundary {
    if deadline.is_elapsed() {
        return ProviderBoundary::Deadline;
    }
    if cancellation.is_cancelled() {
        return ProviderBoundary::Cancelled;
    }
    // Recheck after middleware next and admission waits. Only Core-issued ancestry
    // can narrow the original authorization; plugin wire cannot grant accounts.
    let (ancestors, changes) = context.nested_context().map_or_else(
        || (BTreeSet::new(), None),
        |context| context.ancestor_account_snapshot(),
    );
    if !ancestors.is_empty() {
        context
            .account
            .excluded_accounts
            .extend(ancestors.iter().cloned());
        if let Some(scope) = context.account.account_scope.as_ref() {
            context.account.account_scope =
                Some(Arc::new(scope.execution_target(None, None, &ancestors)));
        }
        if context
            .required_account()
            .is_some_and(|account| ancestors.contains(account))
            || context.account_scope().is_some_and(|scope| {
                !scope
                    .directory()
                    .providers_with_accounts()
                    .contains(request.candidate().provider())
            })
        {
            return ProviderBoundary::Result(Box::new(Err(ProviderError::new(
                ProviderErrorKind::NoEligibleAccount,
                UpstreamSendState::NotSent,
            ))));
        }
    }
    let authority = context.nested_context().cloned();
    let scope = context.account_scope().cloned();
    let required = context.required_account().cloned();
    let excluded = context.excluded_accounts().clone();
    let candidate_provider = request.candidate().provider().clone();
    let account_changed = async move {
        let mut changes = changes;
        loop {
            match changes.take() {
                Some(changes) => changes.cancelled().await,
                None => futures::future::pending::<()>().await,
            }
            let (accounts, next) = authority.as_ref().map_or_else(
                || (BTreeSet::new(), None),
                |context| context.ancestor_account_snapshot(),
            );
            if accounts.iter().any(|account| {
                required.as_ref() == Some(account)
                    || (!excluded.contains(account)
                        && scope.as_ref().is_some_and(|scope| {
                            scope.allows(account)
                                && scope.directory().account(account).is_some_and(|facts| {
                                    facts.provider_kind() == &candidate_provider
                                })
                        }))
            }) {
                return;
            }
            changes = next;
        }
    }
    .fuse();
    let execution = provider.execute(request, context).fuse();
    let cancelled = cancellation.cancelled().fuse();
    let timeout = deadline.wait().fuse();
    pin_mut!(execution, cancelled, timeout, account_changed);
    select_biased! {
        _ = cancelled => ProviderBoundary::Cancelled,
        _ = timeout => ProviderBoundary::Deadline,
        result = execution => ProviderBoundary::Result(Box::new(result)),
        _ = account_changed => ProviderBoundary::Result(Box::new(Err(ProviderError::new(ProviderErrorKind::NoEligibleAccount, UpstreamSendState::NotSent)))),
    }
}

fn initial_continuation_attempt(
    operation: &Operation,
    plan: &RoutingPlan,
    continuation: Option<&ContinuationBinding>,
) -> ContinuationAttempt {
    match continuation {
        None => ContinuationAttempt::None,
        Some(ContinuationBinding::External(_))
            if plan.candidates().first().is_some_and(|candidate| {
                operation
                    .provider_session_state(candidate.provider().as_str())
                    .is_some()
            }) =>
        {
            ContinuationAttempt::ReplayAny
        }
        Some(_) => ContinuationAttempt::Native,
    }
}

fn provider_engine_error(error: ProviderError) -> EngineError {
    if error.kind() == ProviderErrorKind::Cancelled {
        EngineError::Cancelled
    } else {
        EngineError::Provider(error)
    }
}

fn provider_proved_replay_safe(error: &ProviderError) -> bool {
    error.send_state() == UpstreamSendState::NotSent
        || (error.send_state() != UpstreamSendState::Ambiguous && error.replay_is_safe())
}

/// 发送状态合并档位：`Sent` > `Ambiguous` > `NotSent`。
/// 只要任一 attempt 达到过高档，请求整体就不允许回落到低档。
const fn escalate_send_state(a: UpstreamSendState, b: UpstreamSendState) -> UpstreamSendState {
    match (a, b) {
        (UpstreamSendState::Sent, _) | (_, UpstreamSendState::Sent) => UpstreamSendState::Sent,
        (UpstreamSendState::Ambiguous, _) | (_, UpstreamSendState::Ambiguous) => {
            UpstreamSendState::Ambiguous
        }
        (UpstreamSendState::NotSent, UpstreamSendState::NotSent) => UpstreamSendState::NotSent,
    }
}

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn record_trace_error(trace: &TraceContext, error: &ProviderError) {
    trace.record("attempt.failed", json!({
        "kind": error.kind().as_str(), "sendState": format!("{:?}", error.send_state()),
        "diagnostic": error.diagnostic().map(|diagnostic| json!({
            "stage": diagnostic.stage(), "code": diagnostic.code(), "message": diagnostic.as_str(),
        })),
        "upstreamStatus": error.upstream_status(),
        "upstreamCode": error.upstream_code().map(|code| code.as_str()),
        "rawError": error.raw_upstream_error().map(|raw| {
            let value = serde_json::from_str(raw.as_str()).unwrap_or_else(|_| json!(raw.as_str()));
            crate::diagnostics::diagnostic_json(&value)
        }),
    }));
}
