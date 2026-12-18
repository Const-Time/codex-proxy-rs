//! OpenAI wire adapter 到 Core 执行用例的唯一映射。

use std::net::IpAddr;
use std::sync::Arc;

use gateway_core::engine::continuation::PreviousResponseId;
use gateway_core::engine::execution::{
    AuthenticatedClient, ClientAuthenticationError, ClientTransport, ExecutionRequestMetadata,
    ExecutionService, PreparedExecutionRequest, PreparedRootExecution, StartExecution,
    StartProviderExecution, StartedExecution,
};
use gateway_core::error::{GatewayError, GatewayErrorKind};
use gateway_core::lifecycle::{ConnectionDraining, ConnectionGuard, ConnectionLifecycle};
use gateway_core::routing::{ProviderCatalogUnavailable, PublicModelDescriptor, PublicModelId};
use uuid::Uuid;

use super::auth::ClientApiKeyAuthError;
use super::responses::{ContinuationIntent, DecodedResponsesRequest};

/// OpenAI HTTP/WS adapter 共享的 Core 与连接生命周期能力。
#[derive(Clone)]
pub(crate) struct OpenAiService {
    pub(crate) ingress: Arc<super::ingress::IngressBudget>,
    administration: Option<gateway_admin::AdminServices>,
    execution: Arc<dyn ExecutionService>,
    lifecycle: Arc<dyn ConnectionLifecycle>,
}

impl OpenAiService {
    #[must_use]
    pub(crate) fn new(
        execution: Arc<dyn ExecutionService>,
        lifecycle: Arc<dyn ConnectionLifecycle>,
    ) -> Self {
        Self {
            ingress: Arc::new(super::ingress::IngressBudget::new(&Default::default())),
            administration: None,
            execution,
            lifecycle,
        }
    }

    pub(crate) fn with_administration(
        mut self,
        administration: gateway_admin::AdminServices,
    ) -> Self {
        self.administration = Some(administration);
        self
    }
    pub(crate) fn with_ingress(mut self, config: &super::ingress::IngressConfig) -> Self {
        self.ingress = Arc::new(super::ingress::IngressBudget::new(config));
        self
    }
    pub(crate) async fn authenticate_ingress(
        &self,
        authorization: &str,
        builtin: Option<&str>,
    ) -> Result<AuthenticatedClient, ClientApiKeyAuthError> {
        use gateway_admin::model::plugins::PluginAuthenticationDecision;
        if let Some(plugins) = self.administration.as_ref().and_then(|a| a.plugins().ok()) {
            let origin = crate::middleware::current()
                .map(|origin| {
                    origin.context.service_context().map(|context| {
                        gateway_core::engine::middleware::service::Origin {
                            context,
                            factory: match &origin.context.model_parent {
                                Some(parent) => parent.service_factory(),
                                None => origin.registry.service_factory(),
                            },
                        }
                    })
                })
                .transpose()
                .map_err(|_| ClientApiKeyAuthError::RuntimeUnavailable)?;
            let decision = plugins
                .authenticate(authorization.to_owned(), origin)
                .await
                .map_err(|_| ClientApiKeyAuthError::RuntimeUnavailable)?;
            let client = match decision {
                PluginAuthenticationDecision::Authenticated { key, access } => self
                    .execution
                    .authenticate_bound_key(&key, access.cancellation())
                    .map_err(map_authentication_error),
                PluginAuthenticationDecision::Builtin { access } => self
                    .execution
                    .authenticate_revocable(
                        builtin.ok_or(ClientApiKeyAuthError::InvalidKeyFormat)?,
                        access.cancellation(),
                    )
                    .map_err(map_authentication_error),
                PluginAuthenticationDecision::Rejected => Err(ClientApiKeyAuthError::InvalidKey),
            }?;
            return self.bind_model_catalog(client);
        }
        self.authenticate(builtin.ok_or(ClientApiKeyAuthError::InvalidKeyFormat)?)
    }
    pub(crate) fn authenticate(
        &self,
        plaintext: &str,
    ) -> Result<AuthenticatedClient, ClientApiKeyAuthError> {
        let client = self
            .execution
            .authenticate(plaintext)
            .map_err(map_authentication_error)?;
        self.bind_model_catalog(client)
    }

    pub(crate) fn authenticate_read_only(
        &self,
        plaintext: &str,
    ) -> Result<AuthenticatedClient, ClientApiKeyAuthError> {
        self.execution
            .authenticate_read_only(plaintext)
            .map_err(map_authentication_error)
    }

    fn bind_model_catalog(
        &self,
        client: AuthenticatedClient,
    ) -> Result<AuthenticatedClient, ClientApiKeyAuthError> {
        match self.middleware_registry() {
            Some(registry) => client
                .with_model_catalog(
                    registry
                        .model_catalog()
                        .map_err(|_| ClientApiKeyAuthError::RuntimeUnavailable)?,
                )
                .map_err(map_authentication_error),
            None => Ok(client),
        }
    }

    pub(crate) fn client_access(
        &self,
        client: &AuthenticatedClient,
    ) -> Option<gateway_core::runtime::ClientAccessGuard> {
        self.execution.client_access(client)
    }
    pub(crate) fn public_models(&self, client: &AuthenticatedClient) -> Vec<String> {
        self.execution
            .public_models(client)
            .into_iter()
            .map(|model| model.as_str().to_owned())
            .collect()
    }

    pub(crate) async fn client_model_catalog(
        &self,
        client: &AuthenticatedClient,
        client_version: &str,
    ) -> Result<Vec<PublicModelDescriptor>, ProviderCatalogUnavailable> {
        let access = self.client_access(client).or_else(|| client.bound_access());
        let cancellation = access
            .as_ref()
            .map(|access| access.cancellation())
            .unwrap_or_default();
        tokio::select! {
            biased;
            () = cancellation.cancelled() => Err(ProviderCatalogUnavailable),
            result = self.execution.client_model_catalog(client, "codex", client_version) => {
                if cancellation.is_cancelled() { Err(ProviderCatalogUnavailable) } else { result }
            }
        }
    }

    pub(crate) fn contains_public_model(
        &self,
        client: &AuthenticatedClient,
        model: &PublicModelId,
    ) -> bool {
        self.execution.contains_public_model(client, model)
    }

    pub(crate) async fn start_response(
        &self,
        client: AuthenticatedClient,
        request: DecodedResponsesRequest,
        transport: ClientTransport,
        endpoint: &'static str,
    ) -> Result<StartedExecution, GatewayError> {
        let request = response_execution_request(request, transport, endpoint)?;
        let execution = Arc::clone(&self.execution);
        super::execution::start(async move {
            execution
                .start(StartExecution {
                    client,
                    public_model: request.public_model,
                    operation: request.operation,
                    metadata: request.metadata,
                })
                .await
        })
        .await
    }
    pub(crate) fn middleware_registry(
        &self,
    ) -> Option<gateway_admin::plugins::middleware::PluginMiddlewareRegistry> {
        if let Some(origin) = crate::middleware::current() {
            return Some(origin.registry);
        }
        self.administration
            .as_ref()?
            .plugins()
            .ok()?
            .middleware_registry()
    }
    pub(crate) fn prepare_execution(
        &self,
        client: AuthenticatedClient,
    ) -> Result<PreparedRootExecution, GatewayError> {
        let origin = crate::middleware::current();
        let mut prepared = match &origin {
            Some(origin) => self
                .execution
                .prepare_http_execution(client, origin.context.clone())?,
            None => self.execution.prepare_execution(client)?,
        };
        if let Some(origin) = origin {
            prepared = prepared.with_http_dispatcher(origin.dispatcher.clone());
            if let Some(settings) = origin.settings {
                if settings.execution_values().is_some() && origin.context.model_parent.is_none() {
                    return Err(GatewayError::new(
                        GatewayErrorKind::InvalidRequest,
                        "HTTP settings cannot replace Key execution authority",
                    ));
                }
                let settings = settings
                    .rebase(prepared.client().snapshot().clone())
                    .map_err(|_| {
                        GatewayError::new(
                            GatewayErrorKind::InvalidRequest,
                            "HTTP runtime settings are invalid",
                        )
                    })?
                    .with_execution(
                        prepared.client().policy(),
                        prepared
                            .settings()
                            .execution_values()
                            .and_then(|settings| settings.timeout_ms),
                    );
                prepared = prepared.with_settings(settings)?;
            }
            prepared = prepared.with_revocation(origin.context.cancellation);
        }
        Ok(prepared)
    }
    pub(crate) async fn start_prepared_response(
        &self,
        prepared: PreparedRootExecution,
        request: DecodedResponsesRequest,
        transport: ClientTransport,
        endpoint: &'static str,
    ) -> Result<StartedExecution, GatewayError> {
        let request = response_execution_request(request, transport, endpoint)?;
        let execution = Arc::clone(&self.execution);
        super::execution::start(async move { execution.start_prepared(prepared, request).await })
            .await
    }

    pub(in crate::openai) async fn record_response_rejection(
        &self,
        prepared: &PreparedRootExecution,
        request: &DecodedResponsesRequest,
        transport: ClientTransport,
        endpoint: &'static str,
        error: &GatewayError,
    ) {
        self.record_entry_rejection(
            prepared,
            PublicModelId::from_client_wire(request.metadata().requested_model()).ok(),
            response_execution_metadata(request, transport, endpoint),
            error,
        )
        .await;
    }

    pub(in crate::openai) async fn record_provider_endpoint_rejection(
        &self,
        prepared: &PreparedRootExecution,
        client_ip: Option<IpAddr>,
        user_agent: Option<String>,
        endpoint: &'static str,
        error: &GatewayError,
    ) {
        self.record_entry_rejection(
            prepared,
            None,
            provider_endpoint_metadata(client_ip, user_agent, endpoint),
            error,
        )
        .await;
    }

    async fn record_entry_rejection(
        &self,
        prepared: &PreparedRootExecution,
        requested_model: Option<PublicModelId>,
        metadata: ExecutionRequestMetadata,
        error: &GatewayError,
    ) {
        let policy = prepared.client().policy();
        self.execution
            .record_entry_rejection(gateway_core::engine::EntryRejection {
                request_id: prepared.request_id().clone(),
                client_key_id: policy.key_id().clone(),
                metadata,
                requested_model,
                routing_group_refs: policy
                    .account_scope()
                    .routing_snapshot()
                    .groups_snapshot()
                    .iter()
                    .map(|group| group.id().as_str().to_owned())
                    .collect(),
                error: error.clone(),
                latency: prepared.started_at().elapsed().unwrap_or_default(),
            })
            .await;
    }

    pub(crate) async fn start_prepared_provider_endpoint(
        &self,
        prepared: PreparedRootExecution,
        operation: gateway_core::operation::Operation,
        client_ip: Option<IpAddr>,
        user_agent: Option<String>,
        endpoint: &'static str,
    ) -> Result<StartedExecution, GatewayError> {
        let provider = gateway_core::routing::ProviderKind::new("openai").map_err(|_| {
            GatewayError::new(
                GatewayErrorKind::Internal,
                "OpenAI provider identifier is invalid",
            )
        })?;
        let mut metadata = provider_endpoint_metadata(client_ip, user_agent, endpoint);
        if super::middleware::raw::image_stream(&operation) {
            metadata.stream = true;
            metadata.transport = ClientTransport::HttpSse;
        }
        let execution = Arc::clone(&self.execution);
        super::execution::start(async move {
            execution
                .start_prepared_provider_endpoint(prepared, provider, operation, metadata)
                .await
        })
        .await
    }

    pub(crate) async fn start_provider_endpoint(
        &self,
        client: AuthenticatedClient,
        operation: gateway_core::operation::Operation,
        client_ip: Option<IpAddr>,
        user_agent: Option<String>,
        endpoint: &'static str,
    ) -> Result<StartedExecution, GatewayError> {
        let provider = gateway_core::routing::ProviderKind::new("openai").map_err(|_| {
            GatewayError::new(
                GatewayErrorKind::Internal,
                "OpenAI provider identifier is invalid",
            )
        })?;
        let mut metadata = provider_endpoint_metadata(client_ip, user_agent, endpoint);
        if super::middleware::raw::image_stream(&operation) {
            metadata.stream = true;
            metadata.transport = ClientTransport::HttpSse;
        }
        let execution = Arc::clone(&self.execution);
        super::execution::start(async move {
            execution
                .start_provider_endpoint(StartProviderExecution {
                    client,
                    provider,
                    operation,
                    metadata,
                })
                .await
        })
        .await
    }

    pub(crate) fn try_register_connection(
        &self,
    ) -> Result<Box<dyn ConnectionGuard>, ConnectionDraining> {
        self.lifecycle.try_register()
    }

    #[must_use]
    pub(crate) fn lifecycle(&self) -> Arc<dyn ConnectionLifecycle> {
        Arc::clone(&self.lifecycle)
    }

    #[must_use]
    pub(crate) fn next_request_id(&self) -> String {
        format!("req_{}", Uuid::now_v7().simple())
    }
}

const fn map_authentication_error(error: ClientAuthenticationError) -> ClientApiKeyAuthError {
    match error {
        ClientAuthenticationError::InvalidKey => ClientApiKeyAuthError::InvalidKey,
        ClientAuthenticationError::SnapshotUnavailable => ClientApiKeyAuthError::RuntimeUnavailable,
    }
}

fn response_execution_request(
    request: DecodedResponsesRequest,
    transport: ClientTransport,
    endpoint: &'static str,
) -> Result<PreparedExecutionRequest, GatewayError> {
    let public_model = PublicModelId::from_client_wire(request.metadata().requested_model())
        .map_err(|_| {
            GatewayError::new(
                GatewayErrorKind::ModelNotFound,
                "requested model was not found",
            )
        })?;
    let metadata = response_execution_metadata(&request, transport, endpoint);
    let (operation, _) = request.into_parts();
    Ok(PreparedExecutionRequest {
        public_model,
        operation,
        metadata,
    })
}

fn response_execution_metadata(
    request: &DecodedResponsesRequest,
    transport: ClientTransport,
    endpoint: &'static str,
) -> ExecutionRequestMetadata {
    let metadata = request.metadata();
    let previous_response_id = match metadata.continuation() {
        ContinuationIntent::None => None,
        ContinuationIntent::PreviousResponseId(value) => {
            Some(PreviousResponseId::new(value.clone()))
        }
    };
    ExecutionRequestMetadata {
        protocol: request.protocol().to_owned(),
        endpoint: endpoint.into(),
        transport,
        stream: metadata.stream(),
        client_ip: metadata.client_ip(),
        user_agent: metadata.user_agent().map(str::to_owned),
        previous_response_id,
    }
}

fn provider_endpoint_metadata(
    client_ip: Option<IpAddr>,
    user_agent: Option<String>,
    endpoint: &str,
) -> ExecutionRequestMetadata {
    ExecutionRequestMetadata {
        protocol: "openai".into(),
        endpoint: endpoint.into(),
        transport: ClientTransport::HttpJson,
        stream: false,
        client_ip,
        user_agent,
        previous_response_id: None,
    }
}
