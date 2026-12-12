//! `users` 与 `admin_audit_events` 的唯一 PostgreSQL owner。

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::{Executor, PgPool, Postgres, QueryBuilder, Transaction};

use crate::{Revision, StoreError, StoreResult, postgres_unavailable, require_nonempty};

const ENTITY: &str = "admin audit event";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdminAuditActorKind {
    AdminSession,
    AdminApiKey,
    Plugin,
    System,
    Anonymous,
}

impl AdminAuditActorKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AdminSession => "admin_session",
            Self::AdminApiKey => "admin_api_key",
            Self::Plugin => "plugin",
            Self::System => "system",
            Self::Anonymous => "anonymous",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdminAuditEvent {
    pub id: String,
    pub actor_kind: AdminAuditActorKind,
    pub actor_admin_user_id: Option<String>,
    pub actor_ref: String,
    pub admin_request_id: Option<String>,
    pub action: String,
    pub entity_kind: String,
    pub entity_ref: String,
    pub config_revision: Option<i64>,
    pub changed_fields: Vec<String>,
    pub created_at: DateTime<Utc>,
}

impl AdminAuditEvent {
    pub fn validate(&self) -> StoreResult<()> {
        require_nonempty(ENTITY, "id", &self.id)?;
        require_nonempty(ENTITY, "actor_ref", &self.actor_ref)?;
        if self.actor_kind == AdminAuditActorKind::Plugin {
            let valid = self
                .actor_ref
                .strip_prefix("plugin:")
                .and_then(|value| value.rsplit_once('@'))
                .is_some_and(|(id, revision)| {
                    !id.is_empty()
                        && id.len() <= 256
                        && id
                            .bytes()
                            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
                        && revision.parse::<std::num::NonZeroU64>().is_ok()
                        && revision.bytes().all(|c| c.is_ascii_digit())
                        && !revision.starts_with('0')
                });
            if self.actor_admin_user_id.is_some() || !valid {
                return Err(invalid("plugin audit identity is invalid"));
            }
        }
        require_nonempty(ENTITY, "action", &self.action)?;
        require_nonempty(ENTITY, "entity_kind", &self.entity_kind)?;
        require_nonempty(ENTITY, "entity_ref", &self.entity_ref)?;
        if self.config_revision.is_some_and(|revision| revision <= 0) {
            return Err(invalid("config_revision must be positive"));
        }
        if self.changed_fields.len() > 64
            || self
                .changed_fields
                .iter()
                .any(|field| field.trim().is_empty())
        {
            return Err(invalid(
                "changed_fields must contain at most 64 non-empty names",
            ));
        }
        Ok(())
    }
}

#[async_trait]
pub trait AdminSecurityAuditRepository: Send + Sync {
    async fn password_hash(&self, admin_user_id: &str) -> StoreResult<Option<String>>;

    async fn create_password_hash_if_absent(
        &self,
        admin_user_id: &str,
        password_hash: &str,
    ) -> StoreResult<bool>;

    async fn append_admin_audit_event(&self, event: AdminAuditEvent) -> StoreResult<()>;
}

#[derive(Clone)]
pub struct PgAdminSecurityAuditRepository {
    pub(crate) pool: PgPool,
}

impl PgAdminSecurityAuditRepository {
    #[must_use]
    pub const fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl AdminSecurityAuditRepository for PgAdminSecurityAuditRepository {
    async fn password_hash(&self, admin_user_id: &str) -> StoreResult<Option<String>> {
        require_nonempty("admin user", "id", admin_user_id)?;
        sqlx::query_scalar("select password_hash from users where id = $1")
            .bind(admin_user_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|_| postgres_unavailable("read admin password hash"))
    }

    async fn create_password_hash_if_absent(
        &self,
        admin_user_id: &str,
        password_hash: &str,
    ) -> StoreResult<bool> {
        require_nonempty("admin user", "id", admin_user_id)?;
        require_nonempty("admin user", "password_hash", password_hash)?;
        let result = sqlx::query(
            "insert into users (id, username, role, password_hash, created_at, updated_at)
             values ($1, $1, 'admin', $2, now(), now())
             on conflict (id) do nothing",
        )
        .bind(admin_user_id)
        .bind(password_hash)
        .execute(&self.pool)
        .await
        .map_err(|_| postgres_unavailable("create admin password hash"))?;
        Ok(result.rows_affected() == 1)
    }

    async fn append_admin_audit_event(&self, event: AdminAuditEvent) -> StoreResult<()> {
        insert_admin_audit_events(&self.pool, &[event]).await
    }
}

pub(crate) async fn append_admin_audit_event_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    event: AdminAuditEvent,
    revision: Revision,
) -> StoreResult<()> {
    append_admin_audit_events_in_transaction(transaction, vec![event], revision).await
}

pub(crate) async fn append_admin_audit_events_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    mut events: Vec<AdminAuditEvent>,
    revision: Revision,
) -> StoreResult<()> {
    let revision = i64::try_from(revision.get())
        .map_err(|_| invalid("config revision exceeds PostgreSQL bigint"))?;
    for event in &mut events {
        event.config_revision = Some(revision);
    }
    // Group deletion can cascade to more keys than fit in one bind set.
    for chunk in events.chunks(1000) {
        insert_admin_audit_events(&mut **transaction, chunk).await?;
    }
    Ok(())
}

pub(super) async fn insert_admin_audit_events<'e>(
    executor: impl Executor<'e, Database = Postgres>,
    events: &[AdminAuditEvent],
) -> StoreResult<()> {
    if events.is_empty() {
        return Ok(());
    }
    for event in events {
        event.validate()?;
    }
    let mut sql = QueryBuilder::<Postgres>::new(
        "insert into admin_audit_events (
            id, actor_kind, actor_admin_user_id, actor_ref, admin_request_id,
            action, entity_kind, entity_ref, config_revision, changed_fields, created_at
         ) ",
    );
    sql.push_values(events, |mut row, event| {
        row.push_bind(&event.id)
            .push_bind(event.actor_kind.as_str())
            .push_bind(&event.actor_admin_user_id)
            .push_bind(&event.actor_ref)
            .push_bind(&event.admin_request_id)
            .push_bind(&event.action)
            .push_bind(&event.entity_kind)
            .push_bind(&event.entity_ref)
            .push_bind(event.config_revision)
            .push_bind(&event.changed_fields)
            .push_bind(event.created_at);
    });
    sql.build()
        .persistent(events.len() == 1)
        .execute(executor)
        .await
        .map_err(|_| postgres_unavailable("append admin audit event"))?;
    Ok(())
}

/// Account transactions fence the actual installed generation before changing
/// configuration or credentials. The original plugin row remains the authority.
pub(crate) async fn lock_plugin_mutation_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    event: &AdminAuditEvent,
) -> StoreResult<()> {
    event.validate()?;
    if event.actor_kind != AdminAuditActorKind::Plugin {
        return Ok(());
    }
    let (instance_id, revision) = event
        .actor_ref
        .strip_prefix("plugin:")
        .and_then(|value| value.rsplit_once('@'))
        .ok_or_else(|| invalid("invalid plugin actor"))?;
    let revision = revision
        .parse::<std::num::NonZeroU64>()
        .map_err(|_| invalid("invalid plugin revision"))?;
    let scope = gateway_admin::model::plugins::PluginMutationScope {
        instance_id: instance_id.to_owned(),
        revision: revision.get(),
        actor: gateway_admin::model::MutationContext {
            actor: gateway_admin::model::MutationActor::Plugin {
                instance_id: instance_id.to_owned(),
                revision,
            },
            request_id: event.admin_request_id.clone().unwrap_or_default(),
        },
    };
    super::plugins::lock_plugin_resource(transaction, &scope)
        .await
        .map_err(|error| {
            if error.kind() == gateway_admin::ports::store::AdminStoreErrorKind::Conflict {
                StoreError::Conflict {
                    entity: "plugin instance",
                    id: instance_id.to_owned(),
                    kind: crate::ConflictKind::StaleRevision,
                }
            } else {
                postgres_unavailable("lock plugin credential generation")
            }
        })
}

fn invalid(message: &str) -> StoreError {
    StoreError::InvalidData {
        entity: ENTITY,
        message: message.to_owned(),
    }
}
