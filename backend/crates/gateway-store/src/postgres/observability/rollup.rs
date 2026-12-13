//! Incremental additive statistics. Percentiles deliberately remain exact raw queries.
use super::*;

const DIMENSIONS: &str = "user_id, client_api_key_ref, routing_group_refs, provider_account_ref,
    operation, provider_kind, requested_model_id, upstream_model_id, outcome,
    client_status_code, upstream_status_code, client_transport, upstream_transport";
const EPOCH: &str = "timestamptz '1970-01-01 00:00:00+00'";

#[derive(Clone)]
pub struct PgUsageRollupRepository {
    pool: PgPool,
}
impl PgUsageRollupRepository {
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// One bounded transaction per hour, never a full-table materialized-view refresh.
    /// Writers racing the dirty-row deletion reinsert it after this transaction commits.
    pub async fn refresh_batch(&self, now: DateTime<Utc>) -> StoreResult<usize> {
        let cutoff = DateTime::from_timestamp(now.timestamp().div_euclid(3600) * 3600 - 3600, 0)
            .ok_or_else(|| invalid("rollup cutoff outside supported timestamps"))?;
        let mut refreshed = 0;
        for _ in 0..12 {
            let mut tx = self
                .pool
                .begin()
                .await
                .map_err(|_| postgres_unavailable("begin usage rollup"))?;
            sqlx::query("set local statement_timeout = '5s'")
                .execute(&mut *tx)
                .await
                .map_err(|_| postgres_unavailable("bound usage rollup"))?;
            // The cursor lock serializes initial backfill and late corrections across workers.
            let Some(cursor): Option<DateTime<Utc>> = sqlx::query_scalar(
                "select next_hour from usage_hourly_cursor where singleton for update skip locked",
            )
            .fetch_optional(&mut *tx)
            .await
            .map_err(|_| postgres_unavailable("lock usage rollup cursor"))?
            else {
                break;
            };
            // Consume only the exact marker we could lock. When the initial
            // backfill cursor meets a busy marker, the writer keeps its replay.
            let dirty: Option<DateTime<Utc>> = sqlx::query_scalar(
                "delete from usage_hourly_dirty
                  where bucket_start = (select bucket_start from usage_hourly_dirty
                                        where bucket_start < $1 order by bucket_start
                                        limit 1 for update skip locked)
                  returning bucket_start",
            )
            .bind(cutoff)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|_| postgres_unavailable("consume dirty usage hour"))?;
            let Some(hour) = dirty.or((cursor < cutoff).then_some(cursor)) else {
                break;
            };
            sqlx::query(
                "insert into usage_hourly_covered(bucket_start) values ($1) on conflict do nothing",
            )
            .bind(hour)
            .execute(&mut *tx)
            .await
            .map_err(|_| postgres_unavailable("cover usage hour"))?;
            sqlx::query("delete from usage_hourly_stats where bucket_start = $1")
                .bind(hour)
                .execute(&mut *tx)
                .await
                .map_err(|_| postgres_unavailable("replace usage hour"))?;
            let dimensions = DIMENSIONS
                .split(',')
                .map(|s| format!("mr.{}", s.trim()))
                .collect::<Vec<_>>()
                .join(", ");
            let mut query = QueryBuilder::<Postgres>::new(format!("insert into usage_hourly_stats
                (bucket_start, {DIMENSIONS}, request_count, success_count, input_tokens, output_tokens,
                 cached_tokens, cache_write_tokens, total_tokens, latency_sum, latency_count, billing_usd, usage_billing_usd, group_billing_usd)
                select "));
            query.push_bind(hour).push(format!(", {dimensions}, {} from model_requests mr
                left join user_group_charge_events charge on charge.request_id = mr.id where mr.started_at >= ", aggregates()));
            query
                .push_bind(hour)
                .push(" and mr.started_at < ")
                .push_bind(hour + TimeDelta::hours(1));
            query.push(format!(" group by {dimensions}"));
            query
                .build()
                .execute(&mut *tx)
                .await
                .map_err(|_| postgres_unavailable("aggregate usage hour"))?;
            if hour == cursor {
                sqlx::query("update usage_hourly_cursor set next_hour = $1 where singleton")
                    .bind(hour + TimeDelta::hours(1))
                    .execute(&mut *tx)
                    .await
                    .map_err(|_| postgres_unavailable("advance usage rollup"))?;
            }
            tx.commit()
                .await
                .map_err(|_| postgres_unavailable("commit usage rollup"))?;
            refreshed += 1;
        }
        Ok(refreshed)
    }
}

fn aggregates() -> String {
    let group_fact = completed_usage_fact_predicate("mr");
    let fact = format!(
        "({}) and mr.recovered_at is null",
        completed_usage_fact_predicate("mr")
    );
    format!("count(*) filter (where mr.recovered_at is null)::bigint as request_count,
        count(*) filter (where mr.recovered_at is null and mr.outcome='succeeded')::bigint as success_count,
        coalesce(sum(mr.input_tokens) filter (where {fact}),0)::bigint as input_tokens,
        coalesce(sum(mr.output_tokens) filter (where {fact}),0)::bigint as output_tokens,
        coalesce(sum(mr.cached_tokens) filter (where {fact}),0)::bigint as cached_tokens,
        coalesce(sum(mr.cache_write_tokens) filter (where {fact}),0)::bigint as cache_write_tokens,
        coalesce(sum(mr.total_tokens) filter (where {fact}),0)::bigint as total_tokens,
        coalesce(sum(mr.latency_ms) filter (where {fact}),0)::bigint as latency_sum,
        count(mr.latency_ms) filter (where {fact})::bigint as latency_count,
        coalesce(sum(coalesce(charge.amount_usd, case when mr.cost_currency='USD' then mr.billed_cost_amount end)),0) as billing_usd,
        sum(mr.billed_cost_amount) filter (where {fact} and mr.cost_currency='USD') as usage_billing_usd,
        coalesce(sum(mr.billed_cost_amount) filter (where {group_fact} and mr.cost_currency='USD' and mr.cost_amount is not null),0) as group_billing_usd")
}

/// A clean, fully covered hour can replace raw rows. Partition its complement into
/// contiguous half-open ranges so initial backfill still scans the raw range once.
/// Both sides of the union must use the same statement snapshot.
pub(super) fn push_ranges(query: &mut QueryBuilder<Postgres>) {
    query.push(format!(", covered as (
        select h.bucket_start from usage_hourly_covered h cross join bounds b
        where h.bucket_start >= b.first and h.bucket_start + interval '1 hour' <= b.last
          and h.bucket_start < date_bin(interval '1 hour', now(), {EPOCH}) - interval '1 hour'
          and not exists(select 1 from usage_hourly_dirty d where d.bucket_start=h.bucket_start)
    ), raw_ranges as (
        select first, last from (
            select lag(boundary + interval '1 hour', 1, b.first) over (order by boundary) as first,
                   boundary as last
              from (select bucket_start as boundary from covered union all select last from bounds) edges
              cross join bounds b
        ) gaps where first < last
    )"));
}

pub(super) async fn fetch_rollup_row(
    pool: &PgPool,
    query: &mut QueryBuilder<Postgres>,
) -> StoreResult<sqlx::postgres::PgRow> {
    // Estimated gap counts can trigger expensive JIT for a handful of rows.
    let mut tx = pool
        .begin()
        .await
        .map_err(|_| postgres_unavailable("begin hybrid usage query"))?;
    sqlx::query("set local jit = off")
        .execute(&mut *tx)
        .await
        .map_err(|_| postgres_unavailable("plan hybrid usage query"))?;
    let row = query
        .build()
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| postgres_unavailable("read hybrid usage query"))?;
    tx.commit()
        .await
        .map_err(|_| postgres_unavailable("complete hybrid usage query"))?;
    Ok(row)
}

pub(crate) async fn card_summary(
    pool: &PgPool,
    range: ObservabilityRange,
    filter: &UsageRecordFilter,
) -> StoreResult<Option<UsageCardSummary>> {
    // Request-specific/search/attempt filters need raw evidence. Short windows do not benefit.
    if range.end - range.start < TimeDelta::hours(2)
        || range.end - range.start > TimeDelta::days(366)
        || filter.request_id.is_some()
        || filter.attempt_index.is_some()
        || filter.response_id.is_some()
        || filter.upstream_request_id.is_some()
        || filter.search.is_some()
    {
        return Ok(None);
    }
    let covered: bool = sqlx::query_scalar("select exists(select 1 from usage_hourly_covered where bucket_start >= $1 and bucket_start + interval '1 hour' <= $2)")
        .bind(range.start).bind(range.end).fetch_one(pool).await.map_err(|_| postgres_unavailable("check usage rollup coverage"))?;
    if !covered {
        return Ok(None);
    }
    let mut query = QueryBuilder::<Postgres>::new("with bounds as (select ");
    query
        .push_bind(range.start)
        .push("::timestamptz as first, ")
        .push_bind(range.end)
        .push("::timestamptz as last)");
    push_ranges(&mut query);
    query.push(", rows as (select mr.request_count, mr.success_count, mr.input_tokens, mr.output_tokens, mr.cached_tokens,
            mr.cache_write_tokens, mr.total_tokens, mr.latency_sum, mr.latency_count, mr.billing_usd, mr.usage_billing_usd, mr.group_billing_usd
        from usage_hourly_stats mr join covered c using(bucket_start) where true");
    push_usage_filter(&mut query, filter, "mr");
    query.push(format!(" union all select facts.* from raw_ranges r cross join lateral (
        select {} from model_requests mr left join user_group_charge_events charge on charge.request_id=mr.id
        where mr.started_at>=r.first and mr.started_at<r.last", aggregates()));
    push_usage_filter(&mut query, filter, "mr");
    query.push(") facts) select coalesce(sum(success_count),0)::bigint as success_count,
        coalesce(sum(input_tokens),0)::bigint as input_tokens, coalesce(sum(output_tokens),0)::bigint as output_tokens,
        coalesce(sum(cached_tokens),0)::bigint as cached_tokens, coalesce(sum(cache_write_tokens),0)::bigint as cache_write_tokens,
        coalesce(sum(total_tokens),0)::bigint as total_tokens, coalesce(sum(latency_sum),0)::bigint as latency_sum,
        coalesce(sum(latency_count),0)::bigint as latency_count, coalesce(sum(billing_usd),0)::text as amount from rows");
    let row = fetch_rollup_row(pool, &mut query).await?;
    let count = unsigned(&row, "latency_count")?;
    Ok(Some(UsageCardSummary {
        total_cost_usd: DecimalAmount::from_str(&get::<String>(&row, "amount")?)?,
        success_count: unsigned(&row, "success_count")?,
        input_tokens: unsigned(&row, "input_tokens")?,
        output_tokens: unsigned(&row, "output_tokens")?,
        cached_tokens: unsigned(&row, "cached_tokens")?,
        cache_write_tokens: unsigned(&row, "cache_write_tokens")?,
        total_tokens: unsigned(&row, "total_tokens")?,
        average_latency_ms: unsigned(&row, "latency_sum")?.checked_div(count),
    }))
}
