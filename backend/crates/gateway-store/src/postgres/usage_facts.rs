//! `model_requests` 完成用量事实的 PostgreSQL 语义。

use sqlx::{Postgres, QueryBuilder};

/// 只把已完整交付给客户端、且存在用量证据的成功响应投影为用量事实。
///
/// `model_requests` 同时承担执行审计：包括上游已发送、但尚未收到首个事件就断开的
/// WebSocket 请求。这些失败仍必须留给 Ops Errors 和调度健康度分析，不能混入用量、
/// 成本、账号使用次数或请求明细。
/// Provider 原生端点也会写入执行审计；standalone search 没有模型、Token 或费用事实，
/// 因此不属于用量记录。图片端点由请求意图证明其用量语义，不依赖文本模型字段。
/// 客户端 WebSocket 的每个 `response.create` 没有独立 HTTP 状态码；成功终态与下游
/// 提交边界已足以证明交付，连接握手的 101 不能冒充单次请求状态。
/// OpenAI Provider 将 `generate=false` 归类为 `prewarm`：它只准备连接与上下文，
/// 即使响应带有模型和输入 Token，也不是推理用量；原始审计和费用事实仍保留。
pub(crate) fn completed_usage_fact_predicate(alias: &str) -> String {
    let evidence = usage_evidence_predicate(alias);
    format!(
        "{alias}.outcome = 'succeeded'
         and {alias}.downstream_committed_at is not null
         and ({alias}.provider_kind is distinct from 'openai'
              or {alias}.request_kind is distinct from 'prewarm')
         and (({alias}.client_transport = 'websocket' and {alias}.client_status_code is null)
              or {alias}.client_status_code between 200 and 399)
         and ({evidence})"
    )
}

fn usage_evidence_predicate(alias: &str) -> String {
    format!(
        "{alias}.requested_model_id is not null
         or {alias}.upstream_model_id is not null
         or {alias}.image_generation_requested
         or {alias}.input_tokens is not null
         or {alias}.output_tokens is not null
         or {alias}.cached_tokens is not null
         or {alias}.cache_write_tokens is not null
         or {alias}.reasoning_tokens is not null
         or {alias}.image_input_tokens is not null
         or {alias}.image_output_tokens is not null
         or {alias}.total_tokens is not null
         or {alias}.cost_amount is not null"
    )
}

pub(crate) fn push_completed_usage_fact_filter(query: &mut QueryBuilder<Postgres>, alias: &str) {
    query.push(format!(" and {}", completed_usage_fact_predicate(alias)));
}

/// 排除已由后续成功请求恢复的会话续接中间失败。
///
/// 原始请求审计仍保留该行；默认业务指标只把最终成功链视为一次结果。
pub(crate) fn push_unrecovered_request_filter(query: &mut QueryBuilder<Postgres>, alias: &str) {
    query.push(format!(" and {alias}.recovered_at is null"));
}

/// 账号排行和额度窗口都需要账号、模型、币种、模型与币种四种投影。
/// 先按最细粒度做一次累加，再对小计分组，避免在所有请求上重复四次聚合。
pub(super) enum AccountUsageScope {
    Directory,
    QuotaWindow,
}

pub(super) fn account_usage_rollups(scope: AccountUsageScope) -> String {
    let (dimensions, total_tokens) = match scope {
        AccountUsageScope::Directory => (
            "account_id",
            "sum(total_tokens) filter (where is_completed_usage)",
        ),
        // 额度窗口允许输入与输出合计兜底，账号排行保留原始 total_tokens 的空值语义。
        AccountUsageScope::QuotaWindow => (
            "account_id, window_key",
            "coalesce(sum(coalesce(total_tokens, coalesce(input_tokens, 0) + coalesce(output_tokens, 0)))
                 filter (where is_completed_usage), 0)",
        ),
    };
    format!(
        "by_model_currency as (
            select {dimensions}, model,
                case when is_completed_usage then currency end as cost_currency,
                count(request_id) filter (where is_completed_usage) as request_count,
                count(request_id) filter (where outcome = 'succeeded') as success_count,
                count(request_id) filter (where outcome = 'succeeded' or
                    (outcome in ('failed','incomplete') and (client_status_code is null or client_status_code not between 400 and 499))) as health_request_count,
                sum(input_tokens) filter (where is_completed_usage) as input_tokens,
                sum(output_tokens) filter (where is_completed_usage) as output_tokens,
                sum(cached_tokens) filter (where is_completed_usage) as cached_tokens,
                sum(cache_write_tokens) filter (where is_completed_usage) as cache_write_tokens,
                sum(reasoning_tokens) filter (where is_completed_usage) as reasoning_tokens,
                sum(image_input_tokens) filter (where is_completed_usage) as image_input_tokens,
                sum(image_output_tokens) filter (where is_completed_usage) as image_output_tokens,
                count(request_id) filter (where is_completed_usage and image_generation_succeeded is true) as image_request_count,
                count(request_id) filter (where is_completed_usage and image_generation_succeeded is false) as image_request_failed_count,
                {total_tokens} as total_tokens,
                count(request_id) filter (where is_completed_usage and cost_source = 'provider_reported') as provider_reported_count,
                count(request_id) filter (where is_completed_usage and cost_source = 'calculated') as calculated_count,
                count(request_id) filter (where is_completed_usage and cost_source = 'unavailable') as unavailable_count,
                max(started_at) filter (where is_completed_usage) as last_used_at,
                sum(cost_amount) filter (where is_completed_usage) as amount,
                sum(billed_cost_amount) filter (where is_completed_usage) as billed_amount
            from matched
            group by {dimensions}, model, cost_currency
         ), usage_totals as (
            select {dimensions}, model, cost_currency,
                grouping(model)::integer as model_grouping,
                grouping(cost_currency)::integer as currency_grouping,
                sum(request_count)::bigint as request_count,
                case when grouping(model) = 0 then sum(success_count)
                     else sum(request_count) end::bigint as success_count,
                sum(health_request_count)::bigint as health_request_count,
                sum(input_tokens)::bigint as input_tokens,
                sum(output_tokens)::bigint as output_tokens,
                sum(cached_tokens)::bigint as cached_tokens,
                sum(cache_write_tokens)::bigint as cache_write_tokens,
                sum(reasoning_tokens)::bigint as reasoning_tokens,
                sum(image_input_tokens)::bigint as image_input_tokens,
                sum(image_output_tokens)::bigint as image_output_tokens,
                sum(image_request_count)::bigint as image_request_count,
                sum(image_request_failed_count)::bigint as image_request_failed_count,
                sum(total_tokens)::bigint as total_tokens,
                sum(provider_reported_count)::bigint as provider_reported_count,
                sum(calculated_count)::bigint as calculated_count,
                sum(unavailable_count)::bigint as unavailable_count,
                max(last_used_at) as last_used_at,
                sum(amount)::text as amount, sum(billed_amount)::text as billed_amount
            from by_model_currency
            group by {dimensions}, grouping sets ((), (cost_currency), (model), (model, cost_currency))
         )"
    )
}
