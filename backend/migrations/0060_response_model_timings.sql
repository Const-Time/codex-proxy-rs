-- 只保存明确上报的毫秒数，历史请求保留 NULL。
alter table model_requests add column upstream_timings_json jsonb;
alter table model_requests add constraint model_requests_upstream_timings_ck check (
    upstream_timings_json is null or (
        jsonb_typeof(upstream_timings_json) = 'object'
        and octet_length(upstream_timings_json::text) <= 1024
        and upstream_timings_json - array['upstreamApiOverheadMs', 'upstreamEngineMs', 'upstreamModelTtftMs', 'upstreamModelGenerationMs', 'upstreamPreVisibleInferenceMs']::text[] = '{}'::jsonb
        and not jsonb_path_exists(upstream_timings_json, '$.* ? (@.type() != "number" || @ < 0 || @ >= 9223372036854775807)')
    )
) not valid;
