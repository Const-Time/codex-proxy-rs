//! 按响应分别归属模型生成阶段和首次可见输出前的推理时间

use serde::Deserialize;
use serde_json::Value;

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct ResponseTimingMetrics {
    pub upstream_api_overhead_ms: Option<f64>,
    pub upstream_engine_ms: Option<f64>,
    pub upstream_model_ttft_ms: Option<f64>,
    pub upstream_model_generation_ms: Option<f64>,
    pub upstream_pre_visible_inference_ms: Option<f64>,
}

impl ResponseTimingMetrics {
    pub(crate) fn from_event(value: &Value) -> Self {
        let Some(metrics) = value.get("timing_metrics") else {
            return Self::default();
        };
        let valid_milliseconds =
            |value: &f64| value.is_finite() && *value >= 0.0 && *value < i64::MAX as f64;
        let milliseconds =
            |source: &Value, key: &str| source.get(key)?.as_f64().filter(valid_milliseconds);
        if let Some(path) = metrics.get("critical_path") {
            // 外层 logical_turn 可累计多次响应与工具等待，只取完整的当前响应阶段
            if path.get("scope").and_then(Value::as_str) != Some("response")
                || path.get("coverage").and_then(Value::as_str) != Some("complete")
                || path.get("boundary_type").and_then(Value::as_str)
                    != Some("actionable_output_item_done")
            {
                return Self::default();
            }
            // API 开销由推理前与其他处理构成，缺少任一分项时不能按零补齐
            let overhead = milliseconds(path, "responses_pre_inference_ms")
                .zip(milliseconds(path, "responses_other_ms"))
                .map(|(before, other)| before + other)
                .filter(valid_milliseconds);
            return Self {
                upstream_api_overhead_ms: overhead,
                upstream_engine_ms: milliseconds(path, "engine_wall_ms"),
                ..Self::default()
            };
        }
        // 直接返回的专项指标保留原口径，明确标为整轮累计的值不能归入单次请求
        if metrics
            .get("timing_scope")
            .is_some_and(|scope| scope.as_str() != Some("response"))
        {
            return Self::default();
        }
        Self {
            upstream_api_overhead_ms: milliseconds(
                metrics,
                "responses_duration_excl_engine_and_client_tool_time_ms",
            ),
            upstream_engine_ms: milliseconds(metrics, "engine_service_total_ms"),
            ..Self::default()
        }
    }

    pub(crate) fn merge(&mut self, incoming: Self) {
        if incoming.upstream_api_overhead_ms.is_some() {
            self.upstream_api_overhead_ms = incoming.upstream_api_overhead_ms;
        }
        if incoming.upstream_engine_ms.is_some() {
            self.upstream_engine_ms = incoming.upstream_engine_ms;
        }
    }
}

// 同一口径多次上报时无法确定来源，不能用最后一帧覆盖
#[derive(Default)]
enum Measurement<T> {
    #[default]
    Missing,
    Single(T),
    Ambiguous,
}

impl<T> Measurement<T> {
    fn record(&mut self, value: T) {
        *self = match self {
            Self::Missing => Self::Single(value),
            _ => Self::Ambiguous,
        };
    }
}

#[derive(Default)]
pub(crate) struct ModelTimingTracker {
    created: u32,
    model: Measurement<(f64, f64)>,
    pre_visible: Measurement<f64>,
}

impl ModelTimingTracker {
    pub(crate) fn created(&mut self) {
        self.created = self.created.saturating_add(1);
    }

    // 调用方已校验所有出现的响应 ID，模型指标还要求计时信封自身携带 ID
    pub(crate) fn observe(&mut self, metrics: &Value) {
        if metrics
            .get("response_id")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
        {
            return;
        }
        if let Some(pair) = metrics.get("critical_path").and_then(model_durations) {
            self.model.record(pair);
        }
        if let Some(ms) = metrics
            .get("pre_visible_inference")
            .and_then(pre_visible_inference)
        {
            self.pre_visible.record(ms);
        }
    }

    pub(crate) fn complete(&self, metrics: &mut ResponseTimingMetrics) {
        if self.created == 1
            && let Measurement::Single((ttft, generation)) = self.model
        {
            metrics.upstream_model_ttft_ms = Some(ttft);
            metrics.upstream_model_generation_ms = Some(generation);
        }
        if let Measurement::Single(ms) = self.pre_visible {
            metrics.upstream_pre_visible_inference_ms = Some(ms);
        }
    }
}

fn valid_ms(ms: f64) -> bool {
    (0.0..i64::MAX as f64).contains(&ms)
}

fn model_durations(path: &Value) -> Option<(f64, f64)> {
    // 这里的引擎区间独立于 harness 的可操作输出边界
    if path.get("scope")?.as_str()? != "response" || path.get("num_engine_calls")?.as_u64()? != 1 {
        return None;
    }
    let total = path.get("engine_iapi_total_ms")?.as_f64()?;
    let generation = path.get("sampling_and_stream_total_ms")?.as_f64()?;
    (valid_ms(total) && (0.0..=total).contains(&generation))
        .then_some((total - generation, generation))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PreVisibleInference<'a> {
    version: u32,
    complete: bool,
    boundary: &'a str,
    #[serde(alias = "num_engine_calls")]
    num_engine_calls: u32,
    #[serde(alias = "engine_service_ttft_ms")]
    engine_service_ttft_ms: f64,
    #[serde(alias = "engine_service_sampling_ms")]
    engine_service_sampling_ms: f64,
}

fn pre_visible_inference(value: &Value) -> Option<f64> {
    let timing = PreVisibleInference::deserialize(value).ok()?;
    let ttft = timing.engine_service_ttft_ms;
    let sampling = timing.engine_service_sampling_ms;
    // response_end 表示没有可见文本或拒绝，不能当作首个可见输出
    (timing.version == 1
        && timing.complete
        && timing.boundary == "first_output_text_or_refusal"
        && timing.num_engine_calls > 0
        && valid_ms(ttft)
        && valid_ms(sampling)
        && valid_ms(ttft + sampling))
    .then_some(ttft + sampling)
}
