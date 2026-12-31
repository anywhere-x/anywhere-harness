//! SV-09. Fold only committed calls of this agent, never context estimates or inbox copies.
use super::{
    StoreError,
    commit::{
        RunRowKind,
        projection::{CommitPlan, FoldedRow},
    },
    journal,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// SV-09, SV-13. Both live estimates and final usage cover the full request,
/// including the wait for the first token. Round only the displayed result.
pub fn average_output_rate(tokens: u64, duration_ms: f64) -> Option<f64> {
    (duration_ms > 0. && duration_ms.is_finite())
        .then(|| (tokens as f64 * 10_000. / duration_ms).round() / 10.)
}

#[derive(Default, Serialize, Deserialize, PartialEq, Debug)]
pub(crate) struct Usage {
    prompt_tokens: Option<u64>,
    completion_tokens: Option<u64>,
    cached_tokens: Option<u64>,
}

impl Usage {
    fn add(&mut self, usage: &Value) {
        let add = |sum: &mut Option<u64>, n: &Value| {
            if let Some(n) = n.as_u64() {
                *sum = Some(sum.unwrap_or(0).saturating_add(n));
            }
        };
        add(&mut self.prompt_tokens, &usage["prompt_tokens"]);
        add(&mut self.completion_tokens, &usage["completion_tokens"]);
        if let Some(input) = usage["prompt_tokens"].as_u64() {
            add(
                &mut self.cached_tokens,
                &json!(usage["cached_tokens"].as_u64().unwrap_or(0).min(input)),
            );
        }
    }

    pub(crate) fn public(&self) -> Value {
        if self.prompt_tokens.is_none() && self.completion_tokens.is_none() {
            return Value::Null;
        }
        let mut out = json!(self);
        out["cache_hit_rate"] = json!(
            self.prompt_tokens
                .filter(|n| *n > 0)
                .zip(self.cached_tokens)
                .map(|(n, hits)| hits as f64 / n as f64)
        );
        out
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct LastCall {
    first_token_ms: Option<f64>,
    text_first_ms: Option<f64>,
    duration_ms: f64,
    tokens_per_s: Option<f64>,
    #[serde(flatten)]
    usage: Usage,
    cache_creation_tokens: Option<u64>,
}

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct ModelMetrics {
    run_id: String,
    run: Usage,
    pub(crate) session: Usage,
    pub(crate) last_call: Option<LastCall>,
}

/// Offline upgrade and archive restore both replay calls in agent sequence order.
/// Keep only counters per Run, never the prompt or response.
#[derive(Default)]
pub(crate) struct MetricHistory {
    pub(crate) metrics: ModelMetrics,
    pub(crate) runs: std::collections::HashMap<String, Value>,
}

impl MetricHistory {
    pub(crate) fn replay(&mut self, run: &str, content: &str) -> Result<(), StoreError> {
        self.metrics.replay(run, content)?;
        let usage = self.metrics.current(Some(run));
        if !usage.is_null() {
            self.runs.insert(run.to_owned(), usage);
        }
        Ok(())
    }
}

impl ModelMetrics {
    pub(crate) fn read(raw: Option<&str>) -> Result<Self, StoreError> {
        let mut metrics = raw.map(serde_json::from_str::<Self>)
            .transpose()
            .map_err(|_| StoreError::InconsistentState)?
            .unwrap_or_default();
        // Earlier projections subtracted TTFT. The original counters and duration
        // suffice to correct those cached rates without rewriting journal facts.
        if let Some(call) = &mut metrics.last_call {
            call.tokens_per_s = call.usage.completion_tokens
                .and_then(|count| average_output_rate(count, call.duration_ms));
        }
        Ok(metrics)
    }

    pub(crate) fn current(&self, id: Option<&str>) -> Value {
        if Some(self.run_id.as_str()) == id {
            self.run.public()
        } else {
            Value::Null
        }
    }

    pub(crate) fn replay(&mut self, run_id: &str, raw: &str) -> Result<(), StoreError> {
        if self.run_id != run_id {
            self.run_id = run_id.to_owned();
            self.run = Usage::default();
        }
        self.record(&serde_json::from_str(raw).map_err(StoreError::backend)?);
        Ok(())
    }

    pub(crate) fn encode(&self) -> Result<String, StoreError> {
        serde_json::to_string(self).map_err(StoreError::backend)
    }

    fn record(&mut self, content: &Value) {
        let message = &content["message"];
        let usage = content
            .get("usage")
            .filter(|v| v.is_object())
            .unwrap_or(&message["usage"]);
        self.run.add(usage);
        self.session.add(usage);
        if content["outcome"] != "completed" {
            return;
        }
        let timing = &content["timing"];
        // A legacy completion may have neither measurements nor provider counts.
        if !timing.is_object() && !usage.is_object() && !message["latency_ms"].is_number() {
            self.last_call = None;
            return;
        }
        let duration_ms = timing["duration_ms"]
            .as_f64()
            .or_else(|| message["latency_ms"].as_f64())
            .unwrap_or(0.);
        let first_token_ms = timing["first_token_ms"]
            .as_f64()
            .or_else(|| message["ttft_ms"].as_f64().filter(|v| *v > 0.));
        let mut counts = Usage::default();
        counts.add(usage);
        let tokens_per_s = counts.completion_tokens
            .and_then(|count| average_output_rate(count, duration_ms));
        self.last_call = Some(LastCall {
            duration_ms,
            first_token_ms,
            text_first_ms: timing["text_first_ms"].as_f64(),
            tokens_per_s,
            usage: counts,
            cache_creation_tokens: usage["cache_creation_tokens"].as_u64(),
        });
    }
}

impl FoldedRow<'_> {
    pub(crate) fn projected_content(&self) -> &str {
        self.terminal_content
            .as_ref()
            .map_or(&self.draft.serialized, |v| &v.0)
    }
}

impl CommitPlan<'_> {
    // Called after the replay guard, using the same locked agent row as the step fold.
    pub(crate) fn fold_metrics(
        &mut self,
        raw: Option<&str>,
        run_id: &str,
    ) -> Result<(), StoreError> {
        let mut metrics = ModelMetrics::read(raw)?;
        if metrics.run_id != run_id {
            metrics.run_id = run_id.to_owned();
            metrics.run = Usage::default();
        }
        for row in &mut self.rows {
            match row.draft.kind {
                RunRowKind::ModelCall => metrics.record(&row.draft.content),
                RunRowKind::RunEnded => {
                    let usage = metrics.run.public();
                    if !usage.is_null() {
                        let mut content = row.draft.content.clone();
                        content["usage"] = usage;
                        content.sort_all_objects();
                        let body = content.to_string();
                        let digest = journal::content_digest(&body);
                        row.terminal_content = Some((body, digest));
                    }
                }
                _ => {}
            }
        }
        self.model_metrics = Some(metrics.encode()?);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn average_includes_initial_wait_for_bursts_non_streaming_and_older_snapshots() {
        let mut metrics = ModelMetrics::default();
        for first in [json!(4900), json!(5000), Value::Null] {
            metrics.record(&json!({"outcome":"completed","usage":{"completion_tokens":100},
                "timing":{"first_token_ms":first,"duration_ms":5000}}));
            assert_eq!(metrics.last_call.as_ref().unwrap().tokens_per_s, Some(20.));
            let mut stale = json!(metrics);
            stale["last_call"]["tokens_per_s"] = json!(1000.);
            let reopened = ModelMetrics::read(Some(&stale.to_string())).unwrap();
            assert_eq!(reopened.last_call.unwrap().tokens_per_s, Some(20.));
        }
        assert_eq!(average_output_rate(0, 5000.), Some(0.));
        assert_eq!(average_output_rate(100, 0.), None);
    }

    #[test]
    fn measured_counts_survive_resumption_and_use_weighted_hits() {
        let mut m = ModelMetrics {
            run_id: "r".into(),
            ..Default::default()
        };
        m.record(&json!({"outcome":"completed", "usage":{"prompt_tokens":90,"cached_tokens":60,"completion_tokens":10},
            "timing":{"first_token_ms":100,"duration_ms":600}}));
        assert_eq!(m.last_call.as_ref().unwrap().tokens_per_s, Some(16.7));
        let mut restored = ModelMetrics::read(Some(&json!(m).to_string())).unwrap();
        restored.record(&json!({"outcome":"completed","usage":{"prompt_tokens":10,"cached_tokens":5,"completion_tokens":0}}));
        restored.record(&json!({"outcome":"interrupted","message":{"usage":null}}));
        assert_eq!(
            restored.current(Some("r")),
            json!({"prompt_tokens":100,"cached_tokens":65,"completion_tokens":10,"cache_hit_rate":0.65})
        );
        assert!(restored.current(Some("next")).is_null());
        assert_eq!(restored.session.public(), restored.run.public());
        assert!(ModelMetrics::default().session.public().is_null());
    }
}
