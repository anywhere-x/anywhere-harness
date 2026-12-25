use std::time::Duration;

use anywhere_engine_core::HardLimit;
use serde_json::{Map, Value};
use tokio::time::Instant;

use crate::run_state::IntakeError;

#[derive(Clone, Copy)]
pub(super) struct RunClock {
    pub database_elapsed: Duration,
    pub sampled_at: Instant,
}

impl RunClock {
    pub(super) fn limit(
        &self,
        config: &Map<String, Value>,
        step: u64,
    ) -> Result<Option<HardLimit>, IntakeError> {
        let budget = Budget::parse(config)?;
        if budget.max_steps.is_some_and(|max_steps| step >= max_steps) {
            return Ok(Some(HardLimit::MaxStepsReached));
        }
        let elapsed = self
            .database_elapsed
            .saturating_add(self.sampled_at.elapsed());
        Ok(budget
            .max_wall_s
            .filter(|max_wall_s| elapsed.as_secs_f64() >= *max_wall_s)
            .map(|_| HardLimit::MaxWallTimeReached))
    }
}

#[derive(Debug, PartialEq)]
struct Budget {
    max_steps: Option<u64>,
    max_wall_s: Option<f64>,
}

impl Budget {
    fn parse(config: &Map<String, Value>) -> Result<Self, IntakeError> {
        let limits = match config.get("budget") {
            None | Some(Value::Null) => None,
            Some(Value::Object(limits)) => Some(limits),
            _ => return Err(IntakeError::InvalidProjection),
        };
        // The baseline only applies a positive integer step cap or a positive
        // wall clock cap. An explicit null overrides the respective default.
        let max_steps = match limits.and_then(|limits| limits.get("max_steps")) {
            None => Some(500),
            Some(value) => value.as_u64().filter(|value| *value > 0),
        };
        let max_wall_s = match limits.and_then(|limits| limits.get("max_wall_s")) {
            None => Some(18_000.0),
            Some(value) => value
                .as_f64()
                .filter(|value| value.is_finite() && *value > 0.0),
        };
        Ok(Self {
            max_steps,
            max_wall_s,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{Budget, RunClock};
    use anywhere_engine_core::HardLimit;
    use serde_json::json;
    use std::time::Duration;
    use tokio::time::Instant;

    #[test]
    fn explicit_null_keeps_the_product_run_unlimited() {
        let budget = json!({"budget": {"max_steps": null, "max_wall_s": null}});
        let clock = RunClock {
            database_elapsed: Duration::from_secs(25_000),
            sampled_at: Instant::now(),
        };
        assert_eq!(clock.limit(budget.as_object().unwrap(), 500).unwrap(), None);
        let implicit = json!({});
        assert_eq!(
            clock.limit(implicit.as_object().unwrap(), 500).unwrap(),
            Some(HardLimit::MaxStepsReached)
        );
        let limited = json!({"budget": {"max_steps": null, "max_wall_s": 21_000.25}});
        assert_eq!(
            clock.limit(limited.as_object().unwrap(), 500).unwrap(),
            Some(HardLimit::MaxWallTimeReached)
        );
    }

    #[test]
    fn nonpositive_caps_are_inactive_and_omitted_caps_keep_defaults() {
        let budget = json!({"budget": {"max_steps": 0, "max_wall_s": -2.0}});
        assert_eq!(
            Budget::parse(budget.as_object().unwrap()).unwrap(),
            Budget {
                max_steps: None,
                max_wall_s: None
            }
        );
        let budget = json!({"budget": {"max_steps": 7}});
        assert_eq!(
            Budget::parse(budget.as_object().unwrap()).unwrap(),
            Budget {
                max_steps: Some(7),
                max_wall_s: Some(18_000.0)
            }
        );
    }
}
