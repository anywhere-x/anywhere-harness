//! SQL confirmation for retiring one Run's volatile progress (MB-06, SV-13).

use std::future::Future;

use super::{StoreError, valid_identifier};

#[derive(Clone, Copy)]
pub struct RunObservationTarget<'a> {
    pub product_id: &'a str,
    pub session_id: &'a str,
    pub agent_id: &'a str,
    pub run_id: &'a str,
}

impl RunObservationTarget<'_> {
    pub(crate) fn validate(self) -> Result<(), StoreError> {
        [self.product_id, self.session_id, self.agent_id, self.run_id]
            .into_iter()
            .all(|id| id.len() <= 512 && valid_identifier(id))
            .then_some(())
            .ok_or(StoreError::InvalidIdentity)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RunObservationClosure {
    Ended { revision: i64 },
    Archived,
    ModelCommitted { revision: i64, through_step: u64 },
}

impl RunObservationClosure {
    pub(crate) fn from_row(
        terminal_revision: Option<i64>,
        archived: bool,
        active: (
            Option<i64>,
            Option<i64>,
            Option<i64>,
            Option<String>,
            Option<i64>,
            Option<i64>,
        ),
    ) -> Result<Option<Self>, StoreError> {
        if archived {
            return Ok(Some(Self::Archived));
        }
        let valid = |value| (1..(1_i64 << 53)).contains(&value);
        if let Some(revision) = terminal_revision {
            return valid(revision)
                .then_some(Some(Self::Ended { revision }))
                .ok_or(StoreError::InconsistentState);
        }
        let (revision, step, open_seq, open_outcome, closed_seq, folded_through) = active;
        let (revision, step, folded_through) = match (revision, step, folded_through) {
            (None, None, None)
                if open_seq.is_none() && open_outcome.is_none() && closed_seq.is_none() =>
            {
                return Ok(None);
            }
            (Some(revision), Some(step), Some(head))
                if valid(revision) && (0..(1_i64 << 53)).contains(&step) =>
            {
                (revision, step, head)
            }
            _ => return Err(StoreError::InconsistentState),
        };
        let committed_seq = |seq| (1..=folded_through).contains(&seq);
        let (closed_step, completed_open_step) = match (open_seq, open_outcome.as_deref()) {
            (None, None) => (step, false),
            (Some(seq), Some(outcome @ ("completed" | "failed")))
                if step > 0
                    && committed_seq(seq)
                    && closed_seq.is_none_or(|closed| closed < seq) =>
            {
                (step - 1, outcome == "completed")
            }
            _ => return Err(StoreError::InconsistentState),
        };
        // The commit fold opens a step with its model fact and closes it before
        // advancing the step number. Run start clears both pointers.
        if !match (closed_seq, closed_step) {
            (None, 0) => true,
            (Some(seq), 1..) => committed_seq(seq),
            _ => false,
        } {
            return Err(StoreError::InconsistentState);
        }
        let through_step = if completed_open_step {
            step
        } else {
            closed_step
        };
        Ok((through_step > 0).then_some(Self::ModelCommitted {
            revision,
            through_step: through_step as u64,
        }))
    }
}

pub trait RunObservationStore: Send + Sync {
    /// Read the exact target in one SQL snapshot. An arbitrary stale run hint is not proof.
    fn run_observation_closure(
        &self,
        target: RunObservationTarget<'_>,
    ) -> impl Future<Output = Result<Option<RunObservationClosure>, StoreError>> + Send;
}
