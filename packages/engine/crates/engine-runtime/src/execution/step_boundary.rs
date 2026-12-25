use anywhere_engine_core::PortError;
use anywhere_engine_store::store::{
    BoundaryInjection, BoundaryIntake, BoundarySnapshot, HookAppliedDraft, LeaseStore,
};
use serde_json::{Map, Value};
use tokio::time::Instant;

use crate::run_state::RunIdentity;

use super::{RunTools, RunWrites, Terminal, record::terminal_row, write::COMMIT_WINDOW};

pub struct StepBoundaryRequest<'a> {
    pub run: &'a RunIdentity,
    pub is_main: bool,
    pub point: &'a str,
    pub config: &'a Map<String, Value>,
    pub snapshot: &'a BoundarySnapshot,
}

pub type StepBoundaryOutcome = Result<Vec<BoundaryInjection>, StepBoundaryFailure>;

#[derive(Debug, Default)]
pub struct BoundaryConsult {
    pub injections: Vec<BoundaryInjection>,
    pub applied: Vec<HookAppliedDraft>,
}

pub type BoundaryOutcome = Result<BoundaryConsult, StepBoundaryFailure>;

#[derive(Debug)]
pub struct StepBoundaryFailure {
    pub handler_id: String,
    pub reason: &'static str,
}

impl std::fmt::Display for StepBoundaryFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "hook handler failed ({}) at timing step_boundary, handler {} declared fail",
            self.reason, self.handler_id,
        )
    }
}

impl std::error::Error for StepBoundaryFailure {}

pub(super) async fn consult(
    store: &RunWrites<'_, impl LeaseStore>,
    tools: &impl RunTools,
    run: &RunIdentity,
    is_main: bool,
    point: &str,
    config: &Map<String, Value>,
    snapshot: BoundarySnapshot,
) -> Result<BoundaryIntake, PortError> {
    store
        .confirm_dispatch_authority(
            Instant::now() + COMMIT_WINDOW,
            anywhere_engine_store::store::LeaseReadPurpose::Independent,
        )
        .await?;
    let outcome = store
        .control
        .external(tools.step_boundary_with_state(StepBoundaryRequest {
            run,
            is_main,
            point,
            config,
            snapshot: &snapshot,
        }))
        .await??;
    let (BoundaryConsult { injections, applied }, terminal) = match outcome {
        Ok(consult) => (consult, None),
        Err(failure) => (
            BoundaryConsult::default(),
            Some(terminal_row(run, Terminal::Failed, Some(&failure.to_string()))?),
        ),
    };
    let arrivals = snapshot
        .pending
        .into_iter()
        .map(|message| message.arrival)
        .collect();
    Ok(BoundaryIntake { arrivals, injections, applied, terminal })
}
