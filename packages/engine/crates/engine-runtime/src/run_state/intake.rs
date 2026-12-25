use std::{collections::HashMap, error::Error, fmt, num::NonZeroU64, time::Duration};

use anywhere_engine_core::ContextUpdate;
use anywhere_engine_store::store::{
    BlockCheckpoint, CommittedToolRewrite, CommittedToolState, CompactionOutcome, LeaseToken, ModelCallOutcome, OpenedRunKind,
    ReactiveCompaction, RunIntakeStore, RunSnapshot as StoredSnapshot,
    StepIntake, StoreError, SubjectSpan,
};

use super::commit::{decode_messages, decode_reply, decode_tools};
use super::{
    EffectiveConfig, LogicalStep, RunIdentity, RunSnapshot, RunState, RunStateError, VersionOrder,
};

pub struct LoadedRun {
    pub kind: OpenedRunKind,
    pub state: RunState<LeaseToken>,
    pub dispatched: HashMap<String, Option<f64>>,
    pub(crate) tool_rewrites: HashMap<String, CommittedToolRewrite>,
    pub(crate) blocks: HashMap<String, Box<BlockCheckpoint>>,
    pub elapsed_wall: Duration,
    /// A final model failure was persisted but the step is still open.
    pub failed_open: bool,
    /// Authenticated envelope from the latest eligible model fact of this Run.
    pub last_model_transport: Option<serde_json::Value>,
}

#[derive(Debug)]
pub enum IntakeError {
    Storage(StoreError),
    State(RunStateError),
    InvalidProjection,
}

impl fmt::Display for IntakeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(error) => error.fmt(f),
            Self::State(error) => error.fmt(f),
            Self::InvalidProjection => {
                f.write_str("unsupported or inconsistent committed Run projection")
            }
        }
    }
}

impl Error for IntakeError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Storage(error) => Some(error),
            Self::State(error) => Some(error),
            Self::InvalidProjection => None,
        }
    }
}

impl RunState<LeaseToken> {
    /// Test support: open and hydrate a Run from a claimed lease in one step.
    ///
    /// Production reaches `hydrate_snapshot` only through `advance`, which owns
    /// the claim, the write guard and the closing release. This entry exists so
    /// integration tests can seed and inspect a `RunState` without driving a
    /// whole Run; it is not part of the Runtime's execution contract.
    #[doc(hidden)]
    pub async fn open_from_store(
        store: &impl RunIntakeStore,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        proposed_run_id: &str,
        lease: &LeaseToken,
    ) -> Result<Option<LoadedRun>, IntakeError> {
        let Some(opened) = store
            .open_run(session_id, agent_id, proposed_run_id, lease)
            .await
            .map_err(IntakeError::Storage)?
        else {
            return Ok(None);
        };
        Self::hydrate_snapshot(
            RunIdentity {
                product_id: product_id.to_owned(),
                session_id: session_id.to_owned(),
                agent_id: agent_id.to_owned(),
                run_id: opened.run_id,
            },
            lease.clone(),
            opened.kind,
            opened.snapshot,
        )
        .map(Some)
    }

    pub(crate) fn hydrate_snapshot(
        run: RunIdentity,
        lease: LeaseToken,
        kind: OpenedRunKind,
        stored: StoredSnapshot,
    ) -> Result<LoadedRun, IntakeError> {
        let version = stored.version;
        let source_seq = NonZeroU64::new(stored.config_seq)
            .filter(|seq| seq.get() <= version.journal_seq)
            .ok_or(IntakeError::InvalidProjection)?;
        let number = stored.step;
        let elapsed_wall = Duration::try_from_secs_f64(stored.elapsed_wall_seconds)
            .map_err(|_| IntakeError::InvalidProjection)?;
        let mut dispatched = HashMap::new();
        let mut tool_rewrites = HashMap::new();
        let mut blocks = HashMap::new();
        let mut failed_open = false;
        let (step, completed_tools) = if let Some(open) = stored.open_step {
            let number = NonZeroU64::new(number).ok_or(IntakeError::InvalidProjection)?;
            failed_open = open.model_outcome == ModelCallOutcome::Failed;
            for tool in open.tools {
                if let Some(rewrite) = tool.rewrite {
                    tool_rewrites.insert(tool.call_id.clone(), rewrite);
                }
                if let Some(dispatch) = tool.dispatch {
                    dispatched.insert(tool.call_id.clone(), dispatch.started_at);
                }
                if let CommittedToolState::Blocked { block } = tool.state {
                    blocks.insert(tool.call_id, block);
                }
            }
            (
                LogicalStep::Open {
                    number,
                    reply: decode_reply(open.model_outcome, open.reply)?.map(Box::new),
                },
                decode_tools(open.completed_tools)?,
            )
        } else {
            (LogicalStep::Between { number }, Vec::new())
        };
        let snapshot = RunSnapshot {
            version,
            step,
            config: Some(EffectiveConfig {
                source_seq,
                value: stored.config.into(),
            }),
            context: decode_messages(stored.context)?,
            completed_tools,
            tool_state: stored.tool_state.into(),
            tool_sources: stored.tool_sources.into(),
        };
        if snapshot.context.len() != stored.context_coordinates.len() {
            return Err(IntakeError::InvalidProjection);
        }
        let overflow_reason = match stored.compaction.reactive {
            ReactiveCompaction::Pending { step }
            | ReactiveCompaction::Finished { step, outcome: CompactionOutcome::Failed | CompactionOutcome::Interrupted } => {
                let closed = stored.last_step_ended.as_ref().filter(|closed| closed.number.get() == step)
                    .ok_or(IntakeError::InvalidProjection)?;
                Some(closed.content.get("reason").and_then(serde_json::Value::as_str)
                    .ok_or(IntakeError::InvalidProjection)?.to_owned())
            }
            _ => None,
        };
        let mut state = Self::from_claim(run, lease, snapshot);
        if stored.environment_notice_committed {
            if !matches!(state.committed.step, LogicalStep::Between { .. }) {
                return Err(IntakeError::InvalidProjection);
            }
            state.mark_environment_notice_committed(number);
        }
        state.compaction = super::compaction::CompactionView {
            state: stored.compaction,
            coordinates: stored.context_coordinates,
            overflow_reason,
        };
        Ok(LoadedRun {
            kind,
            elapsed_wall,
            dispatched,
            tool_rewrites,
            blocks,
            failed_open,
            last_model_transport: stored.last_model_transport,
            state,
        })
    }

    /// Only context-free block answer rows may bridge this gap. Warm model
    /// continuation slots and compaction state stay tied to the same claim.
    /// `span` is what the Store read of the subject after this view's
    /// position, in the same snapshot as `next`; the gap is exactly its answers.
    pub(crate) fn merge_block_version(
        &mut self,
        next: Self,
        ends: u64,
        span: &SubjectSpan,
    ) -> Result<(), IntakeError> {
        let current = &self.committed;
        let updated = &next.committed;
        // The Store read what the subject itself recorded after the position
        // this view stood on. The view may move to that position exactly when
        // those rows are the `ends` block answers and nothing else: a step end,
        // a tool result or a Run end of this subject is never skipped over.
        // Positions other subjects hold in between are not the subject's rows
        // and do not appear in the span.
        let answers_only = span
            .answers.as_ref()
            .is_some_and(|answers| answers.len() as u64 == ends);
        if self.run != next.run || self.lease != next.lease || self.blocked.is_some()
            || !matches!(current.step, LogicalStep::Open { reply: Some(_), .. })
            || !answers_only
            || span.version != updated.version
            || current.version.revision.checked_add(ends).is_none_or(|minimum| updated.version.revision < minimum)
            || current.step != updated.step || current.config != updated.config
            // V-18 keeps the producer's assistant in memory. M-10 stamps only the
            // stored projection's timestamp, so a reload differs by that stamp.
            || !super::same_projected_context(&current.context, &updated.context)
            || current.completed_tools != updated.completed_tools
            || current.tool_state != updated.tool_state || current.tool_sources != updated.tool_sources
            || self.compaction.coordinates != next.compaction.coordinates
            || self.compaction.state != next.compaction.state
            || self.compaction.overflow_reason != next.compaction.overflow_reason
        {
            return Err(IntakeError::InvalidProjection);
        }
        self.committed.version = updated.version;
        Ok(())
    }

    /// Apply the Store's committed inbox delta at an ordinary step boundary.
    pub async fn read_before_model(
        &mut self,
        store: &impl RunIntakeStore,
    ) -> Result<ContextUpdate, IntakeError> {
        if let Some(error) = self.blocked {
            return Err(IntakeError::State(error));
        }
        match self.committed.step {
            LogicalStep::Between { .. } => {}
            LogicalStep::Ended { .. } => return Err(IntakeError::State(RunStateError::RunEnded)),
            LogicalStep::Open { .. } => return Err(IntakeError::State(RunStateError::NeedsReload)),
        }

        let receipt = store
            .intake_step(
                &self.run.session_id,
                &self.run.agent_id,
                &self.run.run_id,
                &self.lease,
            )
            .await;
        self.apply_step_intake(receipt)
    }

    pub(crate) fn apply_step_intake(
        &mut self,
        receipt: Result<StepIntake, StoreError>,
    ) -> Result<ContextUpdate, IntakeError> {
        let receipt = match receipt {
            Ok(receipt) => receipt,
            Err(StoreError::LeaseDenied) => {
                self.blocked = Some(RunStateError::LeaseLost);
                return Err(IntakeError::State(RunStateError::LeaseLost));
            }
            Err(error) => return Err(IntakeError::Storage(error)),
        };
        let previous = receipt.previous;
        let version = receipt.version;
        let known = self.committed.version;
        // Intake validates the active Run and its lease. A newer document revision
        // at the same journal sequence leaves the execution projection untouched.
        if previous.journal_seq != known.journal_seq || previous.revision < known.revision {
            return self.require_intake_reload();
        }
        let current_config_seq = self.committed.config.as_ref().map_or(0, |config| config.source_seq.get());
        if version == previous {
            if !receipt.messages.is_empty() || !receipt.message_coordinates.is_empty()
                || receipt.config.is_some() || receipt.config_seq != current_config_seq
                || receipt.intent_through.is_some() || !receipt.tool_state.is_empty()
            {
                return self.require_intake_reload();
            }
            self.committed.version = version;
            return Ok(ContextUpdate::Unchanged);
        }
        if !version.follows(previous) || previous.journal_seq >= version.journal_seq
            || receipt.messages.len() != receipt.message_coordinates.len()
            || receipt.message_coordinates.iter().any(|coordinate| !(previous.journal_seq < coordinate.seq && coordinate.seq <= version.journal_seq))
            || receipt.message_coordinates.windows(2).any(|pair| pair[0] >= pair[1])
            || receipt.intent_through.is_some_and(|seq| !(previous.journal_seq < seq && seq <= version.journal_seq))
        {
            return self.require_intake_reload();
        }
        let config = if let Some(config) = receipt.config {
            let Some(source_seq) = NonZeroU64::new(receipt.config_seq)
                .filter(|seq| previous.journal_seq < seq.get() && seq.get() <= version.journal_seq)
            else {
                return self.require_intake_reload();
            };
            Some(EffectiveConfig { source_seq, value: config.into() })
        } else {
            if receipt.config_seq != current_config_seq {
                return self.require_intake_reload();
            }
            None
        };
        let messages = decode_messages(receipt.messages).inspect_err(|_| {
            self.blocked = Some(RunStateError::NeedsReload);
        })?;
        if let Some(config) = config {
            self.committed.config = Some(config);
        }
        if !receipt.tool_state.is_empty() {
            let state = std::sync::Arc::make_mut(&mut self.committed.tool_state);
            for change in receipt.tool_state {
                change.apply(state);
            }
        }
        self.compaction.state.context_used = receipt.context_used;
        self.compaction.state.intent_through = self.compaction.state.intent_through.max(receipt.intent_through);
        self.compaction.coordinates.extend(receipt.message_coordinates);
        self.committed.context.extend(messages.iter().cloned());
        self.committed.version = version;
        if messages.is_empty() { Ok(ContextUpdate::Unchanged) } else { Ok(ContextUpdate::Append(messages)) }
    }

    fn require_intake_reload<T>(&mut self) -> Result<T, IntakeError> {
        self.blocked = Some(RunStateError::NeedsReload);
        Err(IntakeError::State(RunStateError::NeedsReload))
    }
}
