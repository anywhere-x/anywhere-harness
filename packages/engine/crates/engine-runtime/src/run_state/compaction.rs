use std::{collections::HashMap, num::NonZeroU64};

use anywhere_engine_core::{ContextUpdate, Message};
use anywhere_engine_store::store::{
    CompactionReceipt, CompactionScope, CompactionState, ContextCoordinate, LeaseToken,
    OpenedRunKind, ReactiveCompaction, RunSnapshot as StoredSnapshot, RunVersion as StoredVersion,
};

use crate::message_codec::decode_message;

use super::{IntakeError, LogicalStep, RunState, RunStateError, RunVersion};

#[derive(Default)]
pub(super) struct CompactionView {
    pub(super) coordinates: Vec<ContextCoordinate>,
    pub(super) state: CompactionState,
    pub(super) overflow_reason: Option<String>,
}

impl RunState<LeaseToken> {
    pub(crate) fn compaction(&self) -> CompactionState {
        self.compaction.state
    }

    pub(crate) fn context_coordinates(&self) -> &[ContextCoordinate] {
        &self.compaction.coordinates
    }

    pub(crate) fn context_used(&self) -> Option<u64> {
        self.compaction.state.context_used
    }

    /// The model recorder calls this only after the original failed step is durable.
    pub(crate) fn note_reactive_pending(
        &mut self,
        step: u64,
        reason: &str,
    ) -> Result<(), IntakeError> {
        let pending = ReactiveCompaction::Pending { step };
        if !matches!(self.committed.step, LogicalStep::Between { number } if number == step)
            || !matches!(self.compaction.state.reactive, ReactiveCompaction::None)
                && self.compaction.state.reactive != pending
        {
            return self.invalid_compaction_receipt();
        }
        self.compaction.state.reactive = pending;
        self.compaction.overflow_reason = Some(reason.to_owned());
        Ok(())
    }

    pub(crate) fn overflow_reason(&self) -> Option<&str> {
        self.compaction.overflow_reason.as_deref()
    }

    pub(crate) fn compaction_scope(&self) -> Result<CompactionScope<'_>, IntakeError> {
        if let Some(error) = self.blocked {
            return Err(IntakeError::State(error));
        }
        if matches!(self.committed.step, LogicalStep::Ended { .. }) {
            return Err(IntakeError::State(RunStateError::RunEnded));
        }
        let known = self.committed.version;
        Ok(CompactionScope {
            product_id: &self.run.product_id,
            session_id: &self.run.session_id,
            agent_id: &self.run.agent_id,
            run_id: &self.run.run_id,
            lease: &self.lease,
            expected: StoredVersion {
                revision: known.revision,
                journal_seq: known.journal_seq,
            },
            step: self.committed.step.number(),
        })
    }

    pub(crate) fn apply_compaction(
        &mut self,
        receipt: CompactionReceipt,
    ) -> Result<ContextUpdate, IntakeError> {
        let previous = receipt.previous;
        let version = receipt.version;
        if !self.valid_compaction_version(previous, version)
            || self.compaction.state.count.checked_add(1) != Some(receipt.state.count)
        {
            return self.invalid_compaction_receipt();
        }
        let update = if let Some(projection) = receipt.projection {
            let seq = version.journal_seq;
            if projection.summary.coordinate != (ContextCoordinate { seq, idx: 0 })
                || projection.reminder.coordinate != (ContextCoordinate { seq, idx: 1 })
                || projection.retained.is_empty()
            {
                return self.invalid_compaction_receipt();
            }
            let coordinates = &self.compaction.coordinates;
            let Some(start) = coordinates
                .len()
                .checked_sub(projection.retained.len())
                .filter(|index| *index > 0)
            else {
                return self.invalid_compaction_receipt();
            };
            if self.committed.context.len() != coordinates.len()
                || coordinates[start..] != projection.retained
            {
                return self.invalid_compaction_receipt();
            }
            let (summary, reminder) =
                decode_compaction_messages(projection.summary.message, projection.reminder.message)
                    .inspect_err(|_| self.blocked = Some(RunStateError::NeedsReload))?;
            let context = std::iter::once(summary.clone())
                .chain(self.committed.context[start..].iter().cloned())
                .chain(std::iter::once(reminder.clone()))
                .collect();
            let coordinates = std::iter::once(projection.summary.coordinate)
                .chain(projection.retained)
                .chain(std::iter::once(projection.reminder.coordinate))
                .collect::<Vec<_>>();
            self.relocate_model_slots(&coordinates);
            self.compaction.coordinates = coordinates;
            self.committed.context = context;
            ContextUpdate::Replace {
                context: self.committed.context.clone(),
                added: vec![summary, reminder],
            }
        } else {
            ContextUpdate::Unchanged
        };
        if !receipt.tool_state.is_empty() {
            let state = std::sync::Arc::make_mut(&mut self.committed.tool_state);
            for change in receipt.tool_state {
                match change.entry {
                    Some(entry) => { state.insert(change.key, entry); }
                    None => { state.remove(&change.key); }
                }
            }
        }
        self.compaction.state = receipt.state;
        self.committed.version = version;
        Ok(update)
    }

    pub(crate) fn apply_confirmed_compaction(
        &mut self,
        version: StoredVersion,
        snapshot: StoredSnapshot,
        replaced: bool,
    ) -> Result<ContextUpdate, IntakeError> {
        let version = version;
        let previous = self.committed.version;
        // The Store verified the durable predecessor against the scope sent
        // from this same resident state. Other subjects can advance the journal.
        if version.journal_seq <= previous.journal_seq
            || version.revision <= previous.revision
            || snapshot.version.journal_seq != version.journal_seq
            || snapshot.version.revision < version.revision
        {
            return self.invalid_compaction_receipt();
        }
        let loaded = Self::hydrate_snapshot(
            self.run.clone(),
            self.lease.clone(),
            OpenedRunKind::Resumed,
            snapshot,
        )?;
        let next = loaded.state;
        if self.compaction.state.count.checked_add(1) != Some(next.compaction.state.count)
            || self.committed.step != next.committed.step
        {
            return self.invalid_compaction_receipt();
        }
        let update = if replaced {
            let (Some(Message::SummaryInfo(summary)), Some(Message::SystemReminder(reminder))) = (
                next.committed.context.first(),
                next.committed.context.last(),
            ) else {
                return self.invalid_compaction_receipt();
            };
            let seq = version.journal_seq;
            if next.compaction.coordinates.first() != Some(&ContextCoordinate { seq, idx: 0 })
                || next.compaction.coordinates.last() != Some(&ContextCoordinate { seq, idx: 1 })
            {
                return self.invalid_compaction_receipt();
            }
            ContextUpdate::Replace {
                context: next.committed.context.clone(),
                added: vec![
                    Message::SummaryInfo(summary.clone()),
                    Message::SystemReminder(reminder.clone()),
                ],
            }
        } else {
            if self.compaction.coordinates != next.compaction.coordinates
                || self.committed.context != next.committed.context
            {
                return self.invalid_compaction_receipt();
            }
            ContextUpdate::Unchanged
        };
        self.relocate_model_slots(&next.compaction.coordinates);
        self.compaction = next.compaction;
        self.committed = next.committed;
        Ok(update)
    }

    fn valid_compaction_version(&self, previous: RunVersion, next: RunVersion) -> bool {
        let known = self.committed.version;
        previous.journal_seq == known.journal_seq
            && previous.revision >= known.revision
            && previous.journal_seq < next.journal_seq
            && previous.revision.checked_add(1) == Some(next.revision)
    }

    pub(super) fn invalid_compaction_receipt<T>(&mut self) -> Result<T, IntakeError> {
        self.blocked = Some(RunStateError::NeedsReload);
        Err(IntakeError::State(RunStateError::NeedsReload))
    }

    fn relocate_model_slots(&mut self, coordinates: &[ContextCoordinate]) {
        if self.model_slots.is_empty() {
            return;
        }
        let old_slots = std::mem::take(&mut self.model_slots);
        let by_coordinate: HashMap<ContextCoordinate, NonZeroU64> = old_slots
            .into_iter()
            .filter_map(|(slot, seq)| {
                let coord = *self.compaction.coordinates.get(slot)?;
                (coord.seq == seq.get() && coord.idx == 0).then_some((coord, seq))
            })
            .collect();
        self.model_slots = coordinates
            .iter()
            .enumerate()
            .filter_map(|(slot, coordinate)| by_coordinate.get(coordinate).map(|seq| (slot, *seq)))
            .collect();
    }
}

fn decode_compaction_messages(
    summary: serde_json::Value,
    reminder: serde_json::Value,
) -> Result<(Message, Message), IntakeError> {
    let summary = decode_message(summary).map_err(|_| IntakeError::InvalidProjection)?;
    let reminder = decode_message(reminder).map_err(|_| IntakeError::InvalidProjection)?;
    if !matches!(&summary, Message::SummaryInfo(_))
        || !matches!(&reminder, Message::SystemReminder(note) if note.kind == "context_compacted")
    {
        return Err(IntakeError::InvalidProjection);
    }
    Ok((summary, reminder))
}
