//! The Rust transition is shared with memory mode. Redis compares the writer
//! and version and atomically stores the affected item and optional record.

use std::{collections::BTreeMap, time::Duration};

use tokio::time::timeout;

use crate::message_bus::{
    BusError, ConfirmedPreview, LiveEvent, LiveMutation, LiveRetirementFence, LiveRetirementOutcome, LiveSnapshot,
    PublishOutcome, RETAINED_OBSERVATIONS, RetirementCue, StepCapture, StepRemoval, Target,
    live::{self, LiveBinding, LiveChallenge, LiveChange, LiveError, LiveItem, LiveOperation, McpPutPermit, MAX_LIVE_DOCUMENT_BYTES},
};

use super::{
    Channel, Keys, MAX_RETAINED_BYTES, RedisObservation, connection::{COMMAND_BUDGET, Lane, Request},
    directory, docs_revision, nonce,
};

// Empty state preserves the most recent binding briefly, without retaining
// a key for every historical target. A populated document is retired by run.
const EMPTY_STATE_TTL: Duration = Duration::from_secs(300);
const MAX_ACTIVATION_ATTEMPTS: usize = 3;

struct Progress {
    etag: String,
    binding: Option<LiveBinding>,
    snapshot: LiveSnapshot,
    item_bytes: usize,
}

impl Progress {
    fn apply(&mut self, binding: &LiveBinding, mutation: LiveMutation) -> Result<Option<LiveEvent>, LiveError> {
        let Some(prepared) = live::prepare(
            &self.snapshot.items, self.snapshot.rev, self.snapshot.items.len(), self.item_bytes, binding, mutation,
        )? else { return Ok(None) };
        self.item_bytes = prepared.item_bytes;
        Ok(Some(prepared.commit(&mut self.snapshot)))
    }
}

enum Commit {
    Applied(PublishOutcome),
    Conflict,
}

struct Retirement<'a> {
    fence: &'a LiveRetirementFence,
    revision: Option<i64>,
    model_only: bool,
}

impl RedisObservation {
    async fn load_progress(&self, keys: &Keys) -> Result<Progress, BusError> {
        self.load_progress_in(keys, super::Lane::Publish).await
    }

    async fn load_progress_in(&self, keys: &Keys, lane: Lane) -> Result<Progress, BusError> {
        let reply = self.execute_in(lane, keys.request("live_load")).await.map_err(live_unavailable)?;
        Self::decode_progress(&reply)
    }

    fn decode_progress(reply: &[String]) -> Result<Progress, BusError> {
        let (etag, binding, rev, count, bytes, fields) = decode_state(reply)?;
        if fields.len() != count || count > live::MAX_ITEMS
            || live::document_bytes(rev, count, bytes) > MAX_LIVE_DOCUMENT_BYTES
        {
            return Err(BusError::LiveUnavailable);
        }
        let mut items = BTreeMap::new();
        for value in fields {
            let item: LiveItem = decode_json(value)?;
            if items.insert(item.key.clone(), item).is_some() {
                return Err(BusError::LiveUnavailable);
            }
        }
        Ok(Progress { etag: etag.to_owned(), binding, snapshot: LiveSnapshot { rev, items }, item_bytes: bytes })
    }

    pub(super) async fn live_snapshot(&self, target: Target<'_>) -> Result<LiveSnapshot, BusError> {
        self.live_preview_snapshot(target).await.map(|(snapshot, _)| snapshot)
    }

    pub(super) async fn live_preview_snapshot(
        &self, target: Target<'_>,
    ) -> Result<(LiveSnapshot, Option<String>), BusError> {
        self.ensure_open().map_err(live_unavailable)?;
        let keys = Keys::new(&self.0.scope, target)?;
        let state = self.load_progress_in(&keys, Lane::Read).await?;
        let version = (!state.etag.is_empty()).then(|| format!("r{}", state.etag));
        Ok((state.snapshot, version))
    }

    pub(super) async fn atomic_stop_snapshot(
        &self,
        target: Target<'_>,
    ) -> Result<Option<(LiveBinding, LiveSnapshot)>, BusError> {
        self.ensure_open().map_err(live_unavailable)?;
        let keys = Keys::new(&self.0.scope, target)?;
        let state = self.load_progress_in(&keys, super::Lane::Read).await?;
        Ok(state
            .binding
            .filter(|binding| !binding.owner.is_empty())
            .map(|binding| (binding, state.snapshot)))
    }

    #[cfg(test)]
    pub(super) async fn current_live_binding(
        &self,
        target: Target<'_>,
    ) -> Result<Option<LiveBinding>, BusError> {
        self.ensure_open().map_err(live_unavailable)?;
        let keys = Keys::new(&self.0.scope, target)?;
        let reply = self.execute(keys.request("live_binding")).await.map_err(live_unavailable)?;
        let (_, binding, ..) = decode_state(&reply)?;
        Ok(binding.filter(|binding| !binding.owner.is_empty()))
    }

    pub(super) async fn prepare_progress(
        &self,
        target: Target<'_>,
    ) -> Result<LiveChallenge, BusError> {
        self.ensure_open().map_err(live_unavailable)?;
        let keys = Keys::new(&self.0.scope, target)?;
        let mut command = keys.request("live_prepare");
        command
            .arg(nonce())
            .arg(nonce())
            .arg(nonce())
            .arg(EMPTY_STATE_TTL.as_millis() as u64);
        let reply = self.execute(command).await.map_err(live_unavailable)?;
        match reply.as_slice() {
            [incarnation, version, origin] if matches!(origin.as_str(), "created" | "existing") => Ok(LiveChallenge {
                created_empty: origin == "created",
                incarnation: incarnation.clone(),
                version: version.clone(),
            }),
            _ => Err(BusError::LiveUnavailable),
        }
    }

    pub(super) async fn activate_progress(
        &self,
        target: Target<'_>,
        challenge: &LiveChallenge,
        owner: &str,
    ) -> Result<LiveBinding, BusError> {
        self.ensure_open().map_err(live_unavailable)?;
        let keys = Keys::new(&self.0.scope, target)?;
        // The caller supplies the Store's non-reversible lease witness. Keep its exact
        // value so Stop can compare the captured owner against the old SQL credential.
        if owner.is_empty() || owner.len() > 64 || !owner.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(BusError::LiveUnavailable);
        }
        let outcome = timeout(COMMAND_BUDGET, async {
            for _ in 0..MAX_ACTIVATION_ATTEMPTS {
                let binding = LiveBinding {
                    incarnation: challenge.incarnation.clone(),
                    version: nonce(),
                    owner: owner.to_owned(),
                };
                let mut command = keys.request("live_activate");
                command
                    .arg(&challenge.incarnation)
                    .arg(&challenge.version)
                    .arg(&binding.version)
                    .arg(nonce())
                    .arg(&binding.owner)
                    .arg(super::MAX_DOCS_REVISION)
                    .arg(if challenge.created_empty { "created" } else { "existing" });
                let reply = self.execute(command).await.map_err(live_unavailable)?;
                let mut state = match reply.as_slice() {
                    [status] if status == "activated" => return Ok(binding),
                    [status, fields @ ..] if status == "loaded" && !challenge.created_empty => Self::decode_progress(fields)?,
                    _ => return Err(BusError::LiveUnavailable),
                };
                if !state.binding.as_ref().is_some_and(|current| current.matches(challenge)) {
                    return Err(BusError::LiveUnavailable);
                }
                let event = live::reset(&mut state.snapshot).map_err(live_unavailable)?;
                state.item_bytes = 0;
                if let Commit::Applied(_) = self
                    .commit_removal(&keys, target, &state, &binding, event.as_ref(), None)
                    .await?
                {
                    return Ok(binding);
                }
                // A progress append may have changed the snapshot without changing
                // the challenge. Retry only this explicit compare-and-swap conflict.
            }
            Err(BusError::LiveUnavailable)
        })
        .await;
        outcome.map_err(live_unavailable)?
    }

    pub(super) async fn capture_retirement(
        &self,
        target: Target<'_>,
        run_id: &str,
    ) -> Result<Option<LiveRetirementFence>, BusError> {
        self.ensure_open().map_err(live_unavailable)?;
        let keys = Keys::new(&self.0.scope, target)?;
        let mut command = keys.request("live_fence");
        command.arg(directory::member(target, run_id)?);
        let fields = self
            .execute_in(super::Lane::Read, command)
            .await
            .map_err(live_unavailable)?;
        let [compare, incarnation, version, owner] = fields.as_slice() else {
            return if fields.is_empty() {
                Ok(None)
            } else {
                Err(BusError::LiveUnavailable)
            };
        };
        Ok(Some(LiveRetirementFence {
            product_id: target.product_id.to_owned(),
            session_id: target.session_id.to_owned(),
            agent_id: target.agent_id.to_owned(),
            run_id: run_id.to_owned(),
            binding: LiveBinding {
                incarnation: incarnation.clone(),
                version: version.clone(),
                owner: owner.clone(),
            },
            compare: compare.clone(),
        }))
    }

    pub(super) async fn retire_terminal(
        &self,
        fence: &LiveRetirementFence,
        cue: RetirementCue,
    ) -> Result<LiveRetirementOutcome, BusError> {
        self.ensure_open().map_err(live_unavailable)?;
        let (revision, through_step) = match cue {
            RetirementCue::Committed(revision) => (Some(revision), None),
            RetirementCue::ModelCommitted {
                revision,
                through_step,
            } => (Some(revision), Some(through_step)),
            RetirementCue::Archived => (None, None),
        };
        let revision = revision
            .map(|revision| docs_revision(revision).ok_or(BusError::Unavailable))
            .transpose()?;
        let target = fence.target();
        let keys = Keys::new(&self.0.scope, target)?;
        timeout(COMMAND_BUDGET, async {
            let mut state = self.load_progress(&keys).await?;
            if state.etag != fence.compare || state.binding.as_ref() != Some(&fence.binding) {
                return Ok(LiveRetirementOutcome::Stale);
            }
            let operation = if let Some(through_step) = through_step {
                let identities = fence.model_items(&state.snapshot, through_step);
                LiveChange::RetireItems { identities }
            } else {
                LiveChange::RetireRun {
                    run_id: fence.run_id.clone(),
                }
            };
            let mutation = LiveMutation {
                binding: fence.binding.clone(),
                run_id: fence.run_id.clone(),
                step: None,
                operation,
            };
            let Some(event) = state.apply(&fence.binding, mutation).map_err(live_unavailable)? else {
                return Ok(LiveRetirementOutcome::Stale);
            };
            let mut binding = fence.binding.clone();
            if through_step.is_none() && state.snapshot.items.is_empty() {
                binding.version = nonce();
                binding.owner.clear();
            }
            let retirement = Retirement {
                fence,
                revision,
                model_only: through_step.is_some(),
            };
            match self
                .commit_removal(
                    &keys,
                    target,
                    &state,
                    &binding,
                    Some(&event),
                    Some(retirement),
                )
                .await?
            {
                Commit::Applied(_) => Ok(LiveRetirementOutcome::Retired),
                Commit::Conflict => Ok(LiveRetirementOutcome::Stale),
            }
        })
        .await
        .map_err(live_unavailable)?
    }

    pub(super) async fn mutate_live(
        &self,
        target: Target<'_>,
        mutation: LiveMutation,
        preview: &mut Option<ConfirmedPreview>,
    ) -> Result<PublishOutcome, BusError> {
        // Move the acknowledgement out before any await. A timeout or cancellation
        // must leave the writer without a base, even if Redis applied the write.
        let previous = preview.take();
        self.ensure_open()?;
        let keys = Keys::new(&self.0.scope, target)?;
        let outcome = timeout(COMMAND_BUDGET, async {
            if let LiveChange::RetireRun { run_id } = &mutation.operation {
                // A put racing retirement must either be included in this removal
                // or fail against the new binding. Retry only definite CAS conflicts.
                for _ in 0..MAX_ACTIVATION_ATTEMPTS {
                    let attempt = LiveMutation {
                        binding: mutation.binding.clone(),
                        run_id: mutation.run_id.clone(),
                        step: mutation.step,
                        operation: LiveChange::RetireRun {
                            run_id: run_id.clone(),
                        },
                    };
                    if let Commit::Applied(outcome) =
                        self.apply_progress(&keys, target, attempt, None, preview).await?
                    {
                        return Ok(outcome);
                    }
                }
                return Err(BusError::LiveUnavailable);
            }
            match self.apply_progress(&keys, target, mutation, previous, preview).await? {
                Commit::Applied(outcome) => Ok(outcome),
                // An append offset can only be applied to the exact input snapshot.
                Commit::Conflict => Ok(PublishOutcome::Dropped),
            }
        })
        .await;
        outcome.map_err(live_unavailable)?
    }

    async fn apply_progress(
        &self,
        keys: &Keys,
        target: Target<'_>,
        mutation: LiveMutation,
        previous: Option<ConfirmedPreview>,
        preview: &mut Option<ConfirmedPreview>,
    ) -> Result<Commit, BusError> {
        if let LiveChange::Apply(LiveOperation::Put { item }) = &mutation.operation
            && let Some(prepared) = prepare_item_insert(&mutation, item)
        {
            return self.insert_item(keys, target, mutation, prepared, preview).await;
        }
        if let Some(previous) = previous
            && let Some(prepared) = prepare_append(&previous, &mutation)
        {
            let member = directory::member(target, &mutation.run_id)?;
            let (mut command, mut next) = Self::item_command(
                keys, &previous.etag, &mutation.binding, member, prepared, false,
            )?;
            command.arg("preview").arg(previous.rev).arg(previous.count).arg(previous.bytes)
                .arg(previous.encoded_item);
            let reply = self.execute(command).await;
            if let Ok([status, loaded @ ..]) = reply.as_deref() && status == "loaded" {
                // A different write preceded this append. Redis returned the same
                // input as live_load_items, without attempting any mutation.
                return self.apply_loaded_items(keys, target, mutation, loaded, preview).await;
            }
            if matches!(reply.as_deref(), Ok([status]) if status == "stale_binding") {
                return Err(BusError::LiveUnavailable);
            }
            let outcome = self.publication_result(Channel::Live, reply).map_err(live_unavailable)?;
            if let Some(base) = &mut next {
                base.published = outcome == PublishOutcome::Published;
                base.evidence = previous.evidence;
            }
            *preview = next;
            return Ok(Commit::Applied(outcome));
        }
        let affected = match &mutation.operation {
            LiveChange::Apply(LiveOperation::Put { item }) | LiveChange::McpPut { item, .. } => vec![item.key.as_str()],
            LiveChange::Apply(LiveOperation::Append { key, .. } | LiveOperation::Patch { key, .. }) => vec![key.as_str()],
            LiveChange::Apply(LiveOperation::Remove { keys }) => keys.iter().map(String::as_str).collect(),
            LiveChange::RetireItems { identities } => identities.iter().map(|item| item.key.as_str()).collect(),
            LiveChange::RetireRun { run_id } => {
                if mutation.step.is_none() && !run_id.is_empty() && *run_id == mutation.run_id {
                    let binding = &mutation.binding;
                    let mut command = keys.request("live_retire_empty");
                    command.arg(&binding.incarnation).arg(&binding.version).arg(&binding.owner)
                        .arg(nonce()).arg(nonce()).arg(super::MAX_DOCS_REVISION)
                        .arg(EMPTY_STATE_TTL.as_millis() as u64);
                    let reply = self.execute(command).await;
                    match reply.as_deref() {
                        Ok([status, fields @ ..]) if status == "loaded" => {
                            let state = Self::decode_progress(fields)?;
                            return self.apply_removal(keys, target, mutation, state).await;
                        }
                        Ok([status]) if status == "stale_binding" => return Err(BusError::LiveUnavailable),
                        _ => return self.publication_result(Channel::Live, reply)
                            .map(Commit::Applied).map_err(live_unavailable),
                    }
                }
                let state = self.load_progress(keys).await?;
                return self.apply_removal(keys, target, mutation, state).await;
            }
        };
        let reply = self.load_items(keys, &affected).await?;
        self.apply_loaded_items(keys, target, mutation, &reply, preview).await
    }

    async fn insert_item(
        &self,
        keys: &Keys,
        target: Target<'_>,
        mutation: LiveMutation,
        (entry_bytes, remaining_bytes, item): (usize, usize, LiveItem),
        preview: &mut Option<ConfirmedPreview>,
    ) -> Result<Commit, BusError> {
        let member = directory::member(target, &mutation.run_id)?;
        let encoded = serde_json::to_string(&item).map_err(live_unavailable)?;
        let binding = &mutation.binding;
        let mut command = keys.request("live_items_commit");
        // Lua supplies the expected state, next revision and count. Here
        // bytes is the entry's contribution, added to the current total there.
        let etag = nonce();
        command.arg("").arg(&etag).arg(&binding.incarnation).arg(&binding.version).arg(&binding.owner)
            .arg("").arg(nonce()).arg(RETAINED_OBSERVATIONS).arg(MAX_RETAINED_BYTES)
            .arg("").arg(member).arg("").arg(entry_bytes)
            .arg("insert").arg(&item.key).arg(&encoded)
            .arg(super::MAX_DOCS_REVISION).arg(live::MAX_ITEMS).arg(remaining_bytes);
        if keep_preview(&item, &encoded) {
            command.arg("preview");
        }
        let mut reply = self.execute(command).await;
        if let Some(mut next) = confirmed_insert(&mut reply, etag, encoded)? {
            let outcome = self.publication_result(Channel::Live, reply).map_err(live_unavailable)?;
            next.published = outcome == PublishOutcome::Published;
            *preview = Some(next);
            return Ok(Commit::Applied(outcome));
        }
        match reply.as_deref() {
            Ok([status, loaded @ ..]) if status == "loaded" => {
                self.apply_loaded_items(keys, target, mutation, loaded, preview).await
            }
            Ok([status]) if status == "stale_binding" => Err(BusError::LiveUnavailable),
            _ => self.publication_result(Channel::Live, reply)
                .map(Commit::Applied).map_err(live_unavailable),
        }
    }

    async fn load_items(&self, keys: &Keys, affected: &[&str]) -> Result<Vec<String>, BusError> {
        if affected.len() > live::MAX_ITEMS {
            return Err(BusError::AtCapacity);
        }
        let mut command = keys.request("live_load_items");
        let affected: std::collections::BTreeSet<_> = affected.iter().copied()
            .filter(|key| !key.is_empty() && key.len() <= 512).collect();
        for key in affected {
            command.arg(key);
        }
        self.execute(command).await.map_err(live_unavailable)
    }

    pub(super) async fn publish_ready_preview(
        &self, target: Target<'_>, binding: &LiveBinding, run_id: &str, step: Option<u64>,
        base: &ConfirmedPreview, docs: Option<&anywhere_engine_store::store::observe::docs::DocsBatch>,
    ) -> Result<bool, BusError> {
        if let Some(docs) = docs {
            if !base.published || !target.matches_docs(docs.scope()) || !docs.ready_for_publication()
                || docs.encoded_len() > MAX_LIVE_DOCUMENT_BYTES
            {
                return Ok(false);
            }
        } else if step.is_some() {
            return Ok(false);
        }
        let Some(state) = complete_preview(base, binding, run_id, step) else { return Ok(false) };
        self.ensure_open().map_err(live_unavailable)?;
        let keys = Keys::new(&self.0.scope, target)?;
        let member = directory::member(target, run_id)?;
        let mutation = LiveMutation {
            binding: binding.clone(), run_id: run_id.to_owned(), step,
            operation: match step {
                Some(_) => LiveChange::Apply(LiveOperation::Remove {
                    keys: state.snapshot.items.keys().cloned().collect(),
                }),
                None => LiveChange::RetireRun { run_id: run_id.to_owned() },
            },
        };
        let Some(remove) = live::prepare(&state.snapshot.items, base.rev, base.count, base.bytes,
            binding, mutation).map_err(mutation_error)? else { return Ok(false) };
        if remove.item_count != 0 || remove.item_bytes != 0 { return Ok(false); }
        let mut command = keys.request(if docs.is_some() { "live_ready_step" } else { "live_remove_unwatched" });
        command.arg(&base.etag).arg(nonce()).arg(&binding.incarnation).arg(&binding.version)
            .arg(&binding.owner).arg(remove.event.rev);
        if docs.is_some() {
            command.arg(nonce()).arg(RETAINED_OBSERVATIONS).arg(MAX_RETAINED_BYTES)
                .arg(serde_json::to_string(&remove.event.operation).map_err(live_unavailable)?);
        } else {
            command.arg("").arg("").arg("").arg("");
        }
        command.arg(member).arg(0).arg(0)
            .arg(if step.is_some() { "capture" } else { "terminal" }).arg(base.rev).arg(base.bytes);
        if let Some(docs) = docs {
            command.arg(docs.coverage().to_rev).arg(nonce()).arg(docs.encode().map_err(live_unavailable)?.as_slice());
        }
        if step.is_none() {
            command.arg(nonce()).arg(EMPTY_STATE_TTL.as_millis() as u64);
        }
        command.arg(remove.removed);
        let reply = self.execute(command).await;
        match reply.as_deref() {
            Ok([status]) if status == "conflict" || status == "watched" => Ok(false),
            Ok([status]) if status == "skipped" => Ok(true),
            Ok([status, bytes]) if status == "docs_only" => {
                self.record(Channel::Docs, bytes.parse().ok());
                self.record(Channel::Live, None);
                Err(BusError::LiveUnavailable)
            }
            _ => self.retirement_result(reply, true).map(|_| true),
        }
    }

    // A complete acknowledgement can retire in the same script that
    // establishes there are no readers. Otherwise defer removal until after
    // docs, dropping the document body before any SQL projection starts.
    pub(super) async fn capture_step<'a>(
        &'a self, target: Target<'_>, binding: &LiveBinding, run_id: &str, step: u64,
        preview: Option<ConfirmedPreview>,
    ) -> Result<StepCapture<'a>, BusError> {
        self.ensure_open().map_err(live_unavailable)?;
        let keys = Keys::new(&self.0.scope, target)?;
        if let Some(state) = preview.as_ref().and_then(|base| complete_preview(base, binding, run_id, Some(step))) {
            let member = directory::member(target, run_id)?;
            let mut capture = keys.request("live_remove_unwatched");
            capture.arg(&state.etag).arg(nonce()).arg(&binding.incarnation).arg(&binding.version)
                .arg(&binding.owner).arg(state.snapshot.rev + 1)
                .arg("").arg("").arg("").arg("").arg(member).arg(0).arg(0)
                .arg("capture").arg(state.snapshot.rev).arg(state.item_bytes);
            for key in state.snapshot.items.keys() {
                capture.arg(key);
            }
            // A lost reply can mean the unwatched retirement succeeded:
            // only an explicit, mutation-free conflict permits another read.
            let reply = self.execute(capture).await.map_err(live_unavailable)?;
            match reply.as_slice() {
                [status] if status == "skipped" => {
                    return Ok(StepCapture { watched: false, identities: Vec::new(), remove: None });
                }
                [status] if status == "watched" => {
                    return self.defer_step(&keys, target, binding, run_id, step, true, state);
                }
                [status] if status == "conflict" => {}
                _ => return Err(BusError::LiveUnavailable),
            }
        }
        let reply = self.execute_in(Lane::Read, keys.request("live_step")).await.map_err(live_unavailable)?;
        let (watched, fields) = match reply.as_slice() {
            [flag, fields @ ..] if flag == "watched" => (true, fields),
            [flag, fields @ ..] if flag == "unwatched" => (false, fields),
            _ => return Err(BusError::LiveUnavailable),
        };
        let state = Self::decode_progress(fields)?;
        self.defer_step(&keys, target, binding, run_id, step, watched, state)
    }

    fn defer_step<'a>(
        &'a self, keys: &Keys, target: Target<'_>, binding: &LiveBinding, run_id: &str, step: u64,
        watched: bool, state: Progress,
    ) -> Result<StepCapture<'a>, BusError> {
        if state.binding.as_ref() != Some(binding) {
            return Ok(StepCapture { watched, identities: Vec::new(), remove: None });
        }
        let snapshot = state.snapshot;
        let identities = snapshot.model_identities(run_id, step);
        let mutation = LiveMutation {
            binding: binding.clone(), run_id: run_id.to_owned(), step: Some(step),
            operation: LiveChange::Apply(LiveOperation::Remove {
                keys: identities.iter().map(|id| id.key.clone()).collect(),
            }),
        };
        let Some(prepared) = live::prepare(&snapshot.items, snapshot.rev, snapshot.items.len(),
            state.item_bytes, binding, mutation).map_err(mutation_error)? else {
            return Ok(StepCapture { watched, identities, remove: None });
        };
        let member = directory::member(target, run_id)?;
        let (command, _) = Self::item_command(keys, &state.etag, binding, member, prepared, !watched)?;
        let remove = Box::pin(async move {
            match self.submit_progress(command, None, None).await? {
                Commit::Applied(PublishOutcome::Skipped | PublishOutcome::Published) => Ok(StepRemoval::Applied),
                Commit::Applied(PublishOutcome::Dropped) => Err(BusError::LiveUnavailable),
                Commit::Conflict => Ok(StepRemoval::Conflict),
            }
        });
        Ok(StepCapture { watched, identities, remove: Some(remove) })
    }

    async fn apply_loaded_items(
        &self, keys: &Keys, target: Target<'_>, mutation: LiveMutation, reply: &[String],
        preview: &mut Option<ConfirmedPreview>,
    ) -> Result<Commit, BusError> {
        let (etag, binding, rev, count, bytes, fields) = decode_state(reply)?;
        let binding = binding.ok_or(BusError::LiveUnavailable)?;
        let mut items = BTreeMap::new();
        for value in fields {
            let item: LiveItem = decode_json(value)?;
            items.insert(item.key.clone(), item);
        }
        let permit = match &mutation.operation {
            LiveChange::McpPut { permit, .. } => Some(permit.clone()),
            _ => None,
        };
        let member = directory::member(target, &mutation.run_id)?;
        let Some(prepared) = live::prepare(&items, rev, count, bytes, &binding, mutation)
            .map_err(mutation_error)? else { return Ok(Commit::Applied(PublishOutcome::Skipped)) };
        let (command, mut next) = Self::item_command(keys, etag, &binding, member, prepared, false)?;
        let result = self.submit_progress(command, None, permit.as_deref()).await?;
        if let Some(base) = &mut next {
            base.published = matches!(result, Commit::Applied(PublishOutcome::Published));
        }
        if matches!(result, Commit::Applied(PublishOutcome::Skipped | PublishOutcome::Published)) {
            *preview = next;
        }
        Ok(result)
    }

    fn item_command(
        keys: &Keys, etag: &str, binding: &LiveBinding, member: String,
        prepared: live::PreparedLive, require_unwatched: bool,
    ) -> Result<(redis::ScriptInvocation<'static>, Option<ConfirmedPreview>), BusError> {
        let is_put = matches!(&prepared.event.operation, LiveOperation::Put { .. });
        // A Put's operation carries the same item as the snapshot write.
        // Redis wraps the item as an event only when a reader is present.
        // An unwatched removal is refused before any mutation if a subscriber
        // opened after capture, so there is no event payload to transport.
        let event = if is_put || require_unwatched {
            String::new()
        } else {
            serde_json::to_string(&prepared.event.operation).map_err(live_unavailable)?
        };
        let mut command = keys.request(if require_unwatched { "live_remove_unwatched" } else { "live_items_commit" });
        let next_etag = nonce();
        command.arg(etag).arg(&next_etag).arg(&binding.incarnation).arg(&binding.version).arg(&binding.owner)
            .arg(prepared.event.rev);
        if require_unwatched {
            // No stream, event nonce or retention settings in this operation.
            if !prepared.items.is_empty() { return Err(BusError::LiveUnavailable); }
            command.arg("").arg("").arg("");
        } else {
            command.arg(nonce()).arg(RETAINED_OBSERVATIONS).arg(MAX_RETAINED_BYTES);
        }
        command.arg(event).arg(member).arg(prepared.item_count).arg(prepared.item_bytes);
        let mut next = None;
        if let Some((key, item)) = prepared.items.into_iter().next() {
            let encoded_item = serde_json::to_string(&item).map_err(live_unavailable)?;
            command.arg(if is_put { "put_event" } else { "put" }).arg(key).arg(&encoded_item);
            if keep_preview(&item, &encoded_item) {
                next = Some(ConfirmedPreview {
                    etag: next_etag, encoded_item, evidence: None, published: false, rev: prepared.event.rev,
                    count: prepared.item_count, bytes: prepared.item_bytes,
                });
            }
        } else {
            command.arg("remove").arg(prepared.removed);
        }
        Ok((command, next))
    }

    async fn apply_removal(
        &self,
        keys: &Keys,
        target: Target<'_>,
        mutation: LiveMutation,
        mut state: Progress,
    ) -> Result<Commit, BusError> {
        let mut binding = state.binding.take().ok_or(BusError::LiveUnavailable)?;
        let terminal = matches!(&mutation.operation, LiveChange::RetireRun { .. });
        let event = state.apply(&binding, mutation).map_err(mutation_error)?;
        if terminal && state.snapshot.items.is_empty() {
            binding.version = nonce();
            binding.owner.clear();
        } else if event.is_none() {
            return Ok(Commit::Applied(PublishOutcome::Skipped));
        }
        self.commit_removal(keys, target, &state, &binding, event.as_ref(), None)
            .await
    }

    async fn commit_removal(
        &self,
        keys: &Keys,
        target: Target<'_>,
        state: &Progress,
        binding: &LiveBinding,
        event: Option<&LiveEvent>,
        retirement: Option<Retirement<'_>>,
    ) -> Result<Commit, BusError> {
        let snapshot = &state.snapshot;
        let removed = match event.map(|event| &event.operation) {
            Some(LiveOperation::Remove { keys }) => keys.as_slice(),
            None => &[],
            _ => return Err(BusError::LiveUnavailable),
        };
        let removed = serde_json::to_string(removed).map_err(live_unavailable)?;
        // Redis stores the typed operation in a separate field from its revision.
        // The SSE encoder flattens these only when producing the public frame.
        let payload = event
            .map(|event| serde_json::to_string(&event.operation))
            .transpose()
            .map_err(live_unavailable)?
            .unwrap_or_default();
        if live::document_bytes(snapshot.rev, snapshot.items.len(), state.item_bytes) > MAX_LIVE_DOCUMENT_BYTES || payload.len() > MAX_LIVE_DOCUMENT_BYTES {
            return Err(BusError::AtCapacity);
        }
        let empty_ttl = if snapshot.items.is_empty() && binding.owner.is_empty() {
            EMPTY_STATE_TTL.as_millis().to_string()
        } else {
            String::new()
        };
        let mut command = keys.request("live_commit");
        command
            .arg(&state.etag)
            .arg(nonce())
            .arg(&binding.incarnation)
            .arg(&binding.version)
            .arg(&binding.owner)
            .arg(removed)
            .arg(snapshot.rev)
            .arg(nonce())
            .arg(RETAINED_OBSERVATIONS)
            .arg(MAX_RETAINED_BYTES)
            .arg(payload)
            .arg(empty_ttl)
            .arg(directory::members(target, snapshot)?)
            .arg(snapshot.items.len())
            .arg(state.item_bytes);
        if let Some(retirement) = &retirement {
            let fence = retirement.fence;
            command
                .arg(directory::member(target, &fence.run_id)?)
                .arg(
                    retirement
                        .revision
                        .map(|rev| rev.to_string())
                        .unwrap_or_default(),
                )
                .arg(nonce())
                .arg(&fence.binding.incarnation)
                .arg(&fence.binding.version)
                .arg(&fence.binding.owner)
                .arg(u8::from(retirement.model_only));
        }
        self.submit_progress(command, retirement, None).await
    }

    async fn submit_progress(
        &self, command: redis::ScriptInvocation<'_>, retirement: Option<Retirement<'_>>,
        permit: Option<&McpPutPermit>,
    ) -> Result<Commit, BusError> {
        let reply = match permit {
            Some(permit) => match self.0.connection
                .run_admitted(Lane::Publish, Request::Script(command), Some(permit))
                .await
            {
                Ok(None) => return Ok(Commit::Applied(PublishOutcome::Skipped)),
                Ok(Some(reply)) => Ok(reply),
                Err(error) => Err(error),
            },
            None => self.execute(command).await,
        };
        if matches!(reply.as_deref(), Ok([status]) if status == "conflict") {
            return Ok(Commit::Conflict);
        }
        if let Some(retirement) = retirement {
            return self.retirement_result(reply, retirement.revision.is_some());
        }
        Ok(Commit::Applied(
            self.publication_result(Channel::Live, reply)
                .map_err(live_unavailable)?,
        ))
    }

    fn retirement_result(
        &self,
        reply: Result<Vec<String>, BusError>,
        commits_docs: bool,
    ) -> Result<Commit, BusError> {
        if let Ok([status, docs, live]) = reply.as_deref()
            && status == "retired"
            && let (Ok(docs), Ok(live)) = (docs.parse::<u64>(), live.parse::<u64>())
        {
            if docs > 0 {
                self.record(Channel::Docs, Some(docs));
            }
            if live > 0 {
                self.record(Channel::Live, Some(live));
            }
            let outcome = if live == 0 {
                PublishOutcome::Skipped
            } else {
                PublishOutcome::Published
            };
            return Ok(Commit::Applied(outcome));
        }
        if commits_docs {
            self.record(Channel::Docs, None);
        }
        self.record(Channel::Live, None);
        Err(BusError::LiveUnavailable)
    }
}

type DecodedState<'a> = (&'a str, Option<LiveBinding>, u64, usize, usize, &'a [String]);

// Keep only the most recent small text base per consumer. Larger replies
// use the normal read path rather than retaining a whole model response.
pub(super) fn keep_preview(item: &LiveItem, encoded: &str) -> bool {
    matches!(item.details, live::LiveKind::ToolCall { .. })
        || (encoded.len() <= 16 * 1024 && matches!(item.details,
            live::LiveKind::Text { .. } | live::LiveKind::Thinking { .. }))
}

pub(super) fn confirmed_insert(
    reply: &mut Result<Vec<String>, BusError>, etag: String, encoded_item: String,
) -> Result<Option<ConfirmedPreview>, BusError> {
    let Ok(fields) = reply else { return Ok(None) };
    if !fields.first().is_some_and(|flag| flag == "inserted") { return Ok(None); }
    let [_, rev, count, bytes, ..] = fields.as_slice() else { return Err(BusError::LiveUnavailable); };
    let rev = rev.parse().map_err(live_unavailable)?;
    let count = count.parse().map_err(live_unavailable)?;
    let bytes = bytes.parse().map_err(live_unavailable)?;
    fields.drain(..4);
    Ok(Some(ConfirmedPreview { etag, encoded_item, evidence: None, published: false, rev, count, bytes }))
}

// The last acknowledged put/append is a complete document only if all
// entries are accounted for. Never infer another item from its key or count.
fn complete_preview(base: &ConfirmedPreview, binding: &LiveBinding, run_id: &str, step: Option<u64>) -> Option<Progress> {
    if base.rev >= super::MAX_DOCS_REVISION as u64 || base.count != 1 + usize::from(base.evidence.is_some()) {
        return None;
    }
    let item: LiveItem = decode_json(&base.encoded_item).ok()?;
    let mut items = BTreeMap::new();
    let mut bytes = 0;
    for item in std::iter::once(item).chain(base.evidence.clone()) {
        if !item.is_model_progress() || item.run_id != run_id || step.is_some_and(|step| item.step != step) { return None; }
        bytes += live::entry_bytes(&item).ok()?;
        if items.insert(item.key.clone(), item).is_some() { return None; }
    }
    if bytes != base.bytes || live::document_bytes(base.rev, base.count, bytes) > MAX_LIVE_DOCUMENT_BYTES {
        return None;
    }
    Some(Progress {
        etag: base.etag.clone(), binding: Some(binding.clone()), item_bytes: bytes,
        snapshot: LiveSnapshot { rev: base.rev, items },
    })
}

// A failed speculative check says nothing about the current document. Read it
// normally if this key, offset or budget cannot use the acknowledged base.
fn prepare_append(previous: &ConfirmedPreview, mutation: &LiveMutation) -> Option<live::PreparedLive> {
    let LiveChange::Apply(operation @ LiveOperation::Append { key, .. }) = &mutation.operation else {
        return None;
    };
    let item: LiveItem = decode_json(&previous.encoded_item).ok()?;
    if item.key != *key { return None; }
    let items = BTreeMap::from([(key.clone(), item)]);
    live::prepare(&items, previous.rev, previous.count, previous.bytes, &mutation.binding,
        LiveMutation {
            binding: mutation.binding.clone(), run_id: mutation.run_id.clone(), step: mutation.step,
            operation: LiveChange::Apply(operation.clone()),
        }).ok().flatten()
}

fn prepare_item_insert(mutation: &LiveMutation, item: &LiveItem) -> Option<(usize, usize, LiveItem)> {
    // Validate and normalize with the shared Rust transition. Redis checks the
    // empty-key assumption and the actual binding before it applies this result.
    let prepared = live::prepare(
        &BTreeMap::new(), 0, 0, 0, &mutation.binding,
        LiveMutation {
            binding: mutation.binding.clone(),
            run_id: mutation.run_id.clone(),
            step: mutation.step,
            operation: LiveChange::Apply(LiveOperation::Put { item: item.clone() }),
        },
    ).ok().flatten()?;
    let max_revision = super::MAX_DOCS_REVISION as u64;
    // The candidate was encoded at revision 1. Reserve the full revision width
    // for both encodings. Close to a limit, the loaded path uses exact sizes.
    if prepared.event_bytes + max_revision.ilog10() as usize > MAX_LIVE_DOCUMENT_BYTES {
        return None;
    }
    let remaining = MAX_LIVE_DOCUMENT_BYTES.checked_sub(
        live::document_bytes(max_revision, 1, prepared.item_bytes),
    )?;
    let (_, item) = prepared.items.into_iter().next()?;
    Some((prepared.item_bytes, remaining, item))
}

fn decode_state(reply: &[String]) -> Result<DecodedState<'_>, BusError> {
    let [etag, incarnation, version, owner, rev, count, bytes, fields @ ..] = reply else {
        return Err(BusError::LiveUnavailable);
    };
    let binding = (!etag.is_empty()).then(|| LiveBinding {
        incarnation: incarnation.clone(), version: version.clone(), owner: owner.clone(),
    });
    let rev = rev.parse::<u64>().ok().filter(|&rev| rev <= super::MAX_DOCS_REVISION as u64)
        .ok_or(BusError::LiveUnavailable)?;
    let count = count.parse::<usize>().ok().filter(|&count| count <= live::MAX_ITEMS)
        .ok_or(BusError::LiveUnavailable)?;
    let bytes = bytes.parse::<usize>().ok().filter(|&bytes| bytes <= MAX_LIVE_DOCUMENT_BYTES)
        .ok_or(BusError::LiveUnavailable)?;
    Ok((etag, binding, rev, count, bytes, fields))
}

fn mutation_error(error: LiveError) -> BusError {
    match error {
        LiveError::AtCapacity => BusError::AtCapacity,
        LiveError::Invalid | LiveError::StaleBinding => BusError::LiveUnavailable,
    }
}

pub(super) fn decode_live_event(version: &str, payload: &str) -> Result<LiveEvent, BusError> {
    if payload.len() > MAX_LIVE_DOCUMENT_BYTES {
        return Err(BusError::LiveUnavailable);
    }
    let rev = version
        .parse::<u64>()
        .ok()
        .filter(|&revision| revision > 0 && revision <= super::MAX_DOCS_REVISION as u64)
        .ok_or(BusError::LiveUnavailable)?;
    let operation = decode_json(payload)?;
    Ok(LiveEvent { rev, operation })
}

fn decode_json<T: serde::de::DeserializeOwned>(payload: &str) -> Result<T, BusError> {
    // With serde_json's arbitrary precision enabled, tagged enum fields need
    // Value's number conversion before Serde buffers floating-point numbers.
    let value = serde_json::from_str(payload).map_err(live_unavailable)?;
    serde_json::from_value(value).map_err(live_unavailable)
}

fn live_unavailable(_: impl Sized) -> BusError {
    BusError::LiveUnavailable
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, atomic::AtomicBool};

    use crate::message_bus::{MessageBus, ObservationEvent, ObservationRead, ObservationRecord,
        live::{LiveIdentity, LiveItem, LiveKind, LiveOperation}};

    use super::{super::tests::{IsolatedRedis, command_calls, inspect}, *};
    use crate::message_bus::live::AppendField;

    const TARGET: Target<'static> = Target { product_id: "product", session_id: "append", agent_id: "agent" };

    fn change(binding: &LiveBinding, operation: LiveOperation) -> LiveMutation {
        LiveMutation {
            binding: binding.clone(), run_id: "run".into(), step: Some(1),
            operation: LiveChange::Apply(operation),
        }
    }

    fn tool(binding: &LiveBinding, key: &str, arguments: &str) -> LiveMutation {
        change(binding, LiveOperation::Put { item: LiveItem {
            key: key.into(), run_id: "run".into(), step: 1, started_at: 1.25,
            details: LiveKind::ToolCall {
                call_id: key.into(), name: "Read".into(), index: 0,
                arguments: arguments.into(), title: Some("读取".into()),
            },
        }})
    }

    fn append(binding: &LiveBinding, key: &str, offset: u64, text: &str) -> LiveMutation {
        change(binding, LiveOperation::Append {
            key: key.into(), field: AppendField::Arguments, offset, text: text.into(), stats: None,
        })
    }

    async fn bind(bus: &RedisObservation) -> LiveBinding {
        let challenge = bus.prepare_live(TARGET).await.unwrap();
        bus.activate_live(TARGET, &challenge, "writer").await.unwrap()
    }

    async fn checked_append(
        writer: &RedisObservation, preview: &mut Option<ConfirmedPreview>, mutation: LiveMutation,
    ) -> PublishOutcome {
        let scripts = command_calls(writer, "evalsha").await;
        let reads = command_calls(writer, "hmget").await;
        let outcome = writer.publish_progress(TARGET, mutation, preview).await.unwrap();
        assert_eq!((command_calls(writer, "evalsha").await - scripts,
            command_calls(writer, "hmget").await - reads), (1, 1));
        outcome
    }

    #[tokio::test]
    async fn model_transition_confirms_the_base_for_each_streamed_append() {
        use crate::message_bus::live::LiveStats;
        let fixture = IsolatedRedis::start().await;
        let writer = fixture.bus();
        let reader = fixture.bus();
        let binding = bind(&writer).await;
        let mut preview = None;
        let marker = LiveItem {
            key: "attempt".into(), run_id: "run".into(), step: 1, started_at: 1.25,
            details: LiveKind::ModelAttempt { attempt: 1 },
        };
        let keys = [marker.key.clone()];
        writer.try_model_transition(TARGET, &binding, &keys, &marker, true, &mut preview).await.unwrap();
        let text = LiveItem {
            key: "text".into(), details: LiveKind::Text {
                attempt: 1, text: "雪".into(),
                stats: LiveStats { first_token_ms: Some(1), output_tokens: 1, tokens_per_s: None, estimated: true },
            }, ..marker
        };
        writer.try_model_transition(TARGET, &binding, &keys, &text, true, &mut preview).await.unwrap();
        let delta = |offset| change(&binding, LiveOperation::Append {
            key: "text".into(), field: AppendField::Text, offset, text: "花".into(), stats: None,
        });
        assert_eq!(checked_append(&writer, &mut preview, delta(1)).await, PublishOutcome::Skipped);
        let mut watch = reader.subscribe(TARGET).await.unwrap();
        assert_eq!(checked_append(&writer, &mut preview, delta(2)).await, PublishOutcome::Published);
        let after = reader.observation_snapshot(TARGET).await.unwrap();
        assert_eq!(after.rev, 5);
        assert!(matches!(&after.items["text"].details, LiveKind::Text { text, .. } if text == "雪花花"));
        assert_eq!(writer.stats().live.count, 1);
        watch.reader.close().await.unwrap();
    }

    // @proves MB-06 MB-08 SV-13
    #[tokio::test]
    async fn acknowledged_step_checks_late_readers_changed_documents_and_writer_handoff() {
        let fixture = IsolatedRedis::start().await;
        let writer = fixture.bus();
        let observer = fixture.bus();
        let binding = bind(&writer).await;
        let mut preview = None;
        writer.publish_progress(TARGET, tool(&binding, "a", "雪"), &mut preview).await.unwrap();
        assert!(preview.is_some());
        let mut watch = observer.subscribe(TARGET).await.unwrap();
        let reads = command_calls(&writer, "hgetall").await;
        let capture = writer.capture_step(TARGET, &binding, "run", 1, preview.take()).await.unwrap();
        assert_eq!(command_calls(&writer, "hgetall").await, reads);
        assert!(capture.watched);
        assert_eq!(capture.identities.len(), 1);
        assert_eq!(observer.observation_snapshot(TARGET).await.unwrap().rev, 1);
        // A new revision while the publisher is preparing docs invalidates
        // the deferred write, even for the same binding.
        writer.publish_progress(TARGET, append(&binding, "a", 1, "花"), &mut preview).await.unwrap();
        assert!(matches!(capture.remove.unwrap().await.unwrap(), StepRemoval::Conflict));
        watch.reader.close().await.unwrap();
        assert!(preview.is_some());
        let mut next_step = tool(&binding, "b", "later");
        next_step.step = Some(2);
        let LiveChange::Apply(LiveOperation::Put { item }) = &mut next_step.operation else { unreachable!() };
        item.step = 2;
        writer.publish_progress(TARGET, next_step, &mut None).await.unwrap();
        let reads = command_calls(&writer, "hgetall").await;
        let stale = writer.capture_step(TARGET, &binding, "run", 1, preview.take()).await.unwrap();
        assert_eq!(command_calls(&writer, "hgetall").await, reads + 1);
        assert!(!stale.watched);
        assert_eq!(stale.identities.len(), 1);
        assert_eq!(stale.identities[0].key, "a");
        assert!(matches!(stale.remove.unwrap().await.unwrap(), StepRemoval::Applied));
        let left = writer.observation_snapshot(TARGET).await.unwrap();
        assert_eq!(left.items.keys().collect::<Vec<_>>(), ["b"]);
        let successor = bind(&observer).await;
        observer.publish_progress(TARGET, tool(&successor, "a", "new"), &mut preview).await.unwrap();
        assert!(preview.is_some());
        let newer = bind(&writer).await;
        writer.publish_progress(TARGET, tool(&newer, "a", "current"), &mut None).await.unwrap();
        let replaced = observer.capture_step(TARGET, &successor, "run", 1, preview).await.unwrap();
        assert!(replaced.remove.is_none());
        let (current, state) = observer.stop_snapshot(TARGET).await.unwrap().unwrap();
        assert!(current == newer);
        assert!(matches!(&state.items["a"].details, LiveKind::ToolCall { arguments, .. } if arguments == "current"));
    }

    #[tokio::test]
    async fn confirmed_append_uses_one_script_and_observes_first_and_expired_watch() {
        let fixture = IsolatedRedis::start().await;
        let writer = fixture.bus();
        let observer = fixture.bus();
        let binding = bind(&writer).await;
        let mut preview = None;
        writer.publish_progress(TARGET, tool(&binding, "a", "雪"), &mut preview).await.unwrap();
        assert_eq!(checked_append(&writer, &mut preview, append(&binding, "a", 1, "🌱")).await,
            PublishOutcome::Skipped);
        assert_eq!(command_calls(&writer, "xadd").await, 0);
        assert_eq!(command_calls(&writer, "publish").await, 0);
        let (_, stopped) = observer.stop_snapshot(TARGET).await.unwrap().unwrap();
        assert!(matches!(&stopped.items["a"].details, LiveKind::ToolCall { arguments, .. } if arguments == "雪🌱"));

        let mut watch = observer.subscribe(TARGET).await.unwrap();
        let opening = observer.observation_snapshot(TARGET).await.unwrap();
        assert_eq!(opening.rev, 2);
        assert!(opening.items == stopped.items);
        assert_eq!(checked_append(&writer, &mut preview, append(&binding, "a", 2, "\"\\")).await,
            PublishOutcome::Published);
        let ObservationRead::Event { event: ObservationRecord::Live(event), .. } =
            watch.reader.next(&watch.start).await.unwrap() else { panic!("missing append") };
        assert_eq!(event.rev, 3);
        assert!(matches!(event.operation, LiveOperation::Append { offset: 2, text, .. } if text == "\"\\"));

        // Expire the lease score while its stream and per-reader lease key still
        // exist. The sorted set remains the shared publication authority.
        let keys = Keys::new(&writer.0.scope, TARGET).unwrap();
        let mut leases = redis::cmd("ZRANGE");
        leases.arg(&keys.leases).arg(0).arg(0);
        let ids: Vec<String> = inspect(&writer, leases).await;
        let mut expire = redis::cmd("ZADD");
        expire.arg(keys.leases).arg(1).arg(&ids[0]);
        assert_eq!(inspect::<u64>(&writer, expire).await, 0);
        assert_eq!(checked_append(&writer, &mut preview, append(&binding, "a", 4, "尾")).await,
            PublishOutcome::Skipped);
        assert_eq!(command_calls(&writer, "publish").await, 1);
        assert_eq!(command_calls(&writer, "xadd").await, 2); // Anchor and watched append.
        let (owner, snapshot) = observer.stop_snapshot(TARGET).await.unwrap().unwrap();
        assert!(owner == binding);
        assert_eq!(snapshot.rev, 4);
        assert!(matches!(&snapshot.items["a"].details, LiveKind::ToolCall { arguments, title, .. }
            if arguments == "雪🌱\"\\尾" && title.as_deref() == Some("读取")));
    }

    #[tokio::test]
    async fn confirmed_append_reloads_interleaved_keys_and_fences_a_second_conflict() {
        let fixture = IsolatedRedis::start().await;
        let writer = fixture.bus();
        let other = fixture.bus();
        let binding = bind(&writer).await;
        let mut preview = None;
        writer.publish_progress(TARGET, tool(&binding, "a", "A"), &mut preview).await.unwrap();
        other.publish_observation(TARGET, ObservationEvent::Live(tool(&binding, "b", "B"))).await.unwrap();
        let mut watch = other.subscribe(TARGET).await.unwrap();
        let before = command_calls(&writer, "evalsha").await;
        assert_eq!(writer.publish_progress(TARGET, append(&binding, "a", 1, "1"), &mut preview).await,
            Ok(PublishOutcome::Published));
        assert_eq!(command_calls(&writer, "evalsha").await - before, 2);
        assert_eq!(command_calls(&writer, "publish").await, 1);
        let ObservationRead::Event { event: ObservationRecord::Live(event), .. } =
            watch.reader.next(&watch.start).await.unwrap() else { panic!("missing rebased append") };
        assert_eq!(event.rev, 3);
        assert!(matches!(event.operation, LiveOperation::Append { key, offset: 1, text, .. }
            if key == "a" && text == "1"));

        // A second change between the fallback read and its conditional write
        // must yield a conflict. Applying this offset again would duplicate it.
        let keys = Keys::new(&writer.0.scope, TARGET).unwrap();
        let loaded = writer.load_items(&keys, &["a"]).await.unwrap();
        other.publish_observation(TARGET, ObservationEvent::Live(append(&binding, "a", 2, "2"))).await.unwrap();
        let mut conflict_preview = None;
        let stale = writer.apply_loaded_items(
            &keys, TARGET, append(&binding, "a", 2, "lost"), &loaded, &mut conflict_preview,
        ).await.unwrap();
        assert!(matches!(stale, Commit::Conflict));
        assert!(conflict_preview.is_none());
        writer.publish_progress(TARGET, append(&binding, "b", 1, "3"), &mut preview).await.unwrap();
        assert_eq!(checked_append(&writer, &mut preview, append(&binding, "b", 2, "4")).await,
            PublishOutcome::Published);
        let snapshot = other.observation_snapshot(TARGET).await.unwrap();
        assert_eq!(snapshot.rev, 6);
        assert_eq!(snapshot.items.len(), 2);
        assert!(matches!(&snapshot.items["a"].details, LiveKind::ToolCall { arguments, .. } if arguments == "A12"));
        assert!(matches!(&snapshot.items["b"].details, LiveKind::ToolCall { arguments, .. } if arguments == "B34"));
        assert_eq!(command_calls(&writer, "publish").await, 4);
        watch.reader.close().await.unwrap();
    }

    #[tokio::test]
    async fn confirmed_append_rechecks_same_key_offsets_and_replaced_writer() {
        let fixture = IsolatedRedis::start().await;
        let writer = fixture.bus();
        let other = fixture.bus();
        let binding = bind(&writer).await;
        let mut preview = None;
        writer.publish_progress(TARGET, tool(&binding, "a", "雪"), &mut preview).await.unwrap();
        other.publish_observation(TARGET, ObservationEvent::Live(append(&binding, "a", 1, "字"))).await.unwrap();
        assert_eq!(writer.publish_progress(TARGET, append(&binding, "a", 1, "错"), &mut preview).await,
            Err(BusError::LiveUnavailable));
        assert!(preview.is_none());
        let snapshot = other.observation_snapshot(TARGET).await.unwrap();
        assert_eq!(snapshot.rev, 2);
        assert!(matches!(&snapshot.items["a"].details, LiveKind::ToolCall { arguments, .. } if arguments == "雪字"));

        writer.publish_progress(TARGET, tool(&binding, "b", "x"), &mut preview).await.unwrap();
        let challenge = other.prepare_live(TARGET).await.unwrap();
        let successor = other.activate_live(TARGET, &challenge, "successor").await.unwrap();
        other.publish_observation(TARGET, ObservationEvent::Live(tool(&successor, "b", "y"))).await.unwrap();
        let before = other.observation_snapshot(TARGET).await.unwrap();
        assert_eq!(writer.publish_progress(TARGET, append(&binding, "b", 1, "z"), &mut preview).await,
            Err(BusError::LiveUnavailable));
        assert!(preview.is_none());
        let (current, after) = other.stop_snapshot(TARGET).await.unwrap().unwrap();
        assert!(current == successor && before.items == after.items);
        assert_eq!(before.rev, after.rev);
    }

    #[tokio::test]
    async fn confirmed_append_timeout_discards_preview_without_replay() {
        let fixture = IsolatedRedis::start().await;
        let writer = fixture.bus();
        let binding = bind(&writer).await;
        let mut preview = None;
        writer.publish_progress(TARGET, tool(&binding, "a", "x"), &mut preview).await.unwrap();
        assert!(preview.is_some());
        let writes = command_calls(&writer, "hset").await;
        let mut pause = redis::cmd("CLIENT");
        pause.arg("PAUSE").arg(10000).arg("WRITE");
        assert_eq!(inspect::<String>(&writer, pause).await, "OK");
        let append = writer.publish_progress(TARGET, append(&binding, "a", 1, "y"), &mut preview);
        assert!(timeout(Duration::from_millis(200), append).await.is_err());
        assert!(preview.is_none());
        let mut resume = redis::cmd("CLIENT");
        resume.arg("UNPAUSE");
        assert_eq!(inspect::<String>(&writer, resume).await, "OK");
        let (_, snapshot) = writer.stop_snapshot(TARGET).await.unwrap().unwrap();
        // A cancelled socket can close before or after Redis applies its one write.
        let applied = command_calls(&writer, "hset").await - writes;
        assert!(applied <= 1);
        assert_eq!(snapshot.rev, 1 + applied);
        assert!(matches!(&snapshot.items["a"].details, LiveKind::ToolCall { arguments, .. }
            if arguments == if applied == 0 { "x" } else { "xy" }));
    }

    #[tokio::test]
    async fn confirmed_append_enforces_the_exact_document_byte_limit() {
        let fixture = IsolatedRedis::start().await;
        let writer = fixture.bus();
        let binding = bind(&writer).await;
        let mut preview = None;
        let mut filler = tool(&binding, "filler", "");
        let first = tool(&binding, "a", "");
        let LiveChange::Apply(LiveOperation::Put { item: large }) = &mut filler.operation else { unreachable!() };
        let LiveChange::Apply(LiveOperation::Put { item: small }) = &first.operation else { unreachable!() };
        let base = live::document_bytes(3, 2, live::entry_bytes(large).unwrap() + live::entry_bytes(small).unwrap());
        let LiveKind::ToolCall { arguments, .. } = &mut large.details else { unreachable!() };
        *arguments = "a".repeat(MAX_LIVE_DOCUMENT_BYTES - base - 30);
        writer.publish_observation(TARGET, ObservationEvent::Live(filler)).await.unwrap();
        writer.publish_progress(TARGET, first, &mut preview).await.unwrap();
        assert!(preview.is_some());
        assert_eq!(checked_append(&writer, &mut preview, append(&binding, "a", 0, &"雪".repeat(10))).await,
            PublishOutcome::Skipped);
        assert_eq!(writer.publish_progress(TARGET, append(&binding, "a", 10, "x"), &mut preview).await,
            Err(BusError::AtCapacity));
        assert!(preview.is_none());
        let (_, snapshot) = writer.stop_snapshot(TARGET).await.unwrap().unwrap();
        assert_eq!(snapshot.rev, 3);
        assert_eq!(serde_json::to_vec(&snapshot).unwrap().len(), MAX_LIVE_DOCUMENT_BYTES);
        assert_eq!(command_calls(&writer, "xadd").await, 0);
    }

    #[tokio::test]
    async fn mcp_commit_permit_orders_finish_and_redis_publication() {
        let redis = IsolatedRedis::start().await;
        let writer = redis.bus();
        let target = Target { product_id: "product", session_id: "mcp-session", agent_id: "m" };
        let keys = Keys::new(&writer.0.scope, target).unwrap();
        let challenge = writer.prepare_live(target).await.unwrap();
        let binding = writer.activate_live(target, &challenge, "mcp-owner").await.unwrap();
        let mut watch = writer.subscribe(target).await.unwrap();
        let (stopping, _) = tokio::sync::watch::channel(false);
        let muted = Arc::new(AtomicBool::new(false));
        let item = LiveItem {
            key: "live:run:mcp:gated".into(), run_id: "run".into(), step: 0, started_at: 1.0,
            details: LiveKind::McpPrepare { name: "gated".into() },
        };
        let start = |permit| LiveMutation {
            binding: binding.clone(), run_id: item.run_id.clone(), step: Some(item.step),
            operation: LiveChange::McpPut { item: item.clone(), permit },
        };

        // Finish while the writer is between its Redis read and the commit.
        let loaded = writer.load_items(&keys, &[&item.key]).await.unwrap();
        let permit = Arc::new(McpPutPermit::new(muted.clone(), stopping.subscribe()));
        permit.finish();
        assert!(matches!(writer.apply_loaded_items(&keys, target, start(permit.clone()), &loaded, &mut None).await.unwrap(),
            Commit::Applied(PublishOutcome::Skipped)));
        assert!(!permit.admitted());
        assert_eq!(writer.stats().live.count, 0);
        assert!(writer.observation_snapshot(target).await.unwrap().items.is_empty());

        let permit = Arc::new(McpPutPermit::new(muted, stopping.subscribe()));
        assert_eq!(writer.publish_observation(target, ObservationEvent::Live(start(permit.clone()))).await.unwrap(),
            PublishOutcome::Published);
        assert!(permit.admitted());
        permit.finish();
        let remove = LiveMutation {
            binding: binding.clone(), run_id: item.run_id.clone(), step: None,
            operation: LiveChange::RetireItems { identities: vec![LiveIdentity::from(&item)] },
        };
        assert_eq!(writer.publish_observation(target, ObservationEvent::Live(remove)).await.unwrap(),
            PublishOutcome::Published);
        let ObservationRead::Event { cursor, event: ObservationRecord::Live(put) } =
            watch.reader.next(&watch.start).await.unwrap() else { panic!("expected MCP Put") };
        assert!(matches!(put.operation, LiveOperation::Put { item: put } if put == item));
        let ObservationRead::Event { event: ObservationRecord::Live(remove), .. } =
            watch.reader.next(&cursor).await.unwrap() else { panic!("expected MCP Remove") };
        assert!(matches!(remove.operation, LiveOperation::Remove { keys } if keys == [item.key]));
        assert!(remove.rev > put.rev);
        assert_eq!(writer.stats().live.count, 2);
        assert!(writer.observation_snapshot(target).await.unwrap().items.is_empty());
        assert!(writer.live_binding(target).await.unwrap().is_some_and(|current| current == binding));
        watch.reader.close().await.unwrap();
    }
}
