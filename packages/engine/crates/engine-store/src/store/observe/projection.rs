//! Provider-neutral projection of one committed journal fact (V-13, V-20, SV-01).

use serde_json::{Map, Value, json};

#[cfg(test)]
use super::stored_card_source;
use super::{
    RawFields, TimelineKind, WORK_CARD_FORMAT_VERSION, decode_timeline_card, raw_fields,
    require_tool_result, timeline_fact_source, timeline_fields, tool_card_digest,
};
use crate::store::StoreError;

type Fields = Map<String, Value>;

pub(super) fn input_card_key(seq: u64) -> String {
    format!("card:{seq}")
}

/// The entry key of the model-answer card one `model.call` journal row
/// projects (`model.call.content`, SA-04). `view_agent.answer_seq` stores the
/// row's sequence and the public subagent reader re-derives this key from it,
/// so the producer and the reader name the card by one function.
pub(crate) fn model_card_key(seq: u64) -> String {
    input_card_key(seq)
}

/// The one error code a rejected input's public card may carry (journal-core-fields § `input.rejected`).
pub(crate) const REJECTED_INPUT_ERROR_CODE: &str = "INVALID_CONFIG";

/// The producer passes the same scope, sequence, revision, and time as the journal row.
#[derive(Clone, Copy)]
pub(crate) struct TimelineFact<'a> {
    pub(crate) session_id: &'a str,
    pub(crate) agent_id: &'a str,
    pub(crate) seq: u64,
    pub(crate) rev: u64,
    pub(crate) run_id: Option<&'a str>,
    pub(crate) step: Option<u64>,
    pub(crate) kind: &'a str,
    pub(crate) content: &'a str,
    pub(crate) occurred_at: f64,
}

impl TimelineFact<'_> {
    pub(crate) fn storage_coords(self) -> Result<(i64, i64, Option<i64>), StoreError> {
        let sequence = |seq| i64::try_from(seq).map_err(|_| StoreError::InconsistentState);
        Ok((
            sequence(self.seq)?,
            sequence(self.rev)?,
            self.step.map(sequence).transpose()?,
        ))
    }
}

/// Terminal coordinates are selected by the writer in the same transaction. A child
/// supplies neither target. A main agent supplies the previous terminal (or zero).
pub(crate) struct TerminalCoordinates {
    pub(crate) rewind_to_seq: Option<i64>,
    pub(crate) fork_to_seq: Option<u64>,
}

pub(crate) struct TimelinePatch {
    pub(crate) key: String,
    pub(crate) kind: TimelineKind,
    pub(crate) request_id: Option<String>,
    pub(crate) merge: bool,
    fields: Fields,
}

/// CF-30. The mask a fact is projected with: the model-output replacer of the
/// configuration in force for the step that produced the fact. The caller
/// freezes it once per step, so an approval or wait answered inside an
/// already-open step keeps the rules that step started with. `None` only when
/// the deployment declares nothing to mask.
pub(crate) type FactMask<'a> = Option<&'a crate::store::observe::OutputMask>;

impl TimelinePatch {
    /// Build the stored card. The model-output fields of the card kind are
    /// masked on the **complete, unclipped** source first
    /// (`output_mask::mask_fields`), and only then does `timeline_fields` clip
    /// the card to the public preview bound. Masking before clipping is what
    /// keeps a declared term straddling the bound from being stored as a
    /// fragment; clipping first would cut such a term in two before the
    /// replacer could ever match it.
    fn new(
        key: String,
        kind: TimelineKind,
        fields: &Fields,
        request_id: Option<&str>,
        merge: bool,
        mask: FactMask<'_>,
    ) -> Self {
        let mut source = fields.clone();
        if let Some(mask) = mask {
            super::output_mask::mask_fields(kind, &mut source, mask);
        }
        let mut projected = timeline_fields(kind, &source).into_fields();
        for field in ["replaces", "result_seq", "trigger_input_seq"] {
            if let Some(value) = fields.get(field) {
                projected.insert(field.into(), value.clone());
            }
        }
        Self {
            key,
            kind,
            request_id: request_id.map(str::to_owned),
            merge,
            fields: projected,
        }
    }

    pub(crate) fn payload(&self) -> String {
        serde_json::to_string(&self.fields).expect("projection fields are JSON")
    }

    pub(crate) fn terminal(&self) -> Option<(f64, bool)> {
        (self.kind == TimelineKind::Run).then_some(())?;
        let ended_at = self.fields.get("ended_at")?.as_f64()?;
        Some((ended_at, text(&self.fields, "outcome") == Some("completed")))
    }

    /// Merge at the outer level without replacing the stored coordinate or identity.
    pub(crate) fn merged_payload(
        &self,
        fact: TimelineFact<'_>,
        prior_run_id: Option<&str>,
        prior_seq: i64,
        prior_payload: &str,
    ) -> Result<String, StoreError> {
        self.merge_at(
            fact.run_id,
            fact.storage_coords()?.0,
            prior_run_id,
            prior_seq,
            prior_payload,
        )
    }

    fn merge_at(
        &self,
        run_id: Option<&str>,
        seq: i64,
        prior_run_id: Option<&str>,
        prior_seq: i64,
        prior_payload: &str,
    ) -> Result<String, StoreError> {
        let mut fields = decode_timeline_card(self.kind, prior_run_id, &self.key, prior_payload)?;
        if !self.merge
            || prior_run_id != run_id
            || prior_seq >= seq
            || (self.fields.contains_key("result_seq") && fields.contains_key("result_seq"))
        {
            return Err(StoreError::InconsistentState);
        }
        let mut patch = self.fields.clone();
        // The proposal can already carry the title from the active declaration.
        // A later approval action may carry its own per-request title.
        if text(&fields, "title").is_some_and(|title| !title.trim().is_empty()) {
            patch.remove("title");
        }
        fields.extend(patch);
        record_result_digest(run_id, &self.key, &mut fields)?;
        Ok(Value::Object(fields).to_string())
    }
}

/// V-13 / V-20. One non-terminal commit may propose, dispatch and even
/// settle the same tool. Only its final card is visible after COMMIT. Keep
/// the first coordinate and apply all patches in journal order, exactly as
/// recovery does. The underlying journal rows are never combined here.
pub(crate) struct CardBatch {
    run_id: Option<String>,
    patches: Vec<(CardPosition, TimelinePatch)>,
    pub(crate) prior_keys: Vec<String>,
}

struct CardPosition {
    seq: i64,
    rev: i64,
    step: Option<i64>,
}

pub(crate) struct PriorCard {
    pub(crate) seq: i64,
    pub(crate) idx: i64,
    pub(crate) run_id: Option<String>,
    pub(crate) last_seq: i64,
    pub(crate) kind: String,
    pub(crate) payload: String,
    pub(crate) rewind_to_seq: Option<i64>,
}

fn serialize_kind<S: serde::Serializer>(
    kind: &TimelineKind,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(kind.name())
}

#[derive(serde::Serialize)]
pub(crate) struct CardWrite {
    pub(crate) seq: i64,
    pub(crate) idx: i64,
    pub(crate) entry_key: String,
    pub(crate) last_seq: i64,
    pub(crate) rev: i64,
    pub(crate) run_id: Option<String>,
    pub(crate) step: Option<i64>,
    #[serde(serialize_with = "serialize_kind")]
    pub(crate) kind: TimelineKind,
    pub(crate) request_id: Option<String>,
    pub(crate) payload: String,
    pub(crate) previous_last_seq: Option<i64>,
    #[serde(skip)]
    pub(crate) ended_at: Option<f64>,
    #[serde(skip)]
    pub(crate) completed: bool,
}

/// Run starts, admitted inputs and refusals are insert-only timeline facts.
/// A notice may yield no cards. Never merge a collision into an existing card.
pub(crate) fn intake_cards(
    fact: TimelineFact<'_>,
    cards: &mut Vec<CardWrite>,
) -> Result<(), StoreError> {
    for (index, patch) in timeline_patches(fact, None, None)?.into_iter().enumerate() {
        if patch.merge || patch.terminal().is_some() {
            return Err(StoreError::InconsistentState);
        }
        let idx = i64::try_from(index).map_err(|_| StoreError::InconsistentState)?;
        cards.push(CardWrite::new(fact, patch, idx, None)?);
    }
    Ok(())
}

impl CardWrite {
    pub(crate) fn new(
        fact: TimelineFact<'_>,
        patch: TimelinePatch,
        idx: i64,
        prior: Option<PriorCard>,
    ) -> Result<Self, StoreError> {
        let (seq, rev, step) = fact.storage_coords()?;
        Self::at(CardPosition { seq, rev, step }, fact.run_id, patch, idx, prior)
    }

    fn at(
        position: CardPosition,
        run_id: Option<&str>,
        patch: TimelinePatch,
        idx: i64,
        prior: Option<PriorCard>,
    ) -> Result<Self, StoreError> {
        let CardPosition { seq, rev, step } = position;
        let payload = match &prior {
            Some(card) => patch.merge_at(run_id, seq, card.run_id.as_deref(), card.last_seq, &card.payload)?,
            None => patch.payload(),
        };
        let (ended_at, completed) = patch
            .terminal()
            .map_or((None, false), |(at, complete)| (Some(at), complete));
        Ok(Self {
            // V-13: an amendment advances last_seq, never the first
            // coordinate. Direct publication consumes this same write.
            seq: prior.as_ref().map_or(seq, |card| card.seq),
            idx: prior.as_ref().map_or(idx, |card| card.idx),
            previous_last_seq: prior.map(|card| card.last_seq),
            last_seq: seq,
            rev,
            run_id: run_id.map(str::to_owned),
            step,
            entry_key: patch.key,
            kind: patch.kind,
            request_id: patch.request_id,
            payload,
            ended_at,
            completed,
        })
    }

    pub(crate) fn merge(
        &mut self,
        fact: TimelineFact<'_>,
        patch: &TimelinePatch,
    ) -> Result<(), StoreError> {
        self.merge_at(fact.run_id, fact.storage_coords()?.0, patch)
    }

    fn merge_at(
        &mut self,
        run: Option<&str>,
        seq: i64,
        patch: &TimelinePatch,
    ) -> Result<(), StoreError> {
        self.payload = patch.merge_at(
            run,
            seq,
            self.run_id.as_deref(),
            self.last_seq,
            &self.payload,
        )?;
        self.last_seq = seq;
        self.kind = patch.kind;
        if let Some((at, complete)) = patch.terminal() {
            self.ended_at = Some(at);
            self.completed |= complete;
        }
        Ok(())
    }
}

pub(crate) struct CardWrites {
    pub(crate) inserts: Vec<CardWrite>,
    pub(crate) updates: Vec<CardWrite>,
}

impl CardBatch {
    pub(crate) fn plan(
        facts: &[(TimelineFact<'_>, Option<super::OutputMask>)],
    ) -> Result<Self, StoreError> {
        let mut seen = std::collections::HashSet::new();
        let mut patches = Vec::new();
        let mut prior_keys = Vec::new();
        for &(fact, ref mask) in facts {
            let first = facts[0].0;
            if fact.kind == "run.ended"
                || fact.session_id != first.session_id
                || fact.agent_id != first.agent_id
                || fact.run_id != first.run_id
                || fact.rev != first.rev
            {
                return Err(StoreError::InconsistentState);
            }
            for patch in timeline_patches(fact, None, mask.as_ref())? {
                if seen.insert(patch.key.clone()) {
                    if patch.merge {
                        prior_keys.push(patch.key.clone());
                    }
                } else if !patch.merge {
                    // Never turn a conflicting second insertion into an update.
                    return Err(StoreError::InconsistentState);
                }
                let (seq, rev, step) = fact.storage_coords()?;
                patches.push((CardPosition { seq, rev, step }, patch));
            }
        }
        let run_id = facts
            .first()
            .and_then(|(fact, _)| fact.run_id)
            .map(str::to_owned);
        Ok(Self {
            patches,
            prior_keys,
            run_id,
        })
    }

    pub(crate) fn resolve(
        self,
        mut prior: std::collections::HashMap<String, PriorCard>,
    ) -> Result<CardWrites, StoreError> {
        let mut staged = std::collections::HashMap::<String, (bool, usize)>::new();
        let mut writes = CardWrites {
            inserts: Vec::new(),
            updates: Vec::new(),
        };
        let mut coordinate = None;
        let mut next_idx = 0;
        for (CardPosition { seq, rev, step }, patch) in self.patches {
            if coordinate != Some(seq) {
                coordinate = Some(seq);
                next_idx = 0;
            }
            if let Some(&(existing, index)) = staged.get(&patch.key) {
                let card = if existing {
                    &mut writes.updates[index]
                } else {
                    &mut writes.inserts[index]
                };
                card.merge_at(self.run_id.as_deref(), seq, &patch)?;
                continue;
            }
            let stored = prior.remove(&patch.key);
            let existing = stored.is_some();
            let rows = if existing {
                &mut writes.updates
            } else {
                &mut writes.inserts
            };
            staged.insert(patch.key.clone(), (existing, rows.len()));
            rows.push(CardWrite::at(
                CardPosition { seq, rev, step },
                self.run_id.as_deref(),
                patch,
                next_idx,
                stored,
            )?);
            if !existing {
                next_idx += 1;
            }
        }
        Ok(writes)
    }
}

pub(crate) mod tool_group;

/// A completed text step inserts its masked model output and amends exactly
/// one existing Run. Keep the terminal fact until its locked predecessor is
/// available; only then can the rewind and fork checkpoints be projected.
pub(crate) struct TextTerminal {
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) run_id: String,
    main: bool,
    seq: u64,
    rev: u64,
    step: Option<u64>,
    content: String,
    occurred_at: f64,
    inserts: Vec<CardWrite>,
}

impl TextTerminal {
    pub(crate) fn plan(
        facts: &[(TimelineFact<'_>, Option<super::OutputMask>)],
        main: bool,
    ) -> Result<Self, StoreError> {
        let ((end, _), body) = facts.split_last().ok_or(StoreError::InconsistentState)?;
        let run_id = end.run_id.ok_or(StoreError::InconsistentState)?;
        if end.kind != "run.ended" {
            return Err(StoreError::InconsistentState);
        }
        let mut inserts = Vec::new();
        for (fact, mask) in body {
            if fact.session_id != end.session_id || fact.agent_id != end.agent_id
                || fact.run_id != end.run_id || fact.rev != end.rev || fact.seq >= end.seq
            {
                return Err(StoreError::InconsistentState);
            }
            for (idx, patch) in timeline_patches(*fact, None, mask.as_ref())?.into_iter().enumerate() {
                if patch.merge || patch.key == run_id {
                    return Err(StoreError::InconsistentState);
                }
                inserts.push(CardWrite::new(*fact, patch, idx as i64, None)?);
            }
        }
        Ok(Self {
            session_id: end.session_id.to_owned(),
            agent_id: end.agent_id.to_owned(),
            run_id: run_id.to_owned(),
            main,
            seq: end.seq,
            rev: end.rev,
            step: end.step,
            content: end.content.to_owned(),
            occurred_at: end.occurred_at,
            inserts,
        })
    }

    pub(crate) fn resolve(self, prior: PriorCard) -> Result<tool_group::MemberWrites, StoreError> {
        if prior.kind != TimelineKind::Run.name() {
            return Err(StoreError::InconsistentState);
        }
        let end = TimelineFact {
            session_id: &self.session_id, agent_id: &self.agent_id, run_id: Some(&self.run_id),
            seq: self.seq, rev: self.rev, step: self.step, kind: "run.ended",
            content: &self.content, occurred_at: self.occurred_at,
        };
        let coordinates = TerminalCoordinates {
            rewind_to_seq: self.main.then_some(prior.rewind_to_seq.unwrap_or(0)),
            fork_to_seq: self.main.then_some(end.seq),
        };
        let [patch]: [_; 1] = timeline_patches(end, Some(coordinates), None)?
            .try_into().map_err(|_| StoreError::InconsistentState)?;
        let run = CardWrite::new(end, patch, 0, Some(prior))?;
        Ok(tool_group::MemberWrites {
            session_id: self.session_id,
            agent_id: self.agent_id,
            cards: CardWrites { inserts: self.inserts, updates: vec![run] },
        })
    }
}

/// Project one committed journal fact into the timeline cards it produces.
///
/// CF-30. The model-output fields of every card are masked with `mask`, the
/// replacer of the configuration in force for the step that produced the fact,
/// on the complete source and before the card is clipped to the public preview
/// bound. The caller freezes that replacer once per step, so commit and every
/// replay (archive restore, rewind, fork) produce the same card for the same
/// step configuration, and an approval or wait answered inside an already-open
/// step keeps the rules that step started with. A `model.call` interrupted from
/// an already-masked live display (`partial_source = "live_display"`) carries
/// text that was masked on delivery and is not replaced a second time.
pub(crate) fn timeline_patches(
    fact: TimelineFact<'_>,
    terminal: Option<TerminalCoordinates>,
    mask: FactMask<'_>,
) -> Result<Vec<TimelinePatch>, StoreError> {
    use TimelineKind as Kind;
    if !matches!(
        fact.kind,
        "run.started"
            | "run.ended"
            | "input.received"
            | "input.rejected"
            | "model.call"
            | "hook.applied"
            | "tool.dispatched"
            | "tool.ended"
            | "approval.started"
            | "approval.ended"
            | "wait.started"
            | "wait.ended"
            | "context.compaction"
            | "tools.resolved"
            | "session.forked"
    ) {
        return Ok(Vec::new());
    }
    let raw = raw_fields(fact.content)?;
    let mut content = timeline_fact_source(fact.kind, &raw);
    let mut patches = Vec::new();
    // A macro, not a closure: it expands to a push at the call site, so the
    // branches that push a card they built themselves (`model.call`) never
    // contend for a second mutable borrow of `patches`.
    macro_rules! put {
        ($key:expr, $kind:expr, $fields:expr, $request_id:expr, $merge:expr) => {
            patches.push(TimelinePatch::new(
                $key,
                $kind,
                $fields,
                $request_id,
                $merge,
                mask,
            ))
        };
    }
    let key = input_card_key(fact.seq);
    match fact.kind {
        "run.started" => {
            let run_id = fact.run_id.ok_or(StoreError::InconsistentState)?;
            if let Some(seq) = content.get("trigger_input_seq") {
                if !seq
                    .as_u64()
                    .is_some_and(|seq| seq > fact.seq && i64::try_from(seq).is_ok())
                {
                    return Err(StoreError::InconsistentState);
                }
            }
            content.insert("started_at".into(), json!(fact.occurred_at));
            content.insert("rewind_to_seq".into(), Value::Null);
            content.insert("fork_to_seq".into(), Value::Null);
            put! { run_id.to_owned(), Kind::Run, &content, None, false };
        }
        "run.ended" => {
            let run_id = fact.run_id.ok_or(StoreError::InconsistentState)?;
            let terminal = terminal.ok_or(StoreError::InconsistentState)?;
            content.insert("ended_at".into(), json!(fact.occurred_at));
            content.insert("rewind_to_seq".into(), json!(terminal.rewind_to_seq));
            content.insert("fork_to_seq".into(), json!(terminal.fork_to_seq));
            put! { run_id.to_owned(), Kind::Run, &content, None, true };
        }
        "input.received" => {
            let card_kind = match text(&content, "kind") {
                Some("user_message") => Kind::UserInput,
                Some("subagent_result" | "subagent_message" | "background_process") => {
                    // All of these publish their body here:
                    // - a background-process notice: its body, already masked
                    //   where the tool/process boundary wrote it (CF-29);
                    // - a child's message (SA-13) and a child's result (SA-04):
                    //   their title and body, as delivered. Both are deliveries
                    //   the child handed to its parent, not model output on the
                    //   parent's timeline, so no mask is applied here. Each
                    //   agent masks model output on its own timeline; the
                    //   child's own timeline masks its answer under the child's
                    //   step configuration, and the subagent directory's
                    //   `result_preview` is read from that masked answer card.
                    let body = content
                        .get("messages")
                        .and_then(Value::as_array)
                        .and_then(|messages| messages.first())
                        .and_then(|message| message.get("content"))
                        .cloned()
                        .unwrap_or_else(|| json!(""));
                    content.insert("content".into(), body);
                    Kind::InboxMessage
                }
                Some("system_notice" | "config_update") => return Ok(Vec::new()),
                _ => return Err(StoreError::InconsistentState),
            };
            put! { key,
            card_kind,
            &content,
            text(&content, "request_id"),
            false };
        }
        // journal-core-fields § `input.rejected` / views.md § `view_timeline`: one standalone card
        // carrying `request_id`, `input_kind` (the stored `kind`), `received_at` and the safe
        // `error`. The commit gate admits this fact only for `error.code == INVALID_CONFIG`; the
        // projector does not trust that and pins the code itself, so a stored row with any other
        // code still projects to the one public value. The raw request, the config values and the
        // diagnostic exception never enter the card. A rejected input is not read into any run, so
        // the card is `run_id`-less and the legacy page lists it on its own (loose rows).
        "input.rejected" => {
            let mut card = Fields::new();
            for field in ["request_id", "received_at", "kind"] {
                match content.remove(field) {
                    Some(value) => {
                        card.insert(field.into(), value);
                    }
                    None => return Err(StoreError::InconsistentState),
                }
            }
            let message = content
                .get("error")
                .and_then(Value::as_object)
                .and_then(|error| error.get("message"))
                .and_then(Value::as_str)
                .filter(|message| !message.trim().is_empty())
                .ok_or(StoreError::InconsistentState)?;
            card.insert(
                "error".into(),
                json!({"code": REJECTED_INPUT_ERROR_CODE, "message": message}),
            );
            put! { key, Kind::InputRejected, &card, text(&card, "request_id"), false };
        }
        "model.call" => {
            // CF-30: the cards are built from the message exactly as the fact
            // recorded it and masked with the step's replacer. A message
            // interrupted from an already-masked live display carries text that
            // was masked on delivery, so that text is not replaced a second
            // time; it is still clipped to the preview bound.
            let Some(message_value) = content.remove("message") else {
                return Ok(Vec::new());
            };
            let Some(message) = message_value.as_object().cloned() else {
                return Ok(Vec::new());
            };
            // Everything this fact shows was collected from the masked live
            // display — the answer, the visible thinking and any call it had
            // begun — so nothing of it is replaced a second time.
            let fact_mask = if live_display(&content) { None } else { mask };
            for (field, suffix, live, kind) in [
                ("reasoning", ":reasoning", "thinking", Kind::ModelReasoning),
                ("content", "", "text", Kind::ModelContent),
            ] {
                if let Some(body) = text(&message, field).filter(|body| !body.is_empty()) {
                    let run = fact.run_id.ok_or(StoreError::InconsistentState)?;
                    let step = fact.step.ok_or(StoreError::InconsistentState)?;
                    let mut card = Fields::from_iter([
                        (field.into(), json!(body)),
                        (
                            "replaces".into(),
                            json!([format!("live:{run}:{step}:{live}")]),
                        ),
                    ]);
                    for metric in ["usage", "ttft_ms", "throughput_tps"] {
                        if let Some(value) = message.get(metric) {
                            card.insert(metric.into(), value.clone());
                        }
                    }
                    if let Some(timing) = content.get("timing") {
                        card.insert("timing".into(), timing.clone());
                    }
                    if text(&content, "outcome") == Some("interrupted")
                        && let Some(stopped_by) = text(&content, "stopped_by")
                    {
                        card.insert("stopped_by".into(), json!(stopped_by));
                    }
                    patches.push(TimelinePatch::new(
                        format!("{key}{suffix}"),
                        kind,
                        &card,
                        None,
                        false,
                        fact_mask,
                    ));
                }
            }
            if let Some(calls) = message.get("tool_calls").and_then(Value::as_array) {
                for call in calls {
                    let mut card = call
                        .as_object()
                        .cloned()
                        .ok_or(StoreError::InconsistentState)?;
                    let call_id = text(&card, "id")
                        .ok_or(StoreError::InconsistentState)?
                        .to_owned();
                    card.insert("call_id".into(), json!(call_id));
                    card.insert("replaces".into(), tool_replaces(&call_id, false));
                    patches.push(TimelinePatch::new(
                        format!("tool:{call_id}"),
                        Kind::ToolProposal,
                        &card,
                        None,
                        false,
                        fact_mask,
                    ));
                }
            }
        }
        "hook.applied" => {
            // journal-types § `hook.applied`: `view.timeline = tool_card_patch` is the adopted
            // `pre_tool` rewrite, the one answer that replaces a call's arguments. Every other
            // answer changes no card — the HK-15 state rows of `step_boundary`, `pre_compact` and
            // `stop` have no call, and a pass, denial, allowance, injection or veto carries
            // nothing public — so it projects no card and its `state` stays product-private.
            if !is_tool_rewrite(&raw) {
                return Ok(Vec::new());
            }
            let call_id = text(&content, "call_id")
                .ok_or(StoreError::InconsistentState)?
                .to_owned();
            // CF-30: the rewrite's `arguments` are text the hook wrote. They are
            // masked with the step's replacer like every other model-output
            // field; the device still executes the recorded original.
            put! { format!("tool:{call_id}"), Kind::ToolProposal, &content, None, true };
        }
        "tool.dispatched" | "tool.ended" => {
            let call_id = text(&content, "call_id")
                .ok_or(StoreError::InconsistentState)?
                .to_owned();
            let ended = fact.kind == "tool.ended";
            let key = format!("tool:{call_id}");
            if ended {
                if fact.run_id.is_none() {
                    return Err(StoreError::InconsistentState);
                }
                require_tool_result(&content, &key, &call_id)?;
                if let Some(message) = content.get_mut("message") {
                    crate::store::commit::projection::stamp_context_message(
                        message,
                        fact.occurred_at,
                    );
                }
                content.insert("result_seq".into(), json!(fact.seq));
            }
            content.insert("replaces".into(), tool_replaces(&call_id, ended));
            let kind = if ended {
                Kind::ToolEnd
            } else {
                Kind::ToolDispatch
            };
            put! { key, kind, &content, None, true };
        }
        "approval.started" | "approval.ended" | "wait.started" | "wait.ended" => {
            let call_id = text(&content, "call_id")
                .ok_or(StoreError::InconsistentState)?
                .to_owned();
            let (kind, key) = match fact.kind {
                "approval.started" => (Kind::ApprovalStart, "approval_request"),
                "approval.ended" => (Kind::ApprovalEnd, "approval_result"),
                "wait.started" => (Kind::WaitStart, "wait_request"),
                _ => (Kind::WaitEnd, "wait_result"),
            };
            let mut patch = Fields::from_iter([("call_id".into(), json!(call_id))]);
            patch.insert(key.into(), Value::Object(content.clone()));
            if let Some(action) = content.get("action").and_then(Value::as_object) {
                for field in ["name", "title", "arguments"] {
                    if let Some(value) = action.get(field) {
                        patch.insert(field.into(), value.clone());
                    }
                }
            }
            put! { format!("tool:{call_id}"), kind, &patch, None, true };
        }
        "context.compaction" => {
            put! { key, Kind::Compaction, &content, None, false };
            if text(&content, "outcome") == Some("completed")
                && let Some(name) = content
                    .get("archive")
                    .and_then(|archive| archive.get("name"))
                && let Some(patch) = patches.last_mut()
            {
                patch.fields.insert("archive_name".into(), name.clone());
                patch
                    .fields
                    .insert("occurred_at".into(), json!(fact.occurred_at));
            }
        }
        "tools.resolved" => {
            if content.contains_key("failed_sources") {
                put! { key, Kind::McpSourceWarning, &content, None, false };
            }
        }
        "session.forked" => put! { key, Kind::SessionFork, &content, None, false },
        _ => unreachable!("non-projecting facts return before decoding"),
    }
    for patch in &mut patches {
        if matches!(
            patch.kind,
            Kind::ModelContent | Kind::ToolProposal | Kind::ToolDispatch | Kind::ToolEnd
        ) {
            if !fact.occurred_at.is_finite() || fact.occurred_at < 0.0 {
                return Err(StoreError::InconsistentState);
            }
            patch
                .fields
                .insert("occurred_at".into(), json!(fact.occurred_at));
            patch.fields.insert(
                "work_format_version".into(),
                json!(WORK_CARD_FORMAT_VERSION),
            );
        }
        record_result_digest(fact.run_id, &patch.key, &mut patch.fields)?;
    }
    Ok(patches)
}

/// The one adopted hook answer that is a tool card's fact: the `pre_tool` `rewrite`, the only
/// shape whose `arguments` are required (journal-types § `hook.applied`). Every other answer —
/// an HK-15 state row of `step_boundary`, `pre_compact` or `stop`, or a `pass`, `deny`, `allow`,
/// `inject` or `veto` — is no card's patch and no card's argument source. The read faces share
/// this predicate, so a card's `last_seq` never names a row the card read cannot look up.
pub(crate) fn is_tool_rewrite(raw: &RawFields<'_>) -> bool {
    let declared = |key: &str| {
        raw.get(key)
            .and_then(|value| serde_json::from_str::<&str>(value.get()).ok())
    };
    declared("hook_event") == Some("pre_tool") && declared("action") == Some("rewrite")
}

/// CF-30. Whether an interrupted `model.call` declares that its text came from
/// the already-masked live display (`stop::PartialSource::LiveDisplay`): such
/// text was masked on delivery and is not replaced a second time. The value is
/// the producer's own constant; nothing here spells or infers it.
fn live_display(content: &Fields) -> bool {
    text(content, "partial_source") == Some(crate::store::stop::PARTIAL_SOURCE_LIVE_DISPLAY)
}

fn record_result_digest(
    run_id: Option<&str>,
    key: &str,
    fields: &mut Fields,
) -> Result<(), StoreError> {
    if fields.contains_key("work_format_version") || fields.contains_key("result_seq") {
        fields.remove("result_digest");
        let ordered = fields
            .iter()
            .map(|(name, value)| (name.clone(), value))
            .collect();
        let digest = tool_card_digest(run_id, key, &ordered)?;
        fields.insert("result_digest".into(), json!(digest));
    }
    Ok(())
}

fn tool_replaces(call_id: &str, ended: bool) -> Value {
    let mut keys = vec![format!("live:tool_call:{call_id}")];
    if ended {
        keys.push(format!("live:tool_output:{call_id}"));
    }
    json!(keys)
}

fn text<'a>(source: &'a Fields, key: &str) -> Option<&'a str> {
    source.get(key).and_then(Value::as_str)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fact<'a>(kind: &'a str, content: &'a str, seq: u64) -> TimelineFact<'a> {
        TimelineFact {
            session_id: "session",
            agent_id: "m",
            seq,
            rev: 5,
            run_id: Some("run"),
            step: Some(1),
            kind,
            content,
            occurred_at: 10.0,
        }
    }

    fn mask() -> crate::store::observe::OutputMask {
        crate::store::observe::OutputMask::new(|text| text.replace("SEKRITTERM", "[redacted]"))
    }

    fn card(kind: TimelineKind, cards: &[TimelinePatch]) -> Fields {
        serde_json::from_str(&cards.iter().find(|c| c.kind == kind).unwrap().payload()).unwrap()
    }

    fn model_fact(text: &str) -> TimelineFact<'_> {
        fact("model.call", text, 3)
    }

    // @proves CF-30 V-13
    // @scenario timeline-card-keeps-long-text@9e026d36225a1bf5
    #[test]
    fn a_declared_term_far_past_the_former_bound_is_replaced_whole_and_the_card_is_published_whole() {
        // The declared term sits far past the former 4096-byte preview clip, which used to
        // cut the title off before the term was ever reached. Now the whole title is
        // published, mask included, with no ellipsis.
        let head = "x".repeat(6000);
        let tail = "SEKRITTERM and a long tail that the former bound clipped away";
        let mut title = head.clone();
        title.push_str(tail);
        let model = json!({"outcome":"completed","attempts":1,"retries":[],"message":{
        "role":"assistant","content":"","tool_calls":[
            {"id":"call","name":"Read","title":title,"arguments":{"path":"/tmp/SEKRITTERM"}}
        ]}})
        .to_string();
        let cards = timeline_patches(model_fact(&model), None, Some(&mask())).unwrap();
        let proposal = card(TimelineKind::ToolProposal, &cards);
        let stored_title = proposal["title"].as_str().unwrap();
        // The whole title is published with the term replaced whole; no fragment, no clip.
        assert_eq!(stored_title, format!("{head}{}", tail.replacen("SEKRITTERM", "[redacted]", 1)));
        assert!(!stored_title.contains("SEKR"), "a fragment survives");
        assert!(!stored_title.ends_with('…'), "the card is not clipped");
        assert_eq!(proposal["arguments"], json!({"path":"/tmp/[redacted]"}));
        // The call identity is not model output.
        assert_eq!(proposal["call_id"], json!("call"));
    }

    // @proves CF-30
    #[test]
    fn every_model_output_surface_is_masked_and_the_fact_replays_identically() {
        let mut title = "x".repeat(6000);
        title.push_str("SEKRITTERM and a long tail");
        let model = json!({"outcome":"completed","attempts":1,"retries":[],"message":{
            "role":"assistant","content":"reply with SEKRITTERM inside","reasoning":"think SEKRITTERM",
            "tool_calls":[{"id":"call","name":"Read","title":title,"arguments":{"path":"/tmp/SEKRITTERM"}}]}}).to_string();
        let cards = timeline_patches(model_fact(&model), None, Some(&mask())).unwrap();
        assert_eq!(
            card(TimelineKind::ModelContent, &cards)["content"],
            json!("reply with [redacted] inside")
        );
        assert_eq!(
            card(TimelineKind::ModelReasoning, &cards)["reasoning"],
            json!("think [redacted]")
        );
        let proposal = card(TimelineKind::ToolProposal, &cards);
        assert!(!proposal["title"].as_str().unwrap().contains("SEKR"));
        assert_eq!(proposal["arguments"], json!({"path":"/tmp/[redacted]"}));

        // Replay: the same fact under the same step configuration projects to
        // byte-for-byte the same cards, on commit and on every replay.
        let replay = timeline_patches(model_fact(&model), None, Some(&mask())).unwrap();
        let shape = |cards: &[TimelinePatch]| {
            cards
                .iter()
                .map(|c| (c.key.clone(), c.kind, c.payload()))
                .collect::<Vec<_>>()
        };
        assert_eq!(shape(&cards), shape(&replay));
        // No internal marker is stored with a card: it is masked, not stamped.
        assert!(
            cards
                .iter()
                .all(|c| !c.payload().contains("public_output_version"))
        );
    }

    // @proves CF-30
    #[test]
    fn a_fact_without_a_mask_is_projected_as_recorded() {
        // A deployment that declares nothing to mask passes `None`: the card is
        // the recorded text, clipped, with nothing replaced.
        let model = json!({"outcome":"completed","attempts":1,"retries":[],"message":{
            "role":"assistant","content":"reply SEKRITTERM","tool_calls":[]}})
        .to_string();
        let cards = timeline_patches(model_fact(&model), None, None).unwrap();
        assert_eq!(
            card(TimelineKind::ModelContent, &cards)["content"],
            json!("reply SEKRITTERM")
        );
    }

    // @proves CF-30
    #[test]
    fn a_stopped_output_from_the_masked_live_display_is_not_replaced_twice() {
        // The text was masked on delivery, so it already holds the mark. A
        // second replacement with the same replacer is a no-op on the mark, and
        // must not alter what the display showed.
        let live = json!({"outcome":"interrupted","stopped_by":"user","attempts":1,"retries":[],
            "partial_source": crate::store::PARTIAL_SOURCE_LIVE_DISPLAY,
            "message":{"role":"assistant","content":"half a [redacted] answer SEKRITTERM",
                "tool_calls":[],"finished_reason":"interrupted"}})
        .to_string();
        let cards = timeline_patches(model_fact(&live), None, Some(&mask())).unwrap();
        // The declared source exempts the text: it stays exactly as collected.
        assert_eq!(
            card(TimelineKind::ModelContent, &cards)["content"],
            json!("half a [redacted] answer SEKRITTERM")
        );
        assert_eq!(
            card(TimelineKind::ModelContent, &cards)["stopped_by"],
            json!("user")
        );
        // A buffered original declares the other source and is masked normally.
        let buffered =
            json!({"outcome":"interrupted","stopped_by":"user","attempts":1,"retries":[],
            "partial_source": "buffered_model",
            "message":{"role":"assistant","content":"half a SEKRITTERM answer","tool_calls":[]}})
            .to_string();
        let cards = timeline_patches(model_fact(&buffered), None, Some(&mask())).unwrap();
        assert_eq!(
            card(TimelineKind::ModelContent, &cards)["content"],
            json!("half a [redacted] answer")
        );
    }

    // @proves CF-30
    #[test]
    fn tool_cards_and_approval_actions_are_masked_with_the_step_replacer() {
        let mask = mask();
        // A dispatch restating the call triple.
        let dispatch = json!({"call_id":"c","block_id":null,"allow_basis":{"kind":"fixture"},
            "name":"Read_SEKRITTERM","title":"the SEKRITTERM file",
            "arguments":{"path":"/tmp/SEKRITTERM","n":7}})
        .to_string();
        let cards =
            timeline_patches(fact("tool.dispatched", &dispatch, 8), None, Some(&mask)).unwrap();
        let dispatched = card(TimelineKind::ToolDispatch, &cards);
        assert_eq!(dispatched["name"], json!("Read_[redacted]"));
        assert_eq!(dispatched["title"], json!("the [redacted] file"));
        assert_eq!(
            dispatched["arguments"],
            json!({"path":"/tmp/[redacted]","n":7})
        );
        assert_eq!(dispatched["call_id"], json!("c"));
        // The tool *result* is not model output (CF-29 owns it).
        let ended = json!({"call_id":"c","outcome":"completed",
            "message":{"role":"tool","tool_call_id":"c","content":"SEKRITTERM"}})
        .to_string();
        let cards = timeline_patches(fact("tool.ended", &ended, 9), None, Some(&mask)).unwrap();
        assert_eq!(
            card(TimelineKind::ToolEnd, &cards)["message"]["content"],
            json!("SEKRITTERM")
        );
        // An approval restating the action at the top level and inside its container.
        let approval = json!({"block_id":"b","call_id":"c","action":{"name":"Bash_SEKRITTERM",
            "title":"run SEKRITTERM","arguments":{"command":"echo SEKRITTERM"}}})
        .to_string();
        let cards =
            timeline_patches(fact("approval.started", &approval, 10), None, Some(&mask)).unwrap();
        let started = card(TimelineKind::ApprovalStart, &cards);
        assert_eq!(started["name"], json!("Bash_[redacted]"));
        // The action's triple is lifted to the card's top level, masked.
        assert_eq!(started["title"], json!("run [redacted]"));
        assert_eq!(started["arguments"], json!({"command":"echo [redacted]"}));
        // An adopted hook rewrite is masked too; the device still executes the original.
        let rewrite =
            json!({"hook_event":"pre_tool","action":"rewrite","hook_id":"h","event_id":"e",
            "hook_seq":5,"call_id":"c","arguments":{"path":"/tmp/SEKRITTERM"}})
            .to_string();
        let cards =
            timeline_patches(fact("hook.applied", &rewrite, 11), None, Some(&mask)).unwrap();
        assert_eq!(
            card(TimelineKind::ToolProposal, &cards)["arguments"],
            json!({"path":"/tmp/[redacted]"})
        );
    }

    // @proves CF-30
    #[test]
    fn the_public_copy_is_made_from_the_original_at_projection_and_no_mirror_is_served() {
        let mask = mask();
        // A row the contract allows: the original arguments and nothing public
        // beside them. The card is masked here, from that original.
        let plain = json!({"hook_event":"pre_tool","action":"rewrite","hook_id":"h","event_id":"e",
            "call_id":"c","arguments":{"path":"/tmp/SEKRITTERM"}})
        .to_string();
        let cards = timeline_patches(fact("hook.applied", &plain, 11), None, Some(&mask)).unwrap();
        assert_eq!(
            card(TimelineKind::ToolProposal, &cards)["arguments"],
            json!({"path":"/tmp/[redacted]"})
        );
        // Without a replacer there is no public copy to substitute: the card
        // serves the original, exactly as an unwired deployment always has.
        let cards = timeline_patches(fact("hook.applied", &plain, 11), None, None).unwrap();
        assert_eq!(
            card(TimelineKind::ToolProposal, &cards)["arguments"],
            json!({"path":"/tmp/SEKRITTERM"})
        );
        // Should a row reach the projection carrying a second, unvalidated copy
        // under `public_output` — the Store refuses such a row at admission —
        // the card still takes its arguments from the row's own field: the key
        // is not a public source and never appears on a card. The card is built
        // from the original, so it is masked and never served raw.
        let with_mirror =
            json!({"hook_event":"pre_tool","action":"rewrite","hook_id":"h","event_id":"e",
            "call_id":"c","arguments":{"path":"/tmp/SEKRITTERM"},
            "public_output":{"v":9,"arguments":"RAW UNCHECKED TEXT"}})
            .to_string();
        let cards =
            timeline_patches(fact("hook.applied", &with_mirror, 11), None, Some(&mask)).unwrap();
        let served = card(TimelineKind::ToolProposal, &cards);
        assert_eq!(served["arguments"], json!({"path":"/tmp/[redacted]"}));
        assert!(served.get("public_output").is_none(), "no mirror is served");
        assert!(
            !serde_json::to_string(&served)
                .unwrap()
                .contains("UNCHECKED"),
            "an unvalidated copy never reaches a card"
        );
    }

    // @proves CF-30
    #[test]
    fn a_merge_keeps_the_masked_fields_and_masks_what_the_later_row_adds() {
        let mask = mask();
        let model =
            json!({"outcome":"completed","attempts":1,"retries":[],"message":{"role":"assistant",
            "content":"calling","tool_calls":[{"id":"c","name":"Read","title":"the SEKRITTERM file",
                "arguments":{"path":"/tmp/SEKRITTERM"}}]}})
            .to_string();
        let proposal = timeline_patches(model_fact(&model), None, Some(&mask))
            .unwrap()
            .into_iter()
            .find(|p| p.kind == TimelineKind::ToolProposal)
            .unwrap();
        let prior = proposal.payload();

        // The end row adds only the tool result: the masked fields stay as stored.
        let ended = json!({"call_id":"c","outcome":"completed",
            "message":{"role":"tool","tool_call_id":"c","content":"ok"}})
        .to_string();
        let end_fact = fact("tool.ended", &ended, 9);
        let patch = timeline_patches(end_fact, None, Some(&mask))
            .unwrap()
            .into_iter()
            .find(|p| p.merge)
            .unwrap();
        let merged: Fields = serde_json::from_str(
            &patch
                .merged_payload(end_fact, Some("run"), 3, &prior)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            merged["arguments"],
            json!({"path":"/tmp/[redacted]"}),
            "the masked field is not overwritten"
        );

        // A `pre_tool` rewrite replaces the arguments with text the hook wrote;
        // that text is masked with the step's replacer as well.
        let rewrite =
            json!({"hook_event":"pre_tool","action":"rewrite","hook_id":"h","event_id":"e",
            "hook_seq":5,"call_id":"c","arguments":{"path":"/tmp/SEKRITTERM"}})
            .to_string();
        let rewrite_fact = fact("hook.applied", &rewrite, 10);
        let patch = timeline_patches(rewrite_fact, None, Some(&mask))
            .unwrap()
            .into_iter()
            .find(|p| p.merge)
            .unwrap();
        let merged: Fields = serde_json::from_str(
            &patch
                .merged_payload(rewrite_fact, Some("run"), 3, &prior)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            merged["arguments"],
            json!({"path":"/tmp/[redacted]"}),
            "the rewrite is masked, never the original"
        );
    }

    #[test]
    fn mcp_source_warning_carries_only_the_failed_sources_and_their_reason_codes() {
        let successful = json!({"mode":"initial","sources":[
            {"name":"ready","kind":"mcp","status":"ok","tools":[]},
            {"name":"builtin","kind":"builtin","status":"failed","reason":"offline"}
        ]});
        assert!(
            timeline_patches(
                fact("tools.resolved", &successful.to_string(), 2),
                None,
                None
            )
            .unwrap()
            .is_empty()
        );

        let mixed = json!({"mode":"delta","sources":[
            {"name":"z-docs","kind":"mcp","status":"failed","reason":"mcp_timeout",
             "detail":{"private":"do not publish"}},
            {"name":"removed","kind":"mcp","status":"removed"},
            {"name":"a-search","kind":"mcp","status":"failed","reason":"mcp_not_authorized"}
        ]});
        assert_eq!(
            public_card(fact("tools.resolved", &mixed.to_string(), 3)),
            json!({"failed_sources":[
                {"name":"z-docs","reason":"mcp_timeout"},
                {"name":"a-search","reason":"mcp_not_authorized"}
            ]})
        );
    }

    #[test]
    fn private_deep_fields_neither_enter_cards_nor_block_projection() {
        let deep = format!("{}0{}", "[".repeat(200), "]".repeat(200));
        let raw = format!(
            r#"{{"kind":"user_message","request_id":"external\"id",
            "messages":[{{"role":"user","content":"body","private":{deep}}}],"config":{{"private":{deep}}}}}"#
        );
        let cards = timeline_patches(fact("input.received", &raw, 2), None, None).unwrap();
        assert_eq!(cards.len(), 1);
        assert_eq!(cards[0].request_id.as_deref(), Some("external\"id"));
        let payload: Value = serde_json::from_str(&cards[0].payload()).unwrap();
        assert_eq!(
            payload,
            json!({
                "kind": "user_message",
                "messages": [{"content": "body", "role": "user"}],
                "request_id": "external\"id",
            })
        );
    }

    /// CP-11 / SV-08 / V-23: the declared intent survives the shared history and SSE projection.
    #[test]
    fn a_user_message_card_exposes_only_the_declared_compaction_intent() {
        for (content, intent, text) in [
            // The compaction button: a placeholder-only request (CP-11, into_model_input=false).
            (
                r#"{"kind":"user_message","source":"inbox","request_id":"compact","title":"t","wake":true,
                "compaction_intent":true,"into_model_input":false,
                "messages":[{"role":"user","content":"t","attachments":[]}]}"#,
                true,
                "t",
            ),
            // A compaction request that also carries the user's own words: the text stays, the flag stays.
            (
                r#"{"kind":"user_message","source":"inbox","request_id":"compact-words","title":"keep my words",
                "wake":true,"compaction_intent":true,"into_model_input":true,
                "messages":[{"role":"user","content":"keep my words","attachments":[]}]}"#,
                true,
                "keep my words",
            ),
            // An ordinary user message: declared false, never mistaken for a compaction placeholder.
            (
                r#"{"kind":"user_message","source":"inbox","request_id":"plain","title":"hello","wake":true,
                "compaction_intent":false,"into_model_input":true,
                "messages":[{"role":"user","content":"hello","attachments":[]}]}"#,
                false,
                "hello",
            ),
        ] {
            let card = timeline_patches(fact("input.received", content, 2), None, None)
                .unwrap()
                .remove(0);
            assert_eq!(card.kind, TimelineKind::UserInput);
            // What the commit writes into the persisted card ...
            let stored = card.payload();
            // ... and what every reader (history page, opening frame, SSE catch-up) hands to the product:
            // the persisted payload read back through the same projection those readers share.
            let read_back = timeline_fields(
                TimelineKind::UserInput,
                &stored_card_source(TimelineKind::UserInput, &raw_fields(&stored).unwrap()),
            )
            .into_fields();
            let read_back = Value::Object(read_back);
            assert_eq!(
                read_back["compaction_intent"],
                json!(intent),
                "card {content}"
            );
            assert!(
                read_back.get("into_model_input").is_none(),
                "card {content}"
            );
            // The user's own words are kept whatever the flags say.
            assert_eq!(
                read_back["messages"][0]["content"],
                json!(text),
                "card {content}"
            );
            // The flag is a fact of the card; it is never copied into a model message.
            assert!(read_back["messages"][0].get("compaction_intent").is_none());
            // Reading the public document again yields the same document (the DocsBatch revalidation rule).
            let again = timeline_fields(
                TimelineKind::UserInput,
                &stored_card_source(
                    TimelineKind::UserInput,
                    &raw_fields(&read_back.to_string()).unwrap(),
                ),
            )
            .into_fields();
            assert_eq!(Value::Object(again), read_back, "card {content}");
        }
    }

    #[test]
    fn compaction_outcomes_keep_the_original_request_id_when_observed() {
        let request_id = format!("compact-{}\"end", "文".repeat(1400));
        for (trigger, outcome) in [
            ("manual", "completed"),
            ("manual", "failed"),
            ("manual", "interrupted"),
            ("predictive", "completed"),
        ] {
            let manual = trigger == "manual";
            let mut fact_content = json!({
                "trigger": trigger,
                "outcome": outcome,
                "instruction": "private instruction",
            });
            if outcome == "completed" {
                fact_content["archive"] = json!({"uri":"file://fixture/data/compact.jsonl","device_id":"fixture","path":"/data/compact.jsonl"});
            }
            if manual {
                fact_content["request_id"] = json!(request_id);
            }
            let raw = fact_content.to_string();
            let card = timeline_patches(fact("context.compaction", &raw, 2), None, None)
                .unwrap()
                .remove(0);
            assert_eq!(card.kind, TimelineKind::Compaction);
            let stored = card.payload();
            let read_back = timeline_fields(
                card.kind,
                &stored_card_source(card.kind, &raw_fields(&stored).unwrap()),
            )
            .into_fields();
            assert_eq!(
                read_back.get("archive_uri").and_then(Value::as_str),
                (outcome == "completed").then_some("file://fixture/data/compact.jsonl")
            );
            assert!(!read_back.contains_key("archive"));
            let journal =
                super::super::journal_source("context.compaction", &raw_fields(&raw).unwrap());
            for fields in [&read_back, &journal] {
                assert_eq!(fields["trigger"], trigger);
                assert_eq!(fields["outcome"], outcome);
                assert_eq!(
                    text(fields, "request_id"),
                    manual.then_some(request_id.as_str())
                );
                assert!(!fields.contains_key("instruction"));
            }
        }
    }

    // @proves V-13
    // @scenario timeline-long-compaction-text@20c45b590e2a39cd
    #[test]
    fn compaction_summary_is_published_whole_with_no_bound() {
        let project = |summary: &str| -> String {
            let raw = json!({"outcome": "completed", "trigger": "predictive", "summary": summary})
                .to_string();
            let card = timeline_patches(fact("context.compaction", &raw, 2), None, None)
                .unwrap()
                .remove(0);
            let stored = card.payload();
            let public = timeline_fields(
                card.kind,
                &stored_card_source(card.kind, &raw_fields(&stored).unwrap()),
            )
            .into_fields();
            public["summary"].as_str().unwrap().to_owned()
        };
        // Past the former 4 KiB tool preview and the former 40 KiB compaction allowance alike:
        // published byte for byte, with no ellipsis and no bound (V-13).
        // "汉" is three UTF-8 bytes, so 20000 repeats = 60000 bytes.
        let huge = "汉".repeat(20000);
        let kept = project(&huge);
        assert_eq!(kept, huge);
        assert!(!kept.ends_with('…'));
        assert_eq!(kept.len(), huge.len());
    }

    /// `input.rejected` → one standalone card. journal-core-fields § `input.rejected` and
    /// views.md § `view_timeline`: the card carries `request_id`, `input_kind` (the stored
    /// `kind`), `received_at` and the safe `error`; the error code is pinned to `INVALID_CONFIG`.
    /// Nothing else of the fact — the raw request, config values, a diagnostic exception, or a
    /// foreign error code — enters the stored card, and the public read returns the same shape.
    #[test]
    fn a_rejected_input_projects_one_standalone_card_with_a_pinned_error_code() {
        let row = r#"{"request_id":"req-1","received_at":1796026554.5,"kind":"config_update",
            "error":{"code":"INVALID_CONFIG","message":"agent.model_policy.model_id: not found in the model catalogue"},
            "config":{"model":{"api_key":"secret-value"}},"request":{"text":"private body"},
            "diagnostic":"ValueError: raw traceback with /users/me/key.pem"}"#;
        let patches = timeline_patches(fact("input.rejected", row, 7), None, None).unwrap();
        assert_eq!(patches.len(), 1);
        let patch = &patches[0];
        assert_eq!(patch.kind, TimelineKind::InputRejected);
        assert_eq!(patch.request_id.as_deref(), Some("req-1"));
        assert_eq!(patch.key, "card:7");
        // What the commit stores: the public shape. `TimelinePatch::new` runs the public
        // projection at commit time (as every timeline card does), so the stored payload is
        // already `input_kind` + the error reduced to code and message — and nothing else.
        let expected = json!({
            "request_id": "req-1",
            "received_at": 1796026554.5,
            "input_kind": "config_update",
            "error": {
                "code": "INVALID_CONFIG",
                "message": "agent.model_policy.model_id: not found in the model catalogue",
            },
        });
        let stored: Value = serde_json::from_str(&patch.payload()).unwrap();
        assert_eq!(stored, expected);
        // What every reader (history page, opening frame, SSE catch-up) hands to the product:
        // the stored payload read back through the shared public projection — identical, so
        // the live read, the SSE delta and the archived replay cannot disagree with the commit.
        let public = public_card(fact("input.rejected", row, 7));
        assert_eq!(public, expected);
        // Reading the public document again yields the same document (idempotent, like the
        // DocsBatch revalidation rule the user-input card follows).
        let again = timeline_fields(
            TimelineKind::InputRejected,
            &stored_card_source(
                TimelineKind::InputRejected,
                &raw_fields(&public.to_string()).unwrap(),
            ),
        )
        .into_fields();
        assert_eq!(Value::Object(again), expected);
        let text = public.to_string();
        for private in [
            "api_key",
            "secret-value",
            "private body",
            "traceback",
            "key.pem",
            "diagnostic",
            "\"kind\"",
        ] {
            assert!(
                !text.contains(private),
                "{private} leaked into the public card: {text}"
            );
        }
    }

    /// The projector pins the error code itself: a stored row carrying any other code still
    /// projects to the one public value, so the card can never advertise a foreign error.
    #[test]
    fn a_rejected_input_card_never_carries_a_foreign_error_code() {
        let row = r#"{"request_id":"req-2","received_at":1,"kind":"message",
            "error":{"code":"SOMETHING_ELSE","message":"safe explanation","detail":"private detail"},
            "error_extra":"dropped"}"#;
        let stored: Value = serde_json::from_str(
            &timeline_patches(fact("input.rejected", row, 8), None, None).unwrap()[0].payload(),
        )
        .unwrap();
        assert_eq!(
            stored["error"],
            json!({"code": "INVALID_CONFIG", "message": "safe explanation"})
        );
        assert_eq!(stored["error"]["code"], REJECTED_INPUT_ERROR_CODE);
        assert!(stored.get("error_extra").is_none());
    }

    /// The rejected input's `kind` is one of the three declared input kinds, and each one is
    /// published as `input_kind` unchanged. The stored card already carries `input_kind` (never
    /// `kind`), and the read-back projection keeps it.
    #[test]
    fn a_rejected_input_publishes_its_declared_kind_as_input_kind() {
        for kind in ["message", "compact", "config_update"] {
            let row = format!(
                r#"{{"request_id":"r","received_at":2.25,"kind":"{kind}","error":{{"code":"INVALID_CONFIG","message":"m"}}}}"#
            );
            let patch = timeline_patches(fact("input.rejected", &row, 9), None, None)
                .unwrap()
                .remove(0);
            let stored: Value = serde_json::from_str(&patch.payload()).unwrap();
            assert_eq!(stored["input_kind"], json!(kind), "stored card for {kind}");
            assert!(
                stored.get("kind").is_none(),
                "the fact field name is not stored"
            );
            assert_eq!(stored["received_at"], json!(2.25));
            let public = public_card(fact("input.rejected", &row, 9));
            assert_eq!(public["input_kind"], json!(kind), "public card for {kind}");
            assert_eq!(public["received_at"], json!(2.25));
            assert!(
                public.get("kind").is_none(),
                "the stored field name does not leak"
            );
        }
    }

    /// A malformed rejected-input fact is refused at projection instead of producing a card
    /// that would misreport the failure: a missing identity, a blank message or a missing error.
    #[test]
    fn a_malformed_rejected_input_fact_is_refused_rather_than_projected() {
        for row in [
            r#"{"received_at":1,"kind":"message","error":{"code":"INVALID_CONFIG","message":"m"}}"#,
            r#"{"request_id":"r","kind":"message","error":{"code":"INVALID_CONFIG","message":"m"}}"#,
            r#"{"request_id":"r","received_at":1,"error":{"code":"INVALID_CONFIG","message":"m"}}"#,
            r#"{"request_id":"r","received_at":1,"kind":"message"}"#,
            r#"{"request_id":"r","received_at":1,"kind":"message","error":{"code":"INVALID_CONFIG","message":"   "}}"#,
            r#"{"request_id":"r","received_at":1,"kind":"message","error":"not an object"}"#,
        ] {
            assert!(
                timeline_patches(fact("input.rejected", row, 10), None, None).is_err(),
                "malformed row projected: {row}"
            );
        }
    }

    // @proves V-22
    #[test]
    fn public_model_cards_copy_the_committed_timing() {
        let model = fact(
            "model.call",
            r#"{"message":{"role":"assistant","reasoning":"think","content":"answer"},
                "timing":{"first_token_ms":12.5,"text_first_ms":48.25,"duration_ms":60.0}}"#,
            3,
        );
        let cards = timeline_patches(model, None, None).unwrap();
        assert_eq!(cards.len(), 2);
        for (card, kind) in cards
            .into_iter()
            .zip([TimelineKind::ModelReasoning, TimelineKind::ModelContent])
        {
            assert_eq!(card.kind, kind);
            let payload = card.payload();
            let fields = raw_fields(&payload).unwrap();
            let public = timeline_fields(kind, &stored_card_source(kind, &fields)).into_fields();
            assert_eq!(
                public["timing"],
                json!({
                    "first_token_ms": 12.5, "text_first_ms": 48.25, "duration_ms": 60.0,
                })
            );
        }
    }

    #[test]
    fn tool_completion_merges_the_result_into_the_same_card() {
        let model = fact(
            "model.call",
            r#"{"message":{"role":"assistant","reasoning":"think",
            "content":"body","tool_calls":[{"id":"call","name":"Read","arguments":{}}]}}"#,
            3,
        );
        let mut cards = timeline_patches(model, None, None).unwrap();
        assert_eq!(
            cards.iter().map(|card| card.kind).collect::<Vec<_>>(),
            [
                TimelineKind::ModelReasoning,
                TimelineKind::ModelContent,
                TimelineKind::ToolProposal,
            ]
        );
        let proposal = cards.pop().unwrap();
        let end = fact(
            "tool.ended",
            r#"{"call_id":"call","outcome":"completed","message":{"role":"tool","tool_call_id":"call","content":"full"}}"#,
            4,
        );
        let patch = timeline_patches(end, None, None).unwrap().pop().unwrap();
        assert_eq!(patch.key, proposal.key);
        let payload = patch
            .merged_payload(end, Some("run"), 3, &proposal.payload())
            .unwrap();
        let stored: Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(stored["result_seq"], 4);
        assert_eq!(stored["name"], "Read");
        assert_eq!(
            stored["replaces"],
            json!(["live:tool_call:call", "live:tool_output:call"])
        );
        assert_eq!(stored["message"]["content"], "full");
        assert_eq!(stored["message"]["timestamp"], end.occurred_at);
        assert!(
            patch
                .merged_payload(fact("tool.ended", end.content, 5), Some("run"), 4, &payload)
                .is_err()
        );
    }

    // @proves V-13 V-20 CF-30
    #[test]
    fn a_group_keeps_equal_call_keys_separate_and_only_reads_the_settling_tool() {
        use crate::store::commit::checkpoint::CheckpointKind::{ToolClose, ToolDispatch};
        use tool_group::ToolCardGroup;
        let model = model_fact(
            r#"{"message":{"role":"assistant","content":"draft","tool_calls":[
            {"id":"c","name":"Read","title":"SEKRITTERM","arguments":{"path":"new"}}]}}"#,
        );
        let dispatch = fact(
            "tool.dispatched",
            r#"{"call_id":"c","arguments":{"path":"new"}}"#,
            4,
        );
        let end = TimelineFact {
            session_id: "second",
            ..fact(
                "tool.ended",
                r#"{"call_id":"c","outcome":"completed",
            "message":{"role":"tool","tool_call_id":"c","content":"done"}}"#,
                8,
            )
        };
        let build = || {
            let mut group = ToolCardGroup::default();
            group
                .push(
                    "p",
                    ToolDispatch,
                    &[(model, Some(mask())), (dispatch, None)],
                )
                .unwrap();
            group.push("p", ToolClose, &[(end, None)]).unwrap();
            assert!(group.push("p", ToolClose, &[(end, None)]).is_err());
            assert!(
                group
                    .push(
                        "q",
                        ToolClose,
                        &[(
                            TimelineFact {
                                session_id: "third",
                                ..end
                            },
                            None
                        )]
                    )
                    .is_err()
            );
            group
        };
        let prior = || {
            let old = model_fact(
                r#"{"message":{"role":"assistant","tool_calls":[
                {"id":"c","name":"Read","title":"original","arguments":{"path":"old"}}]}}"#,
            );
            PriorCard {
                seq: 2,
                idx: 3,
                last_seq: 6,
                kind: TimelineKind::ToolProposal.name().into(),
                payload: timeline_patches(old, None, None)
                    .unwrap()
                    .pop()
                    .unwrap()
                    .payload(),
                run_id: Some("run".into()),
                rewind_to_seq: None,
            }
        };
        let group = build();
        let keys = group.keys();
        assert_eq!(keys.len(), 1);
        assert_eq!(
            (keys[0].session_id, keys[0].agent_id, keys[0].entry_key),
            ("second", "m", "tool:c")
        );
        let writes = group.resolve("p", vec![(1, prior())]).unwrap();
        assert_eq!(writes.len(), 2);
        assert_eq!(writes[0].session_id, "session");
        assert!(writes[0].cards.updates.is_empty());
        let [_, new] = writes[0].cards.inserts.as_slice() else {
            panic!("message and tool")
        };
        assert_eq!(
            (new.seq, new.idx, new.last_seq, new.previous_last_seq),
            (3, 1, 4, None)
        );
        assert!(!new.payload.contains("SEKRITTERM"));
        assert!(!new.payload.contains("original"));
        assert_eq!(writes[1].session_id, "second");
        assert!(writes[1].cards.inserts.is_empty());
        let [old] = writes[1].cards.updates.as_slice() else {
            panic!("one update")
        };
        assert_eq!(
            (old.seq, old.idx, old.last_seq, old.previous_last_seq),
            (2, 3, 8, Some(6))
        );
        assert!(old.payload.contains("original"));
        assert!(build().resolve("p", vec![]).is_err());
        assert!(build().resolve("p", vec![(2, prior())]).is_err());
        assert!(
            build()
                .resolve("p", vec![(1, prior()), (2, prior())])
                .is_err()
        );
        assert!(build().resolve("q", vec![(1, prior())]).is_err());
    }

    // @proves V-13 V-20 CF-30
    #[test]
    fn text_terminal_preserves_the_run_and_only_projects_main_checkpoints() {
        let plan = |main| {
            let model = model_fact(r#"{"message":{"role":"assistant","content":"SEKRITTERM","tool_calls":[]}}"#);
            let end = fact("run.ended", r#"{"outcome":"completed"}"#, 5);
            TextTerminal::plan(&[(model, Some(mask())), (end, None)], main).unwrap()
        };
        let prior = || PriorCard {
            seq: 2, idx: 3, run_id: Some("run".into()), last_seq: 2,
            kind: "run".into(), payload: r#"{"started_at":1.5}"#.into(), rewind_to_seq: Some(1),
        };
        for main in [false, true] {
            let writes = plan(main).resolve(prior()).unwrap().cards;
            let [answer] = writes.inserts.as_slice() else { panic!("one answer") };
            assert!(answer.payload.contains("[redacted]"));
            assert!(!answer.payload.contains("SEKRITTERM"));
            let [run] = writes.updates.as_slice() else { panic!("one Run") };
            assert_eq!((run.seq, run.idx, run.previous_last_seq, run.last_seq), (2, 3, Some(2), 5));
            assert_eq!((run.ended_at, run.completed), (Some(10.0), true));
            let fields: Value = serde_json::from_str(&run.payload).unwrap();
            assert_eq!(fields["started_at"], 1.5);
            assert_eq!(fields["rewind_to_seq"], json!(main.then_some(1)));
            assert_eq!(fields["fork_to_seq"], json!(main.then_some(5)));
        }
        for invalid in [
            PriorCard { run_id: Some("other".into()), ..prior() },
            PriorCard { last_seq: 5, ..prior() },
            PriorCard { kind: "tool".into(), ..prior() },
        ] {
            assert!(plan(true).resolve(invalid).is_err());
        }
    }

    // @proves V-13 V-20 CF-30
    #[test]
    fn grouped_dispatch_and_park_only_amend_their_own_masked_proposal() {
        use crate::store::commit::checkpoint::CheckpointKind::{ChildDispatch, InboxPark};
        use tool_group::ToolCardGroup;
        let model = model_fact(
            r#"{"message":{"role":"assistant","content":"text","tool_calls":[
                {"id":"c","name":"tool","title":"SEKRITTERM","arguments":{}}]}}"#,
        );
        let dispatch = fact("tool.dispatched", r#"{"call_id":"c","arguments":{}}"#, 4);
        let result = fact("tool.ended", r#"{"call_id":"c","outcome":"completed",
            "message":{"role":"tool","tool_call_id":"c","content":"done"}}"#, 5);
        let wait = fact("wait.started", r#"{"call_id":"c","awaiting":"inbox","block_id":"b"}"#, 5);
        for (kind, tail, expected, other) in [
            (ChildDispatch, result, TimelineKind::ToolEnd, wait),
            (InboxPark, wait, TimelineKind::WaitStart, result),
        ] {
            let mut group = ToolCardGroup::default();
            let proposal = || (model, Some(mask()));
            assert!(group.push("p", kind, &[(dispatch, None), (tail, None)]).is_err());
            assert!(group.push("p", kind, &[proposal(), (dispatch, None), (other, None)]).is_err());
            group.push("p", kind, &[proposal(), (dispatch, None), (tail, None)]).unwrap();
            assert!(group.keys().is_empty());
            let writes = group.resolve("p", vec![]).unwrap();
            assert!(writes[0].cards.updates.is_empty());
            let [_, tool] = writes[0].cards.inserts.as_slice() else { panic!("text and tool") };
            assert_eq!((tool.seq, tool.idx, tool.last_seq, tool.kind), (3, 1, 5, expected));
            assert!(tool.payload.contains("[redacted]"));
            assert!(!tool.payload.contains("SEKRITTERM"));
        }
    }

    // @proves V-13 V-20 CF-30
    #[test]
    fn card_batch_matches_replay_even_when_the_first_patch_targets_a_stored_card() {
        let model = model_fact(
            r#"{"message":{"role":"assistant","content":"draft","tool_calls":[
            {"id":"c","name":"Read","title":"SEKRITTERM","arguments":{"path":"SEKRITTERM"}}]}}"#,
        );
        let dispatch = fact(
            "tool.dispatched",
            r#"{"call_id":"c","arguments":{"path":"SEKRITTERM"}}"#,
            4,
        );
        let end = fact(
            "tool.ended",
            r#"{"call_id":"c","outcome":"completed",
            "message":{"role":"tool","tool_call_id":"c","content":"done"}}"#,
            5,
        );
        let proposal = timeline_patches(model, None, Some(&mask()))
            .unwrap()
            .pop()
            .unwrap()
            .payload();
        let replay = [dispatch, end]
            .into_iter()
            .fold(proposal.clone(), |prior, f| {
                timeline_patches(f, None, Some(&mask()))
                    .unwrap()
                    .pop()
                    .unwrap()
                    .merged_payload(f, model.run_id, f.seq as i64 - 1, &prior)
                    .unwrap()
            });
        let batch = CardBatch::plan(&[
            (model, Some(mask())),
            (dispatch, Some(mask())),
            (end, Some(mask())),
        ])
        .unwrap();
        assert!(batch.prior_keys.is_empty());
        let writes = batch.resolve(Default::default()).unwrap();
        assert!(writes.updates.is_empty());
        let [_, tool] = writes.inserts.as_slice() else {
            panic!("one message and one tool card")
        };
        assert_eq!((tool.seq, tool.idx, tool.last_seq), (3, 1, 5));
        assert_eq!(tool.payload, replay);
        assert!(!replay.contains("SEKRITTERM"));

        let batch = CardBatch::plan(&[(dispatch, Some(mask())), (end, Some(mask()))]).unwrap();
        assert_eq!(batch.prior_keys, ["tool:c"]);
        let prior = |run: &str| {
            std::collections::HashMap::from([(
                "tool:c".into(),
                PriorCard {
                    seq: 3, idx: 1, run_id: Some(run.to_owned()), last_seq: 3,
                    payload: proposal.clone(), kind: TimelineKind::ToolProposal.name().into(), rewind_to_seq: None,
                },
            )])
        };
        let writes = batch.resolve(prior("run")).unwrap();
        assert!(writes.inserts.is_empty());
        assert_eq!(writes.updates.len(), 1);
        let amended = &writes.updates[0];
        assert_eq!((amended.seq, amended.idx, amended.last_seq), (3, 1, 5));
        assert_eq!(writes.updates[0].payload, replay);
        assert!(
            CardBatch::plan(&[(end, None)])
                .unwrap()
                .resolve(prior("wrong-run"))
                .is_err()
        );
        assert!(CardBatch::plan(&[(model, None), (model, None)]).is_err());
        assert!(
            CardBatch::plan(&[
                (model, None),
                (end, None),
                (TimelineFact { seq: 6, ..end }, None)
            ])
            .unwrap()
            .resolve(Default::default())
            .is_err()
        );
    }

    // @proves SV-01 TL-04
    #[test]
    fn the_tool_proposal_title_survives_approval_dispatch_and_settlement() {
        let model = fact(
            "model.call",
            r#"{"message":{"role":"assistant","content":"",
            "tool_calls":[{"id":"call","name":"fixture.search","title":"Search @catalog {query}","arguments":{}}]}}"#,
            3,
        );
        let proposal = timeline_patches(model, None, None).unwrap().pop().unwrap();
        let mut payload = proposal.payload();
        let facts = [
            fact(
                "approval.started",
                r#"{"call_id":"call","block_id":"b","action":{"name":"fixture.search","title":"Other action copy"}}"#,
                4,
            ),
            fact(
                "tool.dispatched",
                r#"{"call_id":"call","title":"Other action copy","arguments":{}}"#,
                5,
            ),
            fact(
                "tool.ended",
                r#"{"call_id":"call","outcome":"completed","message":{"role":"tool","tool_call_id":"call","content":""}}"#,
                6,
            ),
        ];
        for event in facts {
            let patch = timeline_patches(event, None, None).unwrap().pop().unwrap();
            payload = patch
                .merged_payload(event, Some("run"), 3, &payload)
                .unwrap();
            let public = stored_card_source(patch.kind, &raw_fields(&payload).unwrap());
            assert_eq!(public["title"], "Search @catalog {query}");
        }
    }

    /// The journal row of a human approval, in the shape the approval tools write it: the action
    /// carries Device facts next to the public tool fields, and `reason` is the verdict basis.
    const APPROVAL_STARTED: &str = r#"{"action":{"name":"Write","title":"Write File","arguments":{"path":"/desk/bbb.txt"},
        "resolved_file":{"device_id":"local","resolved_path":"/desk/bbb.txt","workspace_path":"/work"},
        "device_directories":{"local":{"identity":{"device_id":"engine-local"},"directories":{"home":{"path":"/users/me"}}}}},
        "reason":{"source":"path","decision":"undecided","disposition":"ask","reason":"A permission rule requires human approval."},
        "reviewer":"user","deadline":1795751271.051,"block_id":"b-block","call_id":"call"}"#;

    fn public_card(fact: TimelineFact<'_>) -> Value {
        let patch = timeline_patches(fact, None, None).unwrap().pop().unwrap();
        let payload = patch.payload();
        let fields = raw_fields(&payload).unwrap();
        Value::Object(
            timeline_fields(patch.kind, &stored_card_source(patch.kind, &fields)).into_fields(),
        )
    }

    // @proves SV-12
    #[test]
    fn an_approval_carries_its_verdict_basis_and_never_the_device_facts() {
        let card = public_card(fact("approval.started", APPROVAL_STARTED, 12));
        assert_eq!(
            card["approval_request"],
            json!({
                "block_id": "b-block",
                "call_id": "call",
                "reviewer": "user",
                "deadline": 1795751271.051,
                "reason": {
                    "source": "path",
                    "decision": "undecided",
                    "disposition": "ask",
                    "reason": "A permission rule requires human approval.",
                },
            })
        );
        // The tool identity the pending request needs is public; the Device facts it was judged on are not.
        assert_eq!(card["name"], "Write");
        assert_eq!(card["title"], "Write File");
        assert_eq!(card["arguments"], json!({"path": "/desk/bbb.txt"}));
        let text = card.to_string();
        for private in [
            "device_directories",
            "resolved_file",
            "engine-local",
            "/users/me",
            "workspace_path",
        ] {
            assert!(
                !text.contains(private),
                "{private} leaked into the public card: {text}"
            );
        }
    }

    #[test]
    fn only_allowlisted_scalars_of_a_verdict_basis_travel() {
        let row = r#"{"action":{"name":"Bash"},"block_id":"b-block","call_id":"call","reviewer":"user","deadline":1.5,
            "reason":{"source":"rule","rule_index":2,"verdict":"ask","in_sandbox":false,
            "config":{"private":true},"nested":{"source":"path"},"api_key":"k","decision":["a"]}}"#;
        let card = public_card(fact("approval.started", row, 12));
        assert_eq!(
            card["approval_request"]["reason"],
            json!({"source": "rule", "rule_index": 2, "verdict": "ask", "in_sandbox": false})
        );
        let text = card.to_string();
        assert!(!text.contains("private"), "{text}");
        assert!(!text.contains("api_key"), "{text}");
    }

    #[test]
    fn an_answer_to_an_approval_keeps_its_free_text_reason() {
        let card = public_card(fact(
            "approval.ended",
            r#"{"block_id":"b-block","call_id":"call","outcome":"rejected","reason":"The human refuses."}"#,
            13,
        ));
        assert_eq!(card["approval_result"]["outcome"], "rejected");
        assert_eq!(card["approval_result"]["reason"], "The human refuses.");
    }

    // @proves SV-12
    #[test]
    fn a_sandbox_escape_keeps_the_code_and_the_escalated_flag_its_question_needs() {
        // The basis `ask()` writes for a Bash escape (device_tools/bash.rs). The pending snapshot phrases
        // the heavier question from `code` and `escalated`, so both must survive the public projection.
        let card = public_card(fact(
            "approval.started",
            r#"{"action":{"name":"Bash","title":"install","arguments":{"command":"npm install"}},
                "block_id":"b-escape","call_id":"call-escape","reviewer":"user","deadline":1.5,
                "reason":{"source":"command","code":"sandbox_escape","decision":"ask","disposition":"ask",
                    "reason":"requesting to run outside the sandbox: the cache is elsewhere",
                    "in_sandbox":false,"escalated":true,"policy":{"private":"kept out"}}}"#,
            20,
        ));
        assert_eq!(
            card["approval_request"]["reason"],
            json!({
                "source": "command", "code": "sandbox_escape", "decision": "ask", "disposition": "ask",
                "reason": "requesting to run outside the sandbox: the cache is elsewhere",
                "in_sandbox": false, "escalated": true,
            })
        );
        assert!(!card.to_string().contains("private"));
    }

    #[test]
    fn a_runs_stop_reason_keeps_its_own_shape() {
        // The same `reason` reader serves both shapes; a run's stop reason still reads as before.
        use super::super::selected_fields;
        let raw = r#"{"outcome":"failed","stop_reason":{"kind":"failed","text":"boom","why":"late"},
            "reason":{"kind":"failed","text":"boom","why":"late","private":1},"source":"run"}"#;
        let fields = selected_fields(
            &raw_fields(raw).unwrap(),
            &["outcome", "stop_reason", "reason"],
        );
        assert_eq!(fields["outcome"], "failed");
        assert_eq!(
            fields["stop_reason"],
            json!({"kind": "failed", "text": "boom"})
        );
        assert_eq!(
            fields["reason"],
            json!({"kind": "failed", "text": "boom", "why": "late"})
        );
        assert!(!fields["reason"].to_string().contains("private"));
    }

    /// The `step_boundary` answer of the cross-round state scenario (HK-15): a `pass` whose only
    /// durable effect is the state replacement. `state` is the product's own namespace, not a
    /// tool call's arguments, so the public card it must never reach is named here.
    const BOUNDARY_STATE: &str = r#"{"hook_id":"tracker","hook_event":"step_boundary","event_id":"ev-1",
        "boundary_id":"exec_start:0","action":"pass","state":{"project_revision":"rev-12","seen_notes":1}}"#;

    /// HK-15 / journal-types § `hook.applied`: `view.timeline = tool_card_patch` names the one
    /// answer that changes a tool card, the adopted `pre_tool` rewrite. A state row without a
    /// call projects no card at all — it does not fail the commit, does not open a card, and
    /// carries nothing public.
    #[test]
    fn a_hook_answer_without_a_tool_rewrite_projects_no_card() {
        for row in [
            // The step-boundary state row: no call at all.
            BOUNDARY_STATE,
            // A `pass` of the other events, a clear (`state: null`) included.
            r#"{"hook_id":"guard","hook_event":"pre_compact","event_id":"ev-2","operation_id":"op-1",
                "action":"pass","state":null}"#,
            r#"{"hook_id":"guard","hook_event":"stop","event_id":"ev-3","action":"pass","state":{}}"#,
            // A `pre_tool` answer that carries a call but is not a rewrite changes no arguments.
            r#"{"hook_id":"guard","hook_event":"pre_tool","event_id":"ev-4","call_id":"call",
                "action":"pass","state":{"denied_count":0}}"#,
            r#"{"hook_id":"guard","hook_event":"approval","event_id":"ev-5","call_id":"call",
                "action":"allow","state":{"denied_count":1}}"#,
            // An injection: its notice already lives in the inbox row and the input card (HK-10).
            r#"{"hook_id":"tracker","hook_event":"step_boundary","event_id":"ev-6","boundary_id":"exec_start:0",
                "action":"inject","title":"项目提示","text":"项目已更新到 rev-13。",
                "state":{"project_revision":"rev-13","seen_notes":2}}"#,
        ] {
            assert!(
                timeline_patches(fact("hook.applied", row, 5), None, None)
                    .unwrap()
                    .is_empty(),
                "a non-rewrite answer projected a card: {row}"
            );
        }
    }

    /// Regression: the adopted `pre_tool` rewrite still merges into its call's card, and carries
    /// only the call id and the effective arguments — the state it travels with (HK-15) stays out.
    #[test]
    fn an_adopted_tool_rewrite_still_patches_its_call_card() {
        let row = r#"{"hook_id":"rewrite-fixture","hook_event":"pre_tool","event_id":"rewrite-event",
            "call_id":"call","action":"rewrite","arguments":{"path":"rewritten.txt"},
            "state":{"denied_count":0}}"#;
        let patch = timeline_patches(fact("hook.applied", row, 4), None, None)
            .unwrap()
            .remove(0);
        assert_eq!(patch.key, "tool:call");
        assert_eq!(patch.kind, TimelineKind::ToolProposal);
        assert!(patch.merge);
        let public = public_card(fact("hook.applied", row, 4));
        assert_eq!(
            public,
            json!({"call_id": "call", "arguments": {"path": "rewritten.txt"}})
        );
        assert!(!public.to_string().contains("denied_count"));
    }

    /// A rewrite that lost its call id is still refused: the card it must merge into is named by
    /// the call, so the strictness the rewrite kept before is the strictness it keeps now.
    #[test]
    fn a_tool_rewrite_without_its_call_is_refused() {
        let row = r#"{"hook_id":"guard","hook_event":"pre_tool","event_id":"ev-7",
            "action":"rewrite","arguments":{"path":"rewritten.txt"}}"#;
        assert!(matches!(
            timeline_patches(fact("hook.applied", row, 6), None, None),
            Err(StoreError::InconsistentState)
        ));
    }

    /// The public fact source of a state row carries no `state`, `boundary_id`, `title` or `text`:
    /// cross-round state is the product's own namespace and is read back only through the next
    /// callback (HK-02, HK-15), never through an observation read face.
    #[test]
    fn a_state_rows_public_projection_keeps_the_hook_state_private() {
        use super::super::{journal_source, redaction::public_fact_source};
        let inject = r#"{"hook_id":"tracker","hook_event":"step_boundary","event_id":"ev-6",
            "boundary_id":"exec_start:0","action":"inject","title":"项目提示","text":"项目已更新到 rev-13。",
            "state":{"project_revision":"rev-13","seen_notes":2}}"#;
        for row in [BOUNDARY_STATE, inject] {
            let raw = raw_fields(row).unwrap();
            let public = public_fact_source("hook.applied", &raw);
            assert!(public.is_empty(), "a state row published {public:?}");
            // The debug journal lists the answer's identity and action, never what it wrote.
            let action = if row == inject { "inject" } else { "pass" };
            let event_id = if row == inject { "ev-6" } else { "ev-1" };
            let debug = Value::Object(journal_source("hook.applied", &raw));
            assert_eq!(
                debug,
                json!({"hook_id": "tracker", "hook_event": "step_boundary", "event_id": event_id, "action": action})
            );
            let text = debug.to_string();
            for private in [
                "state",
                "boundary_id",
                "title",
                "text",
                "rev-13",
                "rev-12",
                "seen_notes",
                "项目",
            ] {
                assert!(
                    !text.contains(private),
                    "{private} leaked into the debug journal: {text}"
                );
            }
        }
    }

    // @proves V-02
    // The fold is `timeline_patches`: the pure function of one committed journal
    // row. It takes no view state, so its result is a function of the row, the
    // writer's terminal coordinates and the step's replacer, and freshly built
    // copies of those are the two fresh states. The read side serves
    // `view_timeline`, which the fold does not write: a provider applies each
    // patch once, fenced on the `last_seq` it amends, so a second application of
    // the same patch is refused there rather than folded twice, and a replay
    // recomputes through this same fold. Idempotence is therefore claimed for the
    // fold alone, and asserted here: the same row folds to the same cards any
    // number of times, with every other row folded in between.
    #[test]
    fn every_journal_row_folds_to_the_same_cards_however_often_it_is_folded() {
        use crate::store::RunRowKind;
        // One literal row per kind the commit gate writes. The match has no
        // wildcard: a new `RunRowKind` cannot land without a row here.
        let gate_row = |kind: RunRowKind| {
            let row = match kind {
                RunRowKind::ToolsResolved => json!({"mode":"delta","sources":[
                    {"name":"a-search","kind":"mcp","status":"failed","reason":"mcp_timeout"}]}),
                RunRowKind::BoundaryNotice => json!({"kind":"system_notice","source":"environment"}),
                RunRowKind::StepStarted => json!({}),
                RunRowKind::ModelCall => json!({"outcome":"completed","attempts":1,"retries":[],"message":{
                    "role":"assistant","content":"reply","reasoning":"think",
                    "tool_calls":[{"id":"c","name":"Read","title":"the file","arguments":{"path":"/tmp/x"}}]}}),
                RunRowKind::HookApplied => json!({"hook_event":"pre_tool","action":"rewrite","hook_id":"h",
                    "event_id":"e","call_id":"c","arguments":{"path":"/tmp/x"}}),
                RunRowKind::ApprovalStarted => json!({"block_id":"b","call_id":"c",
                    "action":{"name":"Bash","title":"run","arguments":{"command":"echo hi"}}}),
                RunRowKind::ApprovalEnded => json!({"block_id":"b","call_id":"c","outcome":"approved"}),
                RunRowKind::ToolDispatched => json!({"call_id":"c","block_id":null,"allow_basis":{"kind":"fixture"},
                    "name":"Read","title":"the file","arguments":{"path":"/tmp/x"}}),
                RunRowKind::WaitStarted => json!({"call_id":"c","awaiting":"inbox","block_id":"b"}),
                RunRowKind::WaitEnded => json!({"call_id":"c","block_id":"b","outcome":"resumed"}),
                RunRowKind::ToolEnded => json!({"call_id":"c","outcome":"completed",
                    "message":{"role":"tool","tool_call_id":"c","content":"done"}}),
                RunRowKind::StepEnded => json!({"outcome":"completed"}),
                RunRowKind::RunEnded => json!({"outcome":"completed"}),
            };
            row.to_string()
        };
        // The journal kinds the fold also accepts, which other Store entries
        // write (intake, the run opener, compaction, the fork), and the other
        // outcomes of the arms above: an inbox delivery, a silent notice, a hook
        // answer that is no rewrite, a resolution without failures.
        let rows = || {
            RunRowKind::ALL
                .iter()
                .map(|kind| (kind.name(), gate_row(*kind)))
                .chain([
                    ("run.started", json!({"title":"fold"}).to_string()),
                    ("input.received", json!({"kind":"user_message","request_id":"r-1",
                        "messages":[{"role":"user","content":"hello"}]}).to_string()),
                    ("input.received", json!({"kind":"subagent_result","request_id":"r-2",
                        "messages":[{"role":"user","content":"child done"}]}).to_string()),
                    ("input.received", json!({"kind":"background_process","request_id":"r-3",
                        "messages":[{"role":"user","content":"process exited"}]}).to_string()),
                    ("input.received", json!({"kind":"config_update"}).to_string()),
                    ("input.rejected", r#"{"request_id":"req-1","received_at":1796026554.5,"kind":"config_update",
                        "error":{"code":"INVALID_CONFIG","message":"agent.model_policy.model_id: not found in the model catalogue"}}"#
                        .to_string()),
                    ("context.compaction", json!({"trigger":"predictive","outcome":"completed",
                        "summary":"kept"}).to_string()),
                    ("session.forked", json!({"source_session_id":"s0","checkpoint_id":"cp-1",
                        "copied_through_seq":3}).to_string()),
                    ("hook.applied", json!({"hook_id":"guard","hook_event":"step_boundary","event_id":"ev-1",
                        "action":"pass","state":{"seen":1}}).to_string()),
                    ("tools.resolved", json!({"mode":"initial","sources":[
                        {"name":"ready","kind":"mcp","status":"ok","tools":[]}]}).to_string()),
                ])
                .collect::<Vec<(&'static str, String)>>()
        };
        // A fresh step replacer and fresh terminal coordinates per call: the fold
        // owns neither and keeps none.
        let project = |kind: &str, raw: &str, seq: u64| {
            let terminal = (kind == "run.ended").then_some(TerminalCoordinates {
                rewind_to_seq: Some(1),
                fork_to_seq: Some(5),
            });
            timeline_patches(fact(kind, raw, seq), terminal, Some(&mask())).unwrap()
        };
        let shape = |cards: &[TimelinePatch]| {
            cards
                .iter()
                .map(|c| (c.key.clone(), c.kind, c.request_id.clone(), c.merge, c.payload()))
                .collect::<Vec<_>>()
        };
        // Two independently built rows, each with its own replacer: the pure-function claim.
        let (left, right) = (rows(), rows());
        let mut first = Vec::new();
        for (index, ((kind, raw), (_, other))) in left.iter().zip(&right).enumerate() {
            let seq = index as u64 + 1;
            let once = shape(&project(kind, raw, seq));
            assert_eq!(
                once,
                shape(&project(kind, other, seq)),
                "{kind} folded differently from a fresh copy of itself"
            );
            first.push(once);
        }
        // Seventeen rows project a card; the two step rows, the notice, the
        // config update, the non-rewrite hook answer and the clean resolution
        // fold to no card by contract. Every arm was exercised either way.
        assert_eq!(first.iter().filter(|cards| cards.is_empty()).count(), 6);
        // The same row again, twice, after every other row went through in between.
        for (index, (kind, raw)) in left.iter().enumerate() {
            let seq = index as u64 + 1;
            assert_eq!(first[index], shape(&project(kind, raw, seq)), "{kind} remembered an earlier fold");
            assert_eq!(first[index], shape(&project(kind, raw, seq)), "{kind} changed on a third fold");
        }
    }
}
