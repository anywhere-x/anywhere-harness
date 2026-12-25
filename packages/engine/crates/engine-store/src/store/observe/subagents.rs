//! SV-10. The subagent snapshot of one agent: the children whose `parent_agent_id`
//! is the observed agent, projected from `view_agent` (SA-06).
//!
//! One provider-neutral fold so the realtime document (SV-03), the opening
//! snapshot and the session timeline opening return the same rows.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::store::{StoreError, valid_identifier};

use super::{AgentStatus, MAX_SUBAGENT_PAGE, ObservationWatermark, ObserveError, TimelineKind};

/// The same selection is used by opening pages, catch-up and publication.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DirectoryRows<'a> {
    PageAfter(&'a str),
    ChangedAfter(i64),
    ActiveAfter(&'a str),
    ActiveThrough(i64),
}

/// Evidence from the authorized head, never from an older snapshot. None
/// means the provider did not probe that range, not that it is empty.
#[derive(Default)]
pub(crate) struct DirectoryProbe {
    pub(crate) in_window: Option<bool>,
    pub(crate) active_at_floor: Option<bool>,
    pub(crate) any_active: Option<bool>,
}

pub(crate) struct DirectoryPlan {
    window: Option<(i64, DirectoryRows<'static>)>,
    supplement: Option<(i64, DirectoryRows<'static>)>,
    result: Option<SubagentsSnapshot>,
    sort_attachment: bool,
    active_limit: Option<usize>,
}

impl DirectoryPlan {
    // SV-10. A resumed feed already has its active directory. Attaching a
    // cursor needs only active rows not included in the changed interval.
    pub(crate) fn new(
        main: bool,
        floor: Option<super::RevisionFloor>,
        probe: DirectoryProbe,
        active_limit: Option<usize>,
    ) -> Self {
        let after = floor.and_then(super::RevisionFloor::directory_after);
        let window = (main && probe.in_window != Some(false)).then(|| {
            (
                super::docs::directory_read_limit(after),
                after.map_or(DirectoryRows::PageAfter(""), DirectoryRows::ChangedAfter),
            )
        });
        let attach = main && matches!(floor, Some(super::RevisionFloor::AttachAfter(_)));
        let supplement = after
            .filter(|_| attach && probe.active_at_floor != Some(false))
            .map(|rev| {
                (
                    active_limit.map_or(i64::MAX, |limit| limit as i64 + 1),
                    DirectoryRows::ActiveThrough(rev),
                )
            });
        Self {
            window,
            supplement,
            active_limit,
            sort_attachment: attach && probe.any_active != Some(false),
            result: Some(SubagentsSnapshot {
                rev: 0,
                items: Vec::new(),
            }),
        }
    }

    pub(crate) fn next_read(&self) -> Option<(i64, DirectoryRows<'static>)> {
        self.window.or(self.supplement)
    }

    pub(crate) fn accept(&mut self, rows: SubagentsSnapshot) -> Result<(), ObserveError> {
        if let Some((_, selection)) = self.window.take() {
            if matches!(selection, DirectoryRows::ChangedAfter(_))
                && rows.items.len() > super::docs::MAX_SUBAGENT_CHANGES
            {
                return Err(ObserveError::ChangeLimitExceeded);
            }
            self.result = Some(rows);
        } else if self.supplement.take().is_some() {
            if self
                .active_limit
                .is_some_and(|limit| rows.items.len() > limit)
            {
                // The caller must restart from a new, unbatched snapshot.
                self.result = None;
            } else {
                self.result
                    .as_mut()
                    .ok_or(StoreError::InconsistentState)?
                    .include_active(rows);
                self.sort_attachment = false;
            }
        } else {
            return Err(StoreError::InconsistentState.into());
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<Option<SubagentsSnapshot>, ObserveError> {
        if self.next_read().is_some() {
            return Err(StoreError::InconsistentState.into());
        }
        if self.sort_attachment
            && let Some(rows) = &mut self.result
        {
            rows.items
                .sort_unstable_by(|left, right| left.agent_id.cmp(&right.agent_id));
        }
        Ok(self.result)
    }
}

pub struct SubagentPageCursor {
    pub parent_agent_id: String,
    pub generation: i64,
    pub after_agent_id: String,
}

impl SubagentPageCursor {
    pub(crate) fn validate_page(cursor: Option<&Self>, limit: usize) -> Result<(), ObserveError> {
        if !(1..=MAX_SUBAGENT_PAGE).contains(&limit)
            || cursor.is_some_and(|cursor| {
                cursor.generation < 0
                    || !valid_identifier(&cursor.parent_agent_id)
                    || !valid_identifier(&cursor.after_agent_id)
            })
        {
            return Err(ObserveError::InvalidArgument);
        }
        Ok(())
    }

    pub(crate) fn is_current(&self, parent: &str, watermark: ObservationWatermark) -> bool {
        self.parent_agent_id == parent && self.generation == watermark.timeline_reset_rev
    }
}

pub struct SubagentPage {
    pub items: Vec<SubagentRow>,
    pub after: Option<SubagentPageCursor>,
}

impl SubagentPage {
    pub(crate) fn new(
        mut items: Vec<SubagentRow>,
        limit: usize,
        parent: String,
        watermark: ObservationWatermark,
    ) -> Self {
        let after = (items.len() > limit).then(|| {
            items.truncate(limit);
            SubagentPageCursor {
                parent_agent_id: parent,
                generation: watermark.timeline_reset_rev,
                after_agent_id: items[limit - 1].agent_id.clone(),
            }
        });
        Self { items, after }
    }
}

pub(super) const RESULT_PREVIEW_CHARS: usize = 400;

pub(crate) fn result_preview(answer: &str) -> &str {
    let end = answer
        .char_indices()
        .nth(RESULT_PREVIEW_CHARS)
        .map_or(answer.len(), |(end, _)| end);
    &answer[..end]
}

/// SA-04. The public preview of a finished child Run's final answer, read from
/// the `view_timeline` card `view_agent.answer_seq` points to.
///
/// The card is the committed projection of the `model.call` journal row: its
/// model-output text was masked once at projection, with the configuration in
/// force for the step that produced the row, so nothing here re-reads the
/// private `message` or applies a mask of its own. The stored card is verified
/// as that exact card (its Run and entry key), its content is taken verbatim
/// and bounded. A card that is not a model-content card, names another Run or
/// fails verification is an inconsistent view, never a fallback to the private
/// answer.
pub(crate) fn answer_card_preview(
    payload: &str,
    run_id: &str,
    answer_seq: i64,
) -> Result<String, StoreError> {
    let key = super::projection::model_card_key(
        u64::try_from(answer_seq).map_err(|_| StoreError::InconsistentState)?,
    );
    let fields = super::redaction::decode_timeline_card(
        TimelineKind::ModelContent,
        Some(run_id),
        &key,
        payload,
    )?;
    Ok(result_preview(
        fields
            .get("content")
            .and_then(Value::as_str)
            .unwrap_or_default(),
    )
    .to_owned())
}

pub(crate) fn completed_run_id<'a>(
    status: AgentStatus,
    outcome: Option<&str>,
    run_id: Option<&'a str>,
) -> Option<&'a str> {
    if status == AgentStatus::Idle && outcome == Some("completed") {
        run_id
    } else {
        None
    }
}

/// The Run woken by the original dispatch delivery (SV-10).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DispatchRun {
    pub parent_call_id: String,
    pub trigger_request_id: String,
    pub run_id: Option<String>,
    pub outcome: Option<String>,
    pub started_at: Option<f64>,
    pub finished_at: Option<f64>,
}

impl DispatchRun {
    pub(crate) fn new(parent_call_id: &str, trigger_request_id: &str) -> Self {
        Self {
            parent_call_id: parent_call_id.to_owned(),
            trigger_request_id: trigger_request_id.to_owned(),
            run_id: None,
            outcome: None,
            started_at: None,
            finished_at: None,
        }
    }

    pub(crate) fn start(&mut self, trigger_request_id: &str, run_id: &str, occurred_at: f64) {
        if self.run_id.is_none() && self.trigger_request_id == trigger_request_id {
            self.run_id = Some(run_id.to_owned());
            self.started_at = Some(occurred_at);
        }
    }

    pub(crate) fn finish(&mut self, run_id: &str, outcome: &str, occurred_at: f64) {
        if self.run_id.as_deref() == Some(run_id) && self.outcome.is_none() {
            self.outcome = Some(outcome.to_owned());
            self.finished_at = Some(occurred_at);
        }
    }

    pub(super) fn valid_for(&self, parent_call_id: Option<&str>) -> bool {
        Some(self.parent_call_id.as_str()) == parent_call_id
            && valid_identifier(&self.parent_call_id)
            && valid_identifier(&self.trigger_request_id)
            && match self.run_id.as_deref() {
                None => {
                    self.started_at.is_none()
                        && self.finished_at.is_none()
                        && self.outcome.is_none()
                }
                Some(run_id) => {
                    valid_identifier(run_id)
                        && self.started_at.is_some_and(f64::is_finite)
                        && match self.outcome.as_deref() {
                            None => self.finished_at.is_none(),
                            Some("completed" | "failed" | "interrupted") => {
                                self.finished_at.is_some_and(f64::is_finite)
                            }
                            _ => false,
                        }
                }
            }
    }
}

/// One child row of [`SubagentsSnapshot`]. Providers decode their own `view_agent`
/// columns into this; the public JSON is produced only by [`SubagentRow::into_json`].
#[derive(Clone, Debug, PartialEq)]
pub struct SubagentRow {
    pub agent_id: String,
    /// `view_agent.definition_name`. Named by the dispatch (SA-06), so it is present
    /// from the accepted dispatch on; `session.created` then registers the child.
    pub definition_name: Option<String>,
    /// `view_agent.agent_name` (BL-30): the child's own name, fixed at dispatch and
    /// shown as `agent_name`. `None` on a row that never declared one (a row older
    /// than the name, or an unregistered dispatch): the product then falls back to `label`.
    pub agent_name: Option<String>,
    /// The display name of the definition on the parent's current effective
    /// configuration (CF-11), resolved by [`label_resolver`] when the row is read.
    /// Absent only when the row names no definition.
    pub label: Option<String>,
    pub parent_call_id: Option<String>,
    pub status: AgentStatus,
    pub run_id: Option<String>,
    pub last_title: Option<String>,
    pub last_outcome: Option<String>,
    pub suspended: bool,
    pub started_at: Option<f64>,
    pub finished_at: Option<f64>,
    pub dispatch_run: Option<DispatchRun>,
    pub first_round_started_at: Option<f64>,
    pub first_round_finished_at: Option<f64>,
    /// `view_agent.last_reason`: the human-readable stop reason of the last run (R-05).
    pub last_reason: Option<String>,
    /// Public preview of the last completed Run's final model answer (SV-10).
    pub result_preview: String,
    /// `view_agent.agent_rev`: this child's own agent-state document revision (SV-09),
    /// counted in the child's own revision space. It is row data only; the snapshot
    /// revision comes from the parent (see [`SubagentsSnapshot::fold`]).
    pub agent_rev: i64,
    pub change_rev: i64,
}

impl SubagentRow {
    pub fn into_json(self) -> Value {
        // `name` is the definition named by the dispatch. The nullable column can be
        // empty only on a degenerate row; a row without a definition has no label either.
        let name = self.definition_name.clone().unwrap_or_default();
        let mut row = Map::new();
        row.insert("agent_id".into(), json!(self.agent_id));
        row.insert("name".into(), json!(name));
        row.insert("label".into(), json!(self.label));
        row.insert("agent_name".into(), json!(self.agent_name));
        row.insert("status".into(), json!(self.status.name()));
        row.insert("run_id".into(), json!(self.run_id));
        row.insert("last_title".into(), json!(self.last_title));
        row.insert("last_outcome".into(), json!(self.last_outcome));
        row.insert("suspended".into(), json!(self.suspended));
        row.insert("parent_call_id".into(), json!(self.parent_call_id));
        row.insert("started_at".into(), json!(self.started_at));
        row.insert("finished_at".into(), json!(self.finished_at));
        row.insert("dispatch_run".into(), json!(self.dispatch_run));
        row.insert(
            "first_round_started_at".into(),
            json!(self.first_round_started_at),
        );
        row.insert(
            "first_round_finished_at".into(),
            json!(self.first_round_finished_at),
        );
        row.insert("last_reason".into(), json!(self.last_reason));
        // SV-10: an empty preview is "" (failure and interruption explain through last_reason).
        row.insert("result_preview".into(), json!(self.result_preview));
        // SV-10: the same admission test as `pending`: a block awaiting the product.
        row.insert("awaits_product".into(), json!(self.suspended));
        Value::Object(row)
    }
}

/// Child rows selected in the same snapshot as the parent's observation watermark.
/// An opening selects the first page plus active rows. A catch-up read selects
/// changed rows by each child's `change_rev`, which uses the parent's revision space.
/// The child's `agent_rev` tracks its own observation independently.
/// `rev` is the parent revision at read time or 0 when the selection is empty.
#[derive(Clone, Debug, PartialEq)]
pub struct SubagentsSnapshot {
    pub rev: i64,
    pub items: Vec<SubagentRow>,
}

impl SubagentsSnapshot {
    pub(crate) fn take_opening_cursor(
        &mut self,
        parent: &str,
        watermark: ObservationWatermark,
    ) -> Option<SubagentPageCursor> {
        let limit = super::DEFAULT_SUBAGENT_PAGE;
        if self.items.len() <= limit {
            return None;
        }
        self.items.truncate(limit);
        Some(SubagentPageCursor {
            parent_agent_id: parent.to_owned(),
            generation: watermark.timeline_reset_rev,
            after_agent_id: self.items[limit - 1].agent_id.clone(),
        })
    }

    pub(crate) fn include_active(&mut self, active: Self) {
        self.rev = self.rev.max(active.rev);
        self.items.extend(active.items);
        self.items
            .sort_unstable_by(|left, right| left.agent_id.cmp(&right.agent_id));
        self.items
            .dedup_by(|left, right| left.agent_id == right.agent_id);
    }

    /// `rows` are the children of `agent`. `config` is the agent's current
    /// effective configuration: it resolves the display label of each definition
    /// (CF-11). `rev` is the agent's own document revision in the same snapshot;
    /// a non-empty directory is versioned by it.
    pub fn fold(
        agent: &str,
        rows: impl IntoIterator<Item = SubagentRow>,
        config: Option<&super::RawFields<'_>>,
        rev: i64,
    ) -> Result<Self, StoreError> {
        let label = label_resolver(config);
        let items: Vec<_> = rows
            .into_iter()
            .map(|mut row| {
                row.label = label(row.definition_name.as_deref().unwrap_or_default());
                row
            })
            .collect();
        let snapshot = Self {
            rev: if items.is_empty() { 0 } else { rev },
            items,
        };
        if !snapshot.valid_for(agent) {
            return Err(StoreError::InconsistentState);
        }
        Ok(snapshot)
    }

    pub fn into_json(self) -> Value {
        json!({
            "rev": self.rev,
            "items": self.items.into_iter().map(SubagentRow::into_json).collect::<Vec<_>>(),
        })
    }

    pub(crate) fn valid_for(&self, _agent: &str) -> bool {
        // A directory is versioned by the parent's revision only while non-empty.
        if self.rev < 0 || self.items.is_empty() != (self.rev == 0) {
            return false;
        }

        let mut agent_ids = HashSet::with_capacity(self.items.len());
        self.items.iter().all(|row| {
            valid_identifier(&row.agent_id)
                && row.agent_rev >= 0
                && row.parent_call_id.as_deref().is_none_or(valid_identifier)
                && row.label.as_deref().is_none_or(|label| !label.is_empty())
                && [row.started_at, row.finished_at, row.first_round_started_at, row.first_round_finished_at]
                    .into_iter().flatten().all(f64::is_finite)
                && row.dispatch_run.as_ref().is_none_or(|run| run.valid_for(row.parent_call_id.as_deref()))
                && match row.status {
                    // An accepted dispatch is registered with its definition name
                    // (SA-06) but has no run until its `session.created` is written
                    // (V-20). A registered child always names its definition.
                    AgentStatus::Dispatched => row.run_id.is_none(),
                    _ => row.definition_name.is_some() && row.label.is_some(),
                }
                // A child belongs to exactly one parent, so its id appears once.
                && agent_ids.insert(row.agent_id.as_str())
        })
    }
}

/// The display label of a definition (CF-11): the `label` declared on the parent's
/// current effective configuration, falling back to the definition name. A row
/// without a definition name (an unregistered dispatch) has no label to resolve.
pub(crate) fn label_resolver<'a>(
    config: Option<&'a super::RawFields<'a>>,
) -> impl Fn(&str) -> Option<String> + 'a {
    let definitions = config
        .and_then(|config| config.get("subagents"))
        .and_then(|value| serde_json::from_str::<Vec<Value>>(value.get()).ok())
        .unwrap_or_default();
    move |name| {
        if name.is_empty() {
            return None;
        }
        Some(
            definitions
                .iter()
                .find(|definition| definition["name"].as_str() == Some(name))
                .and_then(|definition| definition["label"].as_str())
                .filter(|label| !label.is_empty())
                .unwrap_or(name)
                .to_owned(),
        )
    }
}

pub(crate) fn subagent_labels(config: Option<&Map<String, Value>>) -> BTreeMap<String, String> {
    let mut labels = BTreeMap::new();
    if let Some(definitions) = config
        .and_then(|fields| fields.get("subagents"))
        .and_then(Value::as_array)
    {
        for definition in definitions {
            if let Some(name) = definition["name"].as_str().filter(|name| !name.is_empty()) {
                let label = definition["label"]
                    .as_str()
                    .filter(|label| !label.is_empty())
                    .unwrap_or(name);
                labels
                    .entry(name.to_owned())
                    .or_insert_with(|| label.to_owned());
            }
        }
    }
    labels
}

pub(crate) fn changed_subagent_labels(
    before: &BTreeMap<String, String>,
    config: Option<&Map<String, Value>>,
) -> Vec<String> {
    let after = subagent_labels(config);
    before
        .keys()
        .chain(after.keys())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|name| before.get(*name).unwrap_or(name) != after.get(*name).unwrap_or(name))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(agent_id: &str, agent_rev: i64, status: AgentStatus) -> SubagentRow {
        SubagentRow {
            agent_id: agent_id.into(),
            definition_name: Some("reader".into()),
            agent_name: None,
            label: None,
            parent_call_id: Some(format!("call/{agent_id}")),
            status,
            run_id: None,
            last_title: Some("Fixture task".into()),
            last_outcome: None,
            suspended: false,
            started_at: None,
            finished_at: None,
            dispatch_run: None,
            first_round_started_at: None,
            first_round_finished_at: None,
            last_reason: None,
            result_preview: String::new(),
            agent_rev,
            change_rev: 0,
        }
    }

    fn config() -> super::super::RawFields<'static> {
        super::super::raw_fields(r#"{"subagents":[{"name":"reader","label":"Reader"}]}"#).unwrap()
    }

    // @proves SV-03 SV-10
    #[test]
    fn attaching_seeds_only_older_active_rows_and_never_truncates_a_batch() {
        use super::super::RevisionFloor::{AttachAfter, ResumeAfter};
        let plan = |main, floor, probe| DirectoryPlan::new(main, Some(floor), probe, Some(1));
        let older = || DirectoryProbe {
            in_window: Some(false),
            active_at_floor: Some(true),
            any_active: Some(true),
        };
        let mut attach = plan(true, AttachAfter(7), older());
        assert_eq!(attach.window, None);
        assert_eq!(
            attach.supplement,
            Some((2, DirectoryRows::ActiveThrough(7)))
        );
        let active = SubagentsSnapshot::fold(
            "m",
            [
                row("a", 1, AgentStatus::Running),
                row("b", 2, AgentStatus::Running),
            ],
            None,
            8,
        )
        .unwrap();
        attach.accept(active).unwrap();
        assert!(attach.finish().unwrap().is_none());
        assert_eq!(plan(true, ResumeAfter(7), older()).supplement, None);
        let child = plan(false, AttachAfter(7), DirectoryProbe::default());
        assert!(child.window.is_none() && child.supplement.is_none());
        let changed = plan(
            true,
            AttachAfter(7),
            DirectoryProbe {
                in_window: Some(true),
                active_at_floor: Some(false),
                any_active: Some(true),
            },
        );
        assert_eq!(changed.window.unwrap().1, DirectoryRows::ChangedAfter(7));
        assert!(changed.supplement.is_none());
        assert!(changed.finish().is_err());
    }

    // @proves SV-10
    #[test]
    fn the_snapshot_rev_is_the_parent_revision_once_a_child_exists() {
        // No child: revision 0, whatever revision the parent is at.
        assert_eq!(
            SubagentsSnapshot::fold("m", [], None, 0)
                .unwrap()
                .into_json(),
            json!({"rev": 0, "items": []})
        );
        assert_eq!(SubagentsSnapshot::fold("m", [], None, 90).unwrap().rev, 0);
        // A child exists: the directory is versioned by the parent's revision, read in
        // the same snapshot. The children's own counters do not take part.
        let children = || {
            [
                row("a", 3, AgentStatus::Idle),
                row("b", 7, AgentStatus::Running),
            ]
        };
        assert_eq!(
            SubagentsSnapshot::fold("m", children(), Some(&config()), 51)
                .unwrap()
                .rev,
            51
        );
        // A child counter above or below the parent's revision is equally valid: the
        // two are not ordered against each other.
        assert_eq!(
            SubagentsSnapshot::fold("m", children(), Some(&config()), 2)
                .unwrap()
                .rev,
            2
        );
        let dispatch = || [row("a", 0, AgentStatus::Dispatched)];
        // An accepted dispatch alone (V-20) is a non-empty directory: it is versioned
        // by the parent's revision, so an incremental batch after the dispatch carries
        // it. The dispatch row's own counter is still 0 and takes no part.
        assert_eq!(
            SubagentsSnapshot::fold("m", dispatch(), None, 52)
                .unwrap()
                .rev,
            52
        );
        // A non-empty directory is never at revision 0: that is an inconsistent
        // projection, the same rule that keeps an empty one out of the batches.
        assert!(matches!(
            SubagentsSnapshot::fold("m", dispatch(), None, 0),
            Err(StoreError::InconsistentState)
        ));
    }

    #[test]
    fn a_row_keeps_the_declared_keys_and_resolves_its_label_from_the_parent_config() {
        let mut child = row("a", 4, AgentStatus::Idle);
        child.last_outcome = Some("failed".into());
        child.last_reason = Some("Model unavailable".into());
        child.suspended = true;
        let json = SubagentsSnapshot::fold("m", [child], Some(&config()), 4)
            .unwrap()
            .into_json();
        assert_eq!(json["rev"], 4);
        assert_eq!(
            json["items"][0],
            json!({
                "agent_id": "a", "name": "reader", "label": "Reader", "agent_name": null, "status": "idle", "run_id": null,
                "last_title": "Fixture task", "last_outcome": "failed", "suspended": true,
                "parent_call_id": "call/a", "started_at": null, "finished_at": null, "dispatch_run": null,
                "first_round_started_at": null, "first_round_finished_at": null,
                "last_reason": "Model unavailable", "result_preview": "", "awaits_product": true,
            })
        );
        // A definition without a label falls back to its name; no parent config at all keeps the name.
        let unnamed = r#"{"subagents":[{"name":"reader","label":""}]}"#;
        let unnamed = super::super::raw_fields(unnamed).unwrap();
        let json =
            SubagentsSnapshot::fold("m", [row("a", 4, AgentStatus::Idle)], Some(&unnamed), 4)
                .unwrap()
                .into_json();
        assert_eq!(json["items"][0]["label"], "reader");
        let bare = SubagentsSnapshot::fold("m", [row("a", 4, AgentStatus::Idle)], None, 4)
            .unwrap()
            .into_json();
        assert_eq!(bare["items"][0]["label"], "reader");
        let json = SubagentsSnapshot::fold("m", [], Some(&config()), 4)
            .unwrap()
            .into_json();
        assert_eq!(json, json!({"rev": 0, "items": []}));
    }

    #[test]
    fn an_accepted_dispatch_names_its_definition_but_has_no_run() {
        // The dispatch row already carries the definition (SA-06); only the run waits
        // for `session.created` (V-20). It is listed as `dispatched`, never as idle.
        let dispatch = SubagentRow {
            parent_call_id: None,
            ..row("a", 0, AgentStatus::Dispatched)
        };
        let json = SubagentsSnapshot::fold("m", [dispatch], Some(&config()), 1)
            .unwrap()
            .into_json();
        assert_eq!(
            json,
            json!({"rev": 1, "items": [{
                "agent_id": "a", "name": "reader", "label": "Reader", "agent_name": null, "status": "dispatched", "run_id": null,
                "last_title": "Fixture task", "last_outcome": null, "suspended": false, "parent_call_id": null,
                "started_at": null, "finished_at": null, "dispatch_run": null,
                "first_round_started_at": null, "first_round_finished_at": null,
                "last_reason": null, "result_preview": "", "awaits_product": false,
            }]})
        );
        // A row that names no definition is degenerate but readable: no name, no label.
        let nameless = SubagentRow {
            definition_name: None,
            ..row("a", 0, AgentStatus::Dispatched)
        };
        let json = SubagentsSnapshot::fold("m", [nameless], Some(&config()), 1)
            .unwrap()
            .into_json();
        assert_eq!(
            (
                json["items"][0]["name"].as_str(),
                json["items"][0]["label"].as_str()
            ),
            (Some(""), None)
        );

        // A dispatch that already runs, or a registered child without a definition,
        // contradicts the directory and is an inconsistent projection.
        let running = SubagentRow {
            run_id: Some("run".into()),
            ..row("a", 2, AgentStatus::Dispatched)
        };
        assert!(SubagentsSnapshot::fold("m", [running], None, 1).is_err());
        let registered = SubagentRow {
            definition_name: None,
            ..row("a", 2, AgentStatus::Idle)
        };
        assert!(SubagentsSnapshot::fold("m", [registered], None, 1).is_err());
    }

    #[test]
    fn a_negative_empty_mismatched_or_duplicated_directory_is_an_inconsistent_projection() {
        assert!(
            SubagentsSnapshot::fold(
                "m",
                [
                    row("a", 3, AgentStatus::Idle),
                    row("b", 4, AgentStatus::Idle)
                ],
                None,
                10
            )
            .is_ok()
        );
        // A non-empty directory must carry the parent's revision; an empty one must not.
        let mut unversioned =
            SubagentsSnapshot::fold("m", [row("a", 3, AgentStatus::Idle)], None, 10).unwrap();
        unversioned.rev = 0;
        assert!(!unversioned.valid_for("m"));
        let mut versioned_empty = SubagentsSnapshot::fold("m", [], None, 0).unwrap();
        versioned_empty.rev = 10;
        assert!(!versioned_empty.valid_for("m"));
        let mut negative =
            SubagentsSnapshot::fold("m", [row("a", 3, AgentStatus::Idle)], None, 10).unwrap();
        negative.rev = -1;
        assert!(!negative.valid_for("m"));
        // A child's own counter below the parent's revision is not an inconsistency.
        assert!(
            SubagentsSnapshot::fold("m", [row("a", 3, AgentStatus::Idle)], None, 50)
                .unwrap()
                .valid_for("m")
        );
        let duplicate = SubagentsSnapshot {
            rev: 3,
            items: vec![
                row("a", 3, AgentStatus::Idle),
                row("a", 2, AgentStatus::Idle),
            ],
        };
        assert!(!duplicate.valid_for("m"));
        let mut empty_id = row("", 1, AgentStatus::Idle);
        empty_id.agent_id = "has space".into();
        // Identifiers reject only the empty string and control characters (SK-12).
        assert!(SubagentsSnapshot::fold("m", [empty_id], None, 1).is_ok());
        let mut empty_id = row("a", 1, AgentStatus::Idle);
        empty_id.agent_id = String::new();
        assert!(SubagentsSnapshot::fold("m", [empty_id], None, 1).is_err());
        let mut control = row("a", 1, AgentStatus::Idle);
        control.agent_id = "a\nb".into();
        assert!(SubagentsSnapshot::fold("m", [control], None, 1).is_err());
    }
}
