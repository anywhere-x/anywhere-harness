use serde_json::{Map, Value, json};

use crate::store::StoreError;

use super::external_waits;
use super::projection_fields::{PublicFields, public_payload};
use super::session::TimelineKind;
use super::session::{
    AgentSnapshot, ObservationWatermark, ObserveError, SessionTimelineOpening, SessionTimelinePage,
    TimelineCoordinate, apply_subagent_upserts, session_has_work, session_update_snapshot,
    sync_subagent_directory_revision,
};
use super::subagents::{SubagentRow, SubagentsSnapshot};
type Fields = Map<String, Value>;

pub struct TimelineEntry {
    pub agent_id: String,
    pub coordinate: TimelineCoordinate,
    pub entry_key: String,
    pub last_seq: i64,
    pub rev: i64,
    pub run_id: Option<String>,
    pub step: Option<i64>,
    pub kind: TimelineKind,
    pub replaces: Vec<String>,
    pub(crate) payload: PublicFields,
}

impl TimelineEntry {
    /// The session API uses the last fact's sequence as the item revision.
    /// The commit revision remains internal to the observation feed.
    pub fn into_session_item(self) -> Value {
        let Self {
            agent_id,
            coordinate,
            entry_key,
            last_seq,
            run_id,
            step,
            kind,
            replaces,
            payload,
            ..
        } = self;
        let mut fields = public_payload(payload);
        let kind = match kind {
            TimelineKind::UserInput => {
                let message = fields
                    .remove("messages")
                    .and_then(|messages| messages.as_array()?.first()?.as_object().cloned());
                if let Some(mut message) = message {
                    let mut input = json!({"kind":"message"});
                    if let Some(text) = message.remove("content") {
                        input["text"] = text;
                    }
                    if let Some(timestamp) = message.remove("timestamp") {
                        fields.insert("received_at".into(), timestamp);
                    }
                    if let Some(attachments) = message.remove("attachments") {
                        input["attachments"] = attachments;
                    }
                    fields.insert("input".into(), input);
                }
                "input"
            }
            TimelineKind::ModelContent => {
                if let Some(text) = fields.remove("content") {
                    fields.insert("text".into(), text);
                }
                "assistant_message"
            }
            TimelineKind::InboxMessage => {
                if let Some(message_kind) = fields.remove("kind") {
                    fields.insert("message_kind".into(), message_kind);
                }
                kind.name()
            }
            _ => kind.name(),
        };
        fields.insert("item_id".into(), json!(entry_key));
        fields.insert("rev".into(), json!(last_seq));
        fields.insert("seq".into(), json!(coordinate.seq));
        fields.insert("idx".into(), json!(coordinate.idx));
        if let Some(step) = step {
            fields.insert("step".into(), json!(step));
        }
        fields.insert("kind".into(), json!(kind));
        fields.insert("agent_id".into(), json!(agent_id));
        if let Some(run_id) = run_id {
            fields.insert("run_id".into(), json!(run_id));
        }
        if !replaces.is_empty() {
            fields.insert("replaces".into(), json!(replaces));
        }
        Value::Object(fields)
    }

    /// Session readers publish the origin before the first completed main-agent
    /// Run and a checkpoint after each completed main-agent Run.
    pub fn into_session_items(self) -> impl Iterator<Item = Value> {
        let origin = (self.kind == TimelineKind::Run
            && self.payload.0.get("rewind_to_seq").and_then(Value::as_u64) == Some(0))
        .then(|| {
            json!({
                "item_id": "checkpoint:0",
                "rev": 1,
                "kind": "checkpoint",
                "checkpoint_id": crate::store::rewind_fork::checkpoint_id(0),
                "checkpoint_actions": ["rewind"],
            })
        });
        let checkpoint = if self.kind == TimelineKind::Run {
            self.payload
                .0
                .get("fork_to_seq")
                .and_then(Value::as_u64)
                .map(|seq| {
                    let id = crate::store::rewind_fork::checkpoint_id(seq);
                    json!({
                        "item_id": format!("checkpoint:{seq}"),
                        "rev": self.last_seq,
                        "kind": "checkpoint",
                        "checkpoint_id": id,
                        "checkpoint_actions": ["fork", "rewind"],
                    })
                })
        } else {
            None
        };
        origin
            .into_iter()
            .chain(std::iter::once(self.into_session_item()))
            .chain(checkpoint)
    }

    pub fn into_json(self) -> Value {
        let Self {
            agent_id,
            coordinate,
            entry_key,
            last_seq,
            rev,
            run_id,
            step,
            kind,
            replaces,
            payload,
            ..
        } = self;
        json!({
            "agent_id": agent_id, "seq": coordinate.seq, "idx": coordinate.idx,
            "entry_key": entry_key, "last_seq": last_seq, "rev": rev,
            "run_id": run_id, "step": step, "kind": kind.name(),
            "replaces": replaces, "payload": public_payload(payload),
        })
    }
}

pub struct TimelineGroup {
    pub run: Option<TimelineEntry>,
    pub items: Vec<TimelineEntry>,
}

impl TimelineGroup {
    pub(crate) fn into_json(self) -> Value {
        json!({
            "run": self.run.map(TimelineEntry::into_json),
            "items": self.items.into_iter().map(TimelineEntry::into_json).collect::<Vec<_>>(),
        })
    }
}

pub enum Timeline {
    Page {
        rev: i64,
        runs: Vec<TimelineGroup>,
        before: Option<TimelineCoordinate>,
        expanded: usize,
        agent: Option<Box<AgentSnapshot>>,
    },
    Run {
        rev: i64,
        run: TimelineEntry,
        items: Vec<TimelineEntry>,
    },
}

impl Timeline {
    pub(crate) fn into_session_page(self) -> Result<SessionTimelinePage, ObserveError> {
        let Self::Page {
            runs,
            before,
            expanded,
            ..
        } = self
        else {
            return Err(StoreError::InconsistentState.into());
        };
        let mut items = Vec::new();
        let mut complete_run_ids = Vec::new();
        let mut remaining = runs.iter().filter(|group| group.run.is_some()).count();
        for group in runs {
            if let Some(run) = group.run {
                if remaining <= expanded
                    && run.payload.0.get("outcome").is_some_and(Value::is_string)
                {
                    complete_run_ids.push(run.entry_key.clone());
                }
                remaining -= 1;
                items.push(run);
            }
            items.extend(group.items);
        }
        items.sort_by_key(|item| item.coordinate);
        Ok(SessionTimelinePage {
            items,
            before,
            complete_run_ids,
            opening: None,
        })
    }

    pub fn into_json(self) -> Value {
        match self {
            Self::Page {
                rev,
                runs,
                before,
                expanded,
                agent,
            } => {
                let mut response = json!({
                    "rev": rev, "runs": runs.into_iter().map(TimelineGroup::into_json).collect::<Vec<_>>(),
                    "before": before.map(|value| value.to_string()), "expanded": expanded,
                });
                if let Some(agent) = agent {
                    response["agent"] = agent.into_json(false);
                }
                response
            }
            Self::Run { rev, run, items } => json!({
                "rev": rev, "run": run.into_json(),
                "items": items.into_iter().map(TimelineEntry::into_json).collect::<Vec<_>>(),
            }),
        }
    }
}

pub struct TimelineChanges {
    pub main_agent_id: String,
    pub session_metadata: Option<Map<String, Value>>,
    pub rev: i64,
    /// Last replacement of the whole timeline. Internal to the observation read path.
    pub timeline_reset_rev: i64,
    pub agent: AgentSnapshot,
    pub entries: Vec<TimelineEntry>,
    pub inbox: InboxSnapshot,
    /// SV-10. The children of `agent`, read in the same snapshot as `rev`.
    pub subagents: SubagentsSnapshot,
    pub external_waits: external_waits::ExternalWaits,
}

impl TimelineChanges {
    /// Build a catch-up frame relative to the client's observation cursor.
    /// The first read also seeds the server-side directory used for status summaries.
    pub fn into_resume_update(
        self,
        session_id: &str,
        safe: i64,
        previous: &Value,
    ) -> (Value, Value) {
        let upserts: Vec<_> = self
            .subagents
            .items
            .iter()
            .filter(|row| row.change_rev > safe)
            .cloned()
            .map(SubagentRow::into_json)
            .collect();
        let inbox_rev = self.inbox.rev;
        let (mut snapshot, items) = self.into_session_update(session_id);
        if inbox_rev <= safe && !previous.is_null() {
            // ResumeAfter carries only the inbox revision when no mailbox
            // mutation crossed the cursor. Reuse the prior items instead of
            // forcing the provider to reread an unchanged inbox.
            snapshot["queued_inputs"] = previous["queued_inputs"].clone();
        }
        if snapshot["agent_id"] == snapshot["main_agent_id"] && !previous.is_null() {
            snapshot["subagents"] = previous["subagents"].clone();
            apply_subagent_upserts(&mut snapshot, &upserts);
            sync_subagent_directory_revision(&mut snapshot);
            snapshot["status_summary"]["working"] = json!(session_has_work(&snapshot));
        }
        let mut update = session_update_snapshot(&snapshot, &upserts.iter().collect::<Vec<_>>());
        update["upsert_items"] = json!(items);
        (snapshot, update)
    }

    pub fn into_session_update(self, session_id: &str) -> (Value, Vec<Value>) {
        let items = self
            .entries
            .into_iter()
            .flat_map(TimelineEntry::into_session_items)
            .collect();
        let snapshot = SessionTimelineOpening {
            main_agent_id: self.main_agent_id,
            session_metadata: self.session_metadata,
            agent: self.agent,
            subagents: self.subagents,
            subagents_after: None,
            inbox: self.inbox,
            pending_blocks: self.external_waits,
            watermark: ObservationWatermark {
                revision: self.rev,
                timeline_reset_rev: self.timeline_reset_rev,
            },
        }
        .into_snapshot(session_id);
        (snapshot, items)
    }

    pub fn into_docs_json(self) -> Value {
        let mut docs = json!({
            "agent_id": self.agent.agent_id, "rev": self.rev, "agent": self.agent.into_json(false),
            "inbox": self.inbox.into_json(),
            "subagents": self.subagents.into_json(),
            "processes": {"rev": 0, "items": []},
            "pending": &self.external_waits,
            "waits": self.external_waits.waits_json(),
        });
        if !self.entries.is_empty() {
            docs["timeline"] = json!(
                self.entries
                    .into_iter()
                    .map(TimelineEntry::into_json)
                    .collect::<Vec<_>>()
            );
        }
        docs
    }
}

pub struct InboxSnapshot {
    pub rev: i64,
    pub items: Vec<InboxItem>,
}

impl InboxSnapshot {
    pub(crate) fn into_json(self) -> Value {
        json!({"rev": self.rev, "items": self.items.into_iter().map(InboxItem::into_json).collect::<Vec<_>>()})
    }
}

pub struct InboxItem {
    pub arrival: i64,
    pub received_at: Option<f64>,
    pub kind: String,
    pub title: String,
    pub content: String,
    pub request_id: String,
    pub compaction_intent: bool,
    /// The validated producer envelope. Absent for inputs with no declared origin.
    pub origin: Option<Value>,
    pub metadata: Option<Fields>,
    pub attachments: Vec<crate::store::admission::images::NormalizedImage>,
}

impl InboxItem {
    pub(crate) fn into_json(self) -> Value {
        let mut item = json!({
            "arrival": self.arrival, "kind": self.kind, "title": self.title,
            "content": self.content, "request_id": self.request_id, "attachments": self.attachments,
            "compaction_intent": self.compaction_intent,
        });
        if let Some(received_at) = self.received_at {
            item["received_at"] = json!(received_at);
        }
        if let Some(origin) = self.origin {
            item["origin"] = origin;
        }
        if let Some(metadata) = self.metadata {
            item["metadata"] = json!(metadata);
        }
        item
    }
}

pub struct JournalRow {
    pub seq: i64,
    pub(crate) kind: &'static str,
    pub run_id: Option<String>,
    pub step: Option<i64>,
    pub source_key: Option<String>,
    pub occurred_at: f64,
    pub(crate) payload: PublicFields,
}

pub struct JournalPage {
    pub items: Vec<JournalRow>,
    pub next_before_seq: Option<i64>,
}

impl JournalPage {
    pub fn into_json(self, session_id: &str, agent_id: &str) -> Value {
        json!({
            "session_id": session_id, "agent_id": agent_id,
            "items": self.items.into_iter().map(|row| json!({
                "seq": row.seq, "type": row.kind, "run_id": row.run_id, "step": row.step,
                "source_key": row.source_key, "occurred_at": row.occurred_at, "payload": row.payload.0,
            })).collect::<Vec<_>>(),
            "page": {"has_more": self.next_before_seq.is_some(), "next_before_seq": self.next_before_seq},
        })
    }
}
