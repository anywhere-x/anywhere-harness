//! Index-bounded SQL shared by the three committed observation snapshots.

use std::{collections::BTreeSet, future::Future};

use serde_json::{Map, Value};

use super::{StoreError, TimelineCoordinate, TimelineKind, subagent_budget};
use crate::store::{
    journal::{JOURNAL_FORMAT_VERSION, content_digest},
    observe::{
        RawFields,
        projection::{FactMask, TimelineFact, is_tool_rewrite},
        raw_fields, selected_fields,
    },
    subagent_directory::SUBAGENT_PROGRESS,
};

pub(crate) type CardRow = (
    i64,
    i64,
    String,
    i64,
    i64,
    String,
    Option<i64>,
    String,
    String,
);
pub(crate) type Fact = (
    i64,
    String,
    Option<String>,
    Option<String>,
    i64,
    String,
    String,
    f64,
    Option<i64>,
);

pub(crate) struct DetailSource {
    pub(crate) run: String,
    pub(crate) call: Option<String>,
    pub(crate) format: i64,
    pub(crate) content: String,
}

pub(crate) struct DetailTarget {
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
}

pub(crate) struct SubagentDetail {
    pub(crate) target: DetailTarget,
    pub(crate) seq: i64,
    pub(crate) step: Option<i64>,
    pub(crate) kind: String,
    pub(crate) occurred_at: f64,
    pub(crate) source: DetailSource,
    pub(crate) digest: String,
}

impl SubagentDetail {
    pub(crate) fn project(
        fact: TimelineFact<'_>,
        mask: FactMask<'_>,
    ) -> Result<Option<Self>, StoreError> {
        let Some(source) = detail_source(fact, mask)? else {
            return Ok(None);
        };
        let (seq, _, step) = fact.storage_coords()?;
        let digest = content_digest(&source.content);
        Ok(Some(Self {
            target: DetailTarget {
                session_id: fact.session_id.to_owned(),
                agent_id: fact.agent_id.to_owned(),
            },
            seq,
            step,
            kind: fact.kind.to_owned(),
            occurred_at: fact.occurred_at,
            source,
            digest,
        }))
    }

    pub(crate) fn bytes(&self, product_id: &str) -> usize {
        product_id
            .len()
            .saturating_add(self.target.session_id.len())
            .saturating_add(self.target.agent_id.len())
            .saturating_add(self.kind.len())
            .saturating_add(self.source.run.len())
            .saturating_add(self.source.call.as_deref().map_or(0, str::len))
            .saturating_add(self.source.content.len())
            .saturating_add(self.digest.len())
            .saturating_add(160)
    }
}

/// Store the fields needed by the model observation reader. Tool arguments
/// still carry their private source coordinates until the reader verifies and
/// resolves them, and the model-tool boundary performs text redaction.
///
/// CF-30 / BL-28. This is the source the `SubagentStatus` reader completes a
/// card's fields from, so its model-output fields are masked with **the mask
/// of the child's own step** — the same `FactMask` the caller projects the
/// fact's cards with — never with the parent's configuration (the Store knows
/// no parent here) and never by a reader's string matching. One replacer masks
/// a card and its detail source, so the two cannot disagree, and every rebuild
/// (V-03: archive restore, rewind, fork) folds the journal through this
/// function again with the same step configuration.
///
/// `mask` is `None` when the step declares nothing; the fields are then kept
/// as recorded. Fields that are not model output are never touched:
/// `input.received` (an input, not something the model wrote), `run.*`, and
/// the `tool.ended` result body (a tool result — CF-29 owns that surface).
pub(crate) fn detail_source(
    fact: TimelineFact<'_>,
    mask: crate::store::observe::projection::FactMask<'_>,
) -> Result<Option<DetailSource>, StoreError> {
    let Some(run) = fact.run_id else {
        return Ok(None);
    };
    let keys: &[&str] = match fact.kind {
        "run.started" => &["title", "trigger"],
        "run.ended" => &["outcome", "stop_reason"],
        "input.received" => &["kind", "source", "request_id", "title", "messages"],
        "model.call" => &["message"],
        "approval.started" => &["call_id", "block_id"],
        "hook.applied" => &["call_id", "hook_event", "action"],
        "tool.dispatched" => &["call_id", "block_id"],
        "tool.ended" => &["call_id", "outcome", "message"],
        "approval.ended" | "wait.started" | "wait.ended" => &[],
        _ => return Ok(None),
    };
    let raw = raw_fields(fact.content)?;
    // BL-24..28: this row is the source a tool card's arguments are completed from. An adopted
    // hook answer that is no tool rewrite (an HK-15 state row of `step_boundary`, `pre_compact`
    // or `stop`, or a pass, denial, allowance, injection or veto) is no card's fact, so it
    // stores nothing here.
    if fact.kind == "hook.applied" && !is_tool_rewrite(&raw) {
        return Ok(None);
    }
    if fact.kind == "input.received" {
        let kind = raw
            .get("kind")
            .and_then(|kind| serde_json::from_str::<&str>(kind.get()).ok());
        if !matches!(
            kind,
            Some("user_message" | "subagent_result" | "subagent_message" | "background_process")
        ) {
            return Ok(None);
        }
    }
    if fact.kind == "model.call" && !raw.contains_key("message") {
        return Ok(None);
    }
    if !fact.occurred_at.is_finite() || fact.occurred_at < 0.0 {
        return Err(StoreError::InconsistentState);
    }
    let mut source = selected_fields(&raw, keys);
    match fact.kind {
        "input.received" => {
            if let Some(messages) = source.get_mut("messages").and_then(Value::as_array_mut) {
                for message in messages {
                    if let Some(message) = message.as_object_mut() {
                        message.retain(|key, _| matches!(key.as_str(), "role" | "content"));
                    }
                }
            }
        }
        "model.call" => {
            if let Some(message) = source.get_mut("message").and_then(Value::as_object_mut) {
                message.retain(|key, _| matches!(key.as_str(), "content" | "tool_calls"));
                let original = raw_fields(raw["message"].get())?;
                // CF-30: the mask of this child step, unless the message was interrupted
                // from the already-masked live display (`partial_source`): that text was
                // masked on delivery and is not replaced a second time. The same rule the
                // card projector applies (`projection::timeline_patches`), so the card and
                // this source agree.
                let mask = if live_display(&raw) { None } else { mask };
                if let Some(mask) = mask
                    && let Some(Value::String(text)) = message.get_mut("content")
                {
                    *text = mask.text(text);
                }
                if let Some(calls) = original.get("tool_calls") {
                    let calls: Vec<RawFields<'_>> = serde_json::from_str(calls.get())
                        .map_err(|_| StoreError::InconsistentState)?;
                    let projected = calls
                        .iter()
                        .map(|call| {
                            let mut fields = selected_fields(call, &["id"]);
                            retain_arguments(call, &mut fields, mask)?;
                            Ok(Value::Object(fields))
                        })
                        .collect::<Result<Vec<_>, StoreError>>()?;
                    message.insert("tool_calls".into(), Value::Array(projected));
                }
                let has_content = message
                    .get("content")
                    .and_then(Value::as_str)
                    .is_some_and(|text| !text.is_empty());
                let has_calls = message
                    .get("tool_calls")
                    .and_then(Value::as_array)
                    .is_some_and(|calls| !calls.is_empty());
                if !has_content && !has_calls {
                    return Ok(None);
                }
            } else {
                return Ok(None);
            }
        }
        "approval.started" => {
            if let Some(action) = raw.get("action") {
                let mut fields = Map::new();
                retain_arguments(&raw_fields(action.get())?, &mut fields, mask)?;
                source.insert("action".into(), Value::Object(fields));
            }
        }
        "hook.applied" => retain_arguments(&raw, &mut source, mask)?,
        "tool.dispatched" => {
            retain_arguments(&raw, &mut source, mask)?;
            if let Some(reference) = raw.get("arguments_source") {
                let reference: Value =
                    serde_json::from_str(reference.get()).map_err(StoreError::backend)?;
                source.insert("arguments_source".into(), reference);
            }
        }
        "tool.ended" => {
            if let Some(message) = source.get_mut("message").and_then(Value::as_object_mut) {
                message.retain(|key, _| {
                    matches!(
                        key.as_str(),
                        "role" | "tool_call_id" | "content" | "system_reminders"
                    )
                });
                if let Some(reminders) = message
                    .get_mut("system_reminders")
                    .and_then(Value::as_array_mut)
                {
                    reminders.retain_mut(retain_result_reminder);
                }
            }
        }
        _ => {}
    }
    let call = source
        .get("call_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    Ok(Some(DetailSource {
        run: run.to_owned(),
        call,
        format: JOURNAL_FORMAT_VERSION,
        content: Value::Object(source).to_string(),
    }))
}

/// The declared arguments of a tool call, hook rewrite, dispatch or approval
/// action. With a mask (CF-30) every decoded string and number token inside is
/// masked — the same `output_mask::mask_json_strings` the tool-call cards use,
/// so a declared term reaches the `SubagentStatus` reader in neither. Object
/// keys are not model output and are kept.
fn retain_arguments(
    raw: &RawFields<'_>,
    source: &mut Map<String, Value>,
    mask: crate::store::observe::projection::FactMask<'_>,
) -> Result<(), StoreError> {
    if let Some(arguments) = raw.get("arguments") {
        // The model tool redacts these fields and occurrences of their values
        // in the rest of the item before serializing its response.
        let arguments: Map<String, Value> =
            serde_json::from_str(arguments.get()).map_err(|_| StoreError::InconsistentState)?;
        let mut arguments = Value::Object(arguments);
        if let Some(mask) = mask {
            crate::store::observe::output_mask::mask_json_strings(&mut arguments, mask);
        }
        source.insert("arguments".into(), arguments);
    }
    Ok(())
}

/// CF-30. Whether a `model.call` fact declares that its text came from the
/// already-masked live display: the producer's own constant
/// (`stop::PARTIAL_SOURCE_LIVE_DISPLAY`), compared by value — nothing here
/// spells or infers it.
fn live_display(raw: &RawFields<'_>) -> bool {
    raw.get("partial_source")
        .and_then(|value| serde_json::from_str::<&str>(value.get()).ok())
        == Some(crate::store::stop::PARTIAL_SOURCE_LIVE_DISPLAY)
}

fn retain_result_reminder(note: &mut Value) -> bool {
    let Some(fields) = note.as_object_mut() else {
        return false;
    };
    let Some(kind) = fields.get("kind").and_then(Value::as_str) else {
        return false;
    };
    let Some(rule) = SUBAGENT_PROGRESS["result_reminders"].get(kind) else {
        return false;
    };
    let Some(keys) = rule.get("fields").and_then(Value::as_array) else {
        return false;
    };
    let payload: Map<String, Value> = fields
        .get("payload")
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(|payload| {
            keys.iter().filter_map(Value::as_str).filter_map(|key| {
                payload
                    .get(key)
                    .map(|value| (key.to_owned(), value.clone()))
            })
        })
        .collect();
    fields.retain(|key, _| matches!(key.as_str(), "role" | "kind"));
    fields.insert("payload".into(), Value::Object(payload));
    true
}

#[derive(Clone)]
pub(crate) struct Card {
    pub key: String,
    pub coordinate: TimelineCoordinate,
    pub run: String,
    pub kind: TimelineKind,
    pub step: Option<i64>,
    pub revision: i64,
    pub last_seq: i64,
    pub payload: String,
}

impl TryFrom<CardRow> for Card {
    type Error = StoreError;

    fn try_from(row: CardRow) -> Result<Self, StoreError> {
        let (seq, idx, key, last_seq, revision, run, step, kind, payload) = row;
        if seq <= 0 || idx < 0 || last_seq < seq || revision < 0 || key.is_empty() || run.is_empty()
        {
            return Err(StoreError::InconsistentState);
        }
        Ok(Self {
            key,
            coordinate: TimelineCoordinate { seq, idx },
            run,
            kind: TimelineKind::parse(&kind)?,
            step,
            revision,
            last_seq,
            payload,
        })
    }
}

pub(crate) trait Snapshot {
    fn cards(
        &mut self,
        cards: Cards<'_>,
    ) -> impl Future<Output = Result<Vec<Card>, StoreError>> + Send;
    fn facts(
        &mut self,
        seqs: BTreeSet<i64>,
    ) -> impl Future<Output = Result<Vec<Fact>, StoreError>> + Send;
    fn argument_fact(
        &mut self,
        card: &Card,
        call: &str,
        approval_before: Option<i64>,
    ) -> impl Future<Output = Result<Option<Fact>, StoreError>> + Send;
}

pub(crate) enum Cards<'a> {
    Key(&'a str),
    Recent(&'a str),
    Report(&'a str),
    Previous(TimelineCoordinate),
    Upper(&'a str),
    At(&'a str, TimelineCoordinate),
    Changed(&'a str, TimelineCoordinate, i64),
    Range(&'a str, TimelineCoordinate, TimelineCoordinate),
}

/// Which provider the subagent-status statements are rendered for.
///
/// The dialect SQL itself is rendered here, in `store`, on purpose: `store`
/// has no reference to `providers` (the adapters are selected by composition,
/// never imported by the contracts), and the providers reach for these
/// statements rather than the other way round. A new dialect is added by
/// extending this enum and the matches below in this file; the column lists
/// that depend on a provider's collation rules (`agent_fields`) are owned by
/// `providers::directory_sql` and handed in by the caller.
#[derive(Clone, Copy)]
pub(crate) enum SqlDialect {
    Sqlite,
    Postgres,
    Mysql,
}

impl SqlDialect {
    /// The child-row statement: the caller's agent columns in `AgentRow`'s
    /// order (`providers::directory_sql::agent_fields`) and, with `detail`,
    /// the two revision columns of the child's own row.
    pub(crate) fn child(self, agent_columns: &str, detail: bool) -> String {
        let columns = if detail {
            format!("{agent_columns}, a.rev, a.timeline_reset_rev")
        } else {
            "1".into()
        };
        let sql = format!(
            "SELECT {columns} FROM view_agent a
            WHERE a.session_id=? AND a.agent_id=? AND a.product_id=? AND a.parent_agent_id=?
              AND a.creation_state IN ('created','dispatched')"
        );
        self.placeholders(sql)
    }

    fn placeholders(self, sql: String) -> String {
        if !matches!(self, Self::Postgres) {
            return sql;
        }
        // Only SQL literals constructed here are passed in. User values always use bindings.
        let mut parts = sql.split('?');
        let mut numbered = parts.next().unwrap_or_default().to_owned();
        for (index, tail) in parts.enumerate() {
            use std::fmt::Write;
            write!(numbered, "${}{tail}", index + 1).expect("write into String");
        }
        numbered
    }
}

pub(crate) enum Bind {
    Text(String),
    Integer(i64),
}

pub(crate) struct Query {
    pub sql: String,
    pub args: Vec<Bind>,
}

impl Query {
    fn scoped(prefix: &str, product: &str, session: &str, child: &str) -> Self {
        Self {
            sql: prefix.into(),
            args: [product, session, child]
                .map(|id| Bind::Text(id.into()))
                .into(),
        }
    }

    fn text(&mut self, sql: &str, text: &str) {
        self.sql.push_str(sql);
        self.args.push(Bind::Text(text.into()));
    }

    fn int(&mut self, sql: &str, value: i64) {
        self.sql.push_str(sql);
        self.args.push(Bind::Integer(value));
    }

    fn run(&mut self, run: &str) {
        // This literal also selects the partial run-items index on SQLite/PostgreSQL.
        self.text(" AND t.kind<>'run' AND t.run_id=?", run);
    }

    fn limit(&mut self, order: &str, count: usize) {
        self.sql.push_str(order);
        self.int(" LIMIT ?", count as i64);
    }

    fn bound(&mut self, dialect: SqlDialect, value: TimelineCoordinate, upper: bool) {
        match (dialect, upper) {
            // MySQL does not use the full composite key with row-value inequalities.
            (SqlDialect::Mysql, true) => {
                self.int(" AND (t.seq<?", value.seq);
                self.int(" OR (t.seq=?", value.seq);
                self.int(" AND t.idx<=?))", value.idx);
            }
            (SqlDialect::Mysql, false) => {
                self.int(" AND (t.seq>?", value.seq);
                self.int(" OR (t.seq=?", value.seq);
                self.int(" AND t.idx>?))", value.idx);
            }
            (_, upper) => {
                self.int(
                    if upper {
                        " AND (t.seq,t.idx)<=(?"
                    } else {
                        " AND (t.seq,t.idx)>(?"
                    },
                    value.seq,
                );
                self.int(",?)", value.idx);
            }
        }
    }

    pub(crate) fn cards(
        dialect: SqlDialect,
        product: &str,
        session: &str,
        child: &str,
        cards: Cards<'_>,
    ) -> Self {
        let columns = match dialect {
            SqlDialect::Mysql => "t.seq,t.idx,t.entry_key COLLATE utf8mb4_0900_ai_ci,t.last_seq,t.rev,
                t.run_id COLLATE utf8mb4_0900_ai_ci,t.step,t.kind COLLATE utf8mb4_0900_ai_ci,t.payload",
            _ => "t.seq,t.idx,t.entry_key,t.last_seq,t.rev,t.run_id,t.step,t.kind,t.payload",
        };
        let sql = format!(
            "SELECT {columns} FROM view_timeline t
            WHERE t.product_id=? AND t.session_id=? AND t.agent_id=? AND t.run_id IS NOT NULL"
        );
        let mut query = Self::scoped(&sql, product, session, child);
        let allowed = || {
            SUBAGENT_PROGRESS["allowed_kinds"]
                .as_array()
                .expect("allowed timeline kinds")
                .iter()
                .map(|kind| format!("'{}'", kind.as_str().expect("timeline kind")))
                .collect::<Vec<_>>()
                .join(",")
        };
        let filter = |query: &mut Self| {
            query
                .sql
                .push_str(&format!(" AND t.kind IN ({})", allowed()))
        };
        match cards {
            Cards::Key(key) => {
                query.text(" AND t.entry_key=?", key);
                filter(&mut query);
            }
            Cards::Recent(run) => {
                query.run(run);
                filter(&mut query);
                query
                    .sql
                    .push_str(" AND t.kind NOT IN ('input.received','inbox.message')");
                query.limit(
                    " ORDER BY t.seq DESC,t.idx DESC",
                    subagent_budget("recent_rows"),
                );
            }
            Cards::Report(run) => {
                query.run(run);
                query.sql.push_str(" AND t.kind='model.call.content'");
                query.limit(" ORDER BY t.seq DESC,t.idx DESC", 1);
            }
            Cards::Previous(coordinate) => {
                query.sql.push_str(" AND t.kind='run'");
                query.int(" AND t.seq<?", coordinate.seq);
                query.limit(" ORDER BY t.seq DESC,t.idx DESC", 1);
            }
            Cards::Upper(run) => {
                query.run(run);
                filter(&mut query);
                query.limit(" ORDER BY t.seq DESC,t.idx DESC", 1);
            }
            Cards::At(run, coordinate) => {
                query.run(run);
                query.int(" AND t.seq=?", coordinate.seq);
                query.int(" AND t.idx=?", coordinate.idx);
                filter(&mut query);
            }
            Cards::Changed(run, upper, revision) => {
                query.run(run);
                filter(&mut query);
                query.bound(dialect, upper, true);
                query.int(" AND t.rev>?", revision);
                query.limit("", 1);
            }
            Cards::Range(run, after, upper) => {
                query.run(run);
                filter(&mut query);
                query.bound(dialect, after, false);
                query.bound(dialect, upper, true);
                query.limit(
                    " ORDER BY t.seq,t.idx",
                    subagent_budget("history_items") + 1,
                );
            }
        }
        query.sql = dialect.placeholders(query.sql);
        query
    }

    fn detail(dialect: SqlDialect, product: &str, session: &str, child: &str) -> Self {
        let columns = match dialect {
            SqlDialect::Mysql => "j.seq,j.type COLLATE utf8mb4_0900_ai_ci,j.run_id COLLATE utf8mb4_0900_ai_ci,
                j.call_id COLLATE utf8mb4_0900_ai_ci,j.format_version,j.content,j.content_digest,j.occurred_at,j.step",
            _ => "j.seq,j.type,j.run_id,j.call_id,j.format_version,j.content,j.content_digest,j.occurred_at,j.step",
        };
        Self::scoped(
            &format!(
                "SELECT {columns} FROM view_subagent_detail_source j WHERE j.product_id=? AND j.session_id=? AND j.agent_id=?"
            ),
            product,
            session,
            child,
        )
    }

    pub(crate) fn facts(
        dialect: SqlDialect,
        product: &str,
        session: &str,
        child: &str,
        seqs: BTreeSet<i64>,
    ) -> Self {
        debug_assert!(!seqs.is_empty());
        let mut query = Self::detail(dialect, product, session, child);
        query.sql.push_str(" AND j.seq IN (");
        for (index, seq) in seqs.into_iter().enumerate() {
            query.int(if index == 0 { "?" } else { ",?" }, seq);
        }
        query.sql.push(')');
        query.sql = dialect.placeholders(query.sql);
        query
    }

    pub(crate) fn argument_fact(
        dialect: SqlDialect,
        product: &str,
        session: &str,
        child: &str,
        card: &Card,
        call: &str,
        approval_before: Option<i64>,
    ) -> Self {
        let mut query = Self::detail(dialect, product, session, child);
        // A tool's approval/dispatch lies between its proposal and last update in the same step.
        query.int(" AND j.seq>?", card.coordinate.seq);
        if let Some(seq) = approval_before {
            query.int(" AND j.seq<?", seq);
            query.sql.push_str(" AND j.type='approval.started'");
        } else {
            query.int(" AND j.seq<=?", card.last_seq);
            // `hook.applied` reaches this table only as a `pre_tool` rewrite (see
            // `detail_source`), so the call_id predicate leaves exactly the rows a card reads.
            query
                .sql
                .push_str(" AND j.type IN ('tool.dispatched','approval.started','hook.applied')");
        }
        query.text(" AND j.run_id=?", &card.run);
        query.text(" AND j.call_id=?", call);
        query.sql.push_str(" ORDER BY j.seq DESC LIMIT 1");
        query.sql = dialect.placeholders(query.sql);
        query
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::observe::projection::TimelineFact;
    use serde_json::json;

    /// A child's tool call: proposed by the model at seq 3, rewritten by a hook at seq 4 and
    /// dispatched at seq 5, so its card's `last_seq` is 5.
    fn card() -> Card {
        Card {
            key: "tool:call".into(),
            coordinate: TimelineCoordinate { seq: 3, idx: 0 },
            run: "child-run".into(),
            kind: TimelineKind::ToolProposal,
            step: Some(1),
            revision: 2,
            last_seq: 5,
            payload: String::new(),
        }
    }

    fn fact<'a>(kind: &'a str, seq: u64, content: &'a str) -> TimelineFact<'a> {
        TimelineFact {
            session_id: "session",
            agent_id: "child",
            seq,
            rev: 2,
            run_id: Some("child-run"),
            step: Some(1),
            kind,
            content,
            occurred_at: 10.0,
        }
    }

    const REWRITE: &str = r#"{"hook_id":"guard","hook_event":"pre_tool","event_id":"ev-4","call_id":"call",
        "action":"rewrite","arguments":{"path":"rewritten.txt"},"state":{"denied_count":0}}"#;
    const BOUNDARY_STATE: &str = r#"{"hook_id":"tracker","hook_event":"step_boundary","event_id":"ev-1",
        "boundary_id":"exec_start:0","action":"pass","state":{"project_revision":"rev-12","seen_notes":1}}"#;

    fn database() -> rusqlite::Connection {
        let connection = rusqlite::Connection::open_in_memory().unwrap();
        connection
            .execute_batch(include_str!("../../providers/sqlite/schema.sql"))
            .unwrap();
        connection
    }

    /// Store what the commit stores for one fact of a child, through the same SQL the SQLite
    /// provider sends, and return whether the fact reached the detail-source table. A step that
    /// declares nothing to mask projects with `None`.
    fn record(db: &rusqlite::Connection, fact: TimelineFact<'_>) -> bool {
        record_masked(db, fact, None)
    }

    fn record_masked(
        db: &rusqlite::Connection,
        fact: TimelineFact<'_>,
        mask: crate::store::observe::projection::FactMask<'_>,
    ) -> bool {
        let tx = db.unchecked_transaction().unwrap();
        tx.execute(
            "INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id, creation_state, status,
                                     folded_through, rev, agent_rev, inbox_rev)
             VALUES ('product', 'session', 'child', 'main', 'created', 'running', 5, 2, 2, 0)",
            [],
        )
        .unwrap();
        let Some(source) = detail_source(fact, mask).unwrap() else {
            return false;
        };
        let (seq, _, step) = fact.storage_coords().unwrap();
        let digest = crate::store::journal::content_digest(&source.content);
        tx.prepare(
            "INSERT INTO view_subagent_detail_source
                (product_id, session_id, agent_id, seq, run_id, type, call_id, step,
                 format_version, content, content_digest, occurred_at)
             VALUES ('product', 'session', 'child', ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        )
        .unwrap()
        .execute(rusqlite::params![
            seq,
            source.run,
            fact.kind,
            source.call,
            step,
            source.format,
            source.content,
            digest,
            fact.occurred_at,
        ])
        .unwrap();
        tx.commit().unwrap();
        true
    }

    /// A child's card reads its arguments back from the stored source of the call's rewrite.
    fn declaration(db: &rusqlite::Connection, call: &str) -> Option<Fact> {
        let query = Query::argument_fact(
            SqlDialect::Sqlite,
            "product",
            "session",
            "child",
            &card(),
            call,
            None,
        );
        let values = query.args.into_iter().map(|value| match value {
            Bind::Text(text) => rusqlite::types::Value::Text(text),
            Bind::Integer(number) => rusqlite::types::Value::Integer(number),
        });
        let mut rows = db
            .prepare(&query.sql)
            .unwrap()
            .query_map(rusqlite::params_from_iter(values), |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                    row.get(8)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        rows.pop()
    }

    /// HK-15 / BL-24..28: a state row belongs to no tool call, so the subagent read faces skip
    /// it. It stores no detail source, and the query a card completes its arguments with — whose
    /// `type IN (...)` list still names `hook.applied` — neither returns it nor fails on it.
    #[test]
    fn a_hook_state_row_is_no_cards_argument_source() {
        let db = database();
        assert!(
            !record(&db, fact("hook.applied", 2, BOUNDARY_STATE)),
            "a state row became a detail source"
        );
        assert!(!record(
            &db,
            fact(
                "hook.applied",
                2,
                r#"{"hook_id":"guard","hook_event":"pre_tool","event_id":"ev-5","call_id":"call",
                    "action":"pass","state":{"denied_count":0}}"#,
            )
        ));
        let stored: i64 = db
            .query_row(
                "SELECT count(*) FROM view_subagent_detail_source",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(stored, 0);
        assert!(
            declaration(&db, "call").is_none(),
            "a card read a row that is no call's fact"
        );
    }

    /// Regression: the adopted `pre_tool` rewrite stays a detail source with its call, and the
    /// card's query finds it by that call. Its `state` is not part of the arguments it yields.
    #[test]
    fn an_adopted_tool_rewrite_still_completes_its_cards_arguments() {
        let db = database();
        assert!(record(&db, fact("hook.applied", 4, REWRITE)));
        let stored = declaration(&db, "call").expect("the call's rewrite");
        assert_eq!(
            (stored.0, stored.1.as_str(), stored.3.as_deref()),
            (4, "hook.applied", Some("call"))
        );
        let source = contents_of(&stored);
        // What the detail source stores for a rewrite: the call it rewrites and the effective
        // arguments. (`detail_source` also lists `action`, but `selected_fields` reserves that
        // key for an approval block's action object, so a hook answer's plain-string `action`
        // is not stored; `hook_arguments` reads it from the fact itself.)
        assert_eq!(
            source,
            json!({"call_id": "call", "hook_event": "pre_tool", "arguments": {"path": "rewritten.txt"}})
        );
        assert!(!source.to_string().contains("denied_count"));
        // The predicate binds the call: the same query for another call reads nothing.
        assert!(declaration(&db, "other-call").is_none());
    }

    /// The boundary state row of a hook is no more a source of the other read faces than of a
    /// card: the model observation reader asks for the fact by its kind and gets nothing.
    #[test]
    fn only_the_tool_rewrite_is_a_detail_source() {
        for (row, expected) in [
            (REWRITE, true),
            (BOUNDARY_STATE, false),
            (
                r#"{"hook_id":"guard","hook_event":"stop","event_id":"ev-3","action":"pass","state":{}}"#,
                false,
            ),
            (
                r#"{"hook_id":"guard","hook_event":"approval","event_id":"ev-6","call_id":"call",
                    "action":"allow","state":{"denied_count":1}}"#,
                false,
            ),
        ] {
            assert_eq!(
                detail_source(fact("hook.applied", 4, row), None)
                    .unwrap()
                    .is_some(),
                expected,
                "detail source of {row}"
            );
        }
    }

    fn contents_of(fact: &Fact) -> Value {
        // Decode the stored content as it is, not through `selected_fields`: that reader reserves
        // the key `action` for an approval block's action object, while a hook answer's `action`
        // is a plain string.
        serde_json::from_str(&fact.5).unwrap()
    }

    /// CF-30. The child step declares two literal terms: a word and a number.
    fn term_mask() -> crate::store::observe::OutputMask {
        crate::store::observe::OutputMask::new(|text| {
            [TERM, NUMBER].iter().fold(text.to_owned(), |text, term| {
                text.replace(term, "[redacted]")
            })
        })
    }

    // @proves CF-30 BL-28
    #[test]
    fn projected_detail_owns_original_coordinates_and_masked_source() {
        let (detail, expected) = {
            let session = String::from("session-会话");
            let child = String::from("child");
            let run = String::from("child-run");
            let kind = String::from("tool.dispatched");
            let content = json!({
                "call_id": "call",
                "arguments": {"path": "目录\\青竹\0.txt", "length": 40917}
            })
            .to_string();
            let fact = TimelineFact {
                session_id: &session,
                agent_id: &child,
                run_id: Some(&run),
                step: Some(7),
                occurred_at: 12.375,
                ..fact(&kind, 42, &content)
            };
            let mask = term_mask();
            let expected = detail_source(fact, Some(&mask)).unwrap().unwrap();
            let detail = SubagentDetail::project(fact, Some(&mask)).unwrap().unwrap();
            (detail, expected)
        };

        assert_eq!(detail.target.session_id, "session-会话");
        assert_eq!(detail.target.agent_id, "child");
        assert_eq!(detail.seq, 42);
        assert_eq!(detail.step, Some(7));
        assert_eq!(detail.kind, "tool.dispatched");
        assert_eq!(detail.occurred_at, 12.375);
        assert_eq!(detail.source.run, "child-run");
        assert_eq!(detail.source.call.as_deref(), Some("call"));
        assert_eq!(detail.source.format, JOURNAL_FORMAT_VERSION);
        assert_eq!(detail.source.content, expected.content);
        assert_eq!(detail.digest, content_digest(&expected.content));
        let content: Value = serde_json::from_str(&detail.source.content).unwrap();
        assert_eq!(content["arguments"]["path"], "目录\\[redacted]\0.txt");
        assert_eq!(content["arguments"]["length"], "[redacted]");
        assert_eq!(
            detail.bytes("product"),
            "product".len()
                + "session-会话".len()
                + "child".len()
                + "tool.dispatched".len()
                + "child-run".len()
                + "call".len()
                + expected.content.len()
                + detail.digest.len()
                + 160
        );
    }

    #[test]
    fn projection_skips_facts_without_detail() {
        assert!(
            SubagentDetail::project(fact("hook.applied", 4, BOUNDARY_STATE), None)
                .unwrap()
                .is_none()
        );
        assert!(
            SubagentDetail::project(fact("model.call", 3, "{}"), None)
                .unwrap()
                .is_none()
        );
    }

    /// The detail source a child's commit would store for `content`, as JSON.
    fn source(
        kind: &str,
        content: &str,
        mask: crate::store::observe::projection::FactMask<'_>,
    ) -> Value {
        let stored = detail_source(fact(kind, 3, content), mask)
            .unwrap()
            .expect("a detail source");
        serde_json::from_str(&stored.content).unwrap()
    }

    const TERM: &str = "青竹";
    const NUMBER: &str = "40917";

    // @proves CF-30 BL-28
    #[test]
    fn a_model_call_is_masked_with_its_own_steps_terms() {
        // The journal shape: `message` and each `arguments` are JSON objects.
        let content = r#"{"message":{"role":"assistant","content":"答案含青竹与40917",
            "tool_calls":[
                {"id":"call-read","name":"Read","arguments":{"path":"青竹.txt","length":40917,"offset":0}},
                {"id":"call-send","name":"SendParentMessage","arguments":{"title":"标题青竹","body":"青竹正文","wake":false}}
            ]}}"#;
        let masked = source("model.call", content, Some(&term_mask()));
        let message = &masked["message"];
        assert_eq!(message["content"], "答案含[redacted]与[redacted]");
        let calls = message["tool_calls"].as_array().unwrap();
        assert_eq!(
            calls
                .iter()
                .map(|call| call["id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["call-read", "call-send"]
        );
        assert_eq!(
            calls[0]["arguments"],
            json!({"path":"[redacted].txt","length":"[redacted]","offset":0})
        );
        // Booleans, null and object keys are not model output and are kept as recorded.
        assert_eq!(
            calls[1]["arguments"],
            json!({"title":"标题[redacted]","body":"[redacted]正文","wake":false})
        );

        // The same fact with a step that declares nothing: the source keeps what was recorded.
        let raw = source("model.call", content, None);
        assert_eq!(raw["message"]["content"], "答案含青竹与40917");
        assert_eq!(
            raw["message"]["tool_calls"][0]["arguments"]["path"],
            "青竹.txt"
        );
        assert_eq!(
            raw["message"]["tool_calls"][0]["arguments"]["length"],
            40917
        );
    }

    // @proves CF-30
    #[test]
    fn a_live_display_message_is_not_masked_a_second_time() {
        // The text came from the live display, already masked on delivery.
        let content = r#"{"partial_source":"live_display","outcome":"interrupted",
            "message":{"role":"assistant","content":"答案含青竹与40917",
                "tool_calls":[{"id":"call","name":"Read","arguments":{"path":"青竹.txt"}}]}}"#;
        let live = source("model.call", content, Some(&term_mask()));
        assert_eq!(
            live["message"]["content"], "答案含青竹与40917",
            "already-masked display text is left as delivered"
        );
        assert_eq!(
            live["message"]["tool_calls"][0]["arguments"]["path"],
            "青竹.txt"
        );

        // Any other declared source is model output and is masked.
        let buffered = content.replace("live_display", "buffered_model");
        let buffered = source("model.call", &buffered, Some(&term_mask()));
        assert_eq!(
            buffered["message"]["content"],
            "答案含[redacted]与[redacted]"
        );
    }

    // @proves CF-30 BL-28
    #[test]
    fn the_arguments_of_every_call_fact_are_masked() {
        let approval = source(
            "approval.started",
            r#"{"call_id":"call-send","block_id":"block-1","awaiting":"user",
                "action":{"name":"SendParentMessage","title":"Notify Parent",
                          "arguments":{"title":"标题青竹","body":"青竹正文","wake":true}}}"#,
            Some(&term_mask()),
        );
        assert_eq!(approval["call_id"], "call-send");
        assert_eq!(
            approval["action"]["arguments"],
            json!({"title":"标题[redacted]","body":"[redacted]正文","wake":true})
        );

        let rewrite = source(
            "hook.applied",
            r#"{"hook_id":"guard","hook_event":"pre_tool","event_id":"ev-4","call_id":"call",
                "action":"rewrite","arguments":{"path":"青竹/notes.txt","length":40917},"state":{"denied_count":0}}"#,
            Some(&term_mask()),
        );
        assert_eq!(rewrite["call_id"], "call");
        assert_eq!(
            rewrite["arguments"],
            json!({"path":"[redacted]/notes.txt","length":"[redacted]"})
        );

        let dispatched = source(
            "tool.dispatched",
            r#"{"call_id":"call-read","block_id":"block-2","arguments":{"path":"青竹.txt","length":40917},
                "arguments_source":"model_call"}"#,
            Some(&term_mask()),
        );
        assert_eq!(dispatched["call_id"], "call-read");
        assert_eq!(
            dispatched["arguments"],
            json!({"path":"[redacted].txt","length":"[redacted]"})
        );
        // The reference is a producer coordinate, not model output.
        assert_eq!(dispatched["arguments_source"], "model_call");
    }

    // @proves CF-29 CF-30
    #[test]
    fn a_tool_result_and_an_input_are_never_touched_by_the_step_mask() {
        // CF-29 owns a tool result; the Store's step mask must not rewrite it here.
        let ended = source(
            "tool.ended",
            r#"{"call_id":"call-read","outcome":"completed",
                "message":{"role":"tool","tool_call_id":"call-read","content":"文件内容含青竹与40917"}}"#,
            Some(&term_mask()),
        );
        assert_eq!(ended["message"]["content"], "文件内容含青竹与40917");

        // An input the child received was written by someone else, not by the child's model.
        let received = source(
            "input.received",
            r#"{"kind":"user_message","source":"inbox","request_id":"req-1","title":"青竹",
                "messages":[{"role":"user","content":"青竹任务40917"}]}"#,
            Some(&term_mask()),
        );
        assert_eq!(received["title"], "青竹");
        assert_eq!(received["messages"][0]["content"], "青竹任务40917");
    }

    // @proves CF-30 BL-28 V-03
    #[test]
    fn a_masked_source_stores_reads_back_and_is_stable_across_a_rebuild() {
        let db = database();
        let content = r#"{"message":{"role":"assistant","content":"青竹答案",
            "tool_calls":[{"id":"call","name":"Read","arguments":{"path":"青竹.txt","length":40917}}]}}"#;
        assert!(record_masked(
            &db,
            fact("model.call", 3, content),
            Some(&term_mask())
        ));
        let stored = db
            .query_row(
                "SELECT content FROM view_subagent_detail_source",
                [],
                |row| row.get::<_, String>(0),
            )
            .unwrap();
        assert!(
            !stored.contains(TERM) && !stored.contains(NUMBER),
            "stored {stored}"
        );
        assert!(stored.contains("[redacted]"), "stored {stored}");

        // A rebuild folds the same journal fact through the same step configuration: the stored
        // row is byte-identical, so a restore, a rewind or a fork cannot change a card's source.
        let rebuilt = detail_source(fact("model.call", 3, content), Some(&term_mask()))
            .unwrap()
            .unwrap();
        assert_eq!(rebuilt.content, stored);
    }
}
