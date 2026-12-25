//! Complete a bounded set of cards from the same snapshot before model projection.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value};

use super::{
    Record, StoreError, TimelineKind,
    sql::{Card, Fact, Snapshot},
};
use crate::store::{
    journal::checked_fields,
    observe::{
        RawFields, ToolEndFact, raw_fields, selected_fields, stored_card_source, verified_tool_end,
    },
};

pub(super) async fn complete(
    snapshot: &mut impl Snapshot,
    cards: Vec<Card>,
    revision: i64,
    item: bool,
    summary: bool,
) -> Result<Vec<Record>, StoreError> {
    let mut prepared = Vec::with_capacity(cards.len());
    let mut seqs = BTreeSet::new();
    for card in cards {
        if card.revision > revision || card.kind == TimelineKind::Run && card.key != card.run {
            return Err(StoreError::InconsistentState);
        }
        let mut fields = stored_card_source(card.kind, &raw_fields(&card.payload)?);
        let result_seq = match fields.remove("result_seq") {
            Some(value) => Some(
                value
                    .as_i64()
                    .filter(|seq| *seq > card.coordinate.seq && *seq <= card.last_seq)
                    .ok_or(StoreError::InconsistentState)?,
            ),
            None if card.kind == TimelineKind::ToolEnd => {
                return Err(StoreError::InconsistentState);
            }
            None => None,
        };
        seqs.extend([card.last_seq, card.coordinate.seq]);
        seqs.extend(result_seq);
        prepared.push((card, fields, result_seq));
    }
    if seqs.is_empty() {
        return Ok(Vec::new());
    }
    let facts: BTreeMap<_, _> = snapshot
        .facts(seqs)
        .await?
        .into_iter()
        .map(|fact| (fact.0, fact))
        .collect();
    let mut records = Vec::with_capacity(prepared.len());
    for (card, mut fields, result_seq) in prepared {
        let primary = fact(&facts, card.coordinate.seq, &card.run)?;
        let latest = fact(&facts, card.last_seq, &card.run)?;
        let source = contents(primary)?;
        if primary.0 != latest.0 {
            contents(latest)?;
        }
        let occurred_at = latest.7;
        match card.kind {
            TimelineKind::ModelContent => {
                require_kind(primary, "model.call")?;
                fields.insert("content".into(), Value::String(message_text(&source)?));
            }
            TimelineKind::UserInput | TimelineKind::InboxMessage => {
                require_kind(primary, "input.received")?;
                fields.extend(selected_fields(
                    &source,
                    &["kind", "source", "request_id", "title", "messages"],
                ));
                if card.kind == TimelineKind::InboxMessage {
                    if let Some(text) = fields
                        .get("messages")
                        .and_then(|v| v.get(0))
                        .and_then(|m| m.get("content"))
                    {
                        fields.insert("content".into(), text.clone());
                    }
                }
            }
            TimelineKind::Run => {
                require_kind(primary, "run.started")?;
                fields.extend(selected_fields(&source, &["title", "trigger"]));
                if latest.0 != primary.0 {
                    require_kind(latest, "run.ended")?;
                    fields.extend(selected_fields(
                        &contents(latest)?,
                        &["outcome", "stop_reason"],
                    ));
                }
            }
            _ => {
                let call = fields
                    .get("call_id")
                    .and_then(Value::as_str)
                    .ok_or(StoreError::InconsistentState)?
                    .to_owned();
                if let Some(seq) = result_seq {
                    let result = fact(&facts, seq, &card.run)?;
                    fields.extend(verified_tool_end(
                        Some(&card.run),
                        &card.key,
                        &call,
                        ToolEndFact {
                            kind: &result.1,
                            run: result.2.as_deref(),
                            call: result.3.as_deref(),
                            version: result.4,
                            raw: &result.5,
                            digest: &result.6,
                            occurred_at: result.7,
                        },
                    )?);
                }
                if item
                    || summary
                        && fields
                            .get("arguments")
                            .is_some_and(|args| args.get("intent").is_some())
                {
                    require_kind(primary, "model.call")?;
                    let args = match snapshot.argument_fact(&card, &call, None).await? {
                        Some(action) => {
                            arguments_for(snapshot, &card, &source, &action, &call).await?
                        }
                        None => proposal_arguments(&source, &call)?,
                    };
                    fields.insert("arguments".into(), args);
                }
            }
        }
        fields.remove("replaces");
        records.push(Record {
            key: card.key,
            coordinate: card.coordinate,
            run: card.run,
            kind: card.kind,
            step: card.step,
            revision: card.revision,
            last_seq: card.last_seq,
            occurred_at,
            fields,
        });
    }
    Ok(records)
}

fn fact<'a>(facts: &'a BTreeMap<i64, Fact>, seq: i64, run: &str) -> Result<&'a Fact, StoreError> {
    facts
        .get(&seq)
        .filter(|fact| fact.2.as_deref() == Some(run) && fact.7.is_finite() && fact.7 >= 0.0)
        .ok_or(StoreError::InconsistentState)
}

fn require_kind(fact: &Fact, kind: &str) -> Result<(), StoreError> {
    if fact.1 == kind {
        Ok(())
    } else {
        Err(StoreError::InconsistentState)
    }
}

fn contents(fact: &Fact) -> Result<RawFields<'_>, StoreError> {
    checked_fields(&fact.5, &fact.6, fact.4)
}

fn message_text(source: &RawFields<'_>) -> Result<String, StoreError> {
    let message = source.get("message").ok_or(StoreError::InconsistentState)?;
    let fields = raw_fields(message.get())?;
    let text = fields.get("content").ok_or(StoreError::InconsistentState)?;
    serde_json::from_str(text.get()).map_err(|_| StoreError::InconsistentState)
}

async fn arguments_for(
    snapshot: &mut impl Snapshot,
    card: &Card,
    proposal: &RawFields<'_>,
    declaration: &Fact,
    call: &str,
) -> Result<Value, StoreError> {
    let source = tool_fact_fields(declaration, card, call)?;
    match declaration.1.as_str() {
        "approval.started" => approval_arguments(&source),
        "hook.applied" => hook_arguments(&source),
        "tool.dispatched" => {
            if let Some(block) = source.get("block_id") {
                let block_id: &str =
                    serde_json::from_str(block.get()).map_err(|_| StoreError::InconsistentState)?;
                let approval = snapshot
                    .argument_fact(card, call, Some(declaration.0))
                    .await?
                    .ok_or(StoreError::InconsistentState)?;
                require_kind(&approval, "approval.started")?;
                let fields = tool_fact_fields(&approval, card, call)?;
                if approval.0 >= declaration.0 || field_str(&fields, "block_id") != Some(block_id) {
                    return Err(StoreError::InconsistentState);
                }
                approval_arguments(&fields)
            } else if let Some(raw) = source.get("arguments_source") {
                let reference: Value =
                    serde_json::from_str(raw.get()).map_err(|_| StoreError::InconsistentState)?;
                if reference == "model_call" {
                    return proposal_arguments(proposal, call);
                }
                let seq = reference
                    .as_object()
                    .filter(|fields| fields.len() == 1)
                    .and_then(|fields| fields.get("hook_seq"))
                    .and_then(Value::as_i64)
                    .filter(|seq| card.coordinate.seq < *seq && *seq < declaration.0)
                    .ok_or(StoreError::InconsistentState)?;
                let hook = snapshot
                    .facts(BTreeSet::from([seq]))
                    .await?
                    .into_iter()
                    .find(|fact| fact.0 == seq)
                    .ok_or(StoreError::InconsistentState)?;
                require_kind(&hook, "hook.applied")?;
                hook_arguments(&tool_fact_fields(&hook, card, call)?)
            } else {
                arguments(&source)
            }
        }
        _ => Err(StoreError::InconsistentState),
    }
}

fn tool_fact_fields<'a>(
    fact: &'a Fact,
    card: &Card,
    call: &str,
) -> Result<RawFields<'a>, StoreError> {
    let fields = contents(fact)?;
    if fact.0 <= card.coordinate.seq
        || fact.0 > card.last_seq
        || fact.2.as_deref() != Some(card.run.as_str())
        || fact.3.as_deref() != Some(call)
        || card.step.is_none()
        || fact.8 != card.step
        || field_str(&fields, "call_id") != Some(call)
    {
        return Err(StoreError::InconsistentState);
    }
    Ok(fields)
}

fn field_str<'a>(fields: &RawFields<'a>, key: &str) -> Option<&'a str> {
    fields
        .get(key)
        .and_then(|raw| serde_json::from_str(raw.get()).ok())
}

fn approval_arguments(fields: &RawFields<'_>) -> Result<Value, StoreError> {
    let action = fields.get("action").ok_or(StoreError::InconsistentState)?;
    arguments(&raw_fields(action.get())?)
}

fn hook_arguments(fields: &RawFields<'_>) -> Result<Value, StoreError> {
    // Only the `pre_tool` rewrite carries a call's arguments, and only that answer is stored as
    // a detail source (`sql::detail_source`). A different answer at this point is a stored row
    // that disagrees with the table it was read from.
    if !crate::store::observe::projection::is_tool_rewrite(fields) {
        return Err(StoreError::InconsistentState);
    }
    arguments(fields)
}

fn proposal_arguments(source: &RawFields<'_>, call: &str) -> Result<Value, StoreError> {
    let message = raw_fields(
        source
            .get("message")
            .ok_or(StoreError::InconsistentState)?
            .get(),
    )?;
    let raw = message
        .get("tool_calls")
        .ok_or(StoreError::InconsistentState)?;
    let proposals = serde_json::from_str::<Vec<&serde_json::value::RawValue>>(raw.get())
        .map_err(|_| StoreError::InconsistentState)?;
    for proposal in proposals {
        let fields = raw_fields(proposal.get())?;
        if field_str(&fields, "id") == Some(call) {
            return arguments(&fields);
        }
    }
    Err(StoreError::InconsistentState)
}

fn arguments(fields: &RawFields<'_>) -> Result<Value, StoreError> {
    let raw = fields
        .get("arguments")
        .ok_or(StoreError::InconsistentState)?;
    let result = serde_json::from_str::<Map<String, Value>>(raw.get())
        .map_err(|_| StoreError::InconsistentState)?;
    Ok(Value::Object(result))
}
