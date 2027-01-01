//! A committed card has the same validation and public fields on every backend.
use super::{
    ObserveError, StoreError, TimelineCoordinate, TimelineEntry, TimelineKind,
    decode_timeline_card, projection::CardWrite, timeline_fields, validate_tool_card,
};
use serde_json::Value;

#[derive(Clone)]
pub(crate) struct Card {
    pub(crate) coordinate: TimelineCoordinate,
    pub(crate) key: String,
    pub(crate) last_seq: i64,
    pub(crate) rev: i64,
    pub(crate) run_id: Option<String>,
    pub(crate) step: Option<i64>,
    pub(crate) kind: TimelineKind,
    pub(crate) payload: serde_json::Map<String, Value>,
}

/// Native records and JSON envelopes both preserve payloads as opaque text.
/// The Store parses the original escapes and numbers exactly once.
pub(crate) type CardFields<S> = (i64, i64, String, i64, i64, Option<String>, Option<i64>, S, S);

pub(crate) fn decode_card(fields: CardFields<impl AsRef<str>>) -> Result<Card, ObserveError> {
    let (seq, idx, key, last_seq, rev, run_id, step, kind, raw) = fields;
    let kind = TimelineKind::parse(kind.as_ref())?;
    let payload = decode_timeline_card(kind, run_id.as_deref(), &key, raw.as_ref())?;
    Ok(Card { coordinate: TimelineCoordinate { seq, idx }, key, last_seq, rev, run_id, step, kind, payload })
}

pub(crate) fn public_entry(
    agent_id: &str,
    mut card: Card,
    rev: i64,
) -> Result<TimelineEntry, ObserveError> {
    if card.rev < 0
        || card.rev > rev
        || (card.kind == TimelineKind::Run && card.run_id.as_deref() != Some(&card.key))
    {
        return Err(StoreError::InconsistentState.into());
    }
    let replaces = card
        .payload
        .remove("replaces")
        .map(|value| serde_json::from_value(value).map_err(|_| StoreError::InconsistentState))
        .transpose()?
        .unwrap_or_default();
    validate_tool_card(card.kind, card.run_id.as_deref(), &card.key, card.last_seq, &mut card.payload)?;
    Ok(TimelineEntry {
        agent_id: agent_id.to_owned(),
        coordinate: card.coordinate,
        entry_key: card.key,
        last_seq: card.last_seq,
        rev: card.rev,
        run_id: card.run_id,
        step: card.step,
        kind: card.kind,
        replaces,
        payload: timeline_fields(card.kind, &card.payload),
    })
}

pub(crate) fn card_from_write(write: &CardWrite) -> Result<Card, StoreError> {
    Ok(Card {
        coordinate: TimelineCoordinate { seq: write.seq, idx: write.idx },
        key: write.entry_key.clone(),
        last_seq: write.last_seq,
        rev: write.rev,
        run_id: write.run_id.clone(),
        step: write.step,
        kind: write.kind,
        payload: decode_timeline_card(write.kind, write.run_id.as_deref(), &write.entry_key, &write.payload)?,
    })
}

/// R-06. A write can supply a complete interval only if each card belongs
/// to this Run. A user input also needs compaction state from the reader.
pub(crate) fn written_entries(
    agent: &str,
    run: &str,
    rev: i64,
    inserts: &[CardWrite],
    updates: &[CardWrite],
) -> Option<Vec<TimelineEntry>> {
    let writes = inserts.iter().chain(updates);
    if inserts.len() + updates.len() > super::MAX_TIMELINE_CHANGES
        || writes.clone().map(|card| card.payload.len()).sum::<usize>() > super::docs::MAX_DOCS_BATCH_BYTES
    {
        return None;
    }
    writes.map(|write| {
        if write.kind == TimelineKind::UserInput || write.rev != rev || write.run_id.as_deref() != Some(run) {
            return None;
        }
        public_entry(agent, card_from_write(write).ok()?, rev).ok()
    }).collect()
}
