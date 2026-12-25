//! Comparison against an already-consumed inbox fact (IB-03, CF-21).

use std::collections::BTreeMap;

use serde_json::{Map, Value, value::RawValue};

use crate::store::{
    StoreError,
    journal::checked_fields,
    rewind_fork::is_rewind_marker,
    run::{PlainInput, plain_user_message},
};

use super::AdmitMessage;

// Read the journal envelope separately from the payloads it wraps. A delta's
// `changed` object has the same depth budget as a full configuration.
type Fields<'a> = BTreeMap<String, &'a RawValue>;
type Config = Map<String, Value>;

#[derive(Clone)]
pub(crate) struct ConfigFact {
    pub(crate) seq: u64,
    pub(crate) kind: String,
    pub(crate) content: String,
    pub(crate) digest: String,
    pub(crate) format: i64,
}

impl ConfigFact {
    fn fields(&self) -> Result<Fields<'_>, StoreError> {
        checked_fields(&self.content, &self.digest, self.format)
    }
}

pub(crate) fn verify_consumed(
    request: &AdmitMessage,
    consumed: &ConfigFact,
    prior: impl FnOnce() -> Result<Vec<ConfigFact>, StoreError>,
) -> Result<f64, StoreError> {
    let mut fields = consumed.fields()?;
    if consumed.kind != "input.received" {
        return Err(StoreError::RequestConflict);
    }
    // Both configuration keys leave `fields` here: a retry is compared on
    // the rest of the row, and its configuration is judged below.
    let recorded = Encoding::take_from(&mut fields, consumed.format)?;
    let messages: Vec<&RawValue> = parse(fields.get("messages").copied())?;
    let [message] = messages.as_slice() else {
        return Err(StoreError::RequestConflict);
    };
    let message_fields: Fields<'_> = parse(Some(message))?;
    let timestamp = message_fields.get("timestamp").copied();
    let received_at: f64 = parse(timestamp)?;
    if !received_at.is_finite() || received_at < 0.0 {
        return Err(StoreError::InconsistentState);
    }
    let mut expected_message =
        plain_user_message(&request.body, received_at, request.attachments.as_deref())?;
    // The time belongs to the original receipt. Its numeric spelling is not a
    // field of the request, and old serializers can spell the same time differently.
    expected_message["timestamp"] = parse(timestamp)?;
    // AR-15 can clear the recorded scheduling decision without changing the request.
    let wake: bool = parse(fields.get("wake").copied())?;
    // The arrival coordinate was assigned by the store at admission.
    fields.remove("inbox_arrival");
    let original = PlainInput {
        inbox_arrival: None,
        title: &request.title,
        request_id: &request.request_id,
        wake,
        source_principal: &request.provenance,
        metadata: request.metadata.as_deref(),
    }
    .encode_received(
        &expected_message,
        None,
        request.compaction_intent,
        request.into_model_input,
    )?;
    let expected_fields: Fields<'_> =
        serde_json::from_str(&original).map_err(|_| StoreError::InconsistentState)?;
    if !same_fields(fields, expected_fields)? {
        return Err(StoreError::RequestConflict);
    }

    // Only a retry with matching input fields needs configuration history.
    // Reuse the same read if both the recorded and incoming configurations
    // are patches.
    let mut prior = Some(prior);
    let mut history: Option<Vec<ConfigFact>> = None;
    let mut prior_once = || -> Result<Vec<ConfigFact>, StoreError> {
        if let Some(read) = &history {
            return Ok(read.clone());
        }
        let read = prior.take().ok_or(StoreError::InconsistentState)?()?;
        history = Some(read.clone());
        Ok(read)
    };
    let recorded = restore_config(recorded, consumed.format, &mut prior_once)?;
    // A retry of a patch row is the same logical input when its patch,
    // applied onto the baseline the row was applied to, composes the same
    // candidate the row recorded. A non-patch retry compares its own
    // declaration.
    if request.input_format == crate::store::admission::PATCH_INPUT_FORMAT {
        let history = prior_once()?;
        let baseline = configuration_before(&history, consumed.format)?
            .ok_or(StoreError::InconsistentState)?
            .value;
        let patch = request.decode_config()?;
        let candidate = crate::store::config_patch::apply(&baseline, &patch)
            .map_err(|_| StoreError::InconsistentState)?;
        // The row's recorded candidate: the change it carried, applied onto
        // the same baseline. A row with no recorded change means the recorded
        // patch was equivalent, so the candidate to match is the baseline.
        let recorded_candidate = match recorded {
            Some(recorded) => recorded,
            None => baseline.clone(),
        };
        return if candidate == recorded_candidate {
            Ok(received_at)
        } else {
            Err(StoreError::RequestConflict)
        };
    }
    if !request.matches_consumed_config(recorded.as_ref())? {
        return Err(StoreError::RequestConflict);
    }
    Ok(received_at)
}

fn restore_config(
    recorded: Option<Encoding>,
    format: i64,
    prior: impl FnOnce() -> Result<Vec<ConfigFact>, StoreError>,
) -> Result<Option<Config>, StoreError> {
    match recorded {
        Some(Encoding::Full(full)) => Ok(Some(full)),
        Some(Encoding::Patch(patch)) => {
            // Applied onto the baseline the row was applied to, exactly as
            // intake did. The row's own version decides how it was read;
            // `apply` re-runs the entry rules, so a damaged row is refused.
            let mut baseline = configuration_before(&prior()?, format)?
                .ok_or(StoreError::InconsistentState)?
                .value;
            baseline.remove(crate::store::workspace::STATE);
            crate::store::config_patch::apply(&baseline, &patch)
                .map(Some)
                .map_err(|_| StoreError::InconsistentState)
        }
        Some(Encoding::Delta(delta)) => {
            let mut baseline = configuration_before(&prior()?, format)?
                .ok_or(StoreError::InconsistentState)?
                .value;
            baseline.remove(crate::store::workspace::STATE);
            // A plain producer writes only actual changes. Reject an impossible
            // delta rather than accepting it as a different encoding of a retry.
            if delta
                .changed
                .iter()
                .any(|(key, value)| baseline.get(key) == Some(value))
                || (format == 1 && delta.changed.is_empty() && delta.removed.is_empty())
            {
                return Err(StoreError::InconsistentState);
            }
            Encoding::Delta(delta).apply(Some(baseline)).map(Some)
        }
        // v1 omitted an equal delta. v2 and later retain it, so only v1 can
        // recover a complete product configuration from a missing field.
        None if format == 1 => {
            Ok(configuration_before(&prior()?, format)?.map(|config| config.value))
        }
        None => Ok(None),
    }
}

pub(crate) fn fold_plain_config(
    raw: &RawValue,
    previous: Option<Map<String, Value>>,
) -> Result<Map<String, Value>, StoreError> {
    fold_config(Encoding::decode(raw)?, previous, None)
}

pub(crate) fn fold_recorded_config(
    fields: &Fields<'_>,
    format: i64,
    previous: &mut Option<Config>,
) -> Result<Option<Config>, StoreError> {
    crate::store::config_patch::replay_row(fields, format, previous, |raw, previous| {
        let child_input = fields
            .get("kind")
            .is_some_and(|kind| kind.get() == "\"user_message\"")
            && fields
                .get("origin")
                .is_some_and(|origin| origin.get() != "null");
        if format < 3 || !child_input {
            return fold_plain_config(raw, previous);
        }
        let mut delta: Fields<'_> = parse(Some(raw))?;
        let fallback = delta.remove("workspace_fallback_result");
        let state = delta.remove("workspace_state");
        if fallback.is_none() && state.is_none() {
            return fold_plain_config(raw, previous);
        }
        let fallback: Value = parse(fallback)?;
        if fallback["reason"] != "device_removed"
            || fallback["applied"].as_bool().is_none()
            || (state.is_some() && fallback["applied"] != true)
            || delta.len() != 3
            || !delta
                .get("__delta__")
                .is_some_and(|marker| marker.get() == "true")
        {
            return Err(StoreError::InconsistentState);
        }
        let encoding = Encoding::decode_delta(&delta)?;
        fold_config(encoding, previous, state)
    })
}

fn fold_config(
    encoding: Encoding,
    previous: Option<Config>,
    workspace_state: Option<&RawValue>,
) -> Result<Config, StoreError> {
    let mut next = encoding.apply(previous.clone())?;
    if previous
        .as_ref()
        .is_some_and(|previous| previous.contains_key(crate::store::workspace::STATE))
    {
        crate::store::workspace::inherit(&mut next, previous.as_ref())?;
    }
    if let Some(raw) = workspace_state {
        let state: Value = parse(Some(raw))?;
        crate::store::workspace::apply_fallback(&mut next, &state)?;
    }
    Ok(next)
}

enum Encoding {
    Full(Config),
    Delta(Delta),
    /// A recursive `config_patch` (the request shape), recorded as the row's
    /// change. Applied onto the baseline the row was applied to.
    Patch(Config),
}

const LEGACY_CONFIG_KEY: &str = "config";

struct Delta {
    changed: Config,
    removed: Vec<String>,
}

impl Encoding {
    /// Read the configuration change a row carries, by the row's own
    /// version alone. Both keys are taken out of `fields` so the caller's
    /// field-by-field comparison never sees either. An encoding the version
    /// cannot carry — `config_patch` before 4, `config` from 4 on, or both
    /// keys at any version — is refused as damage.
    fn take_from(fields: &mut Fields<'_>, format: i64) -> Result<Option<Self>, StoreError> {
        let legacy = fields.remove(LEGACY_CONFIG_KEY);
        let patch = fields.remove(crate::store::config_patch::PATCH_KEY);
        let recursive = format >= crate::store::config_patch::PATCH_FORMAT_VERSION;
        match (recursive, legacy, patch) {
            (true, Some(_), _) | (_, Some(_), Some(_)) => Err(StoreError::InconsistentState),
            (_, _, Some(raw)) => {
                let patch: Config = parse(Some(raw))?;
                Ok(Some(Self::Patch(patch)))
            }
            (false, Some(raw), None) => Encoding::decode(raw).map(Some),
            (_, None, None) => Ok(None),
        }
    }

    fn decode(raw: &RawValue) -> Result<Self, StoreError> {
        let fields: Fields<'_> = parse(Some(raw))?;
        if fields
            .get("__delta__")
            .is_none_or(|mark| mark.get() != "true")
        {
            return Ok(Self::Full(parse(Some(raw))?));
        }
        if fields.len() != 3 {
            // Internal follow-up envelopes can change workspace resolution. The
            // plain-user path cannot interpret them as a simple changed/removed delta.
            return Err(StoreError::UnsupportedJournalFormat);
        }
        Self::decode_delta(&fields)
    }

    fn decode_delta(fields: &Fields<'_>) -> Result<Self, StoreError> {
        let changed: Config = parse(fields.get("changed").copied())?;
        let mut removed: Vec<String> = parse(fields.get("removed").copied())?;
        removed.sort_unstable();
        if removed.windows(2).any(|pair| pair[0] == pair[1])
            || removed.iter().any(|key| changed.contains_key(key))
        {
            return Err(StoreError::InconsistentState);
        }
        Ok(Self::Delta(Delta { changed, removed }))
    }

    fn apply(self, baseline: Option<Config>) -> Result<Config, StoreError> {
        match self {
            Self::Full(config) => Ok(config),
            Self::Patch(patch) => {
                // Applied onto the baseline, as intake did; an absent
                // baseline is an empty configuration (a first patch).
                let baseline = baseline.unwrap_or_default();
                crate::store::config_patch::apply(&baseline, &patch)
                    .map_err(|_| StoreError::InconsistentState)
            }
            Self::Delta(delta) => {
                let mut config = baseline.ok_or(StoreError::InconsistentState)?;
                config.extend(delta.changed);
                for key in delta.removed {
                    config.remove(&key).ok_or(StoreError::InconsistentState)?;
                }
                Ok(config)
            }
        }
    }
}

pub(crate) struct HistoricalConfig<'a> {
    pub(crate) source_seq: u64,
    pub(crate) source_principal: Option<&'a str>,
    pub(crate) value: Config,
}

/// Use only facts live at the time of the original input. All rewind markers
/// draw open intervals, including markers that are themselves inside an interval.
pub(crate) fn configuration_before(
    facts: &[ConfigFact],
    format: i64,
) -> Result<Option<HistoricalConfig<'_>>, StoreError> {
    let mut candidates = Vec::with_capacity(facts.len());
    let mut dead = Vec::new();
    let mut previous_seq = 0;
    for fact in facts {
        if fact.seq <= previous_seq {
            return Err(StoreError::InconsistentState);
        }
        previous_seq = fact.seq;
        // Verify even dead rows before folding. A damaged body cannot hide a
        // workspace declaration or a rewind from the lookup.
        let fields = fact.fields()?;
        if is_rewind_marker(&fact.kind) {
            let to: u64 = parse(fields.get("to_seq").copied())?;
            if to >= fact.seq {
                return Err(StoreError::InconsistentState);
            }
            dead.push((to, fact.seq));
        } else {
            candidates.push((fact, fields));
        }
    }
    dead.sort_unstable();
    let mut intervals: Vec<(u64, u64)> = Vec::new();
    for (low, high) in dead {
        if let Some(last) = intervals.last_mut()
            && low < last.1
        {
            last.1 = last.1.max(high);
        } else {
            intervals.push((low, high));
        }
    }

    let mut config = None;
    let mut source = None;
    let mut recorded_active: Option<String> = None;
    for (fact, fields) in candidates {
        let index = intervals.partition_point(|(_, high)| *high <= fact.seq);
        if intervals.get(index).is_some_and(|(low, _)| *low < fact.seq) {
            continue;
        }
        match fact.kind.as_str() {
            "input.received" => {
                // Parsed by the row's own version: a v4 row carries its
                // change as a recursive `config_patch`, earlier rows as `config`.
                let Some(mut full) = fold_recorded_config(&fields, fact.format, &mut config)?
                else {
                    continue;
                };
                // v1 production compared against the chain of input configs alone.
                // The later effective-view fold instead interprets each input at
                // its own version: a v1 input retained any recorded active workspace.
                if format >= 2 {
                    if let Some(active) = recorded_active.as_deref().filter(|_| fact.format == 1) {
                        sync_active(&mut full, active.trim(), false);
                    } else {
                        let active = full
                            .get("workspaces")
                            .and_then(|section| section.get("active"))
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        recorded_active = Some(active.to_owned());
                    }
                }
                config = Some(full);
                source = Some((
                    fact.seq,
                    fields.get("source_principal").map(|value| value.get()),
                ));
            }
            "session.created" | "tool.ended" => {
                if format >= 2
                    && let Some(value) = fields.get("workspaces")
                {
                    // A null declaration clears recorded workspace state but
                    // leaves the effective configuration already projected by history.
                    let state: Option<Fields<'_>> = parse(Some(value))?;
                    recorded_active = state
                        .map(|state| parse(state.get("current_workspace_id").copied()))
                        .transpose()?;
                    if let (Some(full), Some(active)) = (&mut config, &recorded_active) {
                        sync_active(full, active, true);
                        // Older histories can contain only an active ID. Complete v3
                        // declarations also retain the directory for approval replay.
                        if fact.format >= 3
                            && let Ok(workspaces) = serde_json::from_str::<
                                crate::store::workspace::WorkspaceState,
                            >(value.get())
                            && !workspaces.list.is_empty()
                        {
                            workspaces.apply(full)?;
                        }
                    }
                }
            }
            _ => return Err(StoreError::InconsistentState),
        }
    }
    Ok(config
        .zip(source)
        .map(|(value, (source_seq, source_principal))| HistoricalConfig {
            source_seq,
            source_principal,
            value,
        }))
}

fn sync_active(config: &mut Config, active: &str, declared_by_tool: bool) {
    if let Some(section) = config.get_mut("workspaces").and_then(Value::as_object_mut)
        && (declared_by_tool || !active.is_empty() || section.contains_key("active"))
    {
        section.insert("active".into(), Value::String(active.into()));
    }
}

fn same_fields(left: Fields<'_>, right: Fields<'_>) -> Result<bool, StoreError> {
    if left.keys().ne(right.keys()) {
        return Ok(false);
    }
    // Our own opaque metadata usually matches byte for byte. Fall back to
    // comparing structured fragments for historical serializers, keeping the
    // same key-order-independent comparison even for deep product metadata.
    let mut remaining: Vec<_> = left.into_values().zip(right.into_values()).collect();
    while let Some((left, right)) = remaining.pop() {
        if left.get() == right.get() {
            continue;
        }
        match (left.get().as_bytes()[0], right.get().as_bytes()[0]) {
            (b'{', b'{') => {
                let left: Fields<'_> = parse(Some(left))?;
                let right: Fields<'_> = parse(Some(right))?;
                if left.keys().ne(right.keys()) {
                    return Ok(false);
                }
                remaining.extend(left.into_values().zip(right.into_values()));
            }
            (b'[', b'[') => {
                let left: Vec<&RawValue> = parse(Some(left))?;
                let right: Vec<&RawValue> = parse(Some(right))?;
                if left.len() != right.len() {
                    return Ok(false);
                }
                remaining.extend(left.into_iter().zip(right));
            }
            (b'{' | b'[', _) | (_, b'{' | b'[') => return Ok(false),
            _ => {
                if parse::<Value>(Some(left))? != parse::<Value>(Some(right))? {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

fn parse<'a, T: serde::Deserialize<'a>>(raw: Option<&'a RawValue>) -> Result<T, StoreError> {
    let raw = raw.ok_or(StoreError::InconsistentState)?;
    serde_json::from_str(raw.get()).map_err(|_| StoreError::InconsistentState)
}
