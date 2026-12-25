//! Pure evaluation of a `config_patch` against the effective configuration.
//!
//! Three entry points, by the stage that owns each one (see
//! `semantic/specs/05-sdk/contracts/next-design-schemas/sessions/submit.schema.json` (`configPatch` / `configUpdate`), how the effective change is computed,
//! and `data/journal.md`, "配置如何入流水"):
//!
//! * [`validate_entry`] runs before the inbox. It decides only what the
//!   request itself declares: the `remove` path syntax, the protected
//!   `/permission` member, and every write/remove overlap the request can
//!   settle without the baseline. A refusal here is a synchronous refusal
//!   that names the offending `remove` item or written member.
//! * [`apply`] runs at intake, on the baseline. It validates the patch with
//!   the same entry rules, merges the written fields recursively, then
//!   applies the removals. A removal whose path crosses a member that
//!   exists but is not an object (an array, a scalar or a sealed envelope)
//!   is a baseline dependent refusal; a removal whose member is simply
//!   absent changes nothing.
//! * [`diff`] turns a baseline and a composed candidate into the patch that
//!   carries the actual change into the journal, in the same shape a request
//!   uses. Applying it to the baseline reproduces the candidate exactly.
//!
//! The merge rule is the one stated for every level: two objects merge
//! field by field and omitted fields keep the baseline value; an array, a
//! scalar or `null` replaces the old value whole; a missing or
//! differently typed old value takes the new one. `null` is a value, not
//! a removal. An empty object is an ordinary merge container: it merges
//! nothing and keeps every sibling; clearing an object is done by removing
//! its members one by one.
//!
//! A sealed envelope (CF-07, CF-17) is one opaque leaf: a single-`$secret`
//! or single-`$enc` object is replaced whole, never merged into, and no
//! removal path may pass through it. This module never opens an envelope.
//! Whether two different envelopes hold the same secret is for
//! [`SecretEquivalence`] to say; the default only compares bytes, so the
//! intake wiring supplies the decrypting implementation (see the trait).
//!
//! Everything here is pure JSON: no I/O, no Runtime dependency, no
//! baseline mutation. Callers own sealing, shape validation and the
//! composed-candidate checks.

use std::{collections::BTreeMap, fmt};

use serde_json::{Map, Value};

use crate::store::{
    StoreError,
    admission::{CONFIG_INPUT_FORMAT, PENDING_INPUT_FORMAT},
};
/// The one reserved member of a `config_patch`: the removal path list.
const REMOVE: &str = "remove";
/// The session permission declaration a patch may narrow but never drop.
const PERMISSION: &str = "permission";
/// The two envelope keys (CF-07, CF-17). An object with exactly one of
/// these is a sealed value, not a declaration.
const ENVELOPE_KEYS: [&str; 2] = ["$secret", "$enc"];

// ---------------------------------------------------------------------------
// Secret equivalence (the cross-layer seam)
// ---------------------------------------------------------------------------

/// Whether two sealed envelopes at one position carry the same secret.
///
/// `config.md` (CF-07): "封存信封的随机 nonce 和密文本身不是业务配置变化 …
/// 真正改变密钥仍记配置变化，不能忽略整个 `$secret` 字段". Two envelopes
/// encrypted for the same plaintext differ in nonce and ciphertext, so byte
/// equality would record a change that is not one. Deciding equality means
/// opening both in a temporary copy, which only the server-side
/// `SecretCodec` can do (`secrets/tree.rs`, `reuse_sealed_values`); this
/// crate cannot depend on it.
///
/// The intake wiring passes the decrypting implementation here. Nothing in
/// this module computes plaintext or chooses the persisted form: when two
/// envelopes are equal the baseline envelope is the one kept, which is
/// what `reuse_sealed_values` already does.
pub trait SecretEquivalence: Send + Sync {
    /// Whether `baseline` and `candidate` are sealed envelopes of one secret.
    /// Both are envelopes; implementations never receive other shapes.
    ///
    /// `Err` is for an envelope that cannot be opened at all — a missing
    /// master key ring or damaged stored data. That is a deployment or data
    /// fault of the whole transaction, never a verdict on this input, so
    /// the caller fails the transaction instead of recording a change.
    fn same_secret(&self, baseline: &Value, candidate: &Value) -> Result<bool, StoreError>;
}

/// Keep the stored envelope for a secret that is semantically unchanged.
pub(crate) fn reuse_equivalent_secrets(
    baseline: &Map<String, Value>,
    candidate: &mut Map<String, Value>,
    secrets: &dyn SecretEquivalence,
) -> Result<(), StoreError> {
    for (name, value) in candidate {
        if let Some(previous) = baseline.get(name) {
            realign(previous, value, secrets)?;
        }
    }
    Ok(())
}

/// The default: two envelopes are equal only when their bytes are equal.
/// Correct for an already-resealed candidate and for tests; it records a
/// re-encrypted same secret as a change.
#[derive(Debug, Clone, Copy, Default)]
pub struct ByteEqual;

impl SecretEquivalence for ByteEqual {
    fn same_secret(&self, baseline: &Value, candidate: &Value) -> Result<bool, StoreError> {
        Ok(baseline == candidate)
    }
}

// ---------------------------------------------------------------------------
// Refusals
// ---------------------------------------------------------------------------

/// A request-local refusal: the patch is invalid on its own, before the inbox.
///
/// Every variant names the offending `remove` item by its index and, for a
/// write/remove overlap, the written member as a JSON Pointer. Nothing but
/// member names is carried, so a refusal can never echo a configuration
/// value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntryError {
    /// Neither a configuration field nor a non-empty `remove` is declared.
    Empty,
    /// `remove` is present but is not an array of JSON Pointers.
    MalformedRemove,
    /// `remove[index]` is not a JSON Pointer from the configuration root.
    MalformedPointer { index: usize },
    /// `remove[index]` names the whole `/permission`.
    PermissionRemoval { index: usize },
    /// `remove[index]` and `remove[other]` name the same member.
    DuplicateRemoval { index: usize, other: usize },
    /// `remove[index]` and `remove[other]` are one another's ancestor.
    OverlappingRemoval { index: usize, other: usize },
    /// `remove[index]` and the written `write` member are the same member or
    /// one covers the other.
    WriteRemoveOverlap { index: usize, write: String },
}

impl fmt::Display for EntryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => write!(
                f,
                "config_patch: expected a configuration field or a non-empty remove"
            ),
            Self::MalformedRemove => {
                write!(f, "config_patch.remove: expected an array of JSON Pointers")
            }
            Self::MalformedPointer { index } => {
                write!(
                    f,
                    "config_patch.remove[{index}]: expected a JSON Pointer from the configuration root"
                )
            }
            Self::PermissionRemoval { index } => {
                write!(
                    f,
                    "config_patch.remove[{index}]: the session permission declaration cannot be removed"
                )
            }
            Self::DuplicateRemoval { index, other } => {
                write!(
                    f,
                    "config_patch.remove[{index}]: duplicates remove[{other}]"
                )
            }
            Self::OverlappingRemoval { index, other } => {
                write!(f, "config_patch.remove[{index}]: overlaps remove[{other}]")
            }
            Self::WriteRemoveOverlap { index, write } => {
                write!(
                    f,
                    "config_patch.remove[{index}]: overlaps the written member {write}"
                )
            }
        }
    }
}

impl std::error::Error for EntryError {}

/// A refusal raised at intake, where the baseline is known.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyError {
    /// The patch failed its own entry rules. Both stages refuse identically.
    Entry(EntryError),
    /// `remove[index]` crosses a member that exists in the candidate but is
    /// not an object: an array, a scalar, or a sealed envelope. Removal paths
    /// only pass through objects.
    ThroughNonObject { index: usize },
}

impl fmt::Display for ApplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Entry(error) => error.fmt(f),
            Self::ThroughNonObject { index } => write!(
                f,
                "config_patch.remove[{index}]: the path crosses a member that is not an object"
            ),
        }
    }
}

impl std::error::Error for ApplyError {}

impl From<EntryError> for ApplyError {
    fn from(error: EntryError) -> Self {
        Self::Entry(error)
    }
}

// ---------------------------------------------------------------------------
// Entry (before the inbox)
// ---------------------------------------------------------------------------

/// Request-local validation of a `config_patch`.
///
/// The patch is the request's `config_patch` object as written on the wire,
/// with `remove` still inside it. This decides nothing that needs the
/// baseline: a `remove` path may point at a member the baseline does not
/// have, and a written object may omit every field it inherits.
pub fn validate_entry(patch: &Map<String, Value>) -> Result<(), EntryError> {
    let removals = removals(patch)?;
    if removals.is_empty() && written_fields(patch).next().is_none() {
        return Err(EntryError::Empty);
    }
    for (index, path) in removals.iter().enumerate() {
        if path.as_slice() == [PERMISSION] {
            return Err(EntryError::PermissionRemoval { index });
        }
        for (other, earlier) in removals[..index].iter().enumerate() {
            if covers(path, earlier) || covers(earlier, path) {
                // Two removals of the same member: the later item is the
                // duplicate. Ancestor and descendant: the later item is the
                // one reported, whichever direction the nesting runs.
                return Err(if path == earlier {
                    EntryError::DuplicateRemoval { index, other }
                } else {
                    EntryError::OverlappingRemoval { index, other }
                });
            }
        }
    }
    for write in write_points(patch) {
        for (index, path) in removals.iter().enumerate() {
            if covers(path, &write) || covers(&write, path) {
                return Err(EntryError::WriteRemoveOverlap {
                    index,
                    write: pointer(&write),
                });
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Intake (on the baseline)
// ---------------------------------------------------------------------------

/// Compose the candidate configuration from a baseline and a `config_patch`.
///
/// The written fields merge into a copy of the baseline first, then each
/// removal deletes exactly the member it names, leaving the parent object
/// in place. A removal whose member is absent changes nothing. The baseline
/// is not modified.
pub fn apply(
    baseline: &Map<String, Value>,
    patch: &Map<String, Value>,
) -> Result<Map<String, Value>, ApplyError> {
    validate_entry(patch)?;
    let removals = removals(patch)?;
    let mut candidate = Value::Object(baseline.clone());
    for (name, written) in written_fields(patch) {
        merge_member(&mut candidate, name, written);
    }
    for (index, path) in removals.iter().enumerate() {
        remove_member(&mut candidate, path).map_err(|()| ApplyError::ThroughNonObject { index })?;
    }
    Ok(candidate
        .as_object()
        .expect("the configuration root is an object")
        .clone())
}

/// Compose a submitted patch at intake and validate references supplied by it
/// against the resulting Device catalog. Unchanged workspaces can lose a
/// Device when the product updates the catalog, and follow workspace recovery.
pub fn apply_input(
    baseline: &Map<String, Value>,
    patch: &Map<String, Value>,
) -> Result<Map<String, Value>, &'static str> {
    let candidate =
        apply(baseline, patch).map_err(|_| "config_patch: a removal path cannot be applied")?;
    let devices = candidate
        .get("devices")
        .and_then(|value| value.get("list"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten();
    let mut counts = BTreeMap::new();
    for id in devices.filter_map(|value| value["id"].as_str()) {
        *counts.entry(id).or_insert(0) += 1;
    }
    let check = |entries: Option<&Value>, field: &'static str| {
        let unknown = entries
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|entry| entry["device"].as_str())
            .any(|id| counts.get(id) != Some(&1));
        if unknown { Err(field) } else { Ok(()) }
    };
    check(
        patch.get("workspaces").and_then(|value| value.get("list")),
        "workspaces.list: unknown or ambiguous device reference",
    )?;
    check(
        patch.get("agent").and_then(|value| value.get("skills")),
        "agent.skills: unknown or ambiguous source device reference",
    )?;
    for definition in patch
        .get("subagents")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        check(
            definition.get("skills"),
            "subagents[].skills: unknown or ambiguous source device reference",
        )?;
    }
    for mcp in patch
        .get("mcps")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if mcp
            .pointer("/package/device")
            .and_then(Value::as_str)
            .is_some_and(|id| counts.get(id) != Some(&1))
        {
            return Err("mcps[].source_uri: unknown or ambiguous source device reference");
        }
    }
    Ok(candidate)
}

/// Merge one top-level written field into the candidate.
fn merge_member(candidate: &mut Value, name: &str, written: &Value) {
    let Some(current) = candidate.get_mut(name) else {
        candidate
            .as_object_mut()
            .expect("the configuration root is an object")
            .insert(name.to_owned(), written.clone());
        return;
    };
    merge(current, written);
}

/// The recursive merge rule: two plain objects merge field by field;
/// anything else, including a sealed envelope on either side, replaces the
/// old value whole.
fn merge(current: &mut Value, written: &Value) {
    // Two plain objects merge; anything else, envelope included, replaces.
    let both_plain_objects = matches!(
        (current.as_object(), written.as_object()),
        (Some(before), Some(after)) if !is_envelope(before) && !is_envelope(after)
    );
    if !both_plain_objects {
        *current = written.clone();
        return;
    }
    let before = current.as_object_mut().expect("checked to be an object");
    let after = written.as_object().expect("checked to be an object");
    for (name, field) in after {
        match before.get_mut(name) {
            Some(old) => merge(old, field),
            None => {
                before.insert(name.clone(), field.clone());
            }
        }
    }
}

/// Delete the member a removal path names. `Err` means the path crossed a
/// member that exists but is not a plain object (an array, a scalar, or a
/// sealed envelope); an absent member is `Ok(())` and changes nothing.
fn remove_member(candidate: &mut Value, path: &[String]) -> Result<(), ()> {
    let (leaf, parent) = path
        .split_last()
        .expect("a removal path has at least one token");
    let mut current = candidate;
    for token in parent {
        // Only a plain object can be passed through. An envelope is one
        // opaque value: `/…/api_key/$secret/ct` is not a member path.
        let Some(object) = current.as_object_mut().filter(|o| !is_envelope(o)) else {
            return Err(());
        };
        match object.get_mut(token) {
            Some(next) => current = next,
            // The member is absent along the way: nothing to remove.
            None => return Ok(()),
        }
    }
    // The leaf's own parent must be a plain object too: an envelope's
    // `$secret` is not a member anyone may remove.
    match current
        .as_object_mut()
        .filter(|object| !is_envelope(object))
    {
        // An absent leaf is a removal that changes nothing, not a refusal.
        Some(object) => {
            object.remove(leaf);
            Ok(())
        }
        None => Err(()),
    }
}

// ---------------------------------------------------------------------------
// The journal delta (baseline → candidate)
// ---------------------------------------------------------------------------

/// The actual change from a baseline to a composed candidate, as the
/// `config_patch` the journal carries (`data/journal.md`, "配置如何入流水").
///
/// Both sides being plain objects, the comparison descends field by field:
/// a member the baseline lacks is written whole, an array, scalar, type
/// change or sealed envelope is written as the complete new value, and a
/// member the candidate has lost goes into `remove` as a JSON Pointer. A
/// whole object that disappeared is recorded as that object's path alone,
/// not as its members; an object the candidate keeps but emptied is
/// recorded by removing its members, so the empty parent survives.
///
/// `None` means the two declarations are equivalent: nothing is written to
/// the journal and the configuration source stays as it was. `Some(patch)`
/// always passes [`validate_entry`] and reproduces the candidate:
/// `apply(baseline, patch) == candidate`.
///
/// `secrets` decides whether two envelopes at one position are one secret.
/// The baseline envelope is kept when they are, so a re-encrypted same
/// value is not a change (`ByteEqual` records it as one).
/// `Ok(None)` means the two declarations are equivalent: nothing is written
/// to the journal and the configuration source stays as it was. `Ok(Some(
/// patch))` always passes [`validate_entry`] and reproduces the candidate:
/// `apply(baseline, patch)` equals the candidate up to the envelopes that
/// were deliberately kept from the baseline.
///
/// `Err` means an envelope could not be opened; the whole transaction fails
/// rather than recording a change it cannot judge.
///
/// Arrays keep their order semantics: two arrays of one length are compared
/// index by index, and any index that differs makes the whole array a
/// written leaf. Inside that written array, an index where both sides are
/// envelopes of one secret keeps the **baseline** envelope, so a re-sealed
/// same value is not a change even when a sibling index is.
pub fn diff(
    baseline: &Map<String, Value>,
    candidate: &Map<String, Value>,
    secrets: &dyn SecretEquivalence,
) -> Result<Option<Map<String, Value>>, StoreError> {
    let mut writes = Map::new();
    let mut removals: Vec<String> = Vec::new();
    // `compare` writes the re-aligned candidate into `writes`; the candidate
    // itself is read through a temporary that `compare` may adjust in place.
    compare(
        &Value::Object(baseline.clone()),
        &mut Value::Object(candidate.clone()),
        &mut Vec::new(),
        &mut writes,
        &mut removals,
        secrets,
    )?;
    if writes.is_empty() && removals.is_empty() {
        return Ok(None);
    }
    let mut patch = writes;
    if !removals.is_empty() {
        // A stable order keeps the encoding deterministic; the paths never
        // cover one another, so the order is not load-bearing.
        removals.sort_unstable();
        patch.insert(
            REMOVE.into(),
            Value::Array(removals.into_iter().map(Value::String).collect()),
        );
    }
    Ok(Some(patch))
}

/// Compare two values at `path`, appending the change to `writes` and
/// `removals`. `path` is empty at the configuration root. `candidate` is
/// `&mut` so an array write can keep the baseline envelope at an index the
/// two sides agree on.
fn compare(
    baseline: &Value,
    candidate: &mut Value,
    path: &mut Vec<String>,
    writes: &mut Map<String, Value>,
    removals: &mut Vec<String>,
    secrets: &dyn SecretEquivalence,
) -> Result<(), StoreError> {
    match (baseline, &mut *candidate) {
        (Value::Object(before), Value::Object(after))
            if !is_envelope(before) && !is_envelope(after) =>
        {
            for (name, next) in after.iter_mut() {
                path.push(name.clone());
                match before.get(name) {
                    Some(prev) => compare(prev, next, path, writes, removals, secrets)?,
                    None => write(writes, path, next),
                }
                path.pop();
            }
            for name in before.keys() {
                if !after.contains_key(name) {
                    removals.push(pointer_path(path, name));
                }
            }
            Ok(())
        }
        (Value::Array(_), Value::Array(_)) => {
            // An array is one leaf: it is either equivalent as a whole or
            // written as a whole. `realign` walks it so that every envelope
            // inside it that agrees with the baseline is kept from the
            // baseline before the leaf is written.
            if !realign(baseline, candidate, secrets)? {
                write(writes, path, candidate);
            }
            Ok(())
        }
        (_before, after) => {
            if !realign(baseline, after, secrets)? {
                write(writes, path, after);
            }
            Ok(())
        }
    }
}

/// Whether `baseline` and `candidate` are one declaration, walking into
/// plain objects and same-length arrays; a sealed envelope pair asks
/// `secrets`, and when the two agree `candidate` is replaced by the
/// baseline envelope so the persisted form keeps its nonce. Anything that
/// cannot be walked (a scalar, a type change, arrays of different lengths)
/// is judged by JSON equality, which ignores object key order.
fn realign(
    baseline: &Value,
    candidate: &mut Value,
    secrets: &dyn SecretEquivalence,
) -> Result<bool, StoreError> {
    match (baseline, &mut *candidate) {
        (Value::Object(before), Value::Object(after))
            if !is_envelope(before) && !is_envelope(after) =>
        {
            let mut same = before.len() == after.len();
            for (name, next) in after.iter_mut() {
                match before.get(name) {
                    Some(prev) => same &= realign(prev, next, secrets)?,
                    None => same = false,
                }
            }
            Ok(same)
        }
        (Value::Array(before), Value::Array(after)) => {
            let mut same = before.len() == after.len();
            for (prev, next) in before.iter().zip(after.iter_mut()) {
                same &= realign(prev, next, secrets)?;
            }
            Ok(same)
        }
        (Value::Object(before), Value::Object(after))
            if is_envelope(before) && is_envelope(after) =>
        {
            if secrets.same_secret(baseline, candidate)? {
                *candidate = baseline.clone();
                return Ok(true);
            }
            Ok(false)
        }
        _ => Ok(baseline == candidate),
    }
}

/// Record `value` as written at `path`, creating the merge containers
/// along the way.
fn write(writes: &mut Map<String, Value>, path: &[String], value: &Value) {
    let Some((leaf, parent)) = path.split_last() else {
        return;
    };
    let mut current = writes;
    for token in parent {
        current = current
            .entry(token.clone())
            .or_insert_with(|| Value::Object(Map::new()))
            .as_object_mut()
            .expect("a diff path segment is always a written container");
    }
    current.insert(leaf.clone(), value.clone());
}

// ---------------------------------------------------------------------------
// Replay: parse one `input.received` row by its own format version
// ---------------------------------------------------------------------------

/// The key a version 1–3 row carries its configuration change under.
pub const LEGACY_CONFIG_KEY: &str = "config";

/// Fold one `input.received` row's configuration change onto `previous`.
///
/// `previous` is the running configuration and is taken **only when the row
/// carries a change**: a row without one leaves it untouched, which is what
/// lets a later row find its baseline.
///
/// The row's own version alone decides the encoding:
/// * Version 4 and later read `config_patch` (the recursive encoding,
///   applied with [`apply`]). A `config` key on such a row is refused.
/// * Versions 1–3 read `config` with the caller-supplied legacy fold. A
///   `config_patch` key on such a row is refused: that encoding did not
///   exist before version 4.
///
/// A row carrying both keys is refused at every version.
///
/// `Ok(None)` means the row carries no configuration change at all.
pub fn replay_row<F>(
    fields: &BTreeMap<String, &serde_json::value::RawValue>,
    format_version: i64,
    previous: &mut Option<Map<String, Value>>,
    legacy_fold: F,
) -> Result<Option<Map<String, Value>>, StoreError>
where
    F: FnOnce(
        &serde_json::value::RawValue,
        Option<Map<String, Value>>,
    ) -> Result<Map<String, Value>, StoreError>,
{
    let patch = fields.get(PATCH_KEY);
    let legacy = fields.get(LEGACY_CONFIG_KEY);
    let recursive = format_version >= PATCH_FORMAT_VERSION;
    match (recursive, patch, legacy) {
        (_, Some(_), Some(_)) | (true, _, Some(_)) | (false, Some(_), _) => {
            Err(StoreError::InconsistentState)
        }
        (true, Some(raw), None) => apply_recorded(raw, previous.take()).map(Some),
        (false, None, Some(raw)) => legacy_fold(raw, previous.take()).map(Some),
        (_, None, None) => Ok(None),
    }
}

/// Apply a recorded recursive patch onto `previous`. `apply` re-runs the
/// entry rules, so a damaged row is refused rather than folded into
/// something it never declared. A patch on a row with no committed
/// configuration is applied onto an empty baseline, as a first patch is.
fn apply_recorded(
    raw: &serde_json::value::RawValue,
    previous: Option<Map<String, Value>>,
) -> Result<Map<String, Value>, StoreError> {
    let patch: Map<String, Value> =
        serde_json::from_str(raw.get()).map_err(|_| StoreError::InconsistentState)?;
    let empty = Map::new();
    let base = previous.as_ref().unwrap_or(&empty);
    let mut config = apply(base, &patch).map_err(|_| StoreError::InconsistentState)?;
    crate::store::workspace::inherit(&mut config, previous.as_ref())?;
    // This journal version records the catalog declaration as a product diff.
    // Rebuild the engine-owned marker needed to resolve it when reopening.
    config.insert(
        CONFIG_INPUT_FORMAT.into(),
        Value::from(PENDING_INPUT_FORMAT),
    );
    Ok(config)
}

/// The key a recursive change is recorded under.
pub const PATCH_KEY: &str = "config_patch";
/// The first format version that carries the recursive encoding by version.
/// One definition, shared with the writer's stamp for the day the journal
/// version is coordinated.
pub const PATCH_FORMAT_VERSION: i64 = crate::store::journal::PATCH_JOURNAL_FORMAT_VERSION;

// ---------------------------------------------------------------------------
// Readers
// ---------------------------------------------------------------------------

/// A sealed envelope (CF-07, CF-17): an object with exactly one key, and
/// that key is `$secret` or `$enc`. The same reading as
/// `catalog_config::readable`, so the two never disagree on what is opaque.
pub fn is_envelope(object: &Map<String, Value>) -> bool {
    object.len() == 1
        && object
            .keys()
            .any(|key| ENVELOPE_KEYS.contains(&key.as_str()))
}

/// The configuration fields the patch writes: every member but `remove`.
fn written_fields(patch: &Map<String, Value>) -> impl Iterator<Item = (&String, &Value)> {
    patch.iter().filter(|(name, _)| name.as_str() != REMOVE)
}

/// The parsed `remove` paths, in request order.
fn removals(patch: &Map<String, Value>) -> Result<Vec<Vec<String>>, EntryError> {
    match patch.get(REMOVE) {
        None => Ok(Vec::new()),
        Some(Value::Array(items)) => items
            .iter()
            .enumerate()
            .map(|(index, item)| parse_pointer(item).ok_or(EntryError::MalformedPointer { index }))
            .collect(),
        Some(_) => Err(EntryError::MalformedRemove),
    }
}

/// Parse a JSON Pointer (RFC 6901) relative to the configuration root into
/// its member names. `~1` is `/` and `~0` is `~`; `~` followed by anything
/// else, or a pointer that does not start with `/`, is not a pointer.
fn parse_pointer(value: &Value) -> Option<Vec<String>> {
    let text = value.as_str()?;
    if !text.starts_with('/') {
        return None;
    }
    text[1..]
        .split('/')
        .map(|token| {
            let mut name = String::with_capacity(token.len());
            let mut chars = token.chars();
            while let Some(char) = chars.next() {
                match char {
                    '~' => match chars.next() {
                        Some('0') => name.push('~'),
                        Some('1') => name.push('/'),
                        _ => return None,
                    },
                    other => name.push(other),
                }
            }
            Some(name)
        })
        .collect()
}

/// Render member names back as a JSON Pointer, for a refusal to name.
fn pointer(path: &[String]) -> String {
    let mut text = String::new();
    for name in path {
        text.push('/');
        push_escaped(&mut text, name);
    }
    text
}

/// `pointer(path + [name])` without building the joined vector.
fn pointer_path(path: &[String], name: &str) -> String {
    let mut text = pointer(path);
    text.push('/');
    push_escaped(&mut text, name);
    text
}

fn push_escaped(text: &mut String, name: &str) {
    for char in name.chars() {
        match char {
            '~' => text.push_str("~0"),
            '/' => text.push_str("~1"),
            other => text.push(other),
        }
    }
}

/// The leaf members the patch writes: every member but `remove` whose value
/// is not a plain object. A plain object is a merge container, so it is a
/// path segment rather than a written member; an empty object writes
/// nothing. A sealed envelope is one written leaf.
fn write_points(patch: &Map<String, Value>) -> Vec<Vec<String>> {
    fn descend<'a>(
        object: impl Iterator<Item = (&'a String, &'a Value)>,
        prefix: &mut Vec<String>,
        out: &mut Vec<Vec<String>>,
    ) {
        for (name, value) in object {
            prefix.push(name.clone());
            match value.as_object() {
                Some(inner) if !is_envelope(inner) => descend(inner.iter(), prefix, out),
                _ => out.push(prefix.clone()),
            }
            prefix.pop();
        }
    }
    let mut points = Vec::new();
    descend(written_fields(patch), &mut Vec::new(), &mut points);
    points
}

/// Whether `outer` is `inner` itself or one of its ancestors.
fn covers(outer: &[String], inner: &[String]) -> bool {
    outer.len() <= inner.len() && inner[..outer.len()] == *outer
}

#[cfg(test)]
mod tests;
