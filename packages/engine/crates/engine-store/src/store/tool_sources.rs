//! TS-03..06: tool source discovery and the durable catalogue.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::{RunRowKind, StoreError, commit::projection::FoldedRow, config_patch, journal};

pub type ToolSources = BTreeMap<String, ToolSourceResolution>;

/// The normalized MCP declaration used by Runtime and by Journal recovery.
#[derive(Clone, Serialize, Deserialize)]
pub struct McpToolDeclaration {
    pub name: String,
    pub wire_name: String,
    pub title: String,
    pub description: String,
    pub input_schema: Value,
    /// Only the developer view reads this field. Older manifests have no key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<Value>,
    pub annotations: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub meta: Map<String, Value>,
    pub read_only: bool,
    pub operation: McpToolOperation,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum McpToolOperation {
    Call,
    Resource,
    Prompt,
}

impl McpToolDeclaration {
    pub fn definition_supports_input_protocol(definition: &Value) -> bool {
        supports_input_protocol(definition.pointer("/_meta/anywhere~1input"))
    }

    pub fn from_mcp(source: &str, definition: &Value) -> Option<Self> {
        let wire_name = definition
            .get("name")?
            .as_str()
            .filter(|name| mcp_identifier(name))?;
        let input_schema = definition
            .get("inputSchema")
            .filter(|schema| schema.is_object())?
            .clone();
        let annotations = match definition.get("annotations") {
            None => Map::new(),
            Some(Value::Object(map)) => map.clone(),
            Some(_) => return None,
        };
        let title = match definition.get("title") {
            None => "",
            Some(title) => title.as_str()?,
        };
        let description = match definition.get("description") {
            None => wire_name,
            Some(description) => description.as_str()?,
        };
        let meta = definition
            .pointer("/_meta/anywhere~1input")
            .map(|input| {
                let declaration = if supports_input_protocol(Some(input)) {
                    input.clone()
                } else {
                    // Retain the rejection across recovery without copying unfamiliar metadata.
                    Value::Null
                };
                Map::from_iter([("anywhere/input".into(), declaration)])
            })
            .unwrap_or_default();
        Some(Self {
            name: format!("{source}.{wire_name}"),
            wire_name: wire_name.into(),
            title: title.into(),
            description: description.into(),
            input_schema,
            output_schema: Some(definition.get("outputSchema").filter(|v| v.is_object()).cloned().unwrap_or(Value::Null)),
            read_only: annotations.get("readOnlyHint").and_then(Value::as_bool) == Some(true),
            annotations,
            meta,
            operation: McpToolOperation::Call,
        })
    }

    pub fn supports_input_protocol(&self) -> bool {
        supports_input_protocol(self.meta.get("anywhere/input"))
    }

    pub fn stored_supports_input_protocol(tool: &Value) -> bool {
        supports_input_protocol(tool.pointer("/meta/anywhere~1input"))
    }
}

fn supports_input_protocol(declaration: Option<&Value>) -> bool {
    declaration.is_none_or(|input| input["protocol"].as_str() == Some("anywhere-v1"))
}

pub fn mcp_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolSourceResolution {
    pub name: String,
    pub kind: String,
    pub status: ToolSourceStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<Map<String, Value>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolSourceStatus {
    Ok,
    Failed,
    Removed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolSourceMode {
    Initial,
    Delta,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolSourceBatch {
    pub mode: ToolSourceMode,
    pub sources: Vec<ToolSourceResolution>,
}

impl ToolSourceBatch {
    pub(crate) fn decode(content: &Value) -> Result<Self, StoreError> {
        let batch = Self::deserialize(content).map_err(|_| StoreError::RequestConflict)?;
        if batch.mode == ToolSourceMode::Delta && batch.sources.is_empty() {
            return Err(StoreError::RequestConflict);
        }
        let mut seen = BTreeSet::new();
        for source in &batch.sources {
            if source.name.trim().is_empty()
                || !matches!(source.kind.as_str(), "builtin" | "mcp")
                || !seen.insert(&source.name)
            {
                return Err(StoreError::RequestConflict);
            }
            match (source.status, &source.tools, &source.reason) {
                (ToolSourceStatus::Ok, Some(tools), None) if tools.iter().all(Value::is_object) => {
                }
                (ToolSourceStatus::Failed, None, Some(reason)) if !reason.trim().is_empty() => {}
                (ToolSourceStatus::Removed, None, None)
                    if batch.mode == ToolSourceMode::Delta && source.detail.is_none() => {}
                _ => return Err(StoreError::RequestConflict),
            }
        }
        Ok(batch)
    }

    fn fold<T>(
        &self,
        current: &mut Option<BTreeMap<String, T>>,
        project: impl Fn(&ToolSourceResolution) -> T,
    ) -> Result<(), StoreError> {
        if current.is_none() != (self.mode == ToolSourceMode::Initial) {
            return Err(StoreError::RequestConflict);
        }
        let current = current.get_or_insert_with(BTreeMap::new);
        self.apply_to(current, project);
        Ok(())
    }

    fn apply_to<T>(
        &self,
        current: &mut BTreeMap<String, T>,
        project: impl Fn(&ToolSourceResolution) -> T,
    ) {
        for source in &self.sources {
            if source.status == ToolSourceStatus::Removed {
                current.remove(&source.name);
            } else {
                current.insert(source.name.clone(), project(source));
            }
        }
    }

    fn remember_discoveries(&self, discovered: &mut ToolSources) {
        for source in &self.sources {
            if source
                .detail
                .as_ref()
                .and_then(|detail| detail.get("discovered"))
                == Some(&Value::Bool(true))
            {
                discovered
                    .entry(source.name.clone())
                    .or_insert_with(|| source.clone());
            }
        }
    }
}

/// The current catalogue and the first discovery result for each source in this Run.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ToolCatalogue {
    current: Option<ToolSources>,
    discovered: ToolSources,
}

impl ToolCatalogue {
    pub fn is_initialized(&self) -> bool {
        self.current.is_some()
    }

    pub fn as_sources(&self) -> Option<&ToolSources> {
        self.current.as_ref()
    }

    pub fn into_sources(self) -> ToolSources {
        self.current.unwrap_or_default()
    }

    pub fn discovered(&self, name: &str) -> Option<&ToolSourceResolution> {
        self.discovered.get(name)
    }

    pub fn apply(&mut self, batch: &ToolSourceBatch) -> Result<(), StoreError> {
        batch.fold(&mut self.current, Clone::clone)?;
        batch.remember_discoveries(&mut self.discovered);
        Ok(())
    }
}

#[cfg(test)]
fn recover_expanded(
    rows: impl IntoIterator<Item = Result<Value, StoreError>>,
) -> Result<ToolCatalogue, StoreError> {
    let mut catalogue = ToolCatalogue::default();
    for value in rows {
        let batch = ToolSourceBatch::decode(&value?).map_err(|_| StoreError::InconsistentState)?;
        catalogue
            .apply(&batch)
            .map_err(|_| StoreError::InconsistentState)?;
    }
    Ok(catalogue)
}

/// Change to the referenceable MCP configuration source for a committed input.
pub(crate) fn catalogue_source_after(
    source: Option<NonZeroU64>,
    before: Option<&Value>,
    after: Option<&Value>,
    patch: Option<(NonZeroU64, usize)>,
) -> Option<NonZeroU64> {
    if before == after {
        source
    } else {
        after
            .filter(|mcps| mcps.is_array())
            .and(patch)
            .filter(|(_, bytes)| *bytes <= super::observe::MAX_DEBUG_JOURNAL_ROW_BYTES)
            .map(|(seq, _)| seq)
    }
}

/// The exact, already-committed input that supplied the configured tools.
pub(crate) struct CatalogueConfig {
    pub(crate) seq: NonZeroU64,
    pub(crate) tools: BTreeMap<String, Vec<Value>>,
}

impl CatalogueConfig {
    pub(crate) fn read(
        seq: NonZeroU64,
        kind: &str,
        content: &str,
        digest: &str,
        format: i64,
    ) -> Result<Self, StoreError> {
        let fields = journal::checked_fields(content, digest, format)?;
        if kind != "input.received" || format != config_patch::PATCH_FORMAT_VERSION {
            return Err(StoreError::InconsistentState);
        }
        let patch = fields
            .get(config_patch::PATCH_KEY)
            .ok_or(StoreError::InconsistentState)?;
        let patch: Value =
            serde_json::from_str(patch.get()).map_err(|_| StoreError::InconsistentState)?;
        Self::from_mcps(seq, patch.get("mcps"))
    }

    pub(crate) fn from_projection(seq: NonZeroU64, config: &str) -> Result<Self, StoreError> {
        let config: Map<String, Value> =
            serde_json::from_str(config).map_err(|_| StoreError::InconsistentState)?;
        Self::from_mcps(seq, config.get("mcps"))
    }

    fn from_mcps(seq: NonZeroU64, mcps: Option<&Value>) -> Result<Self, StoreError> {
        let sources = mcps
            .and_then(Value::as_array)
            .ok_or(StoreError::InconsistentState)?;
        let mut tools = BTreeMap::new();
        for source in sources {
            let (Some(name), Some(list)) = (source["name"].as_str(), source["tools"].as_array())
            else {
                continue;
            };
            let Some(list) = list
                .iter()
                .map(|tool| McpToolDeclaration::from_mcp(name, tool))
                .collect::<Option<Vec<_>>>()
            else {
                continue;
            };
            let list = list
                .into_iter()
                .map(serde_json::to_value)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| StoreError::InconsistentState)?;
            if tools.insert(name.to_owned(), list).is_some() {
                return Err(StoreError::InconsistentState);
            }
        }
        Ok(Self { seq, tools })
    }

    fn reference(&self, source: &ToolSourceResolution) -> Option<NonZeroU64> {
        (source.kind == "mcp"
            && source
                .detail
                .as_ref()
                .and_then(|detail| detail.get("pre_resolved"))
                == Some(&Value::Bool(true))
            && self.tools.get(&source.name) == source.tools.as_ref()
            && source.tools.is_some())
        .then_some(self.seq)
    }
}

pub(crate) const MAX_CONTEXT_CATALOGUE_BYTES: usize = 2 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum CatalogueReference {
    Config(NonZeroU64),
    Definition(NonZeroU64),
}

impl CatalogueReference {
    pub(crate) fn seq(self) -> NonZeroU64 {
        match self {
            Self::Config(seq) | Self::Definition(seq) => seq,
        }
    }

    fn in_source(source: &Map<String, Value>, row_seq: u64) -> Result<Option<Self>, StoreError> {
        let (reference, private_definition) =
            match (source.get("config_seq"), source.get("definition_seq")) {
                (None, None) => return Ok(None),
                (Some(reference), None) => (reference, false),
                (None, Some(reference)) => (reference, true),
                (Some(_), Some(_)) => return Err(StoreError::InconsistentState),
            };
        let seq = reference
            .as_u64()
            .filter(|seq| *seq < row_seq)
            .and_then(NonZeroU64::new)
            .ok_or(StoreError::InconsistentState)?;
        let kind = source.get("kind").and_then(Value::as_str);
        if (kind != Some("mcp") && !(private_definition && kind == Some("builtin")))
            || source.get("status").and_then(Value::as_str) != Some("ok")
            || source.contains_key("tools")
            || source.contains_key("reason")
            || source
                .get("name")
                .and_then(Value::as_str)
                .is_none_or(|name| name.trim().is_empty())
        {
            return Err(StoreError::InconsistentState);
        }
        Ok(Some(if private_definition {
            Self::Definition(seq)
        } else {
            Self::Config(seq)
        }))
    }
}

pub(crate) fn catalogue_references(
    content: &Value,
    row_seq: u64,
) -> Result<BTreeSet<CatalogueReference>, StoreError> {
    let sources = content["sources"]
        .as_array()
        .ok_or(StoreError::InconsistentState)?;
    sources
        .iter()
        .filter_map(|source| {
            let Some(source) = source.as_object() else {
                return Some(Err(StoreError::InconsistentState));
            };
            CatalogueReference::in_source(source, row_seq).transpose()
        })
        .collect()
}

pub(crate) fn expand_catalogue_references(
    mut content: Value,
    seq: u64,
    mut read: impl FnMut(CatalogueReference, &str, &str) -> Result<Vec<Value>, StoreError>,
) -> Result<Value, StoreError> {
    let sources = content["sources"]
        .as_array_mut()
        .ok_or(StoreError::InconsistentState)?;
    for source in sources {
        let fields = source
            .as_object_mut()
            .ok_or(StoreError::InconsistentState)?;
        let Some(reference) = CatalogueReference::in_source(fields, seq)? else {
            continue;
        };
        let kind = fields
            .get("kind")
            .and_then(Value::as_str)
            .ok_or(StoreError::InconsistentState)?;
        let name = fields
            .get("name")
            .and_then(Value::as_str)
            .ok_or(StoreError::InconsistentState)?;
        let tools = read(reference, kind, name)?;
        fields.remove(match reference {
            CatalogueReference::Config(_) => "config_seq",
            CatalogueReference::Definition(_) => "definition_seq",
        });
        fields.insert("tools".into(), Value::Array(tools));
    }
    ToolSourceBatch::decode(&content).map_err(|_| StoreError::InconsistentState)?;
    Ok(content)
}

/// Read a direct definition from a row already scoped to the reference's journal.
pub(crate) fn read_definition_tools(
    kind: &str,
    name: &str,
    row_kind: &str,
    content: &str,
    digest: &str,
    format: i64,
) -> Result<Vec<Value>, StoreError> {
    if row_kind != "tools.resolved" {
        return Err(StoreError::InconsistentState);
    }
    let fields = journal::checked_fields(content, digest, format)?;
    let mode: ToolSourceMode = serde_json::from_str(
        fields
            .get("mode")
            .ok_or(StoreError::InconsistentState)?
            .get(),
    )
    .map_err(|_| StoreError::InconsistentState)?;
    let sources: Vec<&serde_json::value::RawValue> = serde_json::from_str(
        fields
            .get("sources")
            .ok_or(StoreError::InconsistentState)?
            .get(),
    )
    .map_err(|_| StoreError::InconsistentState)?;

    // Another source in this row may itself be a reference.
    let mut matched = None;
    for source in sources {
        let source: Value =
            serde_json::from_str(source.get()).map_err(|_| StoreError::InconsistentState)?;
        if source.get("name").and_then(Value::as_str) != Some(name) {
            continue;
        }
        if matched.is_some() {
            return Err(StoreError::InconsistentState);
        }
        let batch = serde_json::json!({"mode":mode, "sources":[source]});
        let batch = ToolSourceBatch::decode(&batch).map_err(|_| StoreError::InconsistentState)?;
        let source = batch
            .sources
            .into_iter()
            .next()
            .ok_or(StoreError::InconsistentState)?;
        if source.kind != kind {
            return Err(StoreError::InconsistentState);
        }
        matched = Some(source.tools.ok_or(StoreError::InconsistentState)?);
    }
    matched.ok_or(StoreError::InconsistentState)
}

/// SV-09 public result. Adapter descriptors and detail belong to the private Run fact.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolSourceSummary {
    name: String,
    kind: String,
    status: ToolSourceStatus,
    reason: String,
    tool_count: usize,
}

impl ToolSourceSummary {
    fn from_resolution(source: &ToolSourceResolution) -> Self {
        Self {
            name: source.name.clone(),
            kind: source.kind.clone(),
            status: source.status,
            reason: source.reason.clone().unwrap_or_default(),
            tool_count: source.tools.as_ref().map_or(0, Vec::len),
        }
    }

    fn valid(&self) -> bool {
        !self.name.trim().is_empty()
            && !self.kind.trim().is_empty()
            && match self.status {
                ToolSourceStatus::Ok => self.reason.is_empty(),
                ToolSourceStatus::Failed => !self.reason.trim().is_empty() && self.tool_count == 0,
                ToolSourceStatus::Removed => false,
            }
    }

    pub(crate) fn valid_list(value: &Value) -> bool {
        let Some(items) = value.as_array() else {
            return false;
        };
        let mut previous = None;
        for item in items {
            let Ok(summary) = Self::deserialize(item) else {
                return false;
            };
            if !summary.valid() || previous.is_some_and(|name| name >= summary.name.as_str()) {
                return false;
            }
            previous = item["name"].as_str();
        }
        true
    }
}

fn valid_projected_resolution(name: &str, source: &ToolSourceResolution) -> bool {
    name == source.name
        && !name.trim().is_empty()
        && matches!(source.kind.as_str(), "builtin" | "mcp")
        && match (source.status, &source.tools, &source.reason) {
            (ToolSourceStatus::Ok, Some(tools), None) => tools.iter().all(Value::is_object),
            (ToolSourceStatus::Failed, None, Some(reason)) => !reason.trim().is_empty(),
            _ => false,
        }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ProjectedToolSource {
    resolution: ToolSourceResolution,
    definition_seq: Option<NonZeroU64>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ProjectedCatalogue {
    current: BTreeMap<String, ProjectedToolSource>,
    discovered: ToolSources,
}

/// Committed catalogue and discovery results for the current Run.
/// Public observers receive summaries derived from these resolutions.
#[derive(Default)]
pub(crate) struct ToolSourceSummaries(Option<ProjectedCatalogue>);

#[derive(Default)]
pub(crate) struct CatalogueCommit {
    pub(crate) facts: BTreeMap<u64, (String, String)>,
    pub(crate) projection: Option<String>,
}

impl ToolSourceSummaries {
    pub(crate) fn decode(raw: Option<&str>) -> Result<Self, StoreError> {
        let Some(raw) = raw else {
            return Ok(Self::default());
        };
        let catalogue: ProjectedCatalogue =
            serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)?;
        if !catalogue.current.iter().all(|(name, source)| {
            valid_projected_resolution(name, &source.resolution)
                && (source.definition_seq.is_none() || source.resolution.tools.is_some())
        }) || !catalogue.discovered.iter().all(|(name, source)| {
            valid_projected_resolution(name, source)
                && source
                    .detail
                    .as_ref()
                    .and_then(|detail| detail.get("discovered"))
                    == Some(&Value::Bool(true))
        }) {
            return Err(StoreError::InconsistentState);
        }
        Ok(Self(Some(catalogue)))
    }

    pub(crate) fn encode(&self) -> Result<Option<String>, StoreError> {
        self.0
            .as_ref()
            .map(|catalogue| {
                serde_json::to_string(catalogue).map_err(|_| StoreError::InconsistentState)
            })
            .transpose()
    }

    pub(crate) fn into_list(self) -> Vec<ToolSourceSummary> {
        self.0
            .into_iter()
            .flat_map(|catalogue| catalogue.current.into_values())
            .map(|source| ToolSourceSummary::from_resolution(&source.resolution))
            .collect()
    }

    pub(crate) fn into_catalogue(self) -> ToolCatalogue {
        let Some(catalogue) = self.0 else {
            return ToolCatalogue::default();
        };
        ToolCatalogue {
            current: Some(
                catalogue
                    .current
                    .into_iter()
                    .map(|(name, source)| (name, source.resolution))
                    .collect(),
            ),
            discovered: catalogue.discovered,
        }
    }

    pub(crate) fn apply(
        &mut self,
        batch: &ToolSourceBatch,
        source_seq: impl Fn(&str) -> Option<NonZeroU64>,
    ) -> Result<(), StoreError> {
        if self.0.is_none() != (batch.mode == ToolSourceMode::Initial) {
            return Err(StoreError::RequestConflict);
        }
        let catalogue = self.0.get_or_insert_with(|| ProjectedCatalogue {
            current: BTreeMap::new(),
            discovered: BTreeMap::new(),
        });
        batch.apply_to(&mut catalogue.current, |source| ProjectedToolSource {
            resolution: source.clone(),
            definition_seq: source_seq(&source.name).filter(|_| source.tools.is_some()),
        });
        batch.remember_discoveries(&mut catalogue.discovered);
        Ok(())
    }

    pub(crate) fn plan(
        raw: Option<&str>,
        rows: &[FoldedRow<'_>],
        config: Option<&CatalogueConfig>,
    ) -> Result<CatalogueCommit, StoreError> {
        let mut sources = Self::decode(raw)?;
        let mut facts = BTreeMap::new();
        for row in rows
            .iter()
            .filter(|row| row.draft.kind == RunRowKind::ToolsResolved)
        {
            let batch = ToolSourceBatch::decode(&row.draft.content)?;
            let mut content = row.draft.content.clone();
            let entries = content["sources"]
                .as_array_mut()
                .ok_or(StoreError::RequestConflict)?;
            let mut definitions = BTreeMap::new();
            let mut changed = false;
            for (source, entry) in batch.sources.iter().zip(entries) {
                let Some(tools) = &source.tools else { continue };
                let previous = sources
                    .0
                    .as_ref()
                    .and_then(|sources| sources.current.get(&source.name));
                let previous = previous
                    .filter(|previous| {
                        previous.resolution.kind == source.kind
                            && previous.resolution.tools.as_ref() == Some(tools)
                    })
                    .and_then(|previous| previous.definition_seq)
                    .filter(|seq| seq.get() < row.seq);
                let reference = config
                    .and_then(|config| config.reference(source))
                    .filter(|seq| seq.get() < row.seq)
                    .map(|seq| ("config_seq", seq))
                    .or_else(|| previous.map(|seq| ("definition_seq", seq)));
                if let Some((field, seq)) = reference {
                    let entry = entry.as_object_mut().ok_or(StoreError::RequestConflict)?;
                    entry.remove("tools");
                    entry.insert(field.into(), Value::from(seq.get()));
                    changed = true;
                    if field == "definition_seq" {
                        definitions.insert(source.name.as_str(), seq);
                    }
                } else {
                    definitions.insert(
                        source.name.as_str(),
                        NonZeroU64::new(row.seq).ok_or(StoreError::InconsistentState)?,
                    );
                }
            }
            let stored_bytes = if changed {
                content.sort_all_objects();
                let content = content.to_string();
                let bytes = content.len();
                let digest = journal::content_digest(&content);
                facts.insert(row.seq, (content, digest));
                bytes
            } else {
                row.draft.serialized.len()
            };
            let bounded = stored_bytes <= super::observe::MAX_DEBUG_JOURNAL_ROW_BYTES;
            sources.apply(&batch, |name| {
                definitions
                    .get(name)
                    .copied()
                    .filter(|seq| seq.get() < row.seq || bounded)
            })?;
        }
        Ok(CatalogueCommit {
            facts,
            projection: sources.encode()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn catalogue_config_origin_tracks_only_bounded_array_replacements() {
        let previous = NonZeroU64::new(7).unwrap();
        let next = NonZeroU64::new(9).unwrap();
        let limit = super::super::observe::MAX_DEBUG_JOURNAL_ROW_BYTES;
        let before = json!([{"name":"first","tools":[]}]);
        let after = json!([{"name":"second","tools":[]}]);
        let origin = |new, bytes| {
            catalogue_source_after(Some(previous), Some(&before), new, Some((next, bytes)))
        };

        assert_eq!(origin(Some(&before), limit + 1), Some(previous));
        assert_eq!(origin(Some(&after), limit), Some(next));
        assert_eq!(origin(Some(&after), limit + 1), None);
        assert_eq!(origin(None, limit), None);
        assert_eq!(origin(Some(&Value::Null), limit), None);
        assert_eq!(
            catalogue_source_after(Some(previous), Some(&before), Some(&after), None),
            None
        );
    }

    #[test]
    fn catalogue_commit_reuses_the_direct_definition_until_it_leaves_the_projection() {
        use crate::store::{
            RunCommitRow, RunVersion,
            commit::{PreparedRow, projection::plan_commit},
        };

        let plan = |projection: Option<&str>, previous, mode, sources: Value| {
            let row = PreparedRow::try_from(&RunCommitRow {
                kind: RunRowKind::ToolsResolved,
                source_key: format!("fixture-{previous}"),
                content: json!({"mode":mode,"sources":sources})
                    .as_object()
                    .unwrap()
                    .clone(),
            })
            .unwrap();
            let rows = [row];
            let batch = plan_commit(
                RunVersion {
                    journal_seq: previous,
                    revision: previous,
                },
                0,
                None,
                None,
                &rows,
            )
            .unwrap();
            ToolSourceSummaries::plan(projection, &batch.rows, None).unwrap()
        };
        let source = json!({
            "kind":"mcp","name":"fixture","status":"ok","tools":[{"name":"fixture.inspect"}],
        });
        let first = plan(None, 2, "initial", json!([source.clone()]));
        assert!(first.facts.is_empty());
        let second = plan(
            first.projection.as_deref(),
            3,
            "delta",
            json!([source.clone()]),
        );
        let third = plan(
            second.projection.as_deref(),
            4,
            "delta",
            json!([source.clone()]),
        );
        for (checkpoint, sequence) in [(&second, 4), (&third, 5)] {
            let (content, digest) = &checkpoint.facts[&sequence];
            assert_eq!(*digest, journal::content_digest(content));
            let stored: Value = serde_json::from_str(content).unwrap();
            assert_eq!(
                stored["sources"],
                json!([
                    {"kind":"mcp","name":"fixture","status":"ok","definition_seq":3},
                ])
            );
        }
        let removed = plan(
            third.projection.as_deref(),
            5,
            "delta",
            json!([
                {"kind":"mcp","name":"fixture","status":"removed"},
            ]),
        );
        let readded = plan(removed.projection.as_deref(), 6, "delta", json!([source]));
        assert!(readded.facts.is_empty());
    }

    #[test]
    fn catalogue_reference_rejects_invalid_coordinates_and_ambiguous_values() {
        let base = json!({"name":"fixture","kind":"mcp","status":"ok","definition_seq":3});
        let mut invalid = Vec::new();
        for coordinate in [json!(0), json!(4), json!(5), json!("3"), Value::Null] {
            let mut source = base.clone();
            source["definition_seq"] = coordinate;
            invalid.push(source);
        }
        for (field, value) in [
            ("config_seq", json!(2)),
            ("tools", json!([])),
            ("status", json!("removed")),
        ] {
            let mut source = base.clone();
            source[field] = value;
            invalid.push(source);
        }
        for source in invalid {
            let batch = json!({"mode":"delta","sources":[source]});
            assert!(matches!(
                catalogue_references(&batch, 4),
                Err(StoreError::InconsistentState)
            ));
            assert!(matches!(
                expand_catalogue_references(batch, 4, |_, _, _| panic!(
                    "invalid reference reached row lookup"
                )),
                Err(StoreError::InconsistentState)
            ));
        }
    }

    #[test]
    fn catalogue_reference_reads_only_direct_definition_of_the_same_source() {
        let direct =
            json!({"name":"forge","kind":"mcp","status":"ok","tools":[{"name":"forge.inspect"}]});
        let alias = json!({"name":"other","kind":"mcp","status":"ok","definition_seq":1});
        let definition =
            json!({"mode":"delta","sources":[direct.clone(), alias.clone()]}).to_string();
        let digest = journal::content_digest(&definition);
        let format = journal::JOURNAL_FORMAT_VERSION;
        assert_eq!(
            read_definition_tools(
                "mcp",
                "forge",
                "tools.resolved",
                &definition,
                &digest,
                format
            )
            .unwrap(),
            vec![json!({"name":"forge.inspect"})]
        );
        for (kind, name, row_kind, digest) in [
            ("builtin", "forge", "tools.resolved", digest.as_str()),
            ("mcp", "missing", "tools.resolved", digest.as_str()),
            ("mcp", "other", "tools.resolved", digest.as_str()),
            ("mcp", "forge", "input.received", digest.as_str()),
            ("mcp", "forge", "tools.resolved", "bad-digest"),
        ] {
            assert!(matches!(
                read_definition_tools(kind, name, row_kind, &definition, digest, format),
                Err(StoreError::InconsistentState)
            ));
        }
        let duplicate = json!({"mode":"delta","sources":[direct.clone(), direct]}).to_string();
        assert!(matches!(
            read_definition_tools(
                "mcp",
                "forge",
                "tools.resolved",
                &duplicate,
                &journal::content_digest(&duplicate),
                format
            ),
            Err(StoreError::InconsistentState)
        ));
    }

    #[test]
    fn catalogue_fold_distinguishes_empty_initial_and_replays_changes_in_order() {
        let initial = json!({"mode":"initial","sources":[]});
        let add = json!({"mode":"delta","sources":[
            {"name":"fixture","kind":"mcp","status":"ok","tools":[],"detail":{"discovered":true}},
            {"name":"offline","kind":"mcp","status":"failed","reason":"offline","detail":{"discovered":true}}
        ]});
        let change = json!({"mode":"delta","sources":[
            {"name":"fixture","kind":"mcp","status":"ok","tools":[{"name":"fixture.replacement"}],
                "detail":{"pre_resolved":true}},
            {"name":"offline","kind":"mcp","status":"removed"}
        ]});
        let remove = json!({"mode":"delta","sources":[
            {"name":"fixture","kind":"mcp","status":"removed"}
        ]});
        let mut projection = ToolSourceSummaries::default();
        assert!(!recover_expanded([]).unwrap().is_initialized());
        assert!(matches!(
            recover_expanded([Ok(add.clone())]),
            Err(StoreError::InconsistentState)
        ));
        assert!(matches!(
            recover_expanded([Ok(initial.clone()), Ok(initial.clone())]),
            Err(StoreError::InconsistentState)
        ));
        let rows = [initial, add, change, remove];
        for (index, row) in rows.iter().enumerate() {
            let batch = ToolSourceBatch::decode(row).unwrap();
            projection.apply(&batch, |_| None).unwrap();
            let summary = projection.encode().unwrap();
            let recovered = recover_expanded(rows[..=index].iter().cloned().map(Ok)).unwrap();
            let projected = ToolSourceSummaries::decode(summary.as_deref())
                .unwrap()
                .into_catalogue();
            assert_eq!(projected, recovered);
            let sources = recovered.as_sources().unwrap();
            if index > 0 {
                assert_eq!(recovered.discovered("fixture").unwrap().tools, Some(vec![]));
                assert_eq!(
                    recovered.discovered("offline").unwrap().reason.as_deref(),
                    Some("offline")
                );
            }
            match index {
                0 | 3 => {
                    assert!(sources.is_empty());
                }
                1 => {
                    assert_eq!(sources.len(), 2);
                    assert_eq!(sources["offline"].status, ToolSourceStatus::Failed);
                }
                2 => {
                    assert_eq!(sources.len(), 1);
                    assert_eq!(
                        sources["fixture"].tools,
                        Some(vec![json!({"name":"fixture.replacement"})])
                    );
                }
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn catalogue_batch_rejects_ambiguous_declarations() {
        let removed = json!({"name":"fixture","kind":"mcp","status":"removed"});
        for content in [
            json!({"sources":[]}),
            json!({"mode":"delta","sources":[]}),
            json!({"mode":"initial","sources":[removed.clone()]}),
            json!({"mode":"delta","sources":[removed.clone(), removed]}),
            json!({"mode":"delta","sources":[
                {"name":"fixture","kind":"mcp","status":"removed","tools":[]}
            ]}),
        ] {
            assert!(matches!(
                ToolSourceBatch::decode(&content),
                Err(StoreError::RequestConflict)
            ));
        }
    }
}
