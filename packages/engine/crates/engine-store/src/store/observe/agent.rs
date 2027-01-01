//! One agent projection for committed reads, openings and write receipts.

use super::{
    AgentSnapshot, AgentSummary, ContextUsageSummary, ModelSummary, ObserveError,
    PermissionSummary, StoreError, raw_fields, selected_fields,
};
use serde_json::Value;

fn str_field<'a>(fields: &'a super::Fields, name: &str) -> Option<&'a str> {
    fields.get(name).and_then(Value::as_str)
}

/// The public model summary of a catalogue entry, from its Runtime-facing fields.
fn model_summary(model: &super::Fields) -> Option<ModelSummary> {
    Some(ModelSummary {
        id: str_field(model, "id").map(str::to_owned),
        name: str_field(model, "name")?.to_owned(),
        provider: str_field(model, "provider")?.to_owned(),
        thinking_level: str_field(model, "thinking_level").map(str::to_owned),
    })
}

/// The dispatched tool call ids of an agent row, oldest first: the calls whose
/// dispatch is open (no end recorded). Shared by `snapshot` and the opening.
pub(crate) fn open_tool_ids(raw: Option<&str>) -> Result<Vec<String>, ObserveError> {
    let mut dispatched = Vec::new();
    if let Some(open_tools) = raw {
        let tools: Vec<Value> =
            serde_json::from_str(open_tools).map_err(|_| StoreError::InconsistentState)?;
        for tool in tools {
            if let Some(seq) = tool.get("dispatched").and_then(Value::as_u64)
                && tool.get("ended").is_some_and(Value::is_null)
            {
                let call = tool
                    .get("call_id")
                    .and_then(Value::as_str)
                    .ok_or(StoreError::InconsistentState)?;
                dispatched.push((seq, call.to_owned()));
            }
        }
    }
    dispatched.sort_unstable_by_key(|(seq, _)| *seq);
    Ok(dispatched.into_iter().map(|(_, id)| id).collect())
}

/// Everything the agent document is built from, already decoded. The committed
/// read fills it from one authorized row; a committing transaction fills it from
/// the fence and its own plan, so both produce the document the same way.
pub(crate) struct AgentParts<'a> {
    pub(crate) model_metrics: Option<&'a str>,
    pub(crate) agent_id: &'a str,
    pub(crate) summary: AgentSummary,
    pub(crate) last_input_at: Option<f64>,
    pub(crate) step: i64,
    pub(crate) tool_call_ids: Vec<String>,
    pub(crate) tool_sources: Option<&'a str>,
    pub(crate) inherited_subagents: Option<&'a str>,
    pub(crate) config_request_id: Option<&'a str>,
    pub(crate) config: Option<&'a str>,
    pub(crate) context_used: Option<u64>,
}

impl AgentParts<'_> {
    pub(crate) fn document(self) -> Result<AgentSnapshot, ObserveError> {
        let config = self
            .config
            .map(raw_fields)
            .transpose()?
            .unwrap_or_default();
        let config_section = |key, keys: &[&str]| {
            config
                .get(key)
                .and_then(|value| raw_fields(value.get()).ok())
                .map(|fields| selected_fields(&fields, keys))
        };
        let catalog = crate::store::observe::catalog_observation_config(&config)?;
        let model = match catalog.as_ref() {
            Some(config) => config
                .get("model")
                .and_then(Value::as_object)
                .and_then(model_summary),
            None => config_section("model", &["id", "name", "provider", "thinking_level"])
                .and_then(|model| model_summary(&model)),
        };
        let permission = config_section("permission", &["preset", "name", "presence", "attitude"])
            .and_then(|p| {
                Some(PermissionSummary {
                    preset: str_field(&p, "preset").map(str::to_owned),
                    name: str_field(&p, "name").map(str::to_owned),
                    presence: str_field(&p, "presence")?.to_owned(),
                    attitude: str_field(&p, "attitude")?.to_owned(),
                })
            });
        let context_usage =
            ContextUsageSummary::from_config(&config, catalog.as_ref(), self.context_used);
        Ok(AgentSnapshot {
            model_metrics: crate::store::model_metrics::ModelMetrics::read(self.model_metrics)?,
            agent_id: self.agent_id.to_owned(),
            last_activity_at: self
                .summary
                .started_at
                .into_iter()
                .chain(self.last_input_at)
                .reduce(f64::max),
            summary: self.summary,
            step: self.step,
            tool_call_ids: self.tool_call_ids,
            tool_sources: crate::store::tool_sources::ToolSourceSummaries::decode(
                self.tool_sources,
            )?
            .into_list(),
            inherited_subagents: crate::store::rewind_fork::InheritedSubagent::decode(
                self.inherited_subagents,
            )?,
            config_request_id: self.config_request_id.map(str::to_owned),
            model,
            permission,
            workspace: crate::store::observe::WorkspaceSummary::from_config(&config),
            context_usage,
        })
    }
}
