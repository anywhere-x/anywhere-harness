//! Public tool declarations carried by a Debug journal row (SV-15).

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::{Fields, StoreError};
use crate::store::tool_sources::{ToolSourceBatch, ToolSourceResolution, ToolSourceStatus};

#[derive(Serialize)]
struct PublicSource {
    name: String,
    kind: String,
    status: ToolSourceStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    tools: Option<Vec<PublicTool>>,
}

#[derive(Deserialize, Serialize)]
struct PublicTool {
    name: String,
    title: String,
    description: String,
    read_only: bool,
    input_schema: Map<String, Value>,
}

pub(super) fn journal_payload(fields: &Fields) -> Result<Fields, StoreError> {
    let batch = ToolSourceBatch::decode(&Value::Object(fields.clone()))
        .map_err(|_| StoreError::InconsistentState)?;
    let sources = batch
        .sources
        .into_iter()
        .map(public_source)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Map::from_iter([
        (
            "mode".into(),
            serde_json::to_value(batch.mode).map_err(|_| StoreError::InconsistentState)?,
        ),
        (
            "sources".into(),
            serde_json::to_value(sources).map_err(|_| StoreError::InconsistentState)?,
        ),
    ]))
}

fn public_source(source: ToolSourceResolution) -> Result<PublicSource, StoreError> {
    let tools = source
        .tools
        .unwrap_or_default()
        .into_iter()
        .map(|tool| {
            let tool: PublicTool =
                serde_json::from_value(tool).map_err(|_| StoreError::InconsistentState)?;
            if tool.name.trim().is_empty() {
                return Err(StoreError::InconsistentState);
            }
            Ok(tool)
        })
        .collect::<Result<_, _>>()?;
    Ok(PublicSource {
        name: source.name,
        kind: source.kind,
        status: source.status,
        tools: (source.status != ToolSourceStatus::Removed).then_some(tools),
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn ordinary_payload_contains_complete_ordered_declarations() {
        let schema = json!({"type":"object","properties":{"password":{"type":"string"}},"required":["password"]});
        let tool = json!({"name":"fixture.ask","title":"Ask","description":"Ask a question","read_only":false,"input_schema":schema});
        let mut private = tool.clone();
        private["annotations"] = json!({"vendor":"fixture-private"});
        private["operation"] = json!("call");
        let data = json!({"mode":"delta","sources":[
            {"name":"fixture","kind":"mcp","status":"ok","tools":[private],"detail":{"opaque":"fixture-private"}},
            {"name":"offline","kind":"mcp","status":"failed","reason":"fixture-private"},
            {"name":"removed","kind":"mcp","status":"removed"}
        ]});
        let result = journal_payload(data.as_object().unwrap()).unwrap();
        assert_eq!(
            Value::Object(result),
            json!({"mode":"delta","sources":[
                {"name":"fixture","kind":"mcp","status":"ok","tools":[tool]},
                {"name":"offline","kind":"mcp","status":"failed","tools":[]},
                {"name":"removed","kind":"mcp","status":"removed"}
            ]})
        );
    }
}
