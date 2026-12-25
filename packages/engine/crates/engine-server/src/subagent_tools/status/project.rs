use std::collections::BTreeMap;

use anywhere_engine_store::store::{observe::TimelineKind as Kind, subagent_status::{HistoryWindow, Record, StatusData, StatusPage}};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use super::{Error, budget, contract, cursor::Request, redact::Redactor};

pub(super) fn response(
    config: &Map<String, Value>, request: &Request, page: StatusPage, limit: usize,
    open: &impl Fn(&Value) -> Option<Zeroizing<String>>,
) -> Result<Option<String>, Error> {
    let records: Vec<&Record> = match &page.data {
        StatusData::Summary { run, recent, report, .. } => run.iter().chain(recent).chain(report).collect(),
        StatusData::History { run, records, .. } => run.iter().chain(records).collect(),
        StatusData::Item(record) => vec![record],
    };
    let redact = Redactor::new(config, &page.agent.redaction_sources, records.into_iter().map(|row| &row.fields), open);
    match page.data {
        StatusData::Summary { run, recent, report } => {
            let mut output = common(request, run.as_ref(), page.revision, &redact);
            let agent = page.agent;
            let (name, name_cut) = redact.clip(&agent.definition_name, budget("display_name_chars"));
            // BL-30: the child's own name, redacted and bounded; `null` before a name exists.
            let (agent_name, agent_name_cut) = agent.agent_name.as_deref()
                .map(|agent_name| redact.clip(agent_name, budget("display_name_chars")))
                .unwrap_or_default();
            let (title, title_cut) = redact.clip(agent.title.as_deref().unwrap_or_default(), budget("title_chars"));
            let (recent, rec_cut) = recent_steps(recent, &redact);
            output.extend(Map::from_iter([
                ("name".into(), json!(name)), ("agent_name".into(), json!(agent_name)), ("state".into(), json!(agent.state)),
                ("current_run_id".into(), json!(agent.run_id)), ("last_title".into(), json!((!title.is_empty()).then_some(title))),
                ("last_outcome".into(), json!(agent.outcome)), ("suspended".into(), json!(agent.suspended)),
                ("awaiting".into(), json!(agent.awaiting)),
                ("state_truncated".into(), json!(name_cut || agent_name_cut || title_cut)),
                ("recent".into(), json!(recent)),
                ("progress_truncated".into(), json!(rec_cut || agent_name_cut)),
                ("latest_report".into(), json!(report.as_ref().map(|item| preview(item, &redact)))),
            ]));
            let mut output = Value::Object(output);
            while !fits(&output.to_string(), limit) {
                let items = output["recent"].as_array_mut().expect("summary array");
                if items.is_empty() { break; }
                items.remove(0);
                output["progress_truncated"] = json!(true);
            }
            if !fits(&output.to_string(), limit) && !output["latest_report"].is_null() {
                output["latest_report"] = Value::Null;
                output["progress_truncated"] = json!(true);
            }
            let text = output.to_string();
            Ok(fits(&text, limit).then_some(text))
        }
        StatusData::History { run, previous_run, window, records } => {
            history(request, run.as_ref(), page.revision, previous_run, window, &records, &redact, limit)
        }
        StatusData::Item(record) => item(request, &record, page.reset_revision, &redact, limit),
    }
}

fn common(request: &Request, run: Option<&Record>, revision: i64, redact: &Redactor) -> Map<String, Value> {
    Map::from_iter([
        ("agent_id".into(), json!(request.child)), ("view".into(), json!(request.view)),
        ("run_id".into(), json!(run.map(|row| row.run.as_str()))), ("rev".into(), json!(revision)),
        ("run".into(), run.map_or(Value::Null, |row| run_info(row, redact))),
    ])
}

fn run_info(row: &Record, redact: &Redactor) -> Value {
    let mut run = safe_fields(row, redact);
    let (title, title_cut) = redact.clip(text(&row.fields, "title"), budget("title_chars"));
    run["title"] = json!(title);
    let mut cut = title_cut;
    if let Some(reason) = row.fields.get("stop_reason").and_then(Value::as_object) {
        let (message, reason_cut) = redact.clip(text(reason, "text"), budget("summary_chars"));
        run["stop_reason"]["text"] = json!(message);
        cut |= reason_cut;
    }
    run["truncated"] = json!(cut);
    run
}

fn recent_steps(records: Vec<Record>, redact: &Redactor) -> (Vec<Value>, bool) {
    struct Step {
        report: Option<Value>,
        fallback: Value,
        tools: Vec<Value>,
        truncated: bool,
    }
    let mut clipped = records.len() >= budget("recent_rows");
    let mut groups = BTreeMap::new();
    for row in records {
        let Some(step) = row.step else { continue; };
        let group = groups.entry(step).or_insert_with(|| Step {
            report: None, fallback: position(&row), tools: Vec::new(), truncated: false,
        });
        if row.kind == Kind::ModelContent {
            let (summary, cut) = redact.clip(text(&row.fields, "content"), budget("summary_chars"));
            if !summary.is_empty() {
                let mut entry = position(&row);
                entry["summary"] = json!(summary);
                group.report = Some(entry);
            }
            group.truncated |= cut;
        } else if group.tools.len() >= budget("tools_per_round") {
            group.truncated = true;
        } else {
            let (name, cut) = redact.clip(text(&row.fields, "name"), budget("tool_name_chars"));
            let status = match row.kind {
                Kind::ToolProposal => Some("proposed"),
                Kind::ToolDispatch => Some("running"),
                Kind::ApprovalStart => Some("awaiting_approval"),
                Kind::WaitStart => Some("waiting"),
                _ => row.fields.get("outcome").and_then(Value::as_str),
            };
            let (intent, intent_cut) = redact.clip(row.fields.get("arguments").and_then(|arg| arg.get("intent"))
                .and_then(Value::as_str).unwrap_or_default(), budget("tool_intent_chars"));
            let mut tool = json!({"name":name,"status":status,"item_id":row.key});
            if !intent.is_empty() { tool["intent"] = json!(intent); }
            group.truncated |= cut || intent_cut;
            if !name.is_empty() { group.tools.push(tool); }
        }
    }
    let omitted = groups.len().saturating_sub(budget("recent_rounds"));
    clipped |= omitted > 0;
    let recent = groups.into_values().skip(omitted).map(|group| {
        let mut truncated = group.truncated;
        let mut step = group.report.unwrap_or_else(|| {
            let summary = group.tools.iter().map(|tool| {
                let name = tool["name"].as_str().unwrap_or_default();
                tool["status"].as_str().map_or_else(|| name.to_owned(), |status| format!("{name}: {status}"))
            }).collect::<Vec<_>>().join("; ");
            let (summary, cut) = redact.clip(&summary, budget("summary_chars"));
            truncated |= cut;
            let mut fallback = group.fallback;
            fallback["summary"] = json!(summary);
            fallback
        });
        clipped |= truncated;
        step["tools"] = json!(group.tools);
        step["truncated"] = json!(truncated);
        step
    }).collect();
    (recent, clipped)
}

fn history(
    request: &Request, run: Option<&Record>, revision: i64, previous: Option<String>,
    window: Option<HistoryWindow>, records: &[Record], redact: &Redactor, limit: usize,
) -> Result<Option<String>, Error> {
    let mut current = common(request, run, revision, redact);
    current.extend(Map::from_iter([
        ("previous_run_id".into(), json!(previous)), ("background_included".into(), json!(false)),
        ("items".into(), json!([])), ("has_more".into(), json!(false)), ("next_cursor".into(), Value::Null),
    ]));
    let mut current = Value::Object(current);
    if records.is_empty() {
        let text = current.to_string();
        return Ok(fits(&text, limit).then_some(text));
    }
    let window = window.ok_or(Error::Storage)?;
    let mut result = None;
    for (index, row) in records.iter().take(budget("history_items")).enumerate() {
        let more = index + 1 < records.len();
        let token = more.then(|| request.history_token(&row.run, window, row.coordinate).ok_or(Error::Storage)).transpose()?;
        current["items"].as_array_mut().expect("history array").push(preview(row, redact));
        current["has_more"] = json!(more);
        current["next_cursor"] = json!(token);
        let candidate = current.to_string();
        if !fits(&candidate, limit) { break; }
        result = Some(candidate);
    }
    Ok(result)
}

fn item(request: &Request, row: &Record, reset: i64, redact: &Redactor, limit: usize) -> Result<Option<String>, Error> {
    let mut body = safe_fields(row, redact);
    let source = body.get("source_content").cloned().unwrap_or_else(|| contract()["source_content_default"].clone());
    body.sort_all_objects();
    let text = body.to_string();
    let digest = format!("{:x}", Sha256::digest(text.as_bytes()));
    let offset = if let Some(cursor) = &request.segment {
        if cursor.run != row.run || cursor.revision != row.revision || cursor.reset_revision != reset || cursor.digest != digest {
            return Err(Error::Expired);
        }
        cursor.offset
    } else {
        0
    };
    let total = text.chars().count();
    if offset >= total { return Err(Error::Invalid); }
    let (start, _) = text.char_indices().nth(offset).ok_or(Error::Invalid)?;
    let remaining = &text[start..];
    let max = (total - offset).min(budget("item_chunk_chars"));
    let boundaries: Vec<_> = remaining.char_indices().map(|(byte, _)| byte)
        .chain([remaining.len()]).take(max + 1).collect();
    let chunk = |count: usize| -> Result<String, Error> {
        let more = offset + count < total;
        let token = more.then(|| request.item_token(row.revision, reset, &row.run, &row.key, &digest, offset + count)
            .ok_or(Error::Storage)).transpose()?;
        Ok(json!({"agent_id":request.child,"view":"item","run_id":row.run,"item_id":row.key,
            "kind":row.kind.name(),"rev":row.revision,"source_content":source,"encoding":"json",
            "offset":offset,"total_chars":total,"text":&remaining[..boundaries[count]],"has_more":more,"next_cursor":token,
        }).to_string())
    };
    let whole = chunk(max)?;
    if fits(&whole, limit) { return Ok(Some(whole)); }
    let mut result = None;
    let (mut low, mut high) = (1, max);
    while low <= high {
        let middle = low + (high - low) / 2;
        let text = chunk(middle)?;
        if fits(&text, limit) { result = Some(text); low = middle + 1; }
        else { high = middle - 1; }
    }
    Ok(result)
}

fn position(row: &Record) -> Value {
    json!({"item_id":row.key,"kind":row.kind.name(),"run_id":row.run,"step":row.step,
        "seq":row.coordinate.seq,"idx":row.coordinate.idx,"rev":row.revision,"last_seq":row.last_seq,
        "occurred_at":row.occurred_at})
}

fn preview(row: &Record, redact: &Redactor) -> Value {
    let fields = &row.fields;
    let content = match row.kind {
        Kind::Run => text(fields, "title").into(),
        Kind::ModelContent | Kind::InboxMessage => text(fields, "content").into(),
        Kind::UserInput => fields.get("messages").and_then(Value::as_array).into_iter().flatten()
            .filter_map(|item| item.get("content").and_then(Value::as_str)).collect::<Vec<_>>().join("\n"),
        _ => ["name", "outcome"].into_iter().map(|key| text(fields, key)).filter(|value| !value.is_empty())
            .collect::<Vec<_>>().join(": "),
    };
    let (content, cut) = redact.clip(&content, budget("history_preview_chars"));
    let mut result = position(row);
    result["preview"] = json!(content);
    result["truncated"] = json!(cut);
    result
}

fn safe_fields(row: &Record, redact: &Redactor) -> Value {
    let fields = &row.fields;
    let mut out = match row.kind {
        Kind::Run => take(fields, ["title", "started_at", "ended_at", "outcome", "stop_reason", "trigger"]),
        Kind::ModelContent => take(fields, fields_from("message_fields")),
        Kind::InboxMessage => take(fields, ["kind", "source", "title", "content", "request_id"]),
        Kind::UserInput => {
            let mut safe = take(fields, ["kind", "title", "request_id"]);
            let messages = fields.get("messages").and_then(Value::as_array).into_iter().flatten()
                .filter_map(Value::as_object).map(|message| Value::Object(take(message, ["role", "content"]))).collect();
            safe.insert("messages".into(), Value::Array(messages));
            safe
        }
        Kind::ToolProposal | Kind::ToolDispatch | Kind::ToolEnd | Kind::ApprovalStart | Kind::ApprovalEnd | Kind::WaitStart | Kind::WaitEnd => {
            let mut safe = take(fields, fields_from("tool_fields"));
            for key in ["approval_request", "approval_result", "wait_request", "wait_result"] {
                if let Some(block) = fields.get(key).and_then(Value::as_object) {
                    safe.insert(key.into(), Value::Object(take(block, fields_from("block_fields"))));
                }
            }
            if let Some(message) = fields.get("message").and_then(Value::as_object) {
                safe.insert("message".into(), Value::Object(take(message, fields_from("message_fields"))));
                safe.insert("source_content".into(), source_content(message));
            }
            safe
        }
        _ => Map::new(),
    };
    for (field, allowed) in [("trigger", ["kind", "request_id"]), ("stop_reason", ["kind", "text"])] {
        if let Some(value) = out.get(field).and_then(Value::as_object) {
            out.insert(field.into(), Value::Object(take(value, allowed)));
        }
    }
    redact.clean(Value::Object(out))
}

fn source_content(message: &Map<String, Value>) -> Value {
    let mut source = contract()["source_content_default"].clone();
    for note in message.get("system_reminders").and_then(Value::as_array).into_iter().flatten() {
        let Some(kind) = note.get("kind").and_then(Value::as_str) else { continue; };
        let Some(rule) = contract()["result_reminders"].get(kind) else { continue; };
        let allowed = rule["fields"].as_array().into_iter().flatten().filter_map(Value::as_str);
        let fields = note.get("payload").and_then(Value::as_object).map_or_else(Map::new, |value| take(value, allowed));
        if let Some(status) = rule.get("status").and_then(Value::as_str) {
            source["status"] = json!(status);
            if status == "external" { source["reference"] = Value::Object(fields); }
            else { source.as_object_mut().expect("source object").remove("reference"); }
        } else if kind == "file_read_range" {
            source["range"] = Value::Object(fields);
        }
    }
    source
}

fn fields_from(name: &str) -> impl Iterator<Item = &'static str> {
    contract()[name].as_array().expect("contract fields").iter().map(|field| field.as_str().expect("field name"))
}

fn take<'a>(fields: &Map<String, Value>, names: impl IntoIterator<Item = &'a str>) -> Map<String, Value> {
    names.into_iter().filter_map(|key| fields.get(key).map(|value| (key.into(), value.clone()))).collect()
}

fn text<'a>(fields: &'a Map<String, Value>, key: &str) -> &'a str {
    fields.get(key).and_then(Value::as_str).unwrap_or_default()
}

fn fits(text: &str, limit: usize) -> bool { text.chars().take(limit.saturating_add(1)).count() <= limit }
