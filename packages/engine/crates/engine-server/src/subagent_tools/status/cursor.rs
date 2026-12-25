use anywhere_engine_core::{ToolCall, Value as Arg};
use anywhere_engine_store::store::{observe::TimelineCoordinate, subagent_status::{HistoryWindow, StatusQuery}};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::{NAME, budget, contract};

type Scope = (String, String, String, String, String);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct HistoryCursor {
    v: u8,
    scope: Scope,
    pub run: String,
    pub run_card: [i64; 2],
    pub upper: [i64; 2],
    pub after: [i64; 2],
    pub revision: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ItemCursor {
    v: u8,
    scope: Scope,
    pub run: String,
    pub item: String,
    pub revision: i64,
    pub reset_revision: i64,
    pub digest: String,
    pub offset: usize,
}

pub(crate) struct Request {
    pub(crate) child: String,
    pub(super) view: &'static str,
    scope: Scope,
    run: Option<String>,
    item: Option<String>,
    history: Option<HistoryCursor>,
    pub(super) segment: Option<ItemCursor>,
}

impl Request {
    pub fn parse(call: &ToolCall, session: &str, parent: &str) -> Result<Self, &'static str> {
        let default_view = contract()["inputs"]["status"]["properties"]["view"]["default"]
            .as_str().expect("declared default view");
        let view = match call.arguments.get("view") {
            None => default_view,
            Some(Arg::String(text)) => match text.as_str() {
                "summary" => "summary", "history" => "history", "item" => "item",
                _ => return Err(default_view),
            },
            _ => return Err(default_view),
        };
        if !call.argument_error.is_empty() || call.arguments.keys().any(|key| {
            !matches!(key.as_str(), "agent_id" | "view" | "run_id" | "item_id" | "cursor")
        }) {
            return Err(view);
        }
        let string = |key| match call.arguments.get(key) {
            Some(Arg::String(text)) => Ok(Some(text.as_str())),
            None => Ok(None),
            Some(_) => Err(view),
        };
        let child = string("agent_id")?.filter(|id| identifier(id)).ok_or(view)?;
        let run = string("run_id")?;
        let item = string("item_id")?;
        let cursor = string("cursor")?;
        if run.is_some_and(|id| !identifier(id)) || item.is_some_and(|id| !identifier(id))
            || (view == "item") != item.is_some() || (view == "summary" && cursor.is_some())
        {
            return Err(view);
        }
        let scope = (session.into(), parent.into(), child.into(), NAME.into(), view.into());
        let mut request = Self {
            child: child.into(), view, scope,
            run: run.map(str::to_owned), item: item.map(str::to_owned), history: None, segment: None,
        };
        if let Some(token) = cursor {
            match view {
                "history" => {
                    let cursor: HistoryCursor = decode(token).ok_or(view)?;
                    if cursor.v != 1 || cursor.scope != request.scope || !identifier(&cursor.run)
                        || run.is_some_and(|run| run != cursor.run)
                        || cursor.revision < 0 || !valid_coordinate(cursor.run_card)
                        || !valid_coordinate(cursor.upper) || !valid_coordinate(cursor.after)
                        || !(cursor.run_card <= cursor.after && cursor.after < cursor.upper)
                    {
                        return Err(view);
                    }
                    request.history = Some(cursor);
                }
                "item" => {
                    let cursor: ItemCursor = decode(token).ok_or(view)?;
                    if cursor.v != 1 || cursor.scope != request.scope || !identifier(&cursor.run)
                        || run.is_some_and(|run| run != cursor.run) || Some(cursor.item.as_str()) != item
                        || cursor.revision < 0 || cursor.reset_revision < 0 || cursor.offset == 0
                        || cursor.digest.len() != 64 || !cursor.digest.bytes().all(|byte| byte.is_ascii_hexdigit())
                    {
                        return Err(view);
                    }
                    request.segment = Some(cursor);
                }
                _ => return Err(view),
            }
        }
        Ok(request)
    }

    pub fn query(&self) -> StatusQuery {
        match self.view {
            "history" => StatusQuery::History {
                run: self.history.as_ref().map(|cursor| cursor.run.clone()).or_else(|| self.run.clone()),
                window: self.history.as_ref().map(|cursor| HistoryWindow {
                    run_card: coord(cursor.run_card), upper: coord(cursor.upper), after: coord(cursor.after), revision: cursor.revision,
                }),
            },
            "item" => StatusQuery::Item {
                run: self.segment.as_ref().map(|cursor| cursor.run.clone()).or_else(|| self.run.clone()),
                key: self.item.clone().expect("validated item query"),
            },
            _ => StatusQuery::Summary { run: self.run.clone() },
        }
    }

    pub fn history_token(&self, run: &str, window: HistoryWindow, after: TimelineCoordinate) -> Option<String> {
        encode(&HistoryCursor {
            v: 1, scope: self.scope.clone(), run: run.into(), run_card: pair(window.run_card),
            upper: pair(window.upper), after: pair(after), revision: window.revision,
        })
    }

    pub fn item_token(&self, rev: i64, reset: i64, run: &str, item: &str, digest: &str, offset: usize) -> Option<String> {
        encode(&ItemCursor {
            v: 1, scope: self.scope.clone(), run: run.into(), item: item.into(),
            revision: rev, reset_revision: reset, digest: digest.into(), offset,
        })
    }
}

fn identifier(text: &str) -> bool {
    !text.is_empty() && text == text.trim() && !text.bytes().any(|byte| byte.is_ascii_control())
        && !matches!(text, "." | "dummy" | "latest" | "{}" | "null")
}

fn valid_coordinate([seq, idx]: [i64; 2]) -> bool { seq > 0 && idx >= 0 }
fn coord([seq, idx]: [i64; 2]) -> TimelineCoordinate { TimelineCoordinate { seq, idx } }
fn pair(coord: TimelineCoordinate) -> [i64; 2] { [coord.seq, coord.idx] }

fn decode<T: DeserializeOwned>(token: &str) -> Option<T> {
    if token.is_empty() || token.len() > budget("cursor_chars") { return None; }
    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(token).ok()?).ok()
}

fn encode(cursor: &impl Serialize) -> Option<String> {
    let token = URL_SAFE_NO_PAD.encode(serde_json::to_vec(cursor).ok()?);
    (token.len() <= budget("cursor_chars")).then_some(token)
}
