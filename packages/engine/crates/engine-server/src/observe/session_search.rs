use anywhere_engine_store::store::{
    ProductSource, StoreError,
    observe::{ObserveError, ObserveStore, TimelineCoordinate},
};
use regex::RegexBuilder;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashSet;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchRequest {
    session_ids: Vec<String>,
    query: String,
}

pub(super) async fn read(
    store: &impl ObserveStore,
    product: ProductSource<'_>,
    bytes: &[u8],
) -> Result<Value, ObserveError> {
    let SearchRequest { session_ids, query } = super::parse(bytes)?;
    let mut unique = HashSet::new();
    if !(1..=32).contains(&session_ids.len())
        || query.trim().is_empty()
        || query.chars().count() > 128
        || session_ids.iter().any(|id| {
            id.trim().is_empty() || id.bytes().any(|c| c.is_ascii_control()) || !unique.insert(id)
        })
    {
        return Err(ObserveError::InvalidArgument);
    }
    let pattern = RegexBuilder::new(&regex::escape(query.trim()))
        .case_insensitive(true)
        .build()
        .map_err(|_| ObserveError::InvalidArgument)?;
    let mut hits = Vec::new();
    for id in session_ids {
        let start = hits.len();
        let mut generation = None;
        let mut before = TimelineCoordinate {
            seq: i64::MAX,
            idx: i64::MAX,
        };
        const PAGE: u16 = 32;
        loop {
            let (revision, rows) = match store.search_messages(product, &id, before, PAGE).await {
                Err(ObserveError::Store(StoreError::AgentNotFound)) => {
                    hits.truncate(start);
                    break;
                }
                result => result?,
            };
            if generation
                .replace(revision)
                .is_some_and(|prior| prior != revision)
            {
                hits.truncate(start);
                break;
            }
            let last = rows.len() < usize::from(PAGE);
            for row in rows {
                before = row.coordinate;
                let item = row.into_session_item();
                let text = match item["kind"].as_str() {
                    Some("input") => item["input"]["text"].as_str(),
                    Some("assistant_message") => item["text"].as_str(),
                    _ => None,
                };
                let Some(text) = text else { continue };
                let Some(m) = pattern.find(text) else {
                    continue;
                };
                let offset = text[..m.start()].chars().count();
                let length = m.as_str().chars().count();
                let snippet: String = text
                    .chars()
                    .skip(offset.saturating_sub(80))
                    .take(offset.min(80) + length + 80)
                    .collect();
                hits.push(
                    json!({"session_id":id,"item_id":item["item_id"],"run_id":item["run_id"],
                    "kind":item["kind"],"snippet":snippet,"snippet_offset":offset.min(80),"offset":offset,"length":length}),
                );
                if hits.len() == start + 3 {
                    break;
                }
            }
            if last || hits.len() == start + 3 {
                break;
            }
        }
    }
    Ok(json!({"hits":hits}))
}
