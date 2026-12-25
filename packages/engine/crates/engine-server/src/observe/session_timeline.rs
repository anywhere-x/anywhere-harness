use anywhere_engine_store::store::{
    ProductSource, StoreError,
    observe::{
        DEFAULT_TIMELINE_RUNS, ObserveError, ObserveStore, SessionHistoryRead,
        SessionObservationTarget, Timeline, TimelineEntry,
    },
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::realtime::{HistoryCursor, SessionCursor};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TimelineRequest {
    session_id: String,
    #[serde(default, deserialize_with = "supplied")]
    agent_id: Option<String>,
    #[serde(default, deserialize_with = "supplied")]
    limit: Option<usize>,
    #[serde(default, deserialize_with = "supplied")]
    expand_recent: Option<usize>,
    #[serde(default, deserialize_with = "supplied")]
    before: Option<String>,
    #[serde(default, deserialize_with = "supplied")]
    run_id: Option<String>,
}

fn supplied<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

pub(super) async fn read(
    store: &impl ObserveStore,
    product: ProductSource<'_>,
    bytes: &[u8],
) -> Result<Value, ObserveError> {
    let TimelineRequest { session_id, agent_id, limit, expand_recent, before, run_id } = super::parse(bytes)?;
    if expand_recent.is_some_and(|count| count > 100)
        || (expand_recent.is_some() && (before.is_some() || run_id.is_some()))
    {
        return Err(ObserveError::InvalidArgument);
    }
    let target = SessionObservationTarget { session_id: &session_id, agent_id: agent_id.as_deref() };
    if let Some(run_id) = run_id {
        if limit.is_some() || before.is_some() || run_id.trim().is_empty() {
            return Err(ObserveError::InvalidArgument);
        }
        let detail = store.session_observation_run(product, target, &run_id).await?;
        let Timeline::Run { run, items, .. } = detail else {
            return Err(StoreError::InconsistentState.into());
        };
        return Ok(json!({
            "run": run.into_session_item(),
            "items": items.into_iter().map(TimelineEntry::into_session_item).collect::<Vec<_>>(),
        }));
    }
    let before = before.as_deref().map(|cursor| {
        HistoryCursor::parse(cursor, product.product_id, &session_id).ok_or(ObserveError::InvalidArgument)
    }).transpose()?;
    let result = store.session_observation_history(
        product, target, limit.unwrap_or(DEFAULT_TIMELINE_RUNS), expand_recent.unwrap_or_default(),
        before.as_ref().map(HistoryCursor::as_store),
    ).await?;
    let SessionHistoryRead::Page { page, target_agent_id, watermark } = result else {
        return Ok(json!({"reset": {"reason": "history_changed"}}));
    };
    let items = page.items.into_iter().flat_map(TimelineEntry::into_session_items).collect::<Vec<_>>();
    let before = page.before.map(|coordinate| {
        HistoryCursor::encode(product.product_id, &session_id, &target_agent_id, watermark.timeline_reset_rev, coordinate)
    });
    if let Some(mut opening) = page.opening {
        super::usage::agent(&mut opening.agent).await;
        let observation_cursor = SessionCursor::encode(product.product_id, &session_id, &target_agent_id, watermark);
        let subagents_after = opening.subagents_after.take().map(|cursor| {
            super::session_subagents::encode(product.product_id, &session_id, &cursor)
        });
        Ok(json!({
            "snapshot": opening.into_snapshot(&session_id),
            "items": items,
            "before": before,
            "subagents_after": subagents_after,
            "observation_cursor": observation_cursor,
            "complete_run_ids": page.complete_run_ids,
        }))
    } else {
        Ok(json!({"items": items, "before": before}))
    }
}
