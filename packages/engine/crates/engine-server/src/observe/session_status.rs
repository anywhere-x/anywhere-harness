//! `POST /sessions/status/read`: the next-generation session status read
//! (`observation.md` § 查状态). One item per requested session, each read from
//! the same authorized snapshot; `result` is `ok` or `not_found` and nothing else.

use anywhere_engine_store::store::{
    ProductSource,
    observe::{ObserveError, ObserveStore, SessionStatusItem},
};
use serde::Deserialize;
use serde_json::{Value, json};

/// `statusReadRequest`: `session_ids` only, an array of non-blank strings,
/// at most `MAX_STATUS_SESSIONS` of them. The bound itself is enforced by the
/// Store (`validated_sessions`, shared with the legacy read), so both reads
/// refuse the same request.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StatusReadRequest {
    session_ids: Vec<String>,
}

pub(super) async fn read(
    store: &impl ObserveStore,
    product: ProductSource<'_>,
    bytes: &[u8],
) -> Result<Value, ObserveError> {
    let StatusReadRequest { session_ids } = super::parse(bytes)?;
    let items = store.session_status_read(product, &session_ids).await?;
    Ok(json!({"items": items.into_iter().map(SessionStatusItem::into_json).collect::<Vec<_>>()}))
}
