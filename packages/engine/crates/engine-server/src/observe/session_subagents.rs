use anywhere_engine_store::store::{
    ProductSource,
    observe::{DEFAULT_SUBAGENT_PAGE, ObserveError, ObserveStore, SubagentPageCursor},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    session_id: String,
    after: Option<String>,
    limit: Option<usize>,
}

pub(super) async fn read(
    store: &impl ObserveStore,
    product: ProductSource<'_>,
    bytes: &[u8],
) -> Result<Value, ObserveError> {
    let Request { session_id, after, limit } = super::parse(bytes)?;
    let after = after.as_deref().map(|cursor| decode(cursor, product.product_id, &session_id)).transpose()?;
    let page = store.session_subagents(product, &session_id, limit.unwrap_or(DEFAULT_SUBAGENT_PAGE), after).await?;
    let Some(page) = page else {
        return Ok(json!({"reset": {"reason": "history_changed"}}));
    };
    let after = page.after.map(|cursor| encode(product.product_id, &session_id, &cursor));
    let items = page.items.into_iter().map(|row| row.into_json()).collect::<Vec<_>>();
    Ok(json!({"items": items, "after": after}))
}

pub(super) fn encode(product: &str, session: &str, cursor: &SubagentPageCursor) -> String {
    let position = serde_json::to_vec(&(
        product, session, &cursor.parent_agent_id, cursor.generation, &cursor.after_agent_id,
    )).expect("subagent cursor contains strings and an integer");
    format!("sub1.{}", URL_SAFE_NO_PAD.encode(position))
}

fn decode(raw: &str, product: &str, session: &str) -> Result<SubagentPageCursor, ObserveError> {
    let raw = raw.strip_prefix("sub1.").ok_or(ObserveError::InvalidArgument)?;
    let position = URL_SAFE_NO_PAD.decode(raw).map_err(|_| ObserveError::InvalidArgument)?;
    let (owner, session_id, parent_agent_id, generation, after_agent_id): (String, String, String, i64, String) =
        serde_json::from_slice(&position).map_err(|_| ObserveError::InvalidArgument)?;
    if owner != product || session_id != session {
        return Err(ObserveError::InvalidArgument);
    }
    Ok(SubagentPageCursor { parent_agent_id, generation, after_agent_id })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subagent_page_cursor_is_scoped_to_product_and_session() {
        let cursor = SubagentPageCursor {
            parent_agent_id: "main".into(), generation: 7, after_agent_id: "child.中".into(),
        };
        let encoded = encode("product", "session", &cursor);
        let decoded = decode(&encoded, "product", "session").unwrap();
        assert_eq!(decoded.parent_agent_id, cursor.parent_agent_id);
        assert_eq!(decoded.generation, cursor.generation);
        assert_eq!(decoded.after_agent_id, cursor.after_agent_id);
        assert!(decode(&encoded, "other", "session").is_err());
        assert!(decode(&encoded, "product", "other").is_err());
    }
}
