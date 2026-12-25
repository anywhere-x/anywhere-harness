use anywhere_engine_store::store::observe::{ObservationWatermark, SessionHistoryCursor, TimelineCoordinate};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

use super::valid_revision;

/// Opaque to the caller. Scope is verified against the authenticated request,
/// and the position is verified against the committed watermark before use.
pub(crate) struct SessionCursor {
    scope: String,
    pub(super) generation: i64,
    pub(super) revision: i64,
}

impl SessionCursor {
    pub(crate) fn encode(product_id: &str, session_id: &str, agent_id: &str, watermark: ObservationWatermark) -> String {
        let scope = scope(product_id, session_id, agent_id);
        let generation = watermark.timeline_reset_rev;
        let revision = watermark.revision;
        format!("obs2.{scope}.{generation}.{revision}")
    }

    pub(super) fn parse(raw: &str, product_id: &str, session_id: &str, agent_id: &str) -> Option<Self> {
        let mut components = raw.split('.');
        if components.next()? != "obs2" {
            return None;
        }
        let expected = scope(product_id, session_id, agent_id);
        if components.next()? != expected {
            return None;
        }
        let generation = parse_revision(components.next()?)?;
        let revision = parse_revision(components.next()?)?;
        if generation > revision || components.next().is_some() {
            return None;
        }
        Some(Self { scope: expected, generation, revision })
    }

    pub(super) fn at(&self, revision: i64) -> String {
        format!("obs2.{}.{}.{revision}", self.scope, self.generation)
    }
}

pub(crate) struct HistoryCursor {
    agent_id: String,
    generation: i64,
    before: TimelineCoordinate,
}

impl HistoryCursor {
    pub(crate) fn encode(
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        generation: i64,
        before: TimelineCoordinate,
    ) -> String {
        let scope = scope(product_id, session_id, agent_id);
        format!("hist1.{scope}.{generation}.{}.{}", before.seq, before.idx)
    }

    pub(crate) fn parse(raw: &str, product_id: &str, session_id: &str) -> Option<Self> {
        let mut parts = raw.split('.');
        if parts.next()? != "hist1" {
            return None;
        }
        let encoded_scope = URL_SAFE_NO_PAD.decode(parts.next()?).ok()?;
        let (product, session, agent_id): (String, String, String) =
            serde_json::from_slice(&encoded_scope).ok()?;
        if product != product_id || session != session_id {
            return None;
        }
        let generation = parse_revision(parts.next()?)?;
        let seq: i64 = parts.next()?.parse().ok()?;
        let idx: i64 = parts.next()?.parse().ok()?;
        if seq < 0 || idx < 0 || parts.next().is_some() {
            return None;
        }
        Some(Self { agent_id, generation, before: TimelineCoordinate { seq, idx } })
    }

    pub(crate) fn as_store(&self) -> SessionHistoryCursor<'_> {
        SessionHistoryCursor {
            agent_id: &self.agent_id,
            timeline_reset_rev: self.generation,
            before: self.before,
        }
    }
}

fn scope(product_id: &str, session_id: &str, agent_id: &str) -> String {
    let bytes = serde_json::to_vec(&(product_id, session_id, agent_id))
        .expect("the scope contains three strings");
    URL_SAFE_NO_PAD.encode(bytes)
}

fn parse_revision(raw: &str) -> Option<i64> {
    if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let revision = raw.parse().ok()?;
    valid_revision(revision).then_some(revision)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursors_round_trip_and_bind_the_product_session_and_agent() {
        let initial = SessionCursor::encode("product-a", "session-a", "agent-a", ObservationWatermark {
            revision: 7,
            timeline_reset_rev: 5,
        });
        let cursor = SessionCursor::parse(&initial, "product-a", "session-a", "agent-a").unwrap();
        assert!(SessionCursor::parse(&initial, "product-a", "session-a", "agent-b").is_none());
        assert_eq!(cursor.generation, 5);
        assert_eq!(cursor.revision, 7);
        assert_eq!(cursor.at(7), initial);
        assert!(SessionCursor::parse(&initial, "product-b", "session-a", "agent-a").is_none());
        assert!(SessionCursor::parse(&initial, "product-a", "session-b", "agent-a").is_none());
        assert!(SessionCursor::parse(&cursor.at(4), "product-a", "session-a", "agent-a").is_none());
        assert!(SessionCursor::parse(&cursor.at(i64::MAX), "product-a", "session-a", "agent-a").is_none());
    }
}
