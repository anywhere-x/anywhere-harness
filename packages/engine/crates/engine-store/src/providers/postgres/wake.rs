use std::sync::LazyLock;

use sqlx_core::query_as::query_as;
use sqlx_postgres::{PgConnection, Postgres};

use crate::store::{
    RunnableCursor, RunnablePage, StoreError, WakeLookup, WakeStore, WakeTarget, valid_identifier,
    wake::{MAX_RUNNABLE_AGENTS, RunnableScan, RunnableSeek, RunnableRow, wake_keys},
};

use super::{
    PostgresProvider,
    database::comparison_now,
    delivery_intake::{idle_wake_input, idle_wake_outcome, idle_wake_row},
};

#[cfg(all(test, feature = "database-contract-tests"))]
#[path = "../../../tests/support/pg_statement_counts.rs"]
mod pg_statement_counts;

static PRODUCT_WAKE_TARGET: LazyLock<String> =
    LazyLock::new(|| comparison_query(&wake_template(include_str!("wake_point.sql"))));
static RUNNABLE_AGENTS: LazyLock<String> =
    LazyLock::new(|| comparison_query(&wake_template(include_str!("wake_patrol.sql"))));

fn comparison_query(sql: &str) -> String {
    sql.replace(
        "EXTRACT(EPOCH FROM pg_catalog.statement_timestamp())::double precision",
        comparison_now!("statement_timestamp"),
    )
}

static LEGACY_WAKE_TARGET: LazyLock<String> = LazyLock::new(|| {
    let point = PRODUCT_WAKE_TARGET.replace("$3", "subject.product_id");
    format!(
        "WITH subjects AS MATERIALIZED (
             SELECT product_id FROM view_agent WHERE session_id = $1 AND agent_id = $2
               AND creation_state = 'created' LIMIT 2
         )
         SELECT subject.product_id, target.product_id IS NOT NULL AS runnable
         FROM subjects AS subject
         LEFT JOIN LATERAL ({point}) AS target ON true"
    )
});

static WAKE_TARGETS: LazyLock<String> = LazyLock::new(|| {
    // Each requested key carries its product, so the point lookup is a unique
    // probe of the primary key; LIMIT 1 only caps the LATERAL's output. The
    // lookups that name no product (the lease claim's owner read in lease.rs,
    // `wake_target` above) are served by view_agent_local_identity, which leads
    // with (session_id, agent_id); `postgres_unleased_page_seeks...` below and
    // `postgres_lease_claim_owner_read_uses_the_local_identity_index` in
    // lease.rs lock both plans.
    let point = PRODUCT_WAKE_TARGET.replace(
        "a.session_id = $1 AND a.agent_id = $2 AND a.product_id = $3",
        "a.session_id = requested.session_id AND a.agent_id = requested.agent_id
           AND a.product_id = requested.product_id",
    );
    format!(
        "SELECT target.session_id, target.agent_id, target.product_id, target.idle
         FROM unnest($1::text[], $2::text[], $3::text[]) WITH ORDINALITY
              AS requested(product_id, session_id, agent_id, ordinal)
         CROSS JOIN LATERAL ({point} LIMIT 1) AS target
         ORDER BY requested.ordinal"
    )
});

// The LATERAL point lookup keeps the expired lease range as the driving stream.
macro_rules! expired_page_sql {
    ($seek:literal) => {
        concat!(
            "SELECT l.session_id, l.agent_id, a.product_id, l.expires_at FROM lease AS l
             CROSS JOIN LATERAL (
                 SELECT a.product_id FROM view_agent AS a
                 WHERE a.session_id = l.session_id AND a.agent_id = l.agent_id
                   AND a.product_id = l.product_id
                   AND a.creation_state = 'created'
                   AND ((a.status = 'running' AND a.blocks IS NULL) OR (a.status = 'idle' AND EXISTS (
                       SELECT 1 FROM inbox i WHERE i.session_id = a.session_id AND i.agent_id = a.agent_id
                         AND i.product_id = a.product_id
                         AND ", idle_wake_input!("a.last_outcome"), "
                   )))
                   AND NOT EXISTS (SELECT 1 FROM archive_block b
                                   WHERE b.product_id = a.product_id AND b.session_id = a.session_id)
                 LIMIT 1
             ) AS a
             WHERE l.expires_at <= ", comparison_now!("statement_timestamp"), " ",
            $seek,
            " ORDER BY l.expires_at, l.session_id, l.agent_id, l.product_id LIMIT $1"
        )
    };
}

// The scalar Boolean subqueries keep eligibility checks as point probes while
// the ordered index ranges supply candidates. Flattening these checks into
// joins can rescan the entire lease table on every page.
macro_rules! unleased_page_sql {
    ($remaining:literal, $running_seek:literal, $idle_seek:literal) => {
        concat!(
            "WITH candidates AS MATERIALIZED (
              SELECT session_id, agent_id, product_id FROM (
               (SELECT a.session_id, a.agent_id, a.product_id FROM view_agent AS a
                WHERE a.creation_state = 'created' AND a.status = 'running' AND a.blocks IS NULL ",
            $running_seek,
            " AND NOT (SELECT EXISTS (SELECT 1 FROM archive_block b
                                      WHERE b.product_id = a.product_id AND b.session_id = a.session_id))
                AND NOT (SELECT EXISTS (SELECT 1 FROM lease l
                                        WHERE l.session_id = a.session_id AND l.agent_id = a.agent_id
                                          AND l.product_id = a.product_id))
                ORDER BY a.session_id, a.agent_id, a.product_id LIMIT ", $remaining, ")
               UNION ALL
               (SELECT DISTINCT ON (i.session_id, i.agent_id, i.product_id)
                        i.session_id, i.agent_id, i.product_id
                FROM inbox AS i WHERE ", idle_wake_row!(), " ",
            $idle_seek,
            " AND (SELECT EXISTS (
                    SELECT 1 FROM view_agent AS a WHERE a.session_id = i.session_id AND a.agent_id = i.agent_id
                      AND a.product_id = i.product_id
                      AND a.creation_state = 'created' AND a.status = 'idle'
                      AND ", idle_wake_outcome!("a.last_outcome"), "
                ))
                AND NOT (SELECT EXISTS (SELECT 1 FROM archive_block b
                                        WHERE b.product_id = i.product_id AND b.session_id = i.session_id))
                AND NOT (SELECT EXISTS (SELECT 1 FROM lease l
                                        WHERE l.session_id = i.session_id AND l.agent_id = i.agent_id
                                          AND l.product_id = i.product_id))
                ORDER BY i.session_id, i.agent_id, i.product_id LIMIT ", $remaining, ")
              ) AS eligible ORDER BY session_id, agent_id, product_id LIMIT ", $remaining, "
             )
             SELECT session_id, agent_id, product_id, NULL::double precision AS expires_at FROM candidates
             ORDER BY session_id, agent_id, product_id"
        )
    };
}

// Keep both streams in one statement snapshot, with one database comparison
// clock. A full expired page gives the unleased stream a zero limit, so its
// underlying indexes are not read. The final sort sees at most one page.
macro_rules! mixed_page_sql {
    ($expired_seek:literal) => {
        concat!(
            "WITH expired AS MATERIALIZED (", expired_page_sql!($expired_seek), "),
                  remaining AS (SELECT $1 - count(*) AS n FROM expired)
             SELECT session_id, agent_id, product_id, expires_at FROM expired
             UNION ALL
             SELECT session_id, agent_id, product_id, expires_at FROM (",
                unleased_page_sql!("(SELECT n FROM remaining)", "", ""),
            ") AS unleased
             ORDER BY expires_at NULLS LAST, session_id, agent_id, product_id"
        )
    };
}

const RUNNABLE_FIRST: &str = mixed_page_sql!("");
const RUNNABLE_AFTER_EXPIRED: &str = mixed_page_sql!(
    "AND (l.expires_at, l.session_id, l.agent_id, l.product_id) > ($2, $3, $4, $5)"
);
const UNLEASED_AFTER: &str = unleased_page_sql!(
    "$1",
    "AND (a.session_id, a.agent_id, a.product_id) > ($2, $3, $4)",
    "AND (i.session_id, i.agent_id, i.product_id) > ($2, $3, $4)"
);

type TargetRow = (String, String, String);

impl WakeStore for PostgresProvider {
    async fn wake_targets(
        &self,
        targets: &[WakeLookup<'_>],
    ) -> Result<Vec<WakeTarget>, StoreError> {
        let keys = wake_keys(targets)?;
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let products: Vec<_> = keys
            .iter()
            .map(|lookup| lookup.product_id.to_owned())
            .collect();
        let sessions: Vec<_> = keys
            .iter()
            .map(|lookup| lookup.session_id.to_owned())
            .collect();
        let agents: Vec<_> = keys
            .iter()
            .map(|lookup| lookup.agent_id.to_owned())
            .collect();
        let rows = self.read(move |connection| {
            Box::pin(query_targets(connection, products, sessions, agents))
        })
        .await?;
        // Only scheduler reads publish routing hints. Admission and delivery
        // use the same SQL inside a transaction that can still roll back.
        Ok(rows.into_iter().map(|(session, agent, product, idle)| {
            let target = target((session, agent, product));
            self.starts.note_mixed_wake(&target, idle);
            target
        }).collect())
    }

    async fn runnable_page(
        &self,
        limit: usize,
        after: Option<&RunnableCursor>,
    ) -> Result<RunnablePage, StoreError> {
        let Some(RunnableScan { limit, seek }) = RunnableScan::plan(limit, after) else {
            return Ok(RunnablePage::default());
        };
        self.read(move |connection| Box::pin(read_page(connection, limit, seek)))
            .await
    }

    async fn wake_target(
        &self,
        session_id: &str,
        agent_id: &str,
    ) -> Result<Option<WakeTarget>, StoreError> {
        if ![session_id, agent_id].into_iter().all(valid_identifier) {
            return Err(StoreError::InvalidIdentity);
        }
        let session_id = session_id.to_owned();
        let agent_id = agent_id.to_owned();
        self.read(move |connection| {
            Box::pin(async move { read_wake_target(connection, &session_id, &agent_id).await })
        })
        .await
    }

    async fn runnable_agents(&self, limit: usize) -> Result<Vec<WakeTarget>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let limit = limit.min(MAX_RUNNABLE_AGENTS) as i64;
        self.read(move |connection| {
            Box::pin(async move {
                let rows = query_as::<Postgres, TargetRow>(&RUNNABLE_AGENTS)
                    .bind(limit)
                    .fetch_all(connection)
                    .await
                    .map_err(StoreError::backend)?;
                Ok(rows.into_iter().map(target).collect())
            })
        })
        .await
    }
}

pub(super) async fn read_wake_target(
    connection: &mut PgConnection,
    session_id: &str,
    agent_id: &str,
) -> Result<Option<WakeTarget>, StoreError> {
    let rows = query_as::<Postgres, (String, bool)>(&LEGACY_WAKE_TARGET)
        .bind(session_id)
        .bind(agent_id)
        .fetch_all(connection)
        .await
        .map_err(StoreError::backend)?;
    match rows.as_slice() {
        [(product, true)] => Ok(Some(target((
            session_id.to_owned(),
            agent_id.to_owned(),
            product.clone(),
        )))),
        [] | [(_, false)] => Ok(None),
        _ => Err(StoreError::InvalidIdentity),
    }
}

pub(super) async fn read_product_wake_targets(
    connection: &mut PgConnection,
    products: Vec<String>, sessions: Vec<String>, agents: Vec<String>,
) -> Result<Vec<WakeTarget>, StoreError> {
    let rows = query_targets(connection, products, sessions, agents).await?;
    Ok(rows.into_iter().map(|(session, agent, product, ..)| target((session, agent, product))).collect())
}

async fn query_targets(
    connection: &mut PgConnection,
    products: Vec<String>, sessions: Vec<String>, agents: Vec<String>,
) -> Result<Vec<(String, String, String, bool)>, StoreError> {
    query_as::<Postgres, (String, String, String, bool)>(&WAKE_TARGETS)
        .bind(products)
        .bind(sessions)
        .bind(agents)
        .fetch_all(connection)
        .await
        .map_err(StoreError::backend)
}

pub(super) async fn read_product_wake_target(
    connection: &mut PgConnection,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
) -> Result<Option<WakeTarget>, StoreError> {
    let row = query_as::<Postgres, TargetRow>(&PRODUCT_WAKE_TARGET)
        .bind(session_id)
        .bind(agent_id)
        .bind(product_id)
        .fetch_optional(connection)
        .await
        .map_err(StoreError::backend)?;
    Ok(row.map(target))
}

async fn read_page(
    connection: &mut PgConnection,
    limit: usize,
    seek: RunnableSeek,
) -> Result<RunnablePage, StoreError> {
    let (statement, cursor, expiry) = match seek {
        RunnableSeek::First => (RUNNABLE_FIRST, None, None),
        RunnableSeek::Expired(cursor, at) => (RUNNABLE_AFTER_EXPIRED, Some(cursor), Some(at)),
        RunnableSeek::Unleased(cursor) => (UNLEASED_AFTER, Some(cursor), None),
    };
    let mut query = query_as::<Postgres, RunnableRow>(statement).bind(limit as i64);
    if let Some(at) = expiry {
        query = query.bind(at);
    }
    if let Some(cursor) = cursor {
        query = query
            .bind(cursor.session_id)
            .bind(cursor.agent_id)
            .bind(cursor.product_id);
    }
    let rows = query
        .fetch_all(connection)
        .await
        .map_err(StoreError::backend)?;
    Ok(RunnablePage::from_rows(limit, rows))
}

fn target((session_id, agent_id, product_id): TargetRow) -> WakeTarget {
    WakeTarget {
        session_id,
        agent_id,
        product_id,
    }
}

/// The placeholders a wake `.sql` template carries where the two halves of the
/// idle-wake predicate belong; [`wake_template`] replaces them with the one
/// predicate's text, bound to `a`, the agent alias both templates probe.
const IDLE_WAKE_ROW_PLACEHOLDER: &str = "{idle_wake_row}";
const IDLE_WAKE_OUTCOME_PLACEHOLDER: &str = "{idle_wake_outcome}";

/// Render one wake `.sql` template. A template carries no hand-written copy of
/// the predicate, so the rendered statement cannot drift from the macro the
/// Rust statements are built from.
pub(crate) fn wake_template(sql: &str) -> String {
    sql.replace(IDLE_WAKE_ROW_PLACEHOLDER, idle_wake_row!())
        .replace(IDLE_WAKE_OUTCOME_PLACEHOLDER, idle_wake_outcome!("a.last_outcome"))
}

#[cfg(test)]
mod predicate_tests {
    use super::*;

    /// Each half of the predicate appears exactly `streams` times: once per
    /// idle stream the statement reads, and never through a second spelling.
    fn assert_shared_predicate(name: &str, sql: &str, streams: usize) {
        for (half, text) in [
            ("row", idle_wake_row!()),
            ("outcome", idle_wake_outcome!("a.last_outcome")),
        ] {
            assert_eq!(sql.matches(text).count(), streams, "{name} must carry the idle-wake {half} half {streams}x: {sql}");
        }
        for placeholder in [IDLE_WAKE_ROW_PLACEHOLDER, IDLE_WAKE_OUTCOME_PLACEHOLDER] {
            assert!(!sql.contains(placeholder), "{name} still carries an unrendered placeholder");
        }
        // The kinds and the completed-outcome rule are the predicate; another
        // spelling of either is a hand-written copy.
        for fragment in [
            "kind IN ('user_message', 'subagent_message', 'subagent_result', 'background_process')",
            "= 'completed', true",
        ] {
            assert_eq!(sql.matches(fragment).count(), streams, "{name} spells {fragment:?} outside the shared predicate");
        }
    }

    /// The whole predicate is its two halves joined, and every wake statement
    /// carries both halves through the shared text alone.
    #[test]
    fn every_wake_statement_carries_the_one_idle_wake_predicate() {
        assert_eq!(
            idle_wake_input!("a.last_outcome"),
            format!("{} AND {}", idle_wake_row!(), idle_wake_outcome!("a.last_outcome"))
        );
        for (name, sql, streams) in [
            ("wake_point.sql", PRODUCT_WAKE_TARGET.as_str(), 1),
            ("wake_patrol.sql", RUNNABLE_AGENTS.as_str(), 1),
            ("LEGACY_WAKE_TARGET", LEGACY_WAKE_TARGET.as_str(), 1),
            ("WAKE_TARGETS", WAKE_TARGETS.as_str(), 1),
            // The unleased page has one idle stream.
            ("UNLEASED_AFTER", UNLEASED_AFTER, 1),
            // A mixed page merges the expired-lease stream and the unleased
            // stream, each with its own idle probe.
            ("RUNNABLE_FIRST", RUNNABLE_FIRST, 2),
            ("RUNNABLE_AFTER_EXPIRED", RUNNABLE_AFTER_EXPIRED, 2),
        ] {
            assert_shared_predicate(name, sql, streams);
        }
    }
}

#[cfg(all(test, feature = "database-contract-tests"))]
#[path = "wake_tests.rs"]
mod tests;
