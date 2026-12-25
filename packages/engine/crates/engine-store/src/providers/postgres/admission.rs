use std::sync::Arc;

use serde_json::{Map, Value};
use sqlx_core::{
    from_row::FromRow,
    query::query,
    query_as::{QueryAs, query_as},
    query_scalar::query_scalar,
};
use sqlx_postgres::{PgArguments, PgConnection, PgRow, Postgres};

use crate::store::{
    InboxReceipt, MessageAdmission,
    NewSession, PendingMessagePreflight, PreparedUserMessage, ProductSource, ReceiptVersions,
    ScheduledAdmission, ScheduledAdmissionStore,
    SessionAdmission, StoreError,
    admission::{
        AdmitMessage, CreateSession, CreateSessionWithBackground, CreationBackground,
        PendingMessage, VerifiedProduct,
        replay::{ConfigFact, verify_consumed}, verify_pending_identity,
    },
    journal::{JOURNAL_FORMAT_VERSION, fresh_session_id},
};

use super::{PostgresProvider, wake::read_product_wake_target};

/// Source-key namespace of next-generation product inputs. Distinct from the
/// legacy `rq-` identity; the format itself is declared by `inbox.input_format`.
const PENDING_SOURCE_PREFIX: &str = "product-input:";

impl CreateSessionWithBackground for PostgresProvider {
    /// Next-generation creation (`POST /sessions/create`).
    ///
    /// One fenced transaction: find the session whose OWN creation fact answers
    /// to this request number (hot, or archived with its payload), compare
    /// content and replay or conflict; otherwise this is a new request and a
    /// fresh random ID is allocated here, fenced against every purge marker
    /// before anything is written.
    async fn create_session_current(
        &self,
        request: NewSession<'_>,
        background: CreationBackground,
    ) -> Result<SessionAdmission, StoreError> {
        let request = CreateSession::current(request, background)?;
        let fence = creation_fence(&request);
        let (product_id, request_id) = (request.product.id.clone(), request.request_id.clone());
        self.write_creation(
            &fence,
            // The session this request currently names, in either storage. The
            // creation fence orders writers of the request; the session lock
            // orders this retry against an archive or restore of the named
            // session, which locks by session ID. Without it a retry that waited
            // on a hot row the archive was deleting would see the archived table
            // as of its statement snapshot and create a second session.
            move |connection| {
                Box::pin(async move {
                    let named: Option<String> = query_scalar(
                        "SELECT session_id FROM view_agent
                         WHERE product_id = $1 AND parent_agent_id IS NULL AND creation_state = 'created'
                           AND sha256(replace(creation_request_id, E'\\\\', E'\\\\\\\\')::bytea)
                               = sha256(replace($2::text, E'\\\\', E'\\\\\\\\')::bytea)
                           AND creation_request_id = $2
                         UNION ALL
                         SELECT session_id FROM archive_block
                         WHERE product_id = $1 AND payload IS NOT NULL
                           AND sha256(replace(creation_request_id, E'\\\\', E'\\\\\\\\')::bytea)
                               = sha256(replace($2::text, E'\\\\', E'\\\\\\\\')::bytea)
                           AND creation_request_id = $2
                         LIMIT 1",
                    )
                    .bind(&product_id)
                    .bind(&request_id)
                    .fetch_optional(&mut *connection)
                    .await
                    .map_err(StoreError::backend)?;
                    Ok(named)
                })
            },
            move |connection| Box::pin(create_current_session(connection, request)),
        )
        .await
    }
}

/// The fence every writer of one next-generation creation request takes.
/// Scoped by product, since request numbers are isolated per product; the
/// U+0001 separator keeps adjacent (product, request) pairs from sharing a name.
fn creation_fence(request: &CreateSession) -> String {
    format!("{}\u{1}{}", request.product.id, request.request_id)
}

// One statement reads both tables at the same committed position, including
// when a concurrent transaction archives or restores the session in between.
// The product row is shared for the whole transaction (FOR SHARE), so a
// revocation cannot commit between the scope check and the write; expiry is
// checked after the lock. The digest index narrows each candidate; the
// complete request bytes from the row confirm it. Only the main agent's block
// carries a locator, so the archived branch never needs a parent check.
//
// The digest key is `sha256(replace(x, '\', '\\')::bytea)`: PostgreSQL casts
// `text` to `bytea` by parsing bytea input syntax, so a lone backslash would
// be invalid input and `\x41` / `\101` would both decode to `A`. Doubling every
// backslash first makes the parse byte-faithful. `schema.sql` builds the two
// locator indexes on this same expression, and `initialize_schema` checks the
// live indexes against a benchmark index by deparsing both on the same server.
const LOCATE_CREATION: &str = with_product!(
    ", hot AS MATERIALIZED (
        SELECT session_id, creation_content_digest
        FROM view_agent
        WHERE product_id = $1 AND parent_agent_id IS NULL AND creation_state = 'created'
          AND sha256(replace(creation_request_id, E'\\\\', E'\\\\\\\\')::bytea)
              = sha256(replace($5::text, E'\\\\', E'\\\\\\\\')::bytea)
          AND creation_request_id = $5
          AND (SELECT allowed FROM auth)
        FOR NO KEY UPDATE
    ), archived AS MATERIALIZED (
        SELECT session_id, creation_content_digest
        FROM archive_block
        WHERE product_id = $1 AND payload IS NOT NULL
          AND sha256(replace(creation_request_id, E'\\\\', E'\\\\\\\\')::bytea)
              = sha256(replace($5::text, E'\\\\', E'\\\\\\\\')::bytea)
          AND creation_request_id = $5
    )
    SELECT auth.allowed,
           (SELECT session_id FROM hot),
           (SELECT session_id FROM archived),
           (SELECT creation_content_digest FROM hot),
           (SELECT creation_content_digest FROM archived)
    FROM auth"
);

/// A fresh random ID, fenced in this write transaction against every ID that
/// is already taken, including the purge markers that outlive deleted sessions
/// (AR-05). The loop terminates in practice on the first draw; a draw that
/// hits an existing row is simply redrawn, never merged.
pub(super) async fn fresh_unmarked_session_id(connection: &mut PgConnection) -> Result<String, StoreError> {
    loop {
        let candidate = fresh_session_id()?;
        let taken: bool = query_scalar(
            "SELECT EXISTS (SELECT 1 FROM archive_block WHERE session_id = $1)
                 OR EXISTS (SELECT 1 FROM view_agent WHERE session_id = $1)",
        )
        .bind(&candidate)
        .fetch_one(&mut *connection)
        .await
        .map_err(StoreError::backend)?;
        if !taken {
            return Ok(candidate);
        }
    }
}

async fn create_current_session(
    connection: &mut PgConnection,
    request: CreateSession,
) -> Result<SessionAdmission, StoreError> {
    type Probe = (bool, Option<String>, Option<String>, Option<Vec<u8>>, Option<Vec<u8>>);
    let (allowed, hot_session, archived_session, hot_digest, archived_digest): Probe =
        product_query(LOCATE_CREATION, &request.product)
            .bind(&request.request_id)
            .fetch_one(&mut *connection)
            .await
            .map_err(StoreError::backend)?;
    if !allowed {
        return Err(StoreError::UnverifiedProduct);
    }
    let located = match (hot_session, archived_session) {
        (Some(session), None) => Some((session, hot_digest)),
        (None, Some(session)) => Some((session, archived_digest)),
        (None, None) => None,
        (Some(_), Some(_)) => return Err(StoreError::InconsistentState),
    };
    if let Some((session, digest)) = located {
        request.fact.verify_request_digest(&request.agent_id, request.metadata.as_deref(), digest.as_deref())?;
        return Ok(SessionAdmission::AlreadyExists(session));
    }
    let session_id = fresh_unmarked_session_id(connection).await?;
    let request = request.with_id(session_id);
    commit_current_creation(connection, &request).await?;
    Ok(SessionAdmission::Created(request.session_id))
}

async fn commit_current_creation(
    connection: &mut PgConnection,
    request: &CreateSession,
) -> Result<(), StoreError> {
    commit_creation_facts(connection, request).await?;
    let changed = query(
        "UPDATE view_agent SET creation_request_id = $2, creation_content_digest = $5
         WHERE session_id = $1 AND agent_id = $3 AND parent_agent_id IS NULL AND product_id = $4",
    )
    .bind(&request.session_id)
    .bind(&request.request_id)
    .bind(&request.agent_id)
    .bind(&request.product.id)
    .bind(request.fact.request_digest(&request.agent_id, request.metadata.as_deref()).as_slice())
    .execute(connection)
    .await
    .map_err(StoreError::backend)?;
    if changed.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

impl ScheduledAdmissionStore for PostgresProvider {
    async fn pending_message_preflight(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        request_id: &str,
    ) -> Result<PendingMessagePreflight, StoreError> {
        let product = verify_pending_identity(product, session_id, request_id)?;
        let session_id = session_id.to_owned();
        let request_id = request_id.to_owned();
        self.read_snapshot(move |conn| Box::pin(async move {
            let (agent_id, _) = locate_pending_target(conn, &product, &session_id, false).await?;
            if pending_by_request_id(conn, &session_id, &agent_id, &request_id, &product.id)
                .await?.is_some()
            {
                return Ok(PendingMessagePreflight::Pending);
            }
            let config: Option<String> = query_scalar::<Postgres, _>(
                "SELECT config FROM view_agent WHERE product_id = $1 AND session_id = $2 AND agent_id = $3",
            )
            .bind(&product.id)
            .bind(&session_id)
            .bind(&agent_id)
            .fetch_one(conn)
            .await
            .map_err(StoreError::backend)?;
            Ok(PendingMessagePreflight::Ready {
                agent_id,
                config: decode_effective_config(config.as_deref())?,
            })
        })).await
    }

    async fn admit_scheduled_user_message(
        &self,
        request: PreparedUserMessage<'_>,
        images: &[crate::store::NormalizedImage],
        pre_default_context: Option<crate::store::PreDefaultContext>,
        compaction: Option<bool>,
    ) -> Result<ScheduledAdmission, StoreError> {
        let prepared = AdmitMessage::scheduled(request, images, pre_default_context, compaction)?;
        self.send_prepared(prepared).await
    }

    async fn submit_pending_message_with_images(
        &self,
        request: PreparedUserMessage<'_>,
        images: &[crate::store::NormalizedImage],
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        let prepared = PendingMessage::try_from(request)?.with_images(images)?;
        self.submit_prepared_pending(prepared).await
    }

    async fn submit_pending_config_update(
        &self,
        request: PreparedUserMessage<'_>,
        patch: bool,
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        self.submit_prepared_pending(PendingMessage::update(request, patch)?).await
    }

    async fn submit_pending_compaction(
        &self,
        request: PreparedUserMessage<'_>,
        config: crate::store::PendingCompactionConfig<'_>,
        instruction: Option<&str>,
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        let prepared = PendingMessage::compaction(request, config, instruction)?;
        self.submit_prepared_pending(prepared).await
    }

    async fn submit_pending_inherited_config_with_images(
        &self,
        request: PreparedUserMessage<'_>,
        images: &[crate::store::NormalizedImage],
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        let prepared = PendingMessage::inherited(request)?.with_images(images)?;
        self.submit_prepared_pending(prepared).await
    }

    async fn submit_pending_config_patch_with_images(
        &self,
        request: PreparedUserMessage<'_>,
        patch: &Map<String, Value>,
        images: &[crate::store::NormalizedImage],
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        let prepared = PendingMessage::patch(request, patch)?.with_images(images)?;
        self.submit_prepared_pending(prepared).await
    }
}

impl PostgresProvider {
    async fn submit_prepared_pending(
        &self,
        prepared: PendingMessage,
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        // Keep both transaction paths off callers' stacks, including callers
        // that join several admissions in one Tokio task.
        Box::pin(async move {
            let deadline = self.write_deadline()?;
            let prepared = Arc::new(prepared);
            if let Some(ticket) = self.admissions.admission(&prepared, usize::MAX)
                && let Some(receipt) = Box::pin(self.write_group(ticket, deadline, |conn, members| {
                    Box::pin(submit_group(conn, members))
                })).await?
            {
                return Ok(receipt);
            }
            let prepared = Arc::unwrap_or_clone(prepared);
            let session_id = prepared.session_id.clone();
            // This caller now runs its own single-session transaction. It is the leader
            // of a single-member batch, whether it queued alone or its group released it.
                        crate::bench_sql::note_solo_batch(crate::bench_sql::BatchQueue::Start);
            let checkout = self.checkout_write(deadline).await?;
            self.write_on_checkout(&[&session_id], checkout, deadline, move |connection| {
                Box::pin(submit_pending(connection, prepared))
            }).await
        }).await
    }

    pub(super) async fn send_prepared(
        &self,
        request: AdmitMessage,
    ) -> Result<ScheduledAdmission, StoreError> {
        let session_id = request.session_id.clone();
        self.write(Some(&session_id), move |connection| {
            Box::pin(admit_message(connection, request))
        })
        .await
    }
}

// FOR SHARE allows concurrent admission for the same product, but excludes a
// revocation UPDATE or DELETE until commit. CASE checks expiry after the lock.
macro_rules! with_product {
    ($rest:literal) => {
        concat!(
            "WITH auth AS MATERIALIZED (
                 SELECT CASE WHEN EXISTS (
                     SELECT 1 FROM products WHERE id = $1 AND status = 'enabled'
                       AND product_auth_version = $2 AND product_key_version = $3
                     FOR SHARE
                 ) THEN EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision < $4
                   ELSE FALSE END AS allowed
             )",
            $rest
        )
    };
}

pub(super) use with_product;

const INSERT_CREATION: &str = "WITH created AS (
    INSERT INTO journal (session_id, agent_id, seq, type, source_key, occurred_at,
                         format_version, content, content_digest, product_id)
    VALUES ($1, $2, 1, 'session.created', $3, EXTRACT(EPOCH FROM pg_catalog.clock_timestamp()), $4, $5, $6, $7)
    RETURNING session_id, agent_id
)
INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                        metadata, folded_through, journal_head, rev, agent_rev, inbox_rev)
SELECT session_id, agent_id, $7, 'created', 'idle', $8, 1, 1, 1, 1, 0 FROM created";

// Archive may mute a pending input. Wake is mutable execution intent and does
// not participate in the identity or receipt of the original request.
const CHECK_MESSAGE: &str = with_product!(
    ", target AS MATERIALIZED (
        SELECT product_id, parent_agent_id IS NOT NULL AS subagent, rev
        FROM view_agent
        WHERE session_id = $5 AND agent_id = $6 AND creation_state = 'created'
          AND product_id = $1
          AND (SELECT allowed FROM auth)
        FOR NO KEY UPDATE
    )
    SELECT auth.allowed, COALESCE(a.product_id, (
               SELECT other.product_id FROM view_agent other
               WHERE other.session_id = $5 AND other.agent_id = $6
                 AND other.creation_state = 'created' LIMIT 1)), a.subagent,
           EXISTS (SELECT 1 FROM archive_block WHERE session_id = $5 AND product_id = $1),
           CASE WHEN i.kind = 'user_message' AND i.title = $8 AND i.body = $9
             AND i.request_id = $10 AND i.source_principal = $11
             AND i.metadata IS NOT DISTINCT FROM $12
             AND i.attachments COLLATE \"C\" IS NOT DISTINCT FROM $13
             AND i.compaction_intent = $14 AND i.into_model_input = $15
             THEN i.config END,
           i.arrival, r.received_at,
           j.seq, j.type, j.content, j.content_digest, j.format_version, a.rev
    FROM auth
    LEFT JOIN target AS a ON TRUE
    LEFT JOIN inbox AS i ON i.session_id = $5 AND i.agent_id = $6 AND i.source_key = $7
      AND i.product_id = a.product_id AND NOT a.subagent
    LEFT JOIN inbox_receipt AS r ON r.arrival = i.arrival
    LEFT JOIN journal AS j ON i.arrival IS NULL AND a.product_id = $1 AND NOT a.subagent
      AND j.session_id = $5 AND j.agent_id = $6 AND j.source_key = $7 AND j.product_id = a.product_id AND NOT j.imported"
);

const INSERT_MESSAGE: &str = "WITH inserted AS (
    INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake,
                       config, request_id, source_principal, metadata, attachments,
                       compaction_intent, into_model_input, input_format, product_id)
    VALUES ($1, $2, $3, 'user_message', $4, $5, TRUE, $6, $7, $8, $9, $11, $12, $13, $14, $15)
    RETURNING arrival, session_id, agent_id, product_id
), receipt AS (
    INSERT INTO inbox_receipt (arrival, received_at)
    SELECT arrival, EXTRACT(EPOCH FROM pg_catalog.clock_timestamp()) FROM inserted
    RETURNING arrival, received_at
), revised AS (
    UPDATE view_agent AS a SET rev = a.rev + 1, agent_rev = a.rev + 1, inbox_rev = a.rev + 1,
        last_input_at = CASE WHEN a.parent_agent_id IS NULL AND $14 NOT IN (5, 6)
            THEN greatest(a.last_input_at, r.received_at) ELSE a.last_input_at END
    FROM inserted AS i JOIN receipt AS r USING (arrival)
    WHERE a.session_id = i.session_id AND a.agent_id = i.agent_id
      AND a.product_id = i.product_id AND a.rev = $10
    RETURNING $10::bigint AS previous, a.rev AS committed
)
SELECT receipt.arrival, receipt.received_at, revised.previous, revised.committed
FROM receipt CROSS JOIN revised";

// The main agent of a session, addressed by session only. Same gates and
// snapshot as CHECK_MESSAGE: the product row is shared (FOR SHARE) so a
// revocation cannot commit in between, and the main row is locked FOR NO KEY
// UPDATE so a concurrent admission for the same agent waits on it.
macro_rules! pending_target {
    ($auth:literal, $lock:literal) => {
        concat!($auth,
            ", main_agent AS MATERIALIZED (
        SELECT agent_id, product_id, rev
        FROM view_agent
        WHERE session_id = $5 AND parent_agent_id IS NULL AND creation_state = 'created'
          AND product_id = $1
          AND (SELECT allowed FROM auth)
        ", $lock, "
    )
    SELECT auth.allowed,
           (SELECT bool_or(payload IS NOT NULL) FROM archive_block WHERE session_id = $5 AND product_id = $1),
           a.agent_id, COALESCE(a.product_id, (
               SELECT other.product_id FROM view_agent other WHERE other.session_id = $5
                 AND other.parent_agent_id IS NULL AND other.creation_state = 'created' LIMIT 1)), a.rev
    FROM auth
    LEFT JOIN main_agent AS a ON TRUE")
    };
}
const CHECK_PENDING_TARGET: &str = pending_target!(
    "WITH auth AS MATERIALIZED (
        SELECT CASE WHEN EXISTS (
            SELECT 1 FROM products WHERE id = $1 AND status = 'enabled'
              AND product_auth_version = $2 AND product_key_version = $3 FOR SHARE
        ) THEN EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision < $4
          ELSE FALSE END AS allowed
    )",
    "FOR NO KEY UPDATE"
);
const READ_PENDING_TARGET: &str = pending_target!(
    "WITH auth AS MATERIALIZED (
        SELECT EXISTS (
            SELECT 1 FROM products WHERE id = $1 AND status = 'enabled'
              AND product_auth_version = $2 AND product_key_version = $3
              AND EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision < $4
        ) AS allowed
    )",
    ""
);

// Only a pending external product input deduplicates. Rows in the internal
// format are never matched: they carry their own producer identity. The
// digest index narrows the lookup to one point; the complete request bytes
// from the row confirm it. Internal rows (format 1) have no product request
// identity, so the format predicate keeps them out of a match.
const PENDING_BY_REQUEST_ID: &str = "SELECT i.arrival, r.received_at
    FROM inbox AS i
    JOIN inbox_receipt AS r ON r.arrival = i.arrival
    WHERE i.session_id = $1 AND i.agent_id = $2 AND i.request_id = $3 AND i.kind = 'user_message'
      AND i.product_id = $4 AND i.request_digest = $5 AND i.input_format IN (2, 3, 4, 5, 6)
    ORDER BY i.arrival
    LIMIT 1";

pub(super) fn product_query<'q, T>(
    sql: &'q str,
    product: &'q VerifiedProduct,
) -> QueryAs<'q, Postgres, T, PgArguments>
where
    T: for<'r> FromRow<'r, PgRow>,
{
    query_as(sql)
        .bind(&product.id)
        .bind(product.auth_version)
        .bind(product.key_version)
        .bind(product.expires_at)
}

async fn commit_creation_facts(
    connection: &mut PgConnection,
    request: &CreateSession,
) -> Result<(), StoreError> {
    let inserted = query(INSERT_CREATION)
        .bind(&request.session_id)
        .bind(&request.agent_id)
        .bind(&request.source_key)
        .bind(JOURNAL_FORMAT_VERSION)
        .bind(&request.fact.content)
        .bind(&request.fact.digest)
        .bind(&request.product.id)
        .bind(request.metadata.as_deref())
        .execute(&mut *connection)
        .await
        .map_err(StoreError::backend)?;
    if inserted.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    let messages = request.fact.messages();
    if !messages.is_empty() {
        let raw = messages.iter().map(|message| message.get()).collect::<Vec<_>>();
        let inserted = query(
            "INSERT INTO view_context (session_id, agent_id, seq, idx, entry_key, last_seq, message, product_id)
             SELECT $1, $2, 1, ord - 1, 'ctx:1:' || (ord - 1), 1, message, $4
             FROM unnest($3::text[]) WITH ORDINALITY AS background(message, ord)",
        )
        .bind(&request.session_id)
        .bind(&request.agent_id)
        .bind(raw)
        .bind(&request.product.id)
        .execute(connection)
        .await
        .map_err(StoreError::backend)?;
        if inserted.rows_affected() != messages.len() as u64 {
            return Err(StoreError::InconsistentState);
        }
    }
    Ok(())
}

async fn admit_message(
    connection: &mut PgConnection,
    request: AdmitMessage,
) -> Result<ScheduledAdmission, StoreError> {
    type MessageProbe = (
        bool,
        Option<String>,
        Option<bool>,
        bool,
        Option<String>,
        Option<i64>,
        Option<f64>,
        Option<i64>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<i64>,
        Option<i64>,
    );
    let (
        allowed,
        owner,
        subagent,
        archived,
        recorded,
        arrival,
        received_at,
        seq,
        kind,
        content,
        digest,
        format,
        previous,
    ): MessageProbe = product_query(CHECK_MESSAGE, &request.product)
        .bind(&request.session_id)
        .bind(&request.agent_id)
        .bind(&request.source_key)
        .bind(request.title.as_bytes())
        .bind(request.body.as_bytes())
        .bind(&request.request_id)
        .bind(&request.provenance)
        .bind(request.metadata.as_deref())
        .bind(request.attachments.as_deref())
        .bind(request.compaction_intent)
        .bind(request.into_model_input)
        .fetch_one(&mut *connection)
        .await
        .map_err(StoreError::backend)?;
    if !allowed {
        return Err(StoreError::UnverifiedProduct);
    }
    if owner.ok_or(StoreError::AgentNotFound)? != request.product.id {
        return Err(StoreError::Forbidden);
    }
    if subagent.ok_or(StoreError::InconsistentState)? {
        return Err(StoreError::TargetIsSubagent);
    }
    if archived {
        return Err(StoreError::SessionArchived);
    }
    if let Some(arrival) = arrival {
        if !request.matches_pending_config(recorded.as_deref())? {
            return Err(StoreError::RequestConflict);
        }
        return Ok(ScheduledAdmission {
            admission: MessageAdmission::AlreadyDelivered(InboxReceipt {
                arrival,
                received_at: received_at.ok_or(StoreError::InconsistentState)?,
            }),
            wake: None,
            projection: None,
        });
    }
    if let Some(seq) = seq {
        let fact = ConfigFact {
            seq: super::run::unsigned(seq)?,
            kind: kind.ok_or(StoreError::InconsistentState)?,
            content: content.ok_or(StoreError::InconsistentState)?,
            digest: digest.ok_or(StoreError::InconsistentState)?,
            format: format.ok_or(StoreError::InconsistentState)?,
        };
        let prior = config_history(connection, &request.product.id, &request.session_id, &request.agent_id, seq).await?;
        let received_at = verify_consumed(&request, &fact, || Ok(prior))?;
        return Ok(ScheduledAdmission {
            admission: MessageAdmission::AlreadyConsumed { received_at },
            wake: None,
            projection: None,
        });
    }
    let previous = previous.ok_or(StoreError::InconsistentState)?;
    let (arrival, received_at, previous, committed) =
        query_as::<Postgres, (i64, f64, i64, i64)>(INSERT_MESSAGE)
            .bind(&request.session_id)
            .bind(&request.agent_id)
            .bind(&request.source_key)
            .bind(request.title.as_bytes())
            .bind(request.body.as_bytes())
            .bind(&request.config)
            .bind(&request.request_id)
            .bind(&request.provenance)
            .bind(request.metadata.as_deref())
            .bind(previous)
            .bind(request.attachments.as_deref())
            .bind(request.compaction_intent)
            .bind(request.into_model_input)
            .bind(request.input_format)
            .bind(&request.product.id)
            .fetch_optional(&mut *connection)
            .await
            .map_err(StoreError::backend)?
            .ok_or(StoreError::InconsistentState)?;
    let projection = ReceiptVersions::new(previous, committed)?;
    let wake = read_product_wake_target(connection, &request.product.id, &request.session_id, &request.agent_id).await?;
    Ok(ScheduledAdmission {
        admission: MessageAdmission::Delivered(InboxReceipt {
            arrival,
            received_at,
        }),
        wake,
        projection: Some(projection),
    })
}

// SK-03. The fast path admits fresh inputs only. A pending retry, archived
// session or rejected credential falls back before writing any of the group.
// With the product locked once, the earliest expiry gates the entire group.
async fn submit_group(
    connection: &mut PgConnection,
    members: &[crate::store::start_queue::Member<Arc<PendingMessage>>],
) -> Result<Vec<(String, ScheduledAdmission)>, StoreError> {
    let mut product = members[0].request.product.clone();
    for member in members {
        let source = &member.request.product;
        if source.id != product.id || source.auth_version != product.auth_version
            || source.key_version != product.key_version || member.cancelled()
        {
            return Err(StoreError::RequestConflict);
        }
        product.expires_at = product.expires_at.min(source.expires_at);
    }
    let sessions: Vec<_> = members.iter().map(|m| m.request.session_id.clone()).collect();
    let heads: Vec<(i64, String, i64)> = product_query(with_product!(
        " SELECT k.pos, a.agent_id, a.rev
          FROM unnest($5::text[], $6::text[], $7::bytea[]) WITH ORDINALITY k(sid, request, digest, pos)
          JOIN view_agent a ON a.product_id=$1 AND a.session_id=k.sid
            AND a.parent_agent_id IS NULL AND a.creation_state='created'
          WHERE (SELECT allowed FROM auth)
            AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id=k.sid AND product_id=$1)
            AND NOT EXISTS (SELECT 1 FROM inbox i WHERE i.product_id=$1 AND i.session_id=k.sid
                AND i.agent_id=a.agent_id AND i.request_digest=k.digest AND i.request_id=k.request
                AND i.kind='user_message' AND i.input_format IN (2,3,4,5,6))
          ORDER BY k.pos FOR NO KEY UPDATE OF a"), &product)
        .bind(&sessions)
        .bind(members.iter().map(|m| m.request.request_id.as_str()).collect::<Vec<_>>())
        .bind(members.iter().map(|m| crate::store::observe::input_result::key(&m.request.request_id).to_vec()).collect::<Vec<_>>())
        .fetch_all(&mut *connection).await.map_err(StoreError::backend)?;
    if heads.len() != members.len() || heads.iter().enumerate().any(|(i, h)| h.0 != i as i64 + 1) {
        return Err(StoreError::RequestConflict);
    }
    let messages = members.iter().zip(&heads).map(|(member, (_, agent, _))| {
        Ok(AdmitMessage::pending(agent.clone(), fresh_pending_source_key()?, (*member.request).clone()))
    }).collect::<Result<Vec<_>, StoreError>>()?;
    let agents: Vec<_> = messages.iter().map(|m| m.agent_id.clone()).collect();
    let rows: Vec<(i64, i64, f64, i64)> = query_as(
        "WITH supplied AS MATERIALIZED (
            SELECT * FROM unnest($2::text[], $3::text[], $4::text[], $5::bytea[], $6::bytea[],
                $7::text[], $8::text[], $9::text[], $10::text[], $11::text[], $12::boolean[],
                $13::boolean[], $14::bigint[], $15::bigint[]) WITH ORDINALITY
                AS k(sid, aid, source, title, body, config, request, principal, metadata, attachments,
                     compaction, into_model, format, previous, pos)
         ), inserted AS (
            INSERT INTO inbox (session_id,agent_id,source_key,kind,title,body,wake,config,request_id,
                source_principal,metadata,attachments,compaction_intent,into_model_input,input_format,product_id)
            SELECT sid,aid,source,'user_message',title,body,true,config,request,principal,metadata,
                attachments,compaction,into_model,format,$1 FROM supplied
            RETURNING session_id,agent_id,arrival
         ), receipt AS (
            INSERT INTO inbox_receipt (arrival,received_at)
            SELECT arrival,EXTRACT(EPOCH FROM pg_catalog.clock_timestamp()) FROM inserted
            RETURNING arrival,received_at
         ), revised AS (
            UPDATE view_agent a SET rev=a.rev+1, agent_rev=a.rev+1, inbox_rev=a.rev+1,
                last_input_at=CASE WHEN k.format NOT IN (5,6) THEN greatest(a.last_input_at,r.received_at)
                    ELSE a.last_input_at END
            FROM supplied k JOIN inserted i ON i.session_id=k.sid AND i.agent_id=k.aid
                 JOIN receipt r ON r.arrival=i.arrival
            WHERE a.product_id=$1 AND a.session_id=k.sid AND a.agent_id=k.aid AND a.rev=k.previous
            RETURNING k.pos, r.arrival, r.received_at, a.rev
         ) SELECT * FROM revised ORDER BY pos")
        .bind(&product.id).bind(&sessions).bind(&agents)
        .bind(messages.iter().map(|m| m.source_key.as_str()).collect::<Vec<_>>())
        .bind(messages.iter().map(|m| m.title.as_bytes()).collect::<Vec<_>>())
        .bind(messages.iter().map(|m| m.body.as_bytes()).collect::<Vec<_>>())
        .bind(messages.iter().map(|m| m.config.as_str()).collect::<Vec<_>>())
        .bind(messages.iter().map(|m| m.request_id.as_str()).collect::<Vec<_>>())
        .bind(messages.iter().map(|m| m.provenance.as_str()).collect::<Vec<_>>())
        .bind(messages.iter().map(|m| m.metadata.as_deref()).collect::<Vec<_>>())
        .bind(messages.iter().map(|m| m.attachments.as_deref()).collect::<Vec<_>>())
        .bind(messages.iter().map(|m| m.compaction_intent).collect::<Vec<_>>())
        .bind(messages.iter().map(|m| m.into_model_input).collect::<Vec<_>>())
        .bind(messages.iter().map(|m| m.input_format).collect::<Vec<_>>())
        .bind(heads.iter().map(|h| h.2).collect::<Vec<_>>())
        .fetch_all(&mut *connection).await.map_err(StoreError::backend)?;
    if rows.len() != messages.len() {
        return Err(StoreError::InconsistentState);
    }
    let wakes = super::wake::read_product_wake_targets(
        connection, vec![product.id; messages.len()], sessions, agents,
    ).await?;
    let mut wakes = wakes.into_iter().peekable();
    let mut receipts = Vec::with_capacity(rows.len());
    for ((message, (pos, _, previous)), (slot, arrival, received_at, committed)) in
        messages.into_iter().zip(heads).zip(rows)
    {
        if slot != pos { return Err(StoreError::InconsistentState); }
        let wake = wakes.next_if(|wake| wake.product_id == message.product.id
            && wake.session_id == message.session_id && wake.agent_id == message.agent_id);
        receipts.push((message.agent_id, ScheduledAdmission {
            admission: MessageAdmission::Delivered(InboxReceipt { arrival, received_at }),
            wake,
            projection: Some(ReceiptVersions::new(previous, committed)?),
        }));
    }
    if wakes.next().is_some() { return Err(StoreError::InconsistentState); }
    Ok(receipts)
}

/// Next-generation product input (`POST /sessions/inputs/submit`). The main
/// agent is located, authorized and scheduled inside one write transaction, so
/// `request.agent_id` is never consulted. The request identity only matches a
/// *pending* next-generation row; once read or withdrawn the same
/// `request_id` admits again as a new delivery with its own stable source key.
pub(super) async fn submit_pending(
    connection: &mut PgConnection,
    request: PendingMessage,
) -> Result<(String, ScheduledAdmission), StoreError> {
    let (agent_id, previous) = locate_pending_target(connection, &request.product, &request.session_id, true).await?;
    if let Some(receipt) = pending_by_request_id(
        connection,
        &request.session_id,
        &agent_id,
        &request.request_id,
        &request.product.id,
    )
    .await?
    {
        return Ok((
            agent_id,
            ScheduledAdmission {
                admission: MessageAdmission::AlreadyDelivered(receipt),
                wake: None,
                projection: None,
            },
        ));
    }
    let message = AdmitMessage::pending(agent_id, fresh_pending_source_key()?, request);
    let agent_id = message.agent_id.clone();
    let (arrival, received_at, previous, committed) =
        query_as::<Postgres, (i64, f64, i64, i64)>(INSERT_MESSAGE)
            .bind(&message.session_id)
            .bind(&message.agent_id)
            .bind(&message.source_key)
            .bind(message.title.as_bytes())
            .bind(message.body.as_bytes())
            .bind(&message.config)
            .bind(&message.request_id)
            .bind(&message.provenance)
            .bind(message.metadata.as_deref())
            .bind(previous)
            .bind(message.attachments.as_deref())
            .bind(message.compaction_intent)
            .bind(message.into_model_input)
            .bind(message.input_format)
            .bind(&message.product.id)
            .fetch_optional(&mut *connection)
            .await
            .map_err(StoreError::backend)?
            .ok_or(StoreError::InconsistentState)?;
    let projection = ReceiptVersions::new(previous, committed)?;
    let wake = read_product_wake_target(connection, &message.product.id, &message.session_id, &agent_id).await?;
    Ok((
        agent_id,
        ScheduledAdmission {
            admission: MessageAdmission::Delivered(InboxReceipt { arrival, received_at }),
            wake,
            projection: Some(projection),
        },
    ))
}

async fn locate_pending_target(
    connection: &mut PgConnection,
    product: &VerifiedProduct,
    session_id: &str,
    for_write: bool,
) -> Result<(String, i64), StoreError> {
    let sql = if for_write { CHECK_PENDING_TARGET } else { READ_PENDING_TARGET };
    let (allowed, retained, agent_id, owner, previous): (
        bool,
        Option<bool>,
        Option<String>,
        Option<String>,
        Option<i64>,
    ) = product_query(sql, product)
        .bind(session_id)
        .fetch_one(connection)
        .await
        .map_err(StoreError::backend)?;
    if !allowed {
        return Err(StoreError::UnverifiedProduct);
    }
    if let Some(retained) = retained {
        return Err(if retained { StoreError::SessionArchived } else { StoreError::AgentNotFound });
    }
    if owner.as_deref().ok_or(StoreError::AgentNotFound)? != product.id {
        return Err(StoreError::Forbidden);
    }
    let agent_id = agent_id.ok_or(StoreError::AgentNotFound)?;
    let previous = previous.ok_or(StoreError::InconsistentState)?;
    Ok((agent_id, previous))
}

/// The oldest pending external product input carrying `request_id`.
async fn pending_by_request_id(
    connection: &mut PgConnection,
    session_id: &str,
    agent_id: &str,
    request_id: &str,
    product_id: &str,
) -> Result<Option<InboxReceipt>, StoreError> {
    Ok(query_as::<Postgres, (i64, f64)>(PENDING_BY_REQUEST_ID)
        .bind(session_id)
        .bind(agent_id)
        .bind(request_id)
        .bind(product_id)
        .bind(crate::store::observe::input_result::key(request_id).as_slice())
        .fetch_optional(connection)
        .await
        .map_err(StoreError::backend)?
        .map(|(arrival, received_at)| InboxReceipt { arrival, received_at }))
}

/// A fresh source key for one real next-generation delivery.
///
/// Every admitted input gets its own random 128-bit identity in a namespace
/// separate from the legacy `rq-` request identity. The product's `request_id`
/// is kept verbatim in its own column and never becomes a source key, so a
/// re-submission after a read or withdrawal can never collide on
/// `journal_source_key`. Uniqueness is enforced by the inbox and journal
/// indexes; a collision is practically impossible and surfaces as a backend
/// error rather than a silent merge.
fn fresh_pending_source_key() -> Result<String, StoreError> {
    let mut nonce = [0u8; 16];
    getrandom::fill(&mut nonce).map_err(StoreError::backend)?;
    let mut key = String::with_capacity(PENDING_SOURCE_PREFIX.len() + 32);
    key.push_str(PENDING_SOURCE_PREFIX);
    for byte in nonce {
        use std::fmt::Write as _;
        write!(key, "{byte:02x}").expect("formatting into a string is infallible");
    }
    Ok(key)
}

fn decode_effective_config(config: Option<&str>) -> Result<Option<Map<String, Value>>, StoreError> {
    config
        .map(serde_json::from_str)
        .transpose()
        .map_err(|_| StoreError::InconsistentState)
}

pub(super) async fn config_history(
    connection: &mut PgConnection,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    before: i64,
) -> Result<Vec<ConfigFact>, StoreError> {
    type HistoryRow = (i64, String, String, String, i64);
    query_as::<Postgres, HistoryRow>(
        "SELECT seq, type, content, content_digest, format_version FROM journal
         WHERE session_id = $1 AND agent_id = $2 AND seq < $3 AND product_id = $4
           AND type IN ('session.created', 'input.received', 'tool.ended', 'session.rewound')
         ORDER BY seq",
    )
    .bind(session_id)
    .bind(agent_id)
    .bind(before)
    .bind(product_id)
    .fetch_all(connection)
    .await
    .map_err(StoreError::backend)?
    .into_iter()
    .map(|(seq, kind, content, digest, format)| {
        Ok(ConfigFact {
            seq: super::run::unsigned(seq)?,
            kind,
            content,
            digest,
            format,
        })
    })
    .collect()
}
