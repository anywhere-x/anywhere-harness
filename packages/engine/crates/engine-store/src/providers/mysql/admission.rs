use std::sync::Arc;

use serde_json::{Map, Value};
use sqlx_core::{
    executor::Executor, query::query, query_as::query_as, query_scalar::query_scalar,
    raw_sql::raw_sql, row::Row,
};
use sqlx_mysql::{MySqlConnection, MySqlRow};

use crate::store::{
    InboxReceipt, MessageAdmission,
    NewSession, PendingMessagePreflight, PreparedUserMessage, ProductSource, ReceiptVersions,
    ScheduledAdmission, ScheduledAdmissionStore,
    SessionAdmission, StoreError, WakeTarget,
    admission::{
        AdmitMessage, CreateSession, CreateSessionWithBackground, CreationBackground,
        MessageCheck, PendingMessage, VerifiedProduct, is_config_update,
        verify_pending_identity,
    },
    journal::JOURNAL_FORMAT_VERSION,
};

use super::{
    database::{MysqlProvider, WriteStage, backend, db_now},
    replay,
    wake,
};

#[path = "pending_batch.rs"]
mod pending_batch;
pub(super) use pending_batch::write_pending_group;

/// Source-key namespace of next-generation product inputs. Distinct from the
/// legacy `rq-` identity; the format itself is declared by `inbox.input_format`.
const PENDING_SOURCE_PREFIX: &str = "product-input:";

macro_rules! product_predicate {
    () => {
        concat!(
            " WHERE p.id = ? AND p.status = 'enabled'
                AND p.product_auth_version = ? AND p.product_key_version = ?
                AND ",
            $crate::providers::mysql::database::db_now!(),
            " < ?"
        )
    };
}
pub(super) use product_predicate;

// Gate all reads of pending and consumed payloads behind the same scope. The
// write variants take a product share lock. NOWAIT keeps its clock check fresh.
macro_rules! message_lookup {
    ($columns:expr, $journal_condition:literal, $extra_join:literal, $lock:literal) => {
        concat!(
            "SELECT a.agent_id IS NOT NULL OR EXISTS (
                        SELECT 1 FROM view_agent AS other WHERE other.session_id = target.session_id
                        AND other.agent_id = target.agent_id AND other.creation_state = 'created'
                    ) AS has_target,
                    a.agent_id IS NOT NULL AS owned, a.parent_agent_id IS NOT NULL AS subagent,
                    s.archived, ", $columns,
            " FROM products AS p
             CROSS JOIN (SELECT ? AS archive_session_id, ? AS session_id, ? AS agent_id) AS target
             LEFT JOIN view_agent AS a ON a.product_id = p.id AND a.session_id = target.session_id
                AND a.agent_id = target.agent_id AND a.creation_state = 'created'
             JOIN LATERAL (SELECT EXISTS (
                 SELECT 1 FROM archive_block WHERE product_id = p.id AND session_id = target.archive_session_id
             ) AS archived) AS s ON TRUE
             LEFT JOIN inbox AS i FORCE INDEX (inbox_source)
                ON NOT s.archived AND a.product_id = p.id AND a.parent_agent_id IS NULL
                AND i.product_id = a.product_id AND i.session_id = a.session_id AND i.agent_id = a.agent_id AND ",
            super::run_facts::journal_source_matches!(i, "?"), "
             LEFT JOIN journal AS j FORCE INDEX (journal_source_key)
                ON NOT s.archived AND a.product_id = p.id AND a.parent_agent_id IS NULL
                AND j.product_id = a.product_id AND j.session_id = a.session_id AND j.agent_id = a.agent_id AND ",
            super::run_facts::journal_source_matches!(j, "?"), " ",
            $journal_condition, $extra_join, super::admission::product_predicate!(), $lock
        )
    };
}


impl CreateSessionWithBackground for MysqlProvider {
    /// Next-generation creation (`POST /sessions/create`).
    ///
    /// The session ID is a fresh random identity for every real creation; the
    /// request number is matched only against a session's own creation fact.
    /// A session that still exists (hot, or archived with its payload) answers
    /// the request again with the same ID; one that is permanently deleted no
    /// longer matches, so the same request creates a new session with a new ID
    /// while the old ID stays fenced by its purge marker.
    async fn create_session_current(
        &self,
        request: NewSession<'_>,
        background: CreationBackground,
    ) -> Result<SessionAdmission, StoreError> {
        let request = CreateSession::current(request, background)?;
        let mut stage = WriteStage::default();
        let result = self.bounded(async {
            // Writers of one creation request serialize on its own name, since
            // the session ID is not known until the transaction has located (or
            // allocated) it. The locator's UNIQUE key is the final arbiter.
            let fence = creation_fence(&request);
            let mut conn = self.begin_creation(&fence).await?;
            let result = match locate_creation(&mut conn, &request).await? {
                CreationSlot::Existing(session_id, digest) => {
                    request.fact.verify_request_digest(&request.agent_id, request.metadata.as_deref(), digest.as_deref())?;
                    Ok(SessionAdmission::AlreadyExists(session_id))
                }
                CreationSlot::Fresh(session_id) => {
                    let request = request.with_id(session_id);
                    insert_creation(&mut conn, &request).await?;
                    Ok(SessionAdmission::Created(request.session_id))
                }
            };
            // Only a real creation writes; a replay or a refusal of conflicting
            // content leaves nothing to commit-classify.
            let has_writes = matches!(&result, Ok(SessionAdmission::Created(_)));
            stage.commit(conn, has_writes).await?;
            result
        })
        .await;
        stage.classify(result)
    }
}

/// The fence every writer of one next-generation creation request takes. Scoped
/// by product, since request numbers are isolated per product and the lock name
/// itself is scoped by database.
fn creation_fence(request: &CreateSession) -> String {
    // Length prefixes keep adjacent (product, request) pairs from sharing a name.
    format!("{}\u{1}{}", request.product.id, request.request_id)
}

enum CreationSlot {
    Existing(String, Option<Vec<u8>>),
    Fresh(String),
}

/// Under the request fence, authorize the product and locate either durable
/// receipt in one snapshot. A candidate must also be absent from purge markers.
async fn locate_creation(
    conn: &mut MySqlConnection,
    request: &CreateSession,
) -> Result<CreationSlot, StoreError> {
    let candidate = crate::store::journal::fresh_session_id()?;
    type Located = (Option<String>, Option<Vec<u8>>, Option<String>, Option<Vec<u8>>, bool);
    let (hot, hot_digest, archived, archive_digest, taken): Located = query_as(concat!(
        "SELECT a.session_id COLLATE utf8mb4_0900_ai_ci, a.creation_content_digest,
                b.session_id COLLATE utf8mb4_0900_ai_ci, b.creation_content_digest,
                (EXISTS (SELECT 1 FROM archive_block WHERE product_id = p.id AND session_id = ?)
                 OR EXISTS (SELECT 1 FROM view_agent WHERE product_id = p.id AND session_id = ?))
         FROM products AS p
         LEFT JOIN view_agent AS a FORCE INDEX (view_agent_creation_request)
           ON a.creation_product = p.id AND a.creation_request_digest = UNHEX(SHA2(CAST(? AS BINARY), 256))
          AND CAST(a.creation_request_id AS BINARY) = CAST(? AS BINARY)
          AND a.parent_agent_id IS NULL AND a.creation_state = 'created'
         LEFT JOIN archive_block AS b FORCE INDEX (archive_block_creation_request)
           ON b.creation_product = p.id AND b.creation_request_digest = UNHEX(SHA2(CAST(? AS BINARY), 256))
          AND CAST(b.creation_request_id AS BINARY) = CAST(? AS BINARY) AND b.payload IS NOT NULL",
        product_predicate!(),
        " FOR SHARE OF p NOWAIT"
    ))
    .bind(&candidate).bind(&candidate)
    .bind(&request.request_id).bind(&request.request_id)
    .bind(&request.request_id).bind(&request.request_id)
    .bind(&request.product.id)
    .bind(request.product.auth_version)
    .bind(request.product.key_version)
    .bind(request.product.expires_at)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?
    .ok_or(StoreError::UnverifiedProduct)?;
    match (hot, archived) {
        (Some(_), Some(_)) => Err(StoreError::InconsistentState),
        (Some(id), None) => Ok(CreationSlot::Existing(id, hot_digest)),
        (None, Some(id)) => Ok(CreationSlot::Existing(id, archive_digest)),
        (None, None) if taken => fresh_unmarked_session_id(conn, &request.product.id).await.map(CreationSlot::Fresh),
        (None, None) => Ok(CreationSlot::Fresh(candidate)),
    }
}

/// A fresh random ID, fenced in this write transaction against every ID that is
/// already taken, including the purge markers that outlive deleted sessions
/// (AR-05). The loop terminates in practice on the first draw; a draw that hits
/// an existing row is simply redrawn, never merged.
pub(super) async fn fresh_unmarked_session_id(conn: &mut MySqlConnection, product_id: &str) -> Result<String, StoreError> {
    loop {
        let candidate = crate::store::journal::fresh_session_id()?;
        let taken: bool = query_scalar(
            "SELECT EXISTS (SELECT 1 FROM archive_block WHERE product_id = ? AND session_id = ?)
                 OR EXISTS (SELECT 1 FROM view_agent WHERE product_id = ? AND session_id = ?)",
        )
        .bind(product_id)
        .bind(&candidate)
        .bind(product_id)
        .bind(&candidate)
        .fetch_one(&mut *conn)
        .await
        .map_err(backend)?;
        if !taken {
            return Ok(candidate);
        }
    }
}

impl ScheduledAdmissionStore for MysqlProvider {
    async fn pending_message_preflight(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        request_id: &str,
    ) -> Result<PendingMessagePreflight, StoreError> {
        let product = verify_pending_identity(product, session_id, request_id)?;
        self.bounded(async {
            let mut conn = self.checkout().await?.begin_read_snapshot().await?;
            let target = locate_pending_target(&mut conn, &product, session_id, request_id, false).await?;
            let result = if target.pending.is_some() {
                PendingMessagePreflight::Pending
            } else {
                let config: Option<String> = query_scalar(
                    "SELECT config FROM view_agent WHERE product_id = ? AND session_id = ? AND agent_id = ?",
                )
                .bind(&product.id)
                .bind(session_id)
                .bind(&target.agent_id)
                .fetch_one(&mut *conn)
                .await
                .map_err(backend)?;
                PendingMessagePreflight::Ready {
                    agent_id: target.agent_id,
                    config: decode_config(config.as_deref())?,
                }
            };
            conn.commit().await?;
            Ok(result)
        }).await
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

impl MysqlProvider {
    async fn submit_prepared_pending(
        &self,
        request: PendingMessage,
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        let mut stage = WriteStage::default();
        let mut group_phase = None;
        let result = self.bounded(async {
            let request = Arc::new(request);
            if let Some(result) = self.starts.try_admission(self, &request, &mut group_phase).await? {
                return Ok(result);
            }
            let request = Arc::unwrap_or_clone(request);
            // The session transaction serializes this admission with every other
            // writer of the session (intake, withdrawal, archive) and fences the
            // main-agent row before scope, deduplication or revision are read.
            let mut conn = self.begin_existing(&request.session_id).await?;
            let result = submit_pending(&mut conn, request).await?;
            let has_writes = matches!(&result.1.admission, MessageAdmission::Delivered(_));
            stage.commit(conn, has_writes).await?;
            Ok(result)
        }).await;
        match group_phase {
            Some(phase) => phase.classify(result),
            None => stage.classify(result),
        }
    }
}

/// Next-generation product input (`POST /sessions/inputs/submit`).
///
/// The main agent is located, authorized and deduplicated inside the write
/// transaction. `request.agent_id` is deliberately not consulted: the target is
/// the row with no parent, so a subagent can never be selected here.
pub(super) async fn submit_pending(
    conn: &mut MySqlConnection,
    request: PendingMessage,
) -> Result<(String, ScheduledAdmission), StoreError> {
    let target = locate_pending_target(
        conn, &request.product, &request.session_id, &request.request_id, true,
    ).await?;
    // Only a pending external product input deduplicates. The request identity
    // never consults consumed facts, so a withdrawn or read input admits again
    // as a new delivery with its own source key.
    if let Some(receipt) = target.pending {
        return Ok((
            target.agent_id,
            ScheduledAdmission {
                admission: MessageAdmission::AlreadyDelivered(receipt),
                wake: None,
                projection: None,
            },
        ));
    }
    let source_key = fresh_pending_source_key()?;
    let message = AdmitMessage::pending(target.agent_id.clone(), source_key, request);
    let admission = insert_inbox(conn, &message, target.previous).await?;
    Ok((target.agent_id, admission))
}

/// The authorized main agent and the oldest pending receipt for the request.
struct PendingTarget {
    agent_id: String,
    previous: i64,
    pending: Option<InboxReceipt>,
}

macro_rules! pending_target {
    ($lock:literal) => { concat!(
    "SELECT (SELECT CAST(MAX(payload IS NOT NULL) AS SIGNED) FROM archive_block
              WHERE product_id = p.id AND session_id = ?) AS retained,
            a.agent_id COLLATE utf8mb4_0900_ai_ci AS agent_id, a.rev,
            pending.arrival, receipt.received_at,
            EXISTS (SELECT 1 FROM view_agent AS other WHERE other.main_session_id = target.session_id
                     AND other.creation_state = 'created') AS has_target
     FROM products AS p
     CROSS JOIN (SELECT ? AS session_id) AS target
     LEFT JOIN view_agent AS a ON a.product_id = p.id AND a.main_session_id = target.session_id
         AND a.creation_state = 'created'
     LEFT JOIN LATERAL (
         SELECT i.arrival FROM inbox AS i FORCE INDEX (inbox_input_result_request)
         WHERE i.product_id = a.product_id AND i.session_id = a.session_id AND i.agent_id = a.agent_id
           AND i.request_digest = ? AND BINARY i.request_id = BINARY ?
           AND i.kind = 'user_message' AND i.input_format IN (2, 3, 4, 5, 6)
         ORDER BY i.arrival LIMIT 1
     ) AS pending ON TRUE
     LEFT JOIN inbox_receipt AS receipt ON receipt.arrival = pending.arrival",
    product_predicate!(),
    $lock,
    ) };
}
const READ_PENDING_TARGET: &str = pending_target!("");
const LOCK_PENDING_TARGET: &str = pending_target!(" FOR SHARE OF p NOWAIT");

/// Apply the message authorization gates to the session's main agent.
async fn locate_pending_target(
    conn: &mut MySqlConnection,
    product: &VerifiedProduct,
    session_id: &str,
    request_id: &str,
    for_write: bool,
) -> Result<PendingTarget, StoreError> {
    let sql = if for_write { LOCK_PENDING_TARGET } else { READ_PENDING_TARGET };
    let digest = crate::store::observe::input_result::key(request_id);
    let row = query(sql)
    .bind(session_id)
    .bind(session_id)
    .bind(digest.as_slice())
    .bind(request_id)
    .bind(&product.id)
    .bind(product.auth_version)
    .bind(product.key_version)
    .bind(product.expires_at)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?
    .ok_or(StoreError::UnverifiedProduct)?;
    if let Some(retained) = row.try_get::<Option<i64>, _>("retained").map_err(backend)? {
        return Err(if retained == 1 { StoreError::SessionArchived } else { StoreError::AgentNotFound });
    }
    let agent_id: Option<String> = row.try_get("agent_id").map_err(backend)?;
    let Some(agent_id) = agent_id else {
        let exists: bool = row.try_get("has_target").map_err(backend)?;
        return Err(if exists { StoreError::Forbidden } else { StoreError::AgentNotFound });
    };
    let pending = match row.try_get::<Option<i64>, _>("arrival").map_err(backend)? {
        Some(arrival) => Some(InboxReceipt {
            arrival,
            received_at: row.try_get("received_at").map_err(backend)?,
        }),
        None => None,
    };
    Ok(PendingTarget {
        agent_id,
        previous: row.try_get::<i64, _>("rev").map_err(backend)?,
        pending,
    })
}

/// A fresh source key for one real next-generation delivery.
///
/// Every admitted input gets its own random 128-bit identity in a namespace
/// separate from the legacy `rq-` request identity. The product's `request_id`
/// is kept verbatim in its own column; it never becomes a source key, so a
/// re-submission after a read or withdrawal can never collide on
/// `inbox_source` / `journal_source_key`. Uniqueness is enforced by those
/// indexes; a collision is practically impossible and surfaces as a backend
/// error rather than a silent merge.
fn fresh_pending_source_key() -> Result<String, StoreError> {
    let mut nonce = [0u8; 16];
    getrandom::fill(&mut nonce).map_err(StoreError::backend)?;
    let mut key = String::with_capacity(PENDING_SOURCE_PREFIX.len() + 32);
    key.push_str(PENDING_SOURCE_PREFIX);
    use std::fmt::Write as _;
    for byte in nonce {
        write!(key, "{byte:02x}").expect("formatting into a string is infallible");
    }
    Ok(key)
}

impl MysqlProvider {
    pub(super) async fn send_prepared(
        &self,
        request: AdmitMessage,
    ) -> Result<ScheduledAdmission, StoreError> {
        self.bounded(async {
            let mut conn = self.begin_existing(&request.session_id).await?;
            let result = match check_message(&mut conn, &request).await? {
                MessageCheck::Replay(admission) => ScheduledAdmission {
                    admission,
                    wake: None,
                    projection: None,
                },
                MessageCheck::New { previous } => {
                    insert_inbox(&mut conn, &request, previous).await?
                }
            };
            conn.commit().await?;
            Ok(result)
        })
        .await
    }
}

async fn insert_creation(
    conn: &mut MySqlConnection,
    request: &CreateSession,
) -> Result<(), StoreError> {
    query(concat!(
        "INSERT INTO journal (product_id, session_id, agent_id, seq, type, source_key, occurred_at,
                              format_version, content, content_digest)
         VALUES (?, ?, ?, 1, 'session.created', ?, ",
        db_now!(),
        ", ?, ?, ?)"
    ))
    .bind(&request.product.id)
    .bind(&request.session_id)
    .bind(&request.agent_id)
    .bind(&request.source_key)
    .bind(JOURNAL_FORMAT_VERSION)
    .bind(&request.fact.content)
    .bind(&request.fact.digest)
    .execute(&mut *conn)
    .await
    .map_err(backend)?;

    query(
        "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                                 metadata, folded_through, journal_head, rev, agent_rev, inbox_rev,
                                 creation_request_id, creation_content_digest)
         VALUES (?, ?, ?, 'created', 'idle', ?, 1, 1, 1, 1, 0, ?, ?)",
    )
    .bind(&request.session_id)
    .bind(&request.agent_id)
    .bind(&request.product.id)
    .bind(request.metadata.as_deref())
    .bind(&request.request_id)
    .bind(request.fact.request_digest(&request.agent_id, request.metadata.as_deref()).as_slice())
    .execute(&mut *conn)
    .await
    .map_err(backend)?;
    let messages = request.fact.messages();
    if !messages.is_empty() {
        let raw = messages.iter().map(|message| message.get()).collect::<Vec<_>>();
        // Decode an array of strings so MySQL never coerces the archived JSON numbers.
        let raw = serde_json::to_string(&raw).map_err(|_| StoreError::InconsistentState)?;
        let inserted = query(
            "INSERT INTO view_context (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, message)
             SELECT ?, ?, ?, 1, ord - 1, CONCAT('ctx:1:', ord - 1), 1, message
             FROM JSON_TABLE(?, '$[*]' COLUMNS (
                 ord FOR ORDINALITY,
                 message LONGTEXT CHARACTER SET utf8mb4 PATH '$' ERROR ON ERROR
             )) AS background",
        )
        .bind(&request.product.id)
        .bind(&request.session_id)
        .bind(&request.agent_id)
        .bind(raw)
        .execute(conn)
        .await
        .map_err(backend)?;
        if inserted.rows_affected() != messages.len() as u64 {
            return Err(StoreError::InconsistentState);
        }
    }
    Ok(())
}

async fn check_message(
    conn: &mut MySqlConnection,
    request: &AdmitMessage,
) -> Result<MessageCheck, StoreError> {
    // Archive can suppress wake without changing the admitted request.
    // The session transaction already holds the InnoDB lock on this main agent.
    let row = query(message_lookup!(
        "i.arrival, r.received_at,
         CASE WHEN i.arrival IS NOT NULL AND i.kind = 'user_message'
            AND CAST(i.title AS BINARY) = CAST(? AS BINARY)
            AND CAST(i.body AS BINARY) = CAST(? AS BINARY)
            AND CAST(i.request_id AS BINARY) = CAST(? AS BINARY)
            AND CAST(i.source_principal AS BINARY) = CAST(? AS BINARY)
            AND CAST(i.metadata AS BINARY) <=> CAST(? AS BINARY)
         THEN i.config END AS pending_config, i.attachments, i.compaction_intent, i.into_model_input,
         j.seq, j.type COLLATE utf8mb4_0900_ai_ci AS journal_kind, j.content, j.content_digest, j.format_version,
         a.rev AS previous_rev",
        "AND i.arrival IS NULL",
        " LEFT JOIN inbox_receipt AS r ON r.arrival = i.arrival",
        " FOR SHARE OF p NOWAIT"
    ))
    .bind(&request.title)
    .bind(&request.body)
    .bind(&request.request_id)
    .bind(&request.provenance)
    .bind(request.metadata.as_deref())
    .bind(&request.session_id)
    .bind(&request.session_id)
    .bind(&request.agent_id)
    .bind(&request.source_key)
    .bind(&request.source_key)
    .bind(&request.source_key)
    .bind(&request.source_key)
    .bind(&request.product.id)
    .bind(request.product.auth_version)
    .bind(request.product.key_version)
    .bind(request.product.expires_at)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?
    .ok_or(StoreError::UnverifiedProduct)?;
    require_message_scope(&row)?;
    if let Some(arrival) = row.try_get::<Option<i64>, _>("arrival").map_err(backend)? {
        let attachments: Option<&str> = row.try_get("attachments").map_err(backend)?;
        let compaction_intent: bool = row.try_get("compaction_intent").map_err(backend)?;
        let into_model_input: bool = row.try_get("into_model_input").map_err(backend)?;
        let recorded: Option<&str> = row.try_get("pending_config").map_err(backend)?;
        if attachments != request.attachments.as_deref()
            || compaction_intent != request.compaction_intent
            || into_model_input != request.into_model_input
            || !request.matches_pending_config(recorded)?
        {
            return Err(StoreError::RequestConflict);
        }
        let received_at = row
            .try_get::<Option<f64>, _>("received_at")
            .map_err(backend)?;
        return Ok(MessageCheck::Replay(MessageAdmission::AlreadyDelivered(
            InboxReceipt {
                arrival,
                received_at: received_at.ok_or(StoreError::InconsistentState)?,
            },
        )));
    }
    if let Some(fact) = replay::read_fact(&row)? {
        return replay::consumed_retry(conn, request, fact)
            .await
            .map(MessageCheck::Replay);
    }
    Ok(MessageCheck::New {
        previous: row.try_get("previous_rev").map_err(backend)?,
    })
}

fn decode_config(config: Option<&str>) -> Result<Option<Map<String, Value>>, StoreError> {
    config
        .map(serde_json::from_str)
        .transpose()
        .map_err(|_| StoreError::InconsistentState)
}

pub(super) fn require_message_scope(row: &MySqlRow) -> Result<(), StoreError> {
    if !row.try_get::<bool, _>("has_target").map_err(backend)? {
        return Err(StoreError::AgentNotFound);
    }
    if !row.try_get::<bool, _>("owned").map_err(backend)? {
        return Err(StoreError::Forbidden);
    }
    if row.try_get::<bool, _>("subagent").map_err(backend)? {
        return Err(StoreError::TargetIsSubagent);
    }
    if row.try_get::<bool, _>("archived").map_err(backend)? {
        return Err(StoreError::SessionArchived);
    }
    Ok(())
}

async fn insert_inbox(
    conn: &mut MySqlConnection,
    request: &AdmitMessage,
    previous: i64,
) -> Result<ScheduledAdmission, StoreError> {
    let inserted = query(
        "INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body, wake,
                           config, request_id, source_principal, metadata, attachments,
                           compaction_intent, into_model_input, input_format)
         VALUES (?, ?, ?, ?, 'user_message', ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&request.product.id)
    .bind(&request.session_id)
    .bind(&request.agent_id)
    .bind(&request.source_key)
    .bind(&request.title)
    .bind(&request.body)
    .bind(&request.config)
    .bind(&request.request_id)
    .bind(&request.provenance)
    .bind(request.metadata.as_deref())
    .bind(request.attachments.as_deref())
    .bind(request.compaction_intent)
    .bind(request.into_model_input)
    .bind(request.input_format)
    .execute(&mut *conn)
    .await
    .map_err(backend)?;
    let arrival = i64::try_from(inserted.last_insert_id())
        .ok()
        .filter(|arrival| *arrival > 0)
        .ok_or(StoreError::InconsistentState)?;

    macro_rules! receipt_sql {
        ($($select:expr),+ $(,)?) => {
            concat!(
                "INSERT INTO inbox_receipt (arrival, received_at) VALUES (LAST_INSERT_ID(), ",
                db_now!(), "); ", $($select),+
            )
        };
    }
    let sql = receipt_sql!(
            "SELECT r.arrival, r.received_at, a.product_id COLLATE utf8mb4_0900_ai_ci AS wake_product
             FROM inbox_receipt AS r
             JOIN inbox AS admitted ON admitted.arrival = r.arrival
             LEFT JOIN view_agent AS a ON a.session_id = admitted.session_id
                AND a.agent_id = admitted.agent_id AND a.product_id = admitted.product_id AND ",
            wake::runnable_agent!(),
            " WHERE r.arrival = LAST_INSERT_ID()",
    );
    let receipt = conn.fetch_all(raw_sql(sql)).await.map_err(backend)?;
    let [row] = receipt.as_slice() else {
        return Err(StoreError::InconsistentState);
    };
    let stored_arrival: i64 = row.try_get("arrival").map_err(backend)?;
    if stored_arrival != arrival {
        return Err(StoreError::InconsistentState);
    }
    let received_at: f64 = row.try_get("received_at").map_err(backend)?;
    let projection = write_product_inbox_projection(
        conn,
        &request.product.id,
        &request.session_id,
        &request.agent_id,
        previous,
        (!is_config_update(request.input_format)).then_some(received_at),
    ).await?;
    let wake = row.try_get::<Option<String>, _>("wake_product").map_err(backend)?.map(|product_id| WakeTarget {
        session_id: request.session_id.clone(),
        agent_id: request.agent_id.clone(),
        product_id,
    });
    Ok(ScheduledAdmission {
        admission: MessageAdmission::Delivered(InboxReceipt { arrival, received_at }),
        wake,
        projection: Some(projection),
    })
}

pub(super) async fn write_product_inbox_revision(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    previous: i64,
) -> Result<ReceiptVersions, StoreError> {
    write_product_inbox_projection(conn, product_id, session_id, agent_id, previous, None).await
}

async fn write_product_inbox_projection(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    previous: i64,
    received_at: Option<f64>,
) -> Result<ReceiptVersions, StoreError> {
    let committed = previous.checked_add(1).ok_or(StoreError::InconsistentState)?;
    let projection = ReceiptVersions::new(previous, committed)?;
    let updated = query(
        "UPDATE view_agent SET rev = ?, agent_rev = ?, inbox_rev = ?,
           last_input_at = CASE WHEN parent_agent_id IS NULL THEN COALESCE(?, last_input_at)
                                ELSE last_input_at END
         WHERE product_id = ? AND session_id = ? AND agent_id = ? AND rev = ?",
    )
    .bind(committed)
    .bind(committed)
    .bind(committed)
    .bind(received_at)
    .bind(product_id)
    .bind(session_id)
    .bind(agent_id)
    .bind(previous)
    .execute(conn)
    .await
    .map_err(backend)?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(projection)
}
