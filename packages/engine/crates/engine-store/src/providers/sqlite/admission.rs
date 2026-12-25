use rusqlite::{OptionalExtension, Row, Transaction, params};
use serde_json::{Map, Value};

use crate::store::{
    InboxReceipt, MessageAdmission, NewSession,
    PendingMessagePreflight, PreparedUserMessage, ProductSource, ReceiptVersions, ScheduledAdmission, ScheduledAdmissionStore,
    SessionAdmission, StoreError, WakeTarget,
    admission::{
        AdmitMessage, CreateSession, CreateSessionWithBackground, CreationBackground,
        MessageCheck, PendingMessage, VerifiedProduct, is_config_update, verify_pending_identity,
    },
    journal,
};

use super::{SqliteProvider, database::SqliteStore, replay, wake::wake_target_predicate};

#[cfg(test)]
mod tests;

/// Source-key namespace of next-generation product inputs. Distinct from the
/// legacy `rq-` identity; the format itself is declared by `inbox.input_format`.
const PENDING_SOURCE_PREFIX: &str = "product-input:";

// Admission and CF-17 use the same scoped source-key joins and gates. The
// configuration-only lookup has its own projection so it skips Inbox bodies.
macro_rules! message_lookup {
    ($columns:literal $(, $join:literal)?) => {
        concat!(
            "SELECT scope.current_product, coalesce(a.product_id,
                    (SELECT other.product_id FROM view_agent other
                     WHERE other.session_id = ?1 AND other.agent_id = ?2
                       AND other.creation_state = 'created' LIMIT 1)), a.parent_agent_id IS NOT NULL,
                    scope.archived, ", $columns,
            " FROM (SELECT
                 EXISTS (SELECT 1 FROM products WHERE id = ?4 AND status = 'enabled'
                         AND product_auth_version = ?5 AND product_key_version = ?6 AND unixepoch('subsec') < ?7)
                     AS current_product,
                 EXISTS (SELECT 1 FROM archive_block WHERE session_id = ?1 AND product_id = ?4) AS archived
                 LIMIT 1) AS scope
             LEFT JOIN view_agent AS a ON a.session_id = ?1 AND a.agent_id = ?2
                 AND a.product_id = ?4 AND a.creation_state = 'created'
             LEFT JOIN inbox AS i ON scope.current_product AND NOT scope.archived
                 AND a.product_id = ?4 AND a.parent_agent_id IS NULL
                 AND i.product_id = a.product_id AND i.session_id = a.session_id
                 AND i.agent_id = a.agent_id AND i.source_key = ?3
             LEFT JOIN journal AS j INDEXED BY journal_source_key
                 ON scope.current_product AND NOT scope.archived
                 AND a.product_id = ?4 AND a.parent_agent_id IS NULL AND i.arrival IS NULL
                 AND j.session_id = a.session_id AND j.agent_id = a.agent_id AND j.product_id = a.product_id
                 AND j.source_key IS NOT NULL AND j.imported = 0 AND j.source_key = ?3"
            $(, $join)?
        )
    };
}

impl SqliteStore {
    /// Next-generation creation (`POST /sessions/create`).
    ///
    /// One `BEGIN IMMEDIATE` transaction: find the session whose OWN creation
    /// fact answers to this request number (hot, or archived with its payload),
    /// compare content and replay or conflict; otherwise this is a new request
    /// and a fresh random ID is allocated here, fenced against every purge
    /// marker before anything is written.
    pub(super) fn create_session_current_prepared(
        &mut self,
        request: CreateSession,
    ) -> Result<SessionAdmission, StoreError> {
        self.write(|transaction| {
            if let Some((session_id, digest)) = locate_creation(transaction, &request)? {
                request.fact.verify_request_digest(&request.agent_id, request.metadata.as_deref(), digest.as_deref())?;
                return Ok(SessionAdmission::AlreadyExists(session_id));
            }
            let session_id = fresh_unmarked_session_id(transaction)?;
            let request = request.with_id(session_id);
            commit_current_creation(transaction, &request)?;
            Ok(SessionAdmission::Created(request.session_id))
        })
    }

    pub(super) fn admit_message(
        &mut self,
        request: AdmitMessage,
    ) -> Result<ScheduledAdmission, StoreError> {
        self.write(|transaction| {
            let previous = match verify_message(transaction, &request)? {
                MessageCheck::Replay(admission) => {
                    return Ok(ScheduledAdmission {
                        admission,
                        wake: None,
                        projection: None,
                    });
                }
                MessageCheck::New { previous } => previous,
            };
            let (receipt, projection, waking_product) =
                insert_inbox(transaction, &request, previous)?;
            Ok(ScheduledAdmission {
                admission: MessageAdmission::Delivered(receipt),
                wake: waking_product.map(|product_id| WakeTarget {
                    session_id: request.session_id,
                    agent_id: request.agent_id,
                    product_id,
                }),
                projection: Some(projection),
            })
        })
    }
}

impl CreateSessionWithBackground for SqliteProvider {
    async fn create_session_current(
        &self,
        request: NewSession<'_>,
        background: CreationBackground,
    ) -> Result<SessionAdmission, StoreError> {
        let reservation = self.admissions.reserve()?;
        let prepared = CreateSession::current(request, background)?;
        self.admissions
            .run(reservation, move |store| store.create_session_current_prepared(prepared))
            .await
    }
}

impl ScheduledAdmissionStore for SqliteProvider {
    async fn pending_message_preflight(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        request_id: &str,
    ) -> Result<PendingMessagePreflight, StoreError> {
        let product = verify_pending_identity(product, session_id, request_id)?;
        let session_id = session_id.to_owned();
        let request_id = request_id.to_owned();
        let reservation = self.observations.reserve()?;
        self.observations.run(reservation, move |store| {
            let transaction = store.connection()?.unchecked_transaction()?;
            let target = locate_pending_target(&transaction, &product, &session_id)?;
            let pending = pending_by_request_id(
                &transaction, &product.id, &session_id, &target.agent_id, &request_id,
            )?;
            let result = if pending.is_some() {
                PendingMessagePreflight::Pending
            } else {
                let config: Option<String> = transaction.prepare_cached(
                    "SELECT config FROM view_agent WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3",
                )?.query_row(params![product.id, session_id, target.agent_id], |row| row.get(0))?;
                PendingMessagePreflight::Ready {
                    agent_id: target.agent_id,
                    config: decode_config(config.as_deref())?,
                }
            };
            transaction.commit()?;
            Ok(result)
        }).await
    }

    async fn submit_pending_compaction(
        &self,
        request: PreparedUserMessage<'_>,
        config: crate::store::PendingCompactionConfig<'_>,
        instruction: Option<&str>,
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        let reservation = self.admissions.reserve()?;
        let prepared = PendingMessage::compaction(request, config, instruction)?;
        self.admissions
            .run(reservation, move |store| store.submit_pending(prepared))
            .await
    }

    async fn admit_scheduled_user_message(
        &self,
        request: PreparedUserMessage<'_>,
        images: &[crate::store::NormalizedImage],
        pre_default_context: Option<crate::store::PreDefaultContext>,
        compaction: Option<bool>,
    ) -> Result<ScheduledAdmission, StoreError> {
        let reservation = self.admissions.reserve()?;
        let prepared = AdmitMessage::scheduled(request, images, pre_default_context, compaction)?;
        self.admissions
            .run(reservation, move |store| store.admit_message(prepared))
            .await
    }

    async fn submit_pending_message_with_images(
        &self,
        request: PreparedUserMessage<'_>,
        images: &[crate::store::NormalizedImage],
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        let reservation = self.admissions.reserve()?;
        let prepared = PendingMessage::try_from(request)?.with_images(images)?;
        self.admissions
            .run(reservation, move |store| store.submit_pending(prepared))
            .await
    }

    async fn submit_pending_config_update(
        &self,
        request: PreparedUserMessage<'_>,
        patch: bool,
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        let reservation = self.admissions.reserve()?;
        let prepared = PendingMessage::update(request, patch)?;
        self.admissions.run(reservation, move |store| store.submit_pending(prepared)).await
    }

    async fn submit_pending_inherited_config_with_images(
        &self,
        request: PreparedUserMessage<'_>,
        images: &[crate::store::NormalizedImage],
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        let reservation = self.admissions.reserve()?;
        let prepared = PendingMessage::inherited(request)?.with_images(images)?;
        self.admissions
            .run(reservation, move |store| store.submit_pending(prepared))
            .await
    }

    async fn submit_pending_config_patch_with_images(
        &self,
        request: PreparedUserMessage<'_>,
        patch: &Map<String, Value>,
        images: &[crate::store::NormalizedImage],
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        let reservation = self.admissions.reserve()?;
        let prepared = PendingMessage::patch(request, patch)?.with_images(images)?;
        self.admissions
            .run(reservation, move |store| store.submit_pending(prepared))
            .await
    }
}

impl SqliteStore {
    /// Next-generation product input. The main agent is located, authorized and
    /// scheduled inside one `BEGIN IMMEDIATE` transaction.
    pub(super) fn submit_pending(
        &mut self,
        request: PendingMessage,
    ) -> Result<(String, ScheduledAdmission), StoreError> {
        self.write(|transaction| submit_pending(transaction, request))
    }
}

pub(super) fn submit_pending(
    transaction: &Transaction<'_>,
    request: PendingMessage,
) -> Result<(String, ScheduledAdmission), StoreError> {
    let target = locate_pending_target(transaction, &request.product, &request.session_id)?;
    // Only a pending external product input deduplicates. The request
    // identity never consults consumed facts, so a withdrawn or read
    // input admits again as a new delivery with its own source key.
    if let Some(receipt) =
        pending_by_request_id(transaction, &request.product.id, &request.session_id, &target.agent_id, &request.request_id)?
    {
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
    let (receipt, projection, waking_product) =
        insert_inbox(transaction, &message, target.previous)?;
    Ok((
        target.agent_id,
        ScheduledAdmission {
            admission: MessageAdmission::Delivered(receipt),
            wake: waking_product.map(|product_id| WakeTarget {
                session_id: message.session_id,
                agent_id: message.agent_id,
                product_id,
            }),
            projection: Some(projection),
        },
    ))
}

/// The main agent of an authorized session, as located in the write transaction.
struct PendingTarget {
    agent_id: String,
    previous: i64,
}

struct PendingTargetRow {
    current_product: bool,
    owner: Option<String>,
    retained: Option<bool>,
    agent_id: Option<String>,
    previous: Option<i64>,
}

/// Apply the message authorization gates to the session's main agent.
fn locate_pending_target(
    transaction: &Transaction<'_>,
    product: &VerifiedProduct,
    session_id: &str,
) -> Result<PendingTarget, StoreError> {
    let row = transaction.prepare_cached(
        "SELECT scope.current_product, coalesce(a.product_id,
                (SELECT other.product_id FROM view_agent other WHERE other.session_id = ?1
                   AND other.parent_agent_id IS NULL AND other.creation_state = 'created' LIMIT 1)),
                scope.retained, a.agent_id, a.rev
         FROM (SELECT
             EXISTS (SELECT 1 FROM products WHERE id = ?2 AND status = 'enabled'
                     AND product_auth_version = ?3 AND product_key_version = ?4 AND unixepoch('subsec') < ?5)
                 AS current_product,
             (SELECT max(payload IS NOT NULL) FROM archive_block
              WHERE session_id = ?1 AND product_id = ?2) AS retained
             LIMIT 1) AS scope
         LEFT JOIN view_agent AS a ON a.session_id = ?1 AND a.product_id = ?2
           AND a.parent_agent_id IS NULL AND a.creation_state = 'created'",
    )?.query_row(
        params![session_id, product.id, product.auth_version, product.key_version, product.expires_at],
        |row| Ok(PendingTargetRow {
            current_product: row.get(0)?,
            owner: row.get(1)?,
            retained: row.get(2)?,
            agent_id: row.get(3)?,
            previous: row.get(4)?,
        }),
    )?;
    if !row.current_product {
        return Err(StoreError::UnverifiedProduct);
    }
    if let Some(retained) = row.retained {
        return Err(if retained { StoreError::SessionArchived } else { StoreError::AgentNotFound });
    }
    if row.owner.as_deref().ok_or(StoreError::AgentNotFound)? != product.id {
        return Err(StoreError::Forbidden);
    }
    Ok(PendingTarget {
        agent_id: row.agent_id.ok_or(StoreError::AgentNotFound)?,
        previous: row.previous.ok_or(StoreError::InconsistentState)?,
    })
}

/// The oldest pending external product input carrying `request_id`.
/// Rows in the internal format are never matched: they carry their own
/// producer identity and are not addressed by a product request number.
/// `inbox_pending_request` makes this one point lookup per (agent, request);
/// SQLite compares TEXT byte for byte, so the key itself confirms the ID.
fn pending_by_request_id(
    transaction: &Transaction<'_>,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    request_id: &str,
) -> Result<Option<InboxReceipt>, StoreError> {
    Ok(transaction
        .prepare_cached(
            "SELECT arrival, received_at FROM inbox INDEXED BY inbox_pending_request
             WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND request_id = ?4
               AND kind = 'user_message' AND input_format IN (2, 3, 4, 5, 6)
             ORDER BY arrival LIMIT 1",
        )?
        .query_row(params![product_id, session_id, agent_id, request_id], |row| {
            Ok(InboxReceipt {
                arrival: row.get(0)?,
                received_at: row.get(1)?,
            })
        })
        .optional()?)
}

/// A fresh source key for one real next-generation delivery.
///
/// Every admitted input gets its own random 128-bit identity in a namespace
/// separate from the legacy `rq-` request identity. The product's `request_id`
/// is kept verbatim in its own column; it never becomes a source key, so a
/// re-submission after a read or withdrawal can never collide on
/// `journal_source_key`. Uniqueness is enforced by the inbox and journal
/// indexes; a collision is practically impossible and surfaces as a backend
/// error rather than a silent merge.
fn fresh_pending_source_key() -> Result<String, StoreError> {
    let mut nonce = [0u8; 16];
    getrandom::fill(&mut nonce).map_err(|error| StoreError::backend(error))?;
    let mut key = String::with_capacity(PENDING_SOURCE_PREFIX.len() + 32);
    key.push_str(PENDING_SOURCE_PREFIX);
    for byte in nonce {
        use std::fmt::Write as _;
        write!(key, "{byte:02x}").expect("formatting into a string is infallible");
    }
    Ok(key)
}

struct CreationState {
    current_product: bool,
    archived: bool,
    main_agent: Option<String>,
    owner: Option<String>,
    content: Option<String>,
    digest: Option<String>,
    format_version: Option<i64>,
    orphan_journal: bool,
}

fn commit_creation(
    transaction: &Transaction<'_>,
    request: &CreateSession,
) -> Result<(), StoreError> {
    transaction.execute(
        "INSERT INTO journal (session_id, agent_id, seq, type, source_key, occurred_at,
                              format_version, content, content_digest, product_id)
         VALUES (?1, ?2, 1, 'session.created', ?3, unixepoch('subsec'), ?4, ?5, ?6, ?7)",
        params![
            request.session_id,
            request.agent_id,
            request.source_key,
            journal::JOURNAL_FORMAT_VERSION,
            request.fact.content,
            request.fact.digest,
            request.product.id,
        ],
    )?;
    transaction.execute(
        "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                                 metadata, folded_through, journal_head, rev, agent_rev, inbox_rev)
         VALUES (?1, ?2, ?3, 'created', 'idle', ?4, 1, 1, 1, 1, 0)",
        params![
            request.session_id,
            request.agent_id,
            request.product.id,
            request.metadata
        ],
    )?;
    if !request.fact.messages().is_empty() {
        let mut insert = transaction.prepare_cached(
            "INSERT INTO view_context (session_id, agent_id, seq, idx, entry_key, last_seq, message, product_id)
             VALUES (?1, ?2, 1, ?3, 'ctx:1:' || ?3, 1, ?4, ?5)",
        )?;
        for (idx, message) in request.fact.messages().iter().enumerate() {
            let idx = i64::try_from(idx).map_err(|_| StoreError::InvalidIdentity)?;
            if insert.execute(params![request.session_id, request.agent_id, idx, message.get(), request.product.id])? != 1 {
                return Err(StoreError::InconsistentState);
            }
        }
    }
    Ok(())
}

/// Read the same immutable receipt from the hot or archived main row.
fn locate_creation(
    transaction: &Transaction<'_>,
    request: &CreateSession,
) -> Result<Option<(String, Option<Vec<u8>>)>, StoreError> {
    if !current_product(transaction, &request.product)? {
        return Err(StoreError::UnverifiedProduct);
    }
    let mut query = transaction.prepare_cached(
        "SELECT session_id, creation_content_digest FROM view_agent INDEXED BY view_agent_creation_request
         WHERE product_id = ?1 AND creation_request_id = ?2 AND parent_agent_id IS NULL
           AND creation_state = 'created'
         UNION ALL
         SELECT session_id, creation_content_digest FROM archive_block INDEXED BY archive_block_creation_request
         WHERE product_id = ?1 AND creation_request_id = ?2 AND payload IS NOT NULL",
    )?;
    let mut matches = query.query(params![request.product.id, request.request_id])?;
    let receipt = matches.next()?.map(|row| Ok::<_, rusqlite::Error>((row.get(0)?, row.get(1)?))).transpose()?;
    if matches.next()?.is_some() {
        return Err(StoreError::InconsistentState);
    }
    Ok(receipt)
}

fn current_product(transaction: &Transaction<'_>, product: &VerifiedProduct) -> Result<bool, StoreError> {
    Ok(transaction
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM products WHERE id = ?1 AND status = 'enabled'
                 AND product_auth_version = ?2 AND product_key_version = ?3 AND unixepoch('subsec') < ?4)",
        )?
        .query_row(
            params![product.id, product.auth_version, product.key_version, product.expires_at],
            |row| row.get(0),
        )?)
}

/// A fresh random ID, fenced in this write transaction against every ID that
/// is already taken, including the purge markers that outlive deleted sessions
/// (AR-05). The loop terminates in practice on the first draw; a draw that
/// hits an existing row is simply redrawn, never merged.
pub(super) fn fresh_unmarked_session_id(transaction: &Transaction<'_>) -> Result<String, StoreError> {
    loop {
        let candidate = journal::fresh_session_id()?;
        let taken: bool = transaction.prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM archive_block WHERE session_id = ?1)
                 OR EXISTS (SELECT 1 FROM view_agent WHERE session_id = ?1)",
        )?
        .query_row([&candidate], |row| row.get::<_, bool>(0))?;
        if !taken {
            return Ok(candidate);
        }
    }
}

fn commit_current_creation(
    transaction: &Transaction<'_>,
    request: &CreateSession,
) -> Result<(), StoreError> {
    commit_creation(transaction, request)?;
    let changed = transaction
        .prepare_cached(
            "UPDATE view_agent SET creation_request_id = ?2, creation_content_digest = ?5
             WHERE session_id = ?1 AND agent_id = ?3 AND parent_agent_id IS NULL AND product_id = ?4",
        )?
        .execute(params![request.session_id, request.request_id, request.agent_id, request.product.id,
            request.fact.request_digest(&request.agent_id, request.metadata.as_deref()).as_slice()])?;
    if changed != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

fn verify_message(
    transaction: &Transaction<'_>,
    request: &AdmitMessage,
) -> Result<MessageCheck, StoreError> {
    // All gates share an indexed snapshot. Wake is a stored scheduling decision
    // that AR-15 may clear while preserving the original message request.
    let consumed = {
        let mut query = transaction.prepare_cached(message_lookup!(
            "i.arrival, i.received_at,
             CASE WHEN i.arrival IS NOT NULL AND
                 i.kind = 'user_message' AND i.wake IN (0, 1) AND i.title = ?8 AND i.body = ?9
                 AND i.request_id = ?10 AND i.source_principal = ?11
                 AND i.metadata IS ?12 AND i.attachments IS ?13
                 AND i.compaction_intent = ?14 AND i.into_model_input = ?15
                 THEN i.config END,
             j.seq, j.type, j.content, j.content_digest, j.format_version, a.rev"
        ))?;
        let mut rows = query.query(params![
            request.session_id,
            request.agent_id,
            request.source_key,
            request.product.id,
            request.product.auth_version,
            request.product.key_version,
            request.product.expires_at,
            request.title,
            request.body,
            request.request_id,
            request.provenance,
            request.metadata,
            request.attachments,
            request.compaction_intent,
            request.into_model_input,
        ])?;
        let row = rows.next()?.ok_or(StoreError::InconsistentState)?;
        authorize_message_target(row, &request.product.id)?;
        if let Some(arrival) = row.get::<_, Option<i64>>(4)? {
            let recorded: Option<String> = row.get(6)?;
            if !request.matches_pending_config(recorded.as_deref())? {
                return Err(StoreError::RequestConflict);
            }
            return Ok(MessageCheck::Replay(MessageAdmission::AlreadyDelivered(
                InboxReceipt {
                    arrival,
                    received_at: row
                        .get::<_, Option<f64>>(5)?
                        .ok_or(StoreError::InconsistentState)?,
                },
            )));
        }
        let Some(consumed) = replay::read_fact(row, 7)? else {
            return Ok(MessageCheck::New {
                previous: row.get(12)?,
            });
        };
        consumed
    };
    replay::consumed_retry(transaction, request, consumed).map(MessageCheck::Replay)
}

fn authorize_message_target(row: &Row<'_>, product_id: &str) -> Result<(), StoreError> {
    if !row.get::<_, bool>(0)? {
        return Err(StoreError::UnverifiedProduct);
    }
    if row
        .get::<_, Option<String>>(1)?
        .as_deref()
        .ok_or(StoreError::AgentNotFound)?
        != product_id
    {
        return Err(StoreError::Forbidden);
    }
    if row.get::<_, bool>(2)? {
        return Err(StoreError::TargetIsSubagent);
    }
    if row.get::<_, bool>(3)? {
        return Err(StoreError::SessionArchived);
    }
    Ok(())
}

fn decode_config(config: Option<&str>) -> Result<Option<Map<String, Value>>, StoreError> {
    config
        .map(|value| serde_json::from_str(value).map_err(|_| StoreError::InconsistentState))
        .transpose()
}

fn insert_inbox(
    transaction: &Transaction<'_>,
    request: &AdmitMessage,
    previous: i64,
) -> Result<(InboxReceipt, ReceiptVersions, Option<String>), StoreError> {
    let (arrival, received_at) = transaction.query_row(
        "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake,
                           config, request_id, source_principal, metadata, attachments,
                           compaction_intent, into_model_input, input_format, product_id)
         VALUES (?1, ?2, ?3, 'user_message', ?4, ?5, 1, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
         RETURNING arrival, received_at",
        params![
            request.session_id,
            request.agent_id,
            request.source_key,
            request.title,
            request.body,
            request.config,
            request.request_id,
            request.provenance,
            request.metadata,
            request.attachments,
            request.compaction_intent,
            request.into_model_input,
            request.input_format,
            request.product.id,
        ],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let (projection, waking_product) = write_inbox_revision(
        transaction,
        &request.product.id,
        &request.session_id,
        &request.agent_id,
        previous,
        (!is_config_update(request.input_format)).then_some(received_at),
    )?;
    Ok((InboxReceipt { arrival, received_at }, projection, waking_product))
}

macro_rules! inbox_revision_sql {
    ($($returning:expr),+ $(,)?) => { concat!(
        "UPDATE view_agent SET rev = rev + 1, agent_rev = rev + 1, inbox_rev = rev + 1,
            last_input_at = CASE WHEN parent_agent_id IS NULL AND ?5 IS NOT NULL
                                 AND (last_input_at IS NULL OR ?5 > last_input_at)
                                 THEN ?5 ELSE last_input_at END
         WHERE session_id = ?1 AND agent_id = ?2 AND rev = ?3 AND product_id = ?4
         RETURNING ", $($returning),+
    ) };
}

pub(super) fn write_withdraw_revision(
    transaction: &Transaction<'_>, product_id: &str, session_id: &str, agent_id: &str,
    previous: i64,
) -> Result<ReceiptVersions, StoreError> {
    let committed = transaction.prepare_cached(inbox_revision_sql!("rev"))?
        .query_row(params![session_id, agent_id, previous, product_id, None::<f64>], |row| row.get(0))
        .optional()?.ok_or(StoreError::InconsistentState)?;
    ReceiptVersions::new(previous, committed)
}

fn write_inbox_revision(
    transaction: &Transaction<'_>,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    previous: i64,
    conversation_at: Option<f64>,
) -> Result<(ReceiptVersions, Option<String>), StoreError> {
    // Pending configuration changes both views. Match the locked pre-write
    // revision and return it alongside the revision SQLite actually writes.
    let sql = inbox_revision_sql!("?3, rev, CASE WHEN ", wake_target_predicate!(), " THEN product_id END");
    let (previous, committed, waking_product) = transaction
        .prepare_cached(sql)?
        .query_row(params![session_id, agent_id, previous, product_id, conversation_at], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .optional()?
        .ok_or(StoreError::InconsistentState)?;
    Ok((ReceiptVersions::new(previous, committed)?, waking_product))
}
