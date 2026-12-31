mod close;
pub(super) use crate::store::commit::queue::CloseQueue;
#[path = "commit_projection.rs"]
mod commit_projection;
#[path = "commit/run_source.rs"]
pub(super) mod run_source;

use std::num::NonZeroU64;

use sqlx_core::{query::query, query_as::query_as, query_builder::QueryBuilder, query_scalar::query_scalar, row::Row};
use sqlx_mysql::{MySql, MySqlConnection};

use crate::bench_sql::{Phase, measure};
use crate::store::{
    blocking::approval_config::{FrozenConfigRows, freeze_approvals},
    LeaseToken, ReactiveCompaction, ReplayReceipt, RunCommit, RunCommitOutcome, RunCommitStore, RunRowKind,
    RunVersion, RunWriteGuard, StoreError,
    commit::{
        ObservationCapture, ObservationHead, PreparedRow, PreparedRunCommit,
        projection::{
            CommitPlan, FoldedRow, OpenPointers,
            plan_commit_with_process_registry,
        },
    },
    ToolDeliveryAction,
    compaction::{facts::reactive_checkpoint, usage::RunUsage},
    delivery::PreparedToolDelivery,
    journal::JOURNAL_FORMAT_VERSION,
    observe::{
        AgentStatus, AgentSummary, CompletedRun, TimelineEntry, decode_public_metadata, preview,
        docs::{CommitDocs, DocsBatch, DocsScope},
    },
};

use self::commit_projection::Checkpoint;
use super::{
    blocking::{pending_columns, validate_approval_names},
    database::{MysqlProvider, WriteStage, backend, comparison_now, db_now},
    delivery::PendingDelivery,
    delivery_facts::{ChildResultSource, DispatchSource, prepare_dispatch, prepare_result},
    lease::release_current,
    observe::{AgentParts, agent_document},
    parent_revision::{ParentAdvance, raise_for_product},
    replay::begin_read_snapshot,
    run_facts::{
        FactBatch, FactRow, WriteLimits, append_fact_with_delivery, inline_facts, journal_source_matches, json_key_bytes,
    },
    run_state::{AgentState, Target, decode_mcp_config_source, optional_unsigned, read_open_pointers, sql_sequence, unsigned},
};

impl RunCommitStore for MysqlProvider {
    async fn commit_run(&self, request: RunCommit<'_>) -> Result<RunCommitOutcome, StoreError> {
        self.commit_run_guarded(request, RunWriteGuard::unrestricted())
            .await
    }

    async fn commit_run_guarded(
        &self,
        request: RunCommit<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        self.commit_run_prepared(PreparedRunCommit::try_from(request)?, &guard, None).await
    }

    async fn commit_run_releasing_lease_guarded(
        &self,
        request: RunCommit<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        self.commit_run_prepared(
            PreparedRunCommit::try_from(request)?.releasing_lease()?,
            &guard,
            None,
        )
        .await
    }

    async fn confirm_run_releasing_lease(
        &self,
        request: RunCommit<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        self.confirm_run_prepared(&PreparedRunCommit::try_from(request)?.releasing_lease()?, None).await
    }

    async fn confirm_run_commit(
        &self,
        request: RunCommit<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        self.confirm_run_prepared(&PreparedRunCommit::try_from(request)?, None).await
    }
}

impl MysqlProvider {
    pub(super) async fn commit_run_prepared(
        &self,
        request: PreparedRunCommit,
        guard: &RunWriteGuard,
        delivery: Option<std::sync::Arc<PreparedToolDelivery>>,
    ) -> Result<RunCommitOutcome, StoreError> {
        let mut stage = WriteStage::default();
        let mut grouped = None;
        let result = self.bounded(async {
            let mut started = None;
            let mut turn = None;
            let admission;
            let request = std::sync::Arc::new(request);
            if let Some(kind) = self.closes.eligible(&request, delivery.as_deref()) {
                admission = std::sync::Arc::new(self.closes.admit().await?);
                let ticket = self.closes.enqueue(request.clone(), delivery.clone(), kind, guard.clone(), admission.clone());
                grouped = Some(ticket.phase());
                if let Some(outcome) = close::run(ticket, self, &mut started, &mut turn).await? {
                    return Ok(outcome);
                }
                grouped = None;
            }
            let target = Target { session_id: &request.session_id, agent_id: &request.agent_id };
            let mut conn = match started {
                Some(conn) => conn,
                None => self.begin_write().await?,
            };
            // This caller now executes its own transaction. It is the leader of a
            // single-member batch, whether it queued alone or a group released it.
                        crate::bench_sql::note_solo_batch(crate::bench_sql::BatchQueue::Commit);
            // The guard and the writes are one large state machine. Boxing them
            // keeps that state off the caller's stack.
            let outcome = Box::pin(commit_fresh_guarded(
                &mut conn, target, &request, guard, delivery.as_deref(), ParentAdvance::First, &self.masks,
            )).await?;
            // A replay changes nothing. Losing its COMMIT is not an unknown write.
            if matches!(outcome, RunCommitOutcome::AlreadyCommitted { .. }) {
                conn.commit().await?;
                return Ok(outcome);
            }
            stage.commit(conn, true).await?;
            Ok(outcome)
        }).await;
        if let Some(phase) = grouped {
            return phase.classify(WriteStage::BeforeCommit.classify(result));
        }
        stage.classify(result)
    }

    pub(super) async fn confirm_run_prepared(
        &self,
        request: &PreparedRunCommit,
        delivery: Option<&PreparedToolDelivery>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        self.bounded(async {
            let target = Target { session_id: &request.session_id, agent_id: &request.agent_id };
            let mut conn = begin_read_snapshot(self).await?;
            let result = run_source::confirm(&mut conn, target, request, delivery).await?;
            conn.commit().await?;
            Ok(result)
        }).await
    }
}

/// Append a new batch inside the caller's session write transaction. The guard
/// checks archive membership and exact replay, and locks the session main row
/// before the agent row. The caller owns the transaction and must commit or
/// roll it back.
pub(super) async fn commit_fresh(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    request: &PreparedRunCommit,
    masks: &crate::store::step_mask::MaskState,
) -> Result<RunCommitOutcome, StoreError> {
    commit_fresh_advancing(conn, target, request, ParentAdvance::First, masks).await
}

/// [`commit_fresh`], saying whether an earlier statement of the same transaction
/// has already raised a subagent's parent (SV-10).
pub(super) async fn commit_fresh_advancing(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    request: &PreparedRunCommit,
    advance: ParentAdvance,
    masks: &crate::store::step_mask::MaskState,
) -> Result<RunCommitOutcome, StoreError> {
    Box::pin(commit_fresh_guarded(
        conn, target, request, &RunWriteGuard::unrestricted(), None, advance, masks,
    )).await
}

#[allow(clippy::too_many_arguments)]
async fn commit_fresh_guarded(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    request: &PreparedRunCommit,
    guard: &RunWriteGuard,
    delivery: Option<&PreparedToolDelivery>,
    advance: ParentAdvance,
    masks: &crate::store::step_mask::MaskState,
) -> Result<RunCommitOutcome, StoreError> {
    // One statement: session main row, then the subject agent, plus archive,
    // exact replay and the agent head. The lease row is not locked; every
    // lease writer takes the session lock first. MySQL fixes NOW() at the
    // start of this statement, before the lock wait, so the clock statement
    // after it is what the deadline is compared with.
    let guarded = measure(
        Phase::Lock,
        Box::pin(read_commit_guard(conn, target, request, delivery, masks)),
    ).await?;
    let head = match guarded {
        Guarded::Replay(receipt) => return Ok(RunCommitOutcome::AlreadyCommitted { receipt }),
        Guarded::Fresh(head) => head,
    };
    #[cfg(feature = "exact-fault-hooks")]
    let fault_main_agent = head.parent_agent_id.is_none();
    #[cfg(feature = "exact-fault-hooks")]
    let park_before_commit = request.closes_text_step() && fault_main_agent;
    // The post-lock clock may still find a replay of the original request.
    let failed_rows;
    let open_model_seq = head.open.as_ref().map(|open| open.model_seq);
    let rows = if let Some(step_end) = request.fresh_step_end(open_model_seq, delivery)? {
        failed_rows = [step_end, request.rows[0].clone()];
        &failed_rows[..]
    } else {
        &request.rows
    };
    let outcome = Box::pin(write_facts_with_delivery(
        conn, target, head, &request.run_id, rows, guard, delivery, advance, Some(request), None,
    )).await?;
    // The clock statement can discover a replay the guard's snapshot missed.
    // That decision has written nothing; the run-end cleanup below must not run.
    if matches!(outcome, RunCommitOutcome::AlreadyCommitted { .. }) {
        return Ok(outcome);
    }
    // Check fresh DB time after all writes, including any wait on delivery order or outbox insertion.
    if request.tail().releases_lease() {
        release_current(conn, target.session_id, target.agent_id, &request.lease).await?;
    }
    // The final credential check and all writes are complete. The caller
    // still owns the transaction and has not sent COMMIT.
    #[cfg(feature = "exact-fault-hooks")]
    if fault_main_agent
        && let Some(cut) = crate::exact_fault::commit_cut(
            park_before_commit,
            request.rows.iter().any(|row| row.kind == crate::store::RunRowKind::ModelCall)
                && request.rows.iter().any(|row| row.kind == crate::store::RunRowKind::ToolDispatched),
            request.tail() == crate::store::commit::CommitTail::Suspend,
        )
    {
        crate::exact_fault::pause(cut, target.session_id, target.agent_id);
    }
    // Internal test fixture (`exact-fault-hooks`): the batch carrying the
    // environment boundary notice has written its row and re-checked the
    // lease inside this transaction; COMMIT has not been issued. The notice
    // never shares a transaction with a text close, a dispatch or a lease
    // release, so it cannot reach the gate above.
    #[cfg(feature = "exact-fault-hooks")]
    if fault_main_agent
        && crate::exact_fault::is_prepared_boundary_notice(&request.rows)
    {
        crate::exact_fault::pause(
            crate::exact_fault::Cut::BeforeBoundaryNoticeCommit,
            target.session_id,
            target.agent_id,
        );
    }
    Ok(outcome)
}

struct CommitHead<'a> {
    product_id: &'a str,
    /// CF-30: the provider's mask state, for the timeline cards this batch
    /// projects.
    masks: crate::store::step_mask::MaskState,
    /// CF-30: the configuration text the step's cards are masked with, read by
    /// the same guard statement (`config_seq` is read beside it). `None` on a
    /// path that read no configuration, or for an agent that has none; which of
    /// the two is decided from `config_seq` where the mask is built.
    step_config: Option<String>,
    stored_tool_sources: Option<String>,
    mcp_config_source: Option<NonZeroU64>,
    version: RunVersion,
    config_seq: u64,
    /// The session's allocation watermark read from the main row beside the
    /// subject. The subject's own `version.journal_seq` stays its upper bound.
    journal_head: u64,
    /// Only present when the locked main row is this agent’s direct parent.
    locked_parent_rev: Option<i64>,
    step: u64,
    environment_notice_step: Option<u64>,
    open: Option<OpenPointers>,
    last_step_end_seq: Option<u64>,
    step_recovery: Option<String>,
    parent_agent_id: Option<std::borrow::Cow<'a, str>>,
    source_principal: Option<String>,
    subagent_definitions: Option<String>,
    child_result: Option<ChildResultSource>,
    context_used: Option<u64>,
    model_metrics: Option<String>,
    limits: Option<WriteLimits>,
    /// R-06. What the fence read for the public documents of a main agent's
    /// eligible checkpoint: `None` for every other batch, and `Some(None)`
    /// when that batch cannot publish from this transaction.
    publication: Option<Option<Publication>>,
}

/// R-06. The session owner and the agent columns the commit leaves unchanged,
/// read by the fence of a main agent's checkpoint. Together with the
/// plan they give the agent document its committed value without another read.
struct Publication {
    product_id: String,
    /// The stored tool source summaries. A text-only final batch discovers no
    /// source, so this is the committed list.
    tool_sources: Option<String>,
    inherited_subagents: Option<String>,
    config: Option<String>,
    config_request_id: Option<String>,
    metadata: Option<String>,
    last_title: Option<String>,
    started_at: Option<f64>,
    last_input_at: Option<f64>,
}

enum Guarded<'a> {
    Replay(ReplayReceipt),
    Fresh(CommitHead<'a>),
}

async fn read_commit_guard<'a>(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    request: &'a PreparedRunCommit,
    delivery: Option<&PreparedToolDelivery>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<Guarded<'a>, StoreError> {
    let last = request.rows.last().ok_or(StoreError::RequestConflict)?;
    let ends_run = request.tail().ends_run();
    let resolves_tools = request.resolves_tools();
    let capture = request.observation_capture(delivery.is_some());
    let project = capture.is_some();
    let read_prior_answer = request.needs_prior_answer();
    // CP-13 / C-03: this statement is the session fence. It locks the product's
    // main row through `view_agent_session_fence` — the index admission locks —
    // before the subject agent (`JOIN_FIXED_ORDER`). A primary-key lock does not
    // queue behind that index, so an admission that queued first would commit
    // unseen. This statement's read view is fixed before the lock wait. Under
    // READ COMMITTED the locked `view_agent` columns can see a commit that
    // landed during the wait, but the non-locking anchor join, archive block,
    // and directory cannot. Those are checked on the clock
    // statement, which starts only after this lock is held, together with the
    // manual-compaction gate. A replay this snapshot can already see is decided
    // before the lease: C-02 returns the original receipt even after the
    // credential is gone. `lease_live` uses this statement's NOW(), which is
    // fixed before the lock wait; it only rejects a credential that was already
    // expired.
    let row = query(concat!(
        "SELECT /*+ JOIN_FIXED_ORDER() */
                arch.archived AS archived,
                j.run_id COLLATE utf8mb4_0900_ai_ci AS replay_run_id,
                j.seq AS replay_seq, j.first_seq AS replay_first_seq,
                j.revision AS replay_revision, j.preceding_seq AS replay_preceding,
                j.batch_digest AS replay_digest,
                l.expires_at, IF(l.expires_at > ", comparison_now!(), ", TRUE, FALSE) AS lease_live,
                a.product_id = ? AS owns_subject,
                a.status COLLATE utf8mb4_0900_ai_ci AS status,
                a.run_id COLLATE utf8mb4_0900_ai_ci AS run_id,
                a.step, a.rev, a.folded_through, a.config_seq, a.context_used, a.model_metrics, a.last_step_end_seq, a.step_recovery,
                a.environment_notice_step,
                JSON_VALUE(a.config_sources, '$.mcps' RETURNING SIGNED ERROR ON ERROR) AS mcp_config_source,
                m.journal_head AS session_head,
                IF(a.parent_agent_id = m.agent_id, m.rev, NULL) AS locked_parent_rev,
                a.parent_agent_id COLLATE utf8mb4_0900_ai_ci AS parent_agent_id,
                a.open_model_seq, a.open_model_outcome COLLATE utf8mb4_0900_ai_ci AS open_model_outcome,
                CASE WHEN a.open_model_seq IS NOT NULL THEN a.open_tools END AS open_tools,
                CASE WHEN j.seq IS NULL AND (? OR (? AND a.parent_agent_id IS NOT NULL))
                    THEN a.source_principal END AS source_principal,
                CASE WHEN j.seq IS NULL AND ? AND a.parent_agent_id IS NULL THEN
                    CASE WHEN a.config IS NOT NULL AND NOT JSON_VALID(a.config) THEN ''
                         ELSE CAST(JSON_EXTRACT(a.config, '$.subagents') AS CHAR CHARACTER SET utf8mb4)
                    END
                END AS subagent_definitions,
                CASE WHEN j.seq IS NULL AND ? AND a.parent_agent_id IS NOT NULL
                    THEN a.subagent_result END AS prior_answer,
                CASE WHEN j.seq IS NULL AND ? AND a.parent_agent_id IS NOT NULL
                    THEN a.answer_seq END AS prior_answer_seq,
                CASE WHEN ? THEN a.product_id COLLATE utf8mb4_0900_ai_ci END AS product_id,
                CASE WHEN ? OR (? AND a.parent_agent_id IS NULL AND a.blocks IS NULL)
                    THEN a.tool_sources END AS stored_tool_sources,
                CASE WHEN ? AND a.parent_agent_id IS NULL AND a.blocks IS NULL THEN a.inherited_subagents END AS inherited_subagents,
                CASE WHEN ? THEN a.config END AS step_config,
                CASE WHEN ? THEN a.config_request_id COLLATE utf8mb4_0900_ai_ci END AS config_request_id,
                CASE WHEN ? AND a.parent_agent_id IS NULL AND a.blocks IS NULL THEN a.metadata END AS metadata,
                CASE WHEN ? OR (j.seq IS NULL AND ? AND a.parent_agent_id IS NOT NULL)
                    THEN a.last_title END AS last_title,
                CASE WHEN ? THEN a.started_at END AS started_at,
                CASE WHEN ? THEN a.last_input_at END AS last_input_at,
                a.blocks IS NOT NULL AS has_blocks,
                a.last_completed IS NOT NULL AS has_previous_completion,
                a.context_archive_seq,
                CAST(@@SESSION.max_allowed_packet AS SIGNED) AS max_packet
         FROM (SELECT EXISTS (SELECT 1 FROM archive_block WHERE product_id = ? AND session_id = ?) AS archived) AS arch
         LEFT JOIN view_agent AS m FORCE INDEX (view_agent_session_fence)
           ON m.product_id = ? AND m.main_session_id = ? AND m.parent_agent_id IS NULL
          AND m.creation_state = 'created'
         LEFT JOIN lease AS l
           ON l.session_id = ? AND l.agent_id = ? AND l.token = ?
         LEFT JOIN view_agent AS a
           ON a.session_id = l.session_id AND a.agent_id = l.agent_id AND a.product_id = l.product_id
          AND a.creation_state = 'created'
         LEFT JOIN run_source_identity AS j
           ON arch.archived = 0 AND j.product_id = ? AND j.session_id = ? AND j.agent_id = ?
          AND EXISTS (SELECT 1 FROM view_agent AS v
                      WHERE v.product_id = j.product_id AND v.session_id = j.session_id AND v.agent_id = j.agent_id)
          AND ",
        journal_source_matches!(j, "?"),
        " FOR UPDATE OF m, a",
    ))
    // Placeholders follow the statement: the SELECT CASE flags, then the FROM
    // clause (archive, main row, lease, replay identity, source key twice).
    .bind(&request.product_id)
    .bind(delivery.is_some())
    .bind(ends_run)
    .bind(delivery.is_some_and(|delivery| matches!(&delivery.action, ToolDeliveryAction::CreateSubagent(_))))
    .bind(read_prior_answer)
    .bind(read_prior_answer)
    .bind(project)
    .bind(resolves_tools)
    .bind(project)
    .bind(project)
    .bind(masks.is_wired() || project || resolves_tools)
    .bind(project)
    .bind(project)
    .bind(project)
    .bind(ends_run)
    .bind(project)
    .bind(project)
    .bind(&request.product_id)
    .bind(target.session_id)
    .bind(&request.product_id)
    .bind(target.session_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&request.lease.0)
    .bind(&request.product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&last.source_key)
    .bind(&last.source_key)
    .fetch_one(&mut *conn)
    .await
    .map_err(backend)?;
    let replay = run_source::replay_decision(request, delivery, run_source::SourceReplay {
        archived: row.try_get("archived").map_err(backend)?,
        run_id: row.try_get("replay_run_id").map_err(backend)?,
        seq: row.try_get("replay_seq").map_err(backend)?,
        first_seq: row.try_get("replay_first_seq").map_err(backend)?,
        revision: row.try_get("replay_revision").map_err(backend)?,
        preceding: row.try_get("replay_preceding").map_err(backend)?,
        digest: row.try_get("replay_digest").map_err(backend)?,
    })?;
    if let Some(receipt) = replay {
        return Ok(Guarded::Replay(receipt));
    }
    if row.try_get::<Option<f64>, _>("expires_at").map_err(backend)?.is_none()
        || !row.try_get::<bool, _>("lease_live").map_err(backend)?
    {
        // A terminal commit can publish the receipt and delete the lease while
        // this guard waits for the session fence. Use a fresh read to confirm it.
        return run_source::confirm(conn, target, request, delivery)
            .await?
            .map(Guarded::Replay)
            .ok_or(StoreError::LeaseDenied);
    }
    decode_commit_head(row, request, masks, ends_run, resolves_tools, capture)
}

fn decode_commit_head<'a>(
    row: sqlx_mysql::MySqlRow, request: &'a PreparedRunCommit,
    masks: &crate::store::step_mask::MaskState, ends_run: bool, resolves_tools: bool,
    capture: Option<ObservationCapture>,
) -> Result<Guarded<'a>, StoreError> {
    let status = row.try_get::<Option<&str>, _>("status").map_err(backend)?
        .ok_or(StoreError::AgentNotFound)?;
    if !row.try_get::<bool, _>("owns_subject").map_err(backend)? {
        return Err(StoreError::Forbidden);
    }
    let seq = |name| unsigned(row.try_get(name).map_err(backend)?);
    let optional = |name| optional_unsigned(row.try_get(name).map_err(backend)?);
    let journal_seq = seq("folded_through")?;
    let version = RunVersion { journal_seq, revision: seq("rev")? };
    // The session watermark is never behind the subject's last fact.
    let journal_head = seq("session_head")?;
    if journal_head < journal_seq {
        return Err(StoreError::InconsistentState);
    }
    let step = seq("step")?;
    let config_seq = seq("config_seq")?;
    let open_model_seq = optional("open_model_seq")?;
    let last_step_end_seq = optional("last_step_end_seq")?;
    let context_used = optional("context_used")?;
    if journal_seq == 0 || config_seq > journal_seq
        || [open_model_seq, last_step_end_seq].into_iter().flatten().any(|seq| seq == 0 || seq > journal_seq)
    {
        return Err(StoreError::InconsistentState);
    }
    let run_id: Option<&str> = row.try_get("run_id").map_err(backend)?;
    // A terminal batch committed during the wait is already idle and its
    // journal has moved, while this statement's anchor join still shows
    // nothing. Rejecting the idle status here would hide that replay (C-02).
    // The clock statement decides archive, replay, then lease and conflict.
    // A batch whose journal still matches is a different request.
    if request.expected.journal_seq == journal_seq
        && (status != "running" || run_id != Some(request.run_id.as_str()))
    {
        return Err(StoreError::RequestConflict);
    }
    if config_seq == 0 {
        return Err(StoreError::InconsistentState);
    }
    // `folded_through` is a locked column, so it can already name a batch that
    // committed during the wait while the anchor join above still shows nothing.
    // Rejecting here would turn that same-batch retry into `RequestConflict`
    // (C-02). The clock statement re-reads the anchor and decides.
    if request.expected.revision > version.revision {
        return Err(StoreError::RequestConflict);
    }
    let open = if open_model_seq.is_some() {
        OpenPointers::decode(
            open_model_seq,
            row.try_get("open_model_outcome").map_err(backend)?,
            row.try_get("open_tools").map_err(backend)?,
            step,
            journal_seq,
        )?
    } else {
        None
    };
    let parent: Option<String> = row.try_get("parent_agent_id").map_err(backend)?;
    let child_result = if ends_run && parent.is_some() {
        Some(ChildResultSource {
            title: row.try_get("last_title").map_err(backend)?,
            answer: row.try_get("prior_answer").map_err(backend)?,
            answer_seq: row.try_get("prior_answer_seq").map_err(backend)?,
        })
    } else {
        None
    };
    let limits = WriteLimits::for_packet(row.try_get("max_packet").map_err(backend)?)?;
    // R-06. The guard captures a main agent's document. Blocks and child
    // directory changes are checked separately before that document can publish.
    let step_config: Option<String> = row.try_get("step_config").map_err(backend)?;
    let publication = capture.map(|capture| -> Result<_, StoreError> {
        if !capture.complete(ObservationHead {
            is_child: parent.is_some(),
            has_blocks: row.try_get("has_blocks").map_err(backend)?,
            has_previous_completion: row.try_get("has_previous_completion").map_err(backend)?,
            context_used,
            context_archive_seq: row.try_get("context_archive_seq").map_err(backend)?,
        }) {
            return Ok(None);
        }
        let text = |name: &'static str| row.try_get::<Option<String>, _>(name).map_err(backend);
        let publication = Publication {
            product_id: row.try_get("product_id").map_err(backend)?,
            tool_sources: text("stored_tool_sources")?,
            inherited_subagents: text("inherited_subagents")?,
            config: step_config.clone(),
            config_request_id: text("config_request_id")?,
            metadata: text("metadata")?,
            last_title: text("last_title")?,
            started_at: row.try_get("started_at").map_err(backend)?,
            last_input_at: row.try_get("last_input_at").map_err(backend)?,
        };
        Ok(Some(publication))
    }).transpose()?;
    Ok(Guarded::Fresh(CommitHead {
        product_id: &request.product_id,
        masks: masks.clone(),
        step_config,
        stored_tool_sources: if resolves_tools { row.try_get("stored_tool_sources").map_err(backend)? } else { None },
        mcp_config_source: decode_mcp_config_source(&row, config_seq)?,
        version, config_seq, journal_head, step, open, last_step_end_seq, context_used,
        model_metrics: row.try_get("model_metrics").map_err(backend)?,
        step_recovery: row.try_get("step_recovery").map_err(backend)?,
        environment_notice_step: optional("environment_notice_step")?,
        locked_parent_rev: row.try_get("locked_parent_rev").map_err(backend)?,
        parent_agent_id: parent.map(std::borrow::Cow::Owned),
        source_principal: row.try_get("source_principal").map_err(backend)?,
        subagent_definitions: row.try_get("subagent_definitions").map_err(backend)?,
        child_result,
        limits: Some(limits),
        publication,
    }))
}

/// The caller holds the session and agent locks and authorizes these facts.
/// Product and patrol settlement of a block does not require an execution lease.
pub(super) async fn write_facts(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    state: &AgentState,
    run_id: &str,
    rows: &[PreparedRow],
    guard: &RunWriteGuard,
    masks: &crate::store::step_mask::MaskState,
) -> Result<RunCommitOutcome, StoreError> {
    let journal_head = read_session_head(conn, &state.product_id, target.session_id).await?;
    let open = read_open_pointers(conn, target, state).await?;
    write_facts_at(conn, target, state, run_id, rows, guard, journal_head, open, masks, None).await
}

/// [`write_facts`] when the caller already holds the session lock and has read
/// the allocation watermark and the open step. Inbox settlement uses this so
/// those two reads are not repeated.
pub(super) async fn write_facts_at(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    state: &AgentState,
    run_id: &str,
    rows: &[PreparedRow],
    guard: &RunWriteGuard,
    journal_head: u64,
    open: Option<OpenPointers>,
    masks: &crate::store::step_mask::MaskState,
    settlement: Option<Settlement>,
) -> Result<RunCommitOutcome, StoreError> {
    let head = CommitHead {
        product_id: &state.product_id,
        masks: masks.clone(),
        // A block's end row merges a verdict into a card whose call triple was
        // masked when the block started; it writes no new model-output text,
        // and this path read no configuration.
        step_config: None,
        stored_tool_sources: None,
        mcp_config_source: state.mcp_config_source,
        version: state.version,
        config_seq: state.config_seq,
        journal_head,
        locked_parent_rev: None,
        step: state.step,
        environment_notice_step: state.environment_notice_step,
        open,
        last_step_end_seq: state.last_step_end_seq,
        step_recovery: state.step_recovery.clone(),
        parent_agent_id: state.parent_agent_id.as_deref().map(std::borrow::Cow::Borrowed),
        source_principal: None,
        subagent_definitions: None,
        child_result: None,
        context_used: state.context_used,
        model_metrics: state.model_metrics.clone(),
        limits: None,
        // A block's settlement is never a text-only final batch.
        publication: None,
    };
    Box::pin(write_facts_with_delivery(
        conn, target, head, run_id, rows, guard, None, ParentAdvance::First, None, settlement,
    )).await
}

#[allow(clippy::too_many_arguments)]
async fn write_facts_with_delivery(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    head: CommitHead<'_>,
    run_id: &str,
    rows: &[PreparedRow],
    guard: &RunWriteGuard,
    delivery: Option<&PreparedToolDelivery>,
    advance: ParentAdvance,
    // The commit whose anchor, archive block, and publication gate the clock
    // statement re-reads. `None` for a block settlement, which has no replay.
    replay_of: Option<&PreparedRunCommit>,
    settlement: Option<Settlement>,
) -> Result<RunCommitOutcome, StoreError> {
    let lease = replay_of.map(|request| &request.lease);
    let ends_run = replay_of.is_some_and(|request| request.tail().ends_run());
    let manual_compaction = replay_of.is_some_and(PreparedRunCommit::checks_manual_compaction);
    let previous = head.version;
    let model_seq = head.open.as_ref().map(|open| open.model_seq);
    // The session lock protects the contiguous range. The main agent updates
    // the allocation watermark with its own projection. A direct child can
    // update both locked rows together when it advances the parent.
    // Reserving that range is a write, so it waits until the clock statement
    // has decided this batch is not a replay and the session is not archived.
    let main_head = head.parent_agent_id.is_none().then_some(head.journal_head);
    // The locked journal sequence can already be a batch that committed during
    // the wait. Planning from that head rejects the same batch — its step is
    // already open — before the ordinary clock statement could see the anchor.
    // Re-read only on that mismatch. A fresh commit, whose sequence still
    // matches, keeps the single clock statement below.
    if let Some(request) = replay_of.filter(|request| request.expected.journal_seq != previous.journal_seq) {
        let anchor_key = rows.last().map(|row| row.source_key.as_str()).ok_or(StoreError::InconsistentState)?;
        let probe = read_lease_clock(
            conn, target, head.product_id, request.lease.0.as_str(), manual_compaction, anchor_key,
            None, ends_run,
        ).await?;
        let credential_missing = probe.credential_missing;
        let expired = probe.deadline.is_some_and(|expires_at| expires_at <= probe.compare_at);
        let post = probe.post_lock.ok_or(StoreError::InconsistentState)?;
        // Archive, then an exact replay, including a terminal batch whose
        // commit deleted the lease. A missing credential refuses only a batch
        // that was not already committed.
        if let Some(receipt) = run_source::replay_decision(request, delivery, post.replay)? {
            return Ok(RunCommitOutcome::AlreadyCommitted { receipt });
        }
        if credential_missing || expired {
            return Err(StoreError::LeaseDenied);
        }
        return Err(StoreError::RequestConflict);
    }
    let mut plan = plan_commit_with_process_registry(
        previous, head.journal_head, head.step, head.open, head.last_step_end_seq, rows, true,
    )?;
    let main_head = main_head.map(sql_sequence).transpose()?;
    sql_sequence(plan.version.journal_seq)?;
    plan.record_tool_state(run_id)?;
    let records_overflow = reactive_checkpoint(rows, ReactiveCompaction::None)?;
    let transport = plan.transport_update(run_id)?.into_columns();
    let anchor_key = replay_of.and_then(|_| rows.last().map(|row| row.source_key.as_str()));
    let publication_floor = head.publication.as_ref().is_some_and(Option::is_some)
        .then(|| sql_sequence(previous.revision)).transpose()?;
    let clock = if let Some(sample) = settlement {
        // C-04. The post-lock inbox check already sampled both clocks. Only
        // this one-row settlement has no earlier keys or credential to check.
        if replay_of.is_some()
            || !matches!(rows, [row] if row.kind == RunRowKind::WaitEnded)
            || !plan.model_call_ids.is_empty()
        {
            return Err(StoreError::InconsistentState);
        }
        ClockGate {
            now: sample.now, compare_at: sample.compare_at, limits: sample.limits,
            deadline: None, credential_missing: false, pending_manual: false,
            keys_exist: false, post_lock: None,
        }
    } else {
        check_new_keys_and_time(
            conn, target, head.product_id, &plan, head.limits, lease.map(|token| token.0.as_str()),
            manual_compaction, anchor_key, publication_floor, ends_run,
        ).await?
    };
    let mut publication = head.publication;
    let mut last_running_agent = false;
    let mut retire_notices = None;
    if let Some(post) = clock.post_lock {
        let withheld = post.publication_withheld;
        let running = post.last_running_agent;
        if let Some(request) = replay_of {
            // Archive and an exact replay both leave this transaction with no
            // writes. The anchor join in the guard could not see either when
            // they committed during its lock wait.
            if let Some(receipt) = run_source::replay_decision(request, delivery, post.replay)? {
                return Ok(RunCommitOutcome::AlreadyCommitted { receipt });
            }
            if previous.journal_seq != request.expected.journal_seq {
                return Err(StoreError::RequestConflict);
            }
            if withheld {
                publication = Some(None);
            }
            if ends_run {
                last_running_agent = running;
            }
            if post.has_hook_notices {
                retire_notices = request.retired_hook_run();
            }
        }
    }
    // The guard's deadline is a snapshot from before it waited on the session
    // row. This clock statement runs after that wait. A replay already
    // returned. A missing or expired credential refuses the write; a content
    // conflict is only for a batch that still holds one.
    if clock.credential_missing || clock.deadline.is_some_and(|expires_at| expires_at <= clock.compare_at) {
        return Err(StoreError::LeaseDenied);
    }
    if clock.keys_exist {
        return Err(StoreError::RequestConflict);
    }
    refuse_pending_manual(clock.pending_manual)?;
    // Both rows stay locked through projection. Bind the new parent revision
    // twice since MySQL does not order assignments in a multi-table UPDATE.
    let mut parent_revision = None;
    let raise_parent = advance.should_raise(previous, plan.version);
    if raise_parent && let (Some(parent), Some(rev)) = (head.parent_agent_id.as_deref(), head.locked_parent_rev) {
        let next = rev.checked_add(1).filter(|v| *v > 0).ok_or(StoreError::InconsistentState)?;
        parent_revision = Some(crate::store::observe::docs::ParentRevision {
            agent_id: parent.to_owned(), revision: next,
        });
    } else if main_head.is_none() {
        reserve_session_head(
            conn, head.product_id, target.session_id, head.journal_head, previous.journal_seq, rows.len(),
        ).await?;
    }
    plan.fold_metrics(head.model_metrics.as_deref(), run_id)?;
    plan.delta.context_used = fold_run_usage(
        conn, target, head.product_id, head.context_used, head.step_config.as_deref(), &plan.rows,
    ).await?;
    plan.delta.context_archive_seq = plan.context_archive_seq()?.map(|seq| seq as u64);
    let (occurred_at, compare_at, limits) = (clock.now, clock.compare_at, clock.limits);
    plan.delta.occurred_at = occurred_at;
    plan.stamp_messages(occurred_at);
    // L-04: the receipt's remaining time is that same deadline minus this
    // statement's clock. An UPDATE OK packet cannot return the difference, and
    // another read would be a round trip. The tail rechecks `expires_at > NOW()`
    // after every write. A block settlement has no credential to declare. A
    // released credential confers no execution right, even for a parked Run.
    let lease_remaining_seconds = replay_of.zip(clock.deadline)
        .and_then(|(request, expires_at)| request.tail().lease_sample(expires_at - compare_at));
    let catalogue = plan.catalogue(head.stored_tool_sources.as_deref(), head.step_config.as_deref(), head.mcp_config_source)?;
    let checkpoint = Checkpoint {
        target, product_id: head.product_id, run_id, limits, is_main: head.parent_agent_id.is_none(),
        masks: head.masks.clone(),
        mask_config: crate::store::step_mask::MaskConfig::read(head.step_config.as_deref(), head.config_seq),
        batch: FactBatch { first_seq: plan.first_seq, version: plan.version, occurred_at },
        catalogue_facts: &catalogue.facts,
        capture_public_entries: publication.as_ref().is_some_and(Option::is_some)
            && plan.delta.context_used.is_some(),
    };
    guard.check()?;
    let mut entries = Some(Vec::new());
    validate_approval_names(
        conn, target, head.product_id, run_id, model_seq, &plan, head.step_recovery.as_deref(),
    ).await?;
    let dispatch_source = DispatchSource {
        parent: head.parent_agent_id.as_deref(),
        principal: head.source_principal.as_deref(),
        definitions: head.subagent_definitions.as_deref(),
    };
    let (dispatch, directory_revision) =
        write_checkpoint(conn, &checkpoint, &plan.rows, delivery, dispatch_source, &mut entries).await?;
    let recovery = project_step_recovery(
        conn,
        &checkpoint,
        &plan,
        model_seq.is_some(),
        head.last_step_end_seq,
        head.step_recovery.as_deref(),
    ).await?;
    let child_result = if let (Some(terminal), Some(parent)) = (&plan.terminal, head.parent_agent_id.as_deref()) {
        let result = prepare_result(
            conn, target, head.product_id, parent, plan.version.journal_seq,
            terminal.outcome, plan.subagent_answer(),
            head.child_result.ok_or(StoreError::InconsistentState)?, head.source_principal,
        ).await?;
        plan.delta.result_delivery_queued = true;
        Some(result)
    } else {
        None
    };
    let registered_process = plan.rows.iter().any(|row| row.background_process.is_some());
    plan.delta.process_directory_revision = directory_revision;
    super::tool_state::apply(
        conn, head.product_id, target.session_id, target.agent_id, &plan.delta.tool_state,
    ).await?;
    if let Some(workspaces) = &plan.delta.workspaces {
        let raw: String = sqlx_core::query_scalar::query_scalar(
            "SELECT config FROM view_agent WHERE session_id = ? AND agent_id = ? AND product_id = ?",
        ).bind(target.session_id).bind(target.agent_id).bind(head.product_id).fetch_one(&mut *conn).await
            .map_err(backend)?;
        let config = workspaces.apply_to_text(&raw)?;
        query("UPDATE view_agent SET config = ? WHERE session_id = ? AND agent_id = ? AND product_id = ?")
            .bind(config).bind(target.session_id).bind(target.agent_id).bind(head.product_id).execute(&mut *conn).await
            .map_err(backend)?;
    }
    let environment_notice_step = plan.environment_notice_step(head.step, head.environment_notice_step);
    let answer = if let Some(result) = &child_result {
        Some((result.preview.as_deref(), result.answer_seq))
    } else if head.parent_agent_id.is_some() && let Some((seq, text)) = plan.subagent_answer() {
        Some((Some(text), Some(sql_sequence(seq)?)))
    } else {
        None
    };
    let parent = parent_revision.as_ref().map(|parent| ParentProjection {
        agent_id: &parent.agent_id,
        revision: parent.revision,
        journal_head: head.journal_head,
    });
    // A continuing Run can seal on the final projection if it has no later
    // writes. Deliveries still seal after the order row, and releases check
    // the credential again on DELETE. Block settlements hold the session lock.
    let releases = replay_of.is_some_and(|request| request.tail().releases_lease());
    let projection_receipt = if (main_head.is_some() || parent.is_some())
        && delivery.is_none() && !records_overflow
    {
        Some((run_source::ReceiptFields::new(rows, None)?, lease.filter(|_| !releases)))
    } else {
        None
    };
    project_agent(conn, &checkpoint, previous, &plan, transport, registered_process, records_overflow,
        catalogue.projection.as_deref(), environment_notice_step, main_head, parent, answer,
        projection_receipt.as_ref(), recovery.as_deref()).await?;
    // The agent update and the receipt use the same planned catalogue. When
    // there is no catalogue change, both retain the value from the locked row.
    if let Some(tool_sources) = catalogue.projection
        && let Some(Some(publication)) = publication.as_mut()
    {
        publication.tool_sources = Some(tool_sources);
    }
    plan.delta.session_became_idle = plan.terminal.is_some() && last_running_agent;
    // SV-10: this batch changed a subagent's agent-state document (SV-09), so the
    // parent's revision rises in the same transaction. `agent_rev` moved exactly
    // when the batch's document revision did, the condition `project_agent` used.
    if raise_parent && parent_revision.is_none()
        && let Some(parent) = head.parent_agent_id.as_deref()
    {
        let committed = raise_for_product(conn, head.product_id, target.session_id, target.agent_id, parent).await?;
        parent_revision = Some(crate::store::observe::docs::ParentRevision {
            agent_id: parent.to_owned(),
            revision: committed,
        });
    }
    // Take the session's order counter after local writes, keeping the dispatch before
    // the terminal result if this batch contains both. The receipt seal follows
    // it, so a wait on the order row is inside the lease check (L-04).
    for pending in dispatch.into_iter().chain(child_result.and_then(|result| result.delivery)) {
        pending.publish(conn).await?;
    }
    // Otherwise the receipt carries the final lease check, except on a
    // terminal batch whose credential is deleted after cleanup.
    if let Some(token) = lease.filter(|_| !ends_run && projection_receipt.is_none()) {
        run_source::seal(
            conn, head.product_id, target, rows, delivery, plan.version,
            plan.first_seq, previous.journal_seq, token,
        ).await?;
    } else if projection_receipt.is_none() {
        run_source::record(
            conn, head.product_id, target, rows, delivery, plan.version,
            plan.first_seq, previous.journal_seq,
        ).await?;
    }
    // HK-14. Notice writers take the same session lock. The post-lock
    // clock sees notices committed while waiting, and this batch cannot add
    // any. Only the owning Run may remove its notices, before lease release.
    if let Some(hook_run_id) = retire_notices {
        query("DELETE FROM inbox WHERE product_id = ? AND session_id = ? AND agent_id = ?
               AND hook_run_id = ? AND CAST(hook_run_id AS BINARY) = CAST(? AS BINARY)")
            .bind(head.product_id).bind(target.session_id).bind(target.agent_id).bind(hook_run_id).bind(hook_run_id)
            .execute(&mut *conn).await.map_err(backend)?;
    }
    // R-06. The agent row now holds its committed value and the cards are
    // written: assemble the public documents of this interval from what the
    // transaction already knows. Nothing below reads.
    plan.delta.observation = direct_observation(
        publication.as_ref(),
        target,
        run_id,
        previous,
        &plan,
        occurred_at,
        plan.terminal.as_ref().map(|terminal| terminal.outcome),
        entries,
    );
    Ok(RunCommitOutcome::Committed {
        previous,
        version: plan.version,
        delta: plan.delta,
        lease_remaining_seconds,
        parent_revision,
        // No commit transaction reads the product auth columns; the receipt
        // never adds a query for them.
        product_auth: None,
    })
}

/// R-06. Direct publication is limited to complete, unblocked main-agent
/// checkpoints. The locked row supplies the stable fields, the plan supplies
/// all changes. The worker still checks watch interest and interval coverage.
#[allow(clippy::too_many_arguments)]
fn direct_observation(
    publication: Option<&Option<Publication>>,
    target: Target<'_>,
    run_id: &str,
    previous: RunVersion,
    plan: &CommitPlan<'_>,
    occurred_at: f64,
    outcome: Option<&str>,
    entries: Option<Vec<TimelineEntry>>,
) -> Option<std::sync::Arc<DocsBatch>> {
    let publication = publication?.as_ref()?;
    // A usage the batch did not complete leaves the context usage to the read
    // path, which alone can estimate it.
    let context_used = plan.delta.context_used?;
    let (from_rev, to_rev) = (
        i64::try_from(previous.revision).ok()?,
        i64::try_from(plan.version.revision).ok()?,
    );
    if plan.delta.workspaces.is_some()
        || plan.delta.context_archive_seq.unwrap_or(0) != 0
        || plan.rows.iter().any(|row| row.background_process.is_some())
    {
        return None;
    }
    let scope = DocsScope::new(
        crate::store::observe::ObserveTarget { session_id: target.session_id, agent_id: target.agent_id },
        &publication.product_id,
    );
    let entries = entries?;
    let docs = CommitDocs::capture(scope, from_rev, to_rev, entries.len(), || Some(entries))?;
    let (status, last_completed, tool_call_ids) = match outcome {
        Some("completed") => (AgentStatus::Idle, Some(CompletedRun {
            run_id: run_id.to_owned(), outcome: "completed".to_owned(), ended_at: occurred_at,
        }), Vec::new()),
        None => {
            let mut active = Vec::new();
            for tool in plan.open.iter().flat_map(|open| &open.tools) {
                if tool.block.is_some() { return None; }
                if let Some(seq) = tool.dispatched && tool.ended.is_none() {
                    active.push((seq, tool.call_id.clone()));
                }
            }
            active.sort_unstable_by_key(|(seq, _)| *seq);
            (AgentStatus::Running, None, active.into_iter().map(|(_, id)| id).collect())
        }
        _ => return None,
    };
    let step = i64::try_from(plan.step).ok()?;
    // The committed read refuses a metadata it cannot decode, and reads an
    // absent one as none; so does this.
    let metadata = match publication.metadata.as_deref() {
        Some(raw) => decode_public_metadata(raw).ok()?,
        None => None,
    };
    let agent = agent_document(AgentParts {
        model_metrics: plan.model_metrics.as_deref(),
        agent_id: target.agent_id,
        last_input_at: publication.last_input_at,
        summary: AgentSummary {
            // The agent document is versioned by the agent revision, which this
            // batch moved to the session revision.
            rev: to_rev,
            status,
            run_id: Some(run_id.to_owned()),
            suspended: false,
            last_title: publication.last_title.as_deref().map(preview),
            last_outcome: outcome.map(str::to_owned),
            started_at: publication.started_at,
            finished_at: outcome.map(|_| occurred_at),
            last_completed,
            metadata,
        },
        step,
        tool_call_ids,
        tool_sources: publication.tool_sources.as_deref(),
        inherited_subagents: publication.inherited_subagents.as_deref(),
        config_request_id: publication.config_request_id.as_deref(),
        config: publication.config.as_deref(),
        context_used: Some(context_used),
    })
    .ok()?;
    docs.finish(Some(agent))
}

// SA-03. A direct call opens and closes its tool card inside one commit.
// Keep the dispatch fact separate for its conflict semantics, but project the
// completed card and both context messages together. Registrations and other
// checkpoints retain the projection boundary at each side effect.
fn projects_complete_dispatch(rows: &[FoldedRow<'_>], delivery: Option<&PreparedToolDelivery>) -> bool {
    let (Some(delivery), [start, model, dispatch, result, end]) = (delivery, rows) else {
        return false;
    };
    start.draft.kind == RunRowKind::StepStarted
        && model.draft.kind == RunRowKind::ModelCall
        && dispatch.draft.kind == RunRowKind::ToolDispatched
        && dispatch.draft.source_key == delivery.source_key
        && dispatch.draft.content.get("allow_basis").is_some()
        && result.draft.kind == RunRowKind::ToolEnded
        && result.draft.content.get("call_id").and_then(serde_json::Value::as_str) == Some(delivery.call_id.as_str())
        && end.draft.kind == RunRowKind::StepEnded
        && rows.iter().all(|row| row.background_process.is_none())
}

async fn write_checkpoint<'a>(
    conn: &mut MySqlConnection,
    checkpoint: &Checkpoint<'a>,
    rows: &[FoldedRow<'_>],
    delivery: Option<&PreparedToolDelivery>,
    dispatch_source: DispatchSource<'_>,
    entries: &mut Option<Vec<TimelineEntry>>,
) -> Result<(Option<PendingDelivery<'a>>, Option<i64>), StoreError> {
    let target = checkpoint.target;
    let run_id = checkpoint.run_id;
    let product_id = checkpoint.product_id;
    let mut masking = checkpoint.projection_mask();
    let project_once = projects_complete_dispatch(rows, delivery);
    let mut start = 0;
    let mut pending = None;
    let mut directory_rev = None;
    for (index, row) in rows.iter().enumerate() {
        let dispatch = delivery.filter(|delivery| delivery.source_key == row.draft.source_key);
        if dispatch.is_none() && row.background_process.is_none() {
            continue;
        }
        // Dispatch preparation and process registration follow their own fact.
        checkpoint.append(conn, &rows[start..index]).await?;
        if !project_once {
            collect(entries, checkpoint.project(conn, &rows[start..index], &mut masking).await?);
        }
        // A typed dispatch maps this row's unique violation to conflict.
        // Sharing its INSERT would also remap unrelated plain-row errors.
        let mut fact = row.journal_fact(checkpoint.batch.first_seq, checkpoint.batch.version, checkpoint.catalogue_facts);
        fact.delivery_digest = dispatch.map(|dispatch| dispatch.digest.as_str());
        append_fact_with_delivery(
            conn, target, product_id, run_id, row.seq, checkpoint.batch.occurred_at, fact,
        ).await?;
        if let Some(dispatch) = dispatch {
            pending = prepare_dispatch(
                conn, target, product_id, row.seq, checkpoint.batch.version.revision, dispatch, dispatch_source,
            ).await?;
        }
        if let Some(process) = &row.background_process {
            let registration = process.registration(product_id, target.session_id, target.agent_id);
            let revision = match directory_rev {
                Some(revision) => revision,
                None => {
                    let revision = super::background_process::advance_process_directory(
                        conn, product_id, target.session_id,
                    ).await?;
                    directory_rev = Some(revision);
                    revision
                }
            };
            super::background_process::register_background_process(
                conn, &registration, sql_sequence(row.seq)?, checkpoint.batch.occurred_at, revision,
            ).await?;
        }
        if !project_once {
            collect(entries, checkpoint.project(conn, &rows[index..=index], &mut masking).await?);
        }
        start = index + 1;
    }
    checkpoint.append(conn, &rows[start..]).await?;
    let remaining = if project_once { rows } else { &rows[start..] };
    collect(entries, checkpoint.project(conn, remaining, &mut masking).await?);
    Ok((pending, directory_rev))
}

/// R-06. Keep the public entries of every slice of a batch together. One slice
/// that fell back to the per-fact projector leaves the whole batch unknown.
fn collect(entries: &mut Option<Vec<TimelineEntry>>, slice: Option<Vec<TimelineEntry>>) {
    match (entries.as_mut(), slice) {
        (Some(all), Some(slice)) => all.extend(slice),
        (None, _) => {}
        (_, None) => *entries = None,
    }
}

async fn fold_run_usage(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    previous: Option<u64>,
    config: Option<&str>,
    rows: &[FoldedRow<'_>],
) -> Result<Option<u64>, StoreError> {
    let tail = match RunUsage::plan(previous, rows, config)? {
        RunUsage::Ready(used) => return Ok(used),
        RunUsage::NeedsModel(tail) => tail,
    };
    // Only pull the model shape needed for estimation, excluding sealed values.
    let raw: String = query_scalar(
        "SELECT CAST(JSON_OBJECT(
            'provider', JSON_EXTRACT(config, '$.model.provider'),
            'input_types', JSON_EXTRACT(config, '$.model.input_types'),
            'extra_body', JSON_MERGE_PATCH(
                CASE WHEN JSON_CONTAINS_PATH(config, 'one', '$.model.extra_body.messages')
                     THEN JSON_OBJECT('messages', TRUE) ELSE JSON_OBJECT() END,
                CASE WHEN JSON_CONTAINS_PATH(config, 'one', '$.model.extra_body.input')
                     THEN JSON_OBJECT('input', TRUE) ELSE JSON_OBJECT() END))
            AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_ai_ci
         FROM view_agent WHERE session_id = ? AND agent_id = ? AND product_id = ?",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(product_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(backend)?;
    tail.with_model(&raw)
}

/// Database time and packet budget from the locked inbox settlement check.
pub(super) struct Settlement {
    pub(super) now: f64,
    pub(super) compare_at: f64,
    pub(super) limits: WriteLimits,
}

/// What the clock statement saw after the session lock was already held.
struct ClockGate {
    now: f64,
    compare_at: f64,
    limits: WriteLimits,
    deadline: Option<f64>,
    /// The statement looked up a credential and the row was not there. A block
    /// settlement does not look one up, so this stays false.
    credential_missing: bool,
    pending_manual: bool,
    /// An earlier source key or model-call id of this batch is already stored.
    /// An exact replay of the whole batch is decided before this becomes a conflict.
    keys_exist: bool,
    /// Present when the statement also re-read the anchor, the archive block,
    /// and the publication gate. Absent for a block settlement, which has no lease.
    post_lock: Option<PostLock>,
}

/// Reads the guard's snapshot cannot see once it has waited (MySQL READ COMMITTED).
struct PostLock {
    replay: run_source::SourceReplay,
    publication_withheld: bool,
    last_running_agent: bool,
    has_hook_notices: bool,
}

fn post_lock_of(row: &sqlx_mysql::MySqlRow) -> Result<PostLock, StoreError> {
    let archived = row.try_get("archived").map_err(backend)?;
    Ok(PostLock {
        replay: run_source::SourceReplay {
            archived,
            run_id: row.try_get("replay_run_id").map_err(backend)?,
            seq: row.try_get("replay_seq").map_err(backend)?,
            first_seq: row.try_get("replay_first_seq").map_err(backend)?,
            revision: row.try_get("replay_revision").map_err(backend)?,
            preceding: row.try_get("replay_preceding").map_err(backend)?,
            digest: row.try_get("replay_digest").map_err(backend)?,
        },
        publication_withheld: row.try_get("publication_withheld").map_err(backend)?,
        last_running_agent: row.try_get("last_running_agent").map_err(backend)?,
        has_hook_notices: row.try_get("has_hook_notices").map_err(backend)?,
    })
}

/// Columns and joins added to the lease clock statement. One statement, no extra
/// round trip: the anchor, the archive block, and the publication EXISTS start
/// after the guard's lock is held, so they see a commit that landed during the wait.
/// The lease is a left join: a terminal commit deletes that row in the same
/// transaction, and the anchor must still be visible (C-02). `req` carries the
/// ids the lease row would have named. This path is reachable only after the
/// guard locked the created agent and verified its owner. Its parent and block
/// flags stay fixed. Only the independent rows (product, children, archive,
/// replay, other running agents) need a fresh snapshot after the lock wait.
const POST_LOCK_READ: &str = concat!(
    "EXISTS (SELECT 1 FROM archive_block AS b",
    " WHERE b.product_id = req.product_id AND b.session_id = req.session_id) AS archived,",
    " anchor.run_id COLLATE utf8mb4_0900_ai_ci AS replay_run_id, anchor.seq AS replay_seq,",
    " anchor.first_seq AS replay_first_seq, anchor.revision AS replay_revision,",
    " anchor.preceding_seq AS replay_preceding, anchor.batch_digest AS replay_digest,",
    " CASE WHEN req.publication_floor IS NOT NULL THEN (",
    "   EXISTS (SELECT 1 FROM products AS p WHERE p.id = req.product_id AND p.status != 'enabled')",
    "   OR EXISTS (SELECT 1 FROM view_timeline AS a FORCE INDEX (view_timeline_compaction)",
    "              WHERE a.product_id = req.product_id AND a.session_id = req.session_id",
    "                AND a.kind = 'context.compaction')",
    // SV-10. The parent-only receipt covers the interval after its locked
    // revision. Only child changes in that interval need directory rows.
    "   OR EXISTS (SELECT 1 FROM view_agent AS c FORCE INDEX (view_agent_subagent_changes)",
    "              WHERE c.session_id = req.session_id AND c.parent_agent_id = req.agent_id",
    "                AND c.product_id = req.product_id",
    "                AND c.subagent_change_rev > req.publication_floor)",
    "   OR EXISTS (SELECT 1 FROM view_agent AS c FORCE INDEX (view_agent_child_pending)",
    "              WHERE c.product_id = req.product_id AND c.session_id = req.session_id",
    "                AND c.parent_agent_id = req.agent_id AND c.child_directory_pending = TRUE)",
    " ) ELSE FALSE END AS publication_withheld,",
    " CASE WHEN ? THEN NOT EXISTS (",
    "   SELECT 1 FROM view_agent AS active",
    "   WHERE active.product_id = req.product_id AND active.session_id = req.session_id",
    "     AND active.agent_id != req.agent_id AND active.status = 'running'",
    " ) ELSE FALSE END AS last_running_agent,",
    " CASE WHEN ? THEN EXISTS (",
    "   SELECT 1 FROM inbox AS i FORCE INDEX (inbox_hook_run)",
    "   WHERE i.product_id = req.product_id AND i.session_id = req.session_id",
    "     AND i.agent_id = req.agent_id AND i.hook_run_id IS NOT NULL",
    " ) ELSE FALSE END AS has_hook_notices",
    " FROM (SELECT ? AS session_id, ? AS agent_id, ? AS product_id, ? AS token,",
    "              CAST(? AS SIGNED) AS publication_floor) AS req",
    " LEFT JOIN lease AS l",
    "   ON l.session_id = req.session_id AND l.agent_id = req.agent_id AND l.token = req.token",
    " LEFT JOIN run_source_identity AS anchor",
    "   ON anchor.product_id = req.product_id AND anchor.session_id = req.session_id",
    "  AND anchor.agent_id = req.agent_id",
    "  AND ",
    journal_source_matches!(anchor, "?"),
);

/// CP-13. The guard's SELECT fixes its read view before it waits on the session
/// row, so this predicate lives on the clock statement, which starts only after
/// that lock is held (C-03). `on_lease` reads the agent and inbox through the
/// lease row already in the statement; otherwise the ids are bound.
fn pending_manual_sql(on_lease: bool) -> &'static str {
    if on_lease {
        "CASE WHEN ? THEN (
            EXISTS (SELECT 1 FROM view_agent AS intent
                    WHERE intent.session_id = l.session_id AND intent.agent_id = l.agent_id
                      AND intent.product_id = l.product_id AND intent.creation_state = 'created'
                      AND intent.compaction_intent_seq IS NOT NULL)
            OR EXISTS (SELECT 1 FROM inbox AS i FORCE INDEX (inbox_compaction_intake)
                       WHERE i.session_id = l.session_id AND i.agent_id = l.agent_id
                         AND i.product_id = l.product_id
                         AND i.kind = 'user_message' AND i.compaction_intent = 1)
         ) ELSE FALSE END"
    } else {
        "CASE WHEN ? THEN (
            EXISTS (SELECT 1 FROM view_agent AS intent
                    WHERE intent.session_id = ? AND intent.agent_id = ? AND intent.product_id = ?
                      AND intent.creation_state = 'created' AND intent.compaction_intent_seq IS NOT NULL)
            OR EXISTS (SELECT 1 FROM inbox AS i FORCE INDEX (inbox_compaction_intake)
                       WHERE i.session_id = ? AND i.agent_id = ? AND i.product_id = ?
                         AND i.kind = 'user_message' AND i.compaction_intent = 1)
         ) ELSE FALSE END"
    }
}

fn refuse_pending_manual(pending: bool) -> Result<(), StoreError> {
    if pending { Err(StoreError::PendingManualCompaction) } else { Ok(()) }
}

/// The one-row lease clock: time, deadline, manual-compaction gate, and the
/// post-lock anchor, archive block, and publication gate. `FOR SHARE OF l`
/// locks the lease row when it is still there. The statement still returns
/// when that row was deleted, so a terminal replay can see its anchor.
async fn read_lease_clock(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    token: &str,
    manual_compaction: bool,
    anchor_key: &str,
    publication_floor: Option<i64>,
    ends_run: bool,
) -> Result<ClockGate, StoreError> {
    let sql = format!(
        "SELECT {now} AS occurred_at, {compare} AS compare_at,
                CAST(@@SESSION.max_allowed_packet AS SIGNED) AS max_packet,
                l.expires_at, {pending} AS pending_manual, {post}
         FOR SHARE OF l",
        now = db_now!(),
        compare = comparison_now!(),
        pending = pending_manual_sql(true),
        post = POST_LOCK_READ,
    );
    let row = query(&sql)
        .bind(manual_compaction)
        .bind(ends_run).bind(ends_run)
        .bind(target.session_id)
        .bind(target.agent_id)
        .bind(product_id)
        .bind(token)
        .bind(publication_floor)
        .bind(anchor_key)
        .bind(anchor_key)
        .fetch_one(&mut *conn)
        .await
        .map_err(backend)?;
    let packet: i64 = row.try_get("max_packet").map_err(backend)?;
    let deadline: Option<f64> = row.try_get("expires_at").map_err(backend)?;
    Ok(ClockGate {
        now: row.try_get("occurred_at").map_err(backend)?,
        compare_at: row.try_get("compare_at").map_err(backend)?,
        limits: WriteLimits::for_packet(packet)?,
        credential_missing: deadline.is_none(),
        deadline,
        pending_manual: row.try_get("pending_manual").map_err(backend)?,
        keys_exist: false,
        post_lock: Some(post_lock_of(&row)?),
    })
}

#[allow(clippy::too_many_arguments)]
async fn check_new_keys_and_time(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    plan: &CommitPlan<'_>,
    limits: Option<WriteLimits>,
    token: Option<&str>,
    manual_compaction: bool,
    // Last source key of a run commit. `None` for a block settlement: that
    // clock statement does not re-read an anchor.
    anchor_key: Option<&str>,
    publication_floor: Option<i64>,
    ends_run: bool,
) -> Result<ClockGate, StoreError> {
    // The guard's replay probe can miss the last source key: its join keeps the
    // snapshot from before the session-row wait. This statement starts after
    // that lock is held and reads the key again, in the same round trip as the
    // clock. Earlier keys are still checked here, and a replay wins over them.
    // A credential's deadline is locking-read here. CP-13 uses this same
    // statement so an admission that committed during the wait is visible.
    let others = &plan.rows[..plan.rows.len() - 1];
    if others.is_empty() && plan.model_call_ids.is_empty() {
        if let Some(token) = token {
            let anchor_key = anchor_key.ok_or(StoreError::InconsistentState)?;
            return read_lease_clock(
                conn, target, product_id, token, manual_compaction, anchor_key, publication_floor, ends_run,
            ).await;
        }
        let (now, compare_at, packet, pending): (f64, f64, i64, bool) = query_as(&format!(
            "SELECT {now}, {compare}, CAST(@@SESSION.max_allowed_packet AS SIGNED), {pending}",
            now = db_now!(),
            compare = comparison_now!(),
            pending = pending_manual_sql(false),
        ))
        .bind(manual_compaction)
        .bind(target.session_id)
        .bind(target.agent_id)
        .bind(product_id)
        .bind(target.session_id)
        .bind(target.agent_id)
        .bind(product_id)
        .fetch_one(conn)
        .await
        .map_err(backend)?;
        return Ok(ClockGate {
            now, compare_at, limits: WriteLimits::for_packet(packet)?, deadline: None,
            credential_missing: false, pending_manual: pending, keys_exist: false, post_lock: None,
        });
    }
    let limits = match limits {
        Some(limits) => limits,
        None => {
            let packet: i64 = query_scalar("SELECT CAST(@@SESSION.max_allowed_packet AS SIGNED)")
                .fetch_one(&mut *conn).await.map_err(backend)?;
            WriteLimits::for_packet(packet)?
        }
    };
    let key_limits = limits.reserve(2 * (target.session_id.len() + target.agent_id.len())).half();
    let mut source = key_limits.chunks(others, |row| json_key_bytes(&row.draft.source_key));
    let mut calls = key_limits.chunks(&plan.model_call_ids, |id| json_key_bytes(id));
    let mut occurred_at = None;
    let mut deadline = None;
    let mut credential_missing = false;
    let mut pending_manual = false;
    let mut keys_exist = false;
    let mut post_lock = None;
    loop {
        let keys = source.next().unwrap_or_default();
        let ids = calls.next().unwrap_or_default();
        if keys.is_empty() && ids.is_empty() {
            break;
        }
        let source_keys = keys.iter().map(|row| row.draft.source_key.as_str()).collect::<Vec<_>>();
        let exists_sql = concat!(
            "EXISTS (
               SELECT 1 FROM JSON_TABLE(?, '$[*]' COLUMNS (
                 id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$' ERROR ON ERROR
               )) AS ids
               STRAIGHT_JOIN run_source_identity AS j FORCE INDEX (run_source_identity_key)
                 ON j.session_id = ? AND j.agent_id = ? AND j.product_id = ? AND ",
            journal_source_matches!(j, "ids.id"),
            " ) OR EXISTS (
               SELECT 1 FROM JSON_TABLE(?, '$[*]' COLUMNS (
                 id TEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$' ERROR ON ERROR
               )) AS ids
               STRAIGHT_JOIN tool_result_identity AS t
                 ON t.session_id = ? AND t.agent_id = ? AND t.product_id = ? AND t.call_id = ids.id
             )",
        );
        let (exists, now, compare_at, expires_at, pending) = if let Some(token) = token {
            let anchor_key = anchor_key.ok_or(StoreError::InconsistentState)?;
            let sql = format!(
                "SELECT ({exists_sql}) AS keys_exist, {now} AS occurred_at, {compare_at} AS compare_at,
                        l.expires_at, {pending} AS pending_manual, {post}
                 FOR SHARE OF l",
                now = db_now!(),
                compare_at = comparison_now!(),
                pending = pending_manual_sql(true),
                post = POST_LOCK_READ,
            );
            let row = query(&sql)
            .bind(serde_json::to_string(&source_keys).map_err(|_| StoreError::InconsistentState)?)
            .bind(target.session_id)
            .bind(target.agent_id)
            .bind(product_id)
            .bind(serde_json::to_string(ids).map_err(|_| StoreError::InconsistentState)?)
            .bind(target.session_id)
            .bind(target.agent_id)
            .bind(product_id)
            .bind(manual_compaction)
            .bind(ends_run).bind(ends_run)
            .bind(target.session_id)
            .bind(target.agent_id)
            .bind(product_id)
            .bind(token)
            .bind(publication_floor)
            .bind(anchor_key)
            .bind(anchor_key)
            .fetch_one(&mut *conn)
            .await
            .map_err(backend)?;
            if post_lock.is_none() {
                post_lock = Some(post_lock_of(&row)?);
            }
            let exists = row.try_get("keys_exist").map_err(backend)?;
            let now = row.try_get("occurred_at").map_err(backend)?;
            let compare_at = row.try_get("compare_at").map_err(backend)?;
            let expires_at: Option<f64> = row.try_get("expires_at").map_err(backend)?;
            if expires_at.is_none() {
                credential_missing = true;
            }
            let pending = row.try_get("pending_manual").map_err(backend)?;
            (exists, now, compare_at, expires_at, pending)
        } else {
            let sql = format!(
                "SELECT {exists_sql}, {now}, {compare_at}, {pending}",
                now = db_now!(),
                compare_at = comparison_now!(),
                pending = pending_manual_sql(false),
            );
            let (exists, now, compare_at, pending): (bool, f64, f64, bool) = query_as(&sql)
            .bind(serde_json::to_string(&source_keys).map_err(|_| StoreError::InconsistentState)?)
            .bind(target.session_id)
            .bind(target.agent_id)
            .bind(product_id)
            .bind(serde_json::to_string(ids).map_err(|_| StoreError::InconsistentState)?)
            .bind(target.session_id)
            .bind(target.agent_id)
            .bind(product_id)
            .bind(manual_compaction)
            .bind(target.session_id)
            .bind(target.agent_id)
            .bind(product_id)
            .bind(target.session_id)
            .bind(target.agent_id)
            .bind(product_id)
            .fetch_one(&mut *conn)
            .await
            .map_err(backend)?;
            (exists, now, compare_at, None, pending)
        };
        pending_manual = pending;
        occurred_at = Some((now, compare_at));
        deadline = expires_at;
        if exists {
            keys_exist = true;
            break;
        }
    }
    let (now, compare_at) = occurred_at.ok_or(StoreError::InconsistentState)?;
    if token.is_some() && post_lock.is_none() {
        return Err(StoreError::InconsistentState);
    }
    Ok(ClockGate {
        now, compare_at, limits, deadline, credential_missing, pending_manual, keys_exist, post_lock,
    })
}

/// The session's allocation watermark from the main row, for the writers that
/// hold the session lock but no lease fence (block settlement).
pub(super) async fn read_session_head(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
) -> Result<u64, StoreError> {
    let head: Option<i64> = sqlx_core::query_scalar::query_scalar(
        "SELECT journal_head FROM view_agent
         WHERE product_id = ? AND main_session_id = ?
           AND parent_agent_id IS NULL AND creation_state = 'created'",
    )
    .bind(product_id)
    .bind(session_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?;
    u64::try_from(head.ok_or(StoreError::InconsistentState)?).map_err(|_| StoreError::InconsistentState)
}

/// Reserve a contiguous range of `count` sequence numbers for one batch.
///
/// The caller holds the session write lock. The main row's `journal_head` is
/// moved forward by `count` with a compare-and-set on the value the fence read,
/// so a stale head can never hand out numbers twice; the reservation lives in
/// this transaction and a rollback returns the numbers. `preceding` is the
/// subject's own last fact: the session head is never allowed behind it.
/// Returns the head *before* the reservation, the base of the commit plan.
pub(super) async fn reserve_session_head(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
    expected: u64,
    preceding: u64,
    count: usize,
) -> Result<u64, StoreError> {
    if count == 0 || expected < preceding {
        return Err(StoreError::InconsistentState);
    }
    let moved = i64::try_from(expected)
        .ok()
        .and_then(|expected| expected.checked_add(i64::try_from(count).ok()?))
        .ok_or(StoreError::InconsistentState)?;
    let reserved = query(
        "UPDATE view_agent SET journal_head = ?
         WHERE product_id = ? AND main_session_id = ?
           AND parent_agent_id IS NULL AND creation_state = 'created' AND journal_head = ? AND journal_head > 0",
    )
    .bind(moved)
    .bind(product_id)
    .bind(session_id)
    .bind(sql_sequence(expected)?)
    .execute(&mut *conn)
    .await
    .map_err(backend)?;
    if reserved.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(expected)
}

fn encode_recovery(facts: &[FactRow<&str>], limits: WriteLimits) -> Result<Option<String>, StoreError> {
    let budget = limits.inline_budget();
    // Avoid serializing an oversized payload a second time just to reject it.
    if facts.is_empty() || facts.iter().map(|fact| fact.6.len() + fact.4.map_or(0, str::len)).sum::<usize>() > budget {
        return Ok(None);
    }
    let encoded = serde_json::to_string(facts).map_err(|_| StoreError::InconsistentState)?;
    Ok((encoded.len() <= budget).then_some(encoded))
}

async fn project_step_recovery(
    conn: &mut MySqlConnection,
    checkpoint: &Checkpoint<'_>,
    plan: &CommitPlan<'_>,
    had_open_step: bool,
    previous_closed_step: Option<u64>,
    prior: Option<&str>,
) -> Result<Option<String>, StoreError> {
    let target = checkpoint.target;
    let product_id = checkpoint.product_id;
    let recovery = plan.recovery_writes(had_open_step, previous_closed_step);
    let had_rows = prior.is_none() && (had_open_step || previous_closed_step.is_some());
    if recovery.retire_previous && prior.is_none() {
        query("DELETE FROM view_run_step WHERE product_id = ? AND session_id = ? AND agent_id = ?")
            .bind(product_id)
            .bind(target.session_id)
            .bind(target.agent_id)
            .execute(&mut *conn)
            .await
            .map_err(backend)?;
    }
    if plan.terminal.is_some() {
        return Ok(None);
    }
    let retained = recovery.retained;
    let rows = recovery.new_rows;
    let frozen = if recovery.freeze_approvals {
        let source = query_as(
            "SELECT config_seq, config, source_principal FROM view_agent
             WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        ).bind(product_id).bind(target.session_id).bind(target.agent_id)
            .fetch_one(&mut *conn).await.map_err(backend)?;
        freeze_approvals(plan, |seq| retained.contains_key(&seq), source)?
    } else {
        FrozenConfigRows::new()
    };
    let run_id = checkpoint.run_id;
    // The whole retained set has exactly one home. A large or approval-bearing
    // step stays in rows until close. If it grows beyond the inline limit,
    // carry forward the prior retained facts in this very same transaction.
    let prior_facts = match prior {
        Some(encoded) if !recovery.replace => inline_facts(encoded, run_id)?,
        _ => Vec::new(),
    };
    let mut facts: Vec<FactRow<&str>> = Vec::with_capacity(retained.len());
    for fact in prior_facts.iter().filter(|fact| retained.contains_key(&fact.seq)) {
        let expected = retained[&fact.seq];
        let previous_step = expected == RunRowKind::StepEnded && plan.open.is_some();
        if fact.seq >= plan.first_seq || fact.kind != expected.name()
            || fact.step != plan.step.checked_sub(u64::from(previous_step))
        {
            return Err(StoreError::InconsistentState);
        }
        facts.push((sql_sequence(fact.seq)?, Some(run_id), &fact.kind,
            fact.step.map(sql_sequence).transpose()?, fact.source_key.as_deref(),
            fact.format, &fact.content, &fact.digest, fact.occurred_at));
    }
    for row in rows {
        let step = row.step.ok_or(StoreError::InconsistentState)?;
        facts.push((sql_sequence(row.seq)?, Some(run_id), row.draft.kind.name(),
            Some(sql_sequence(step)?), Some(&row.draft.source_key), JOURNAL_FORMAT_VERSION,
            &row.draft.serialized, &row.draft.digest, checkpoint.batch.occurred_at));
    }
    // Also check a spill to rows, in particular when a new approval requires
    // a frozen configuration. Never turn a missing dispatch into a pending call.
    let complete = !had_rows || recovery.replace;
    if complete && facts.len() != retained.len() {
        return Err(StoreError::InconsistentState);
    }
    if complete && frozen.is_empty()
        && let Some(encoded) = encode_recovery(&facts, checkpoint.limits)?
    {
        return Ok(Some(encoded));
    }
    for chunk in checkpoint.limits.chunks(&facts, |fact| {
        product_id.len() + target.session_id.len() + target.agent_id.len() + run_id.len()
            + fact.6.len() + fact.4.map_or(0, str::len) + fact.7.len() + fact.2.len() + 160
            + frozen.get(&(fact.0 as u64)).map_or(0, |(content, digest)| content.len() + digest.len())
    }) {
        let mut statement = QueryBuilder::<MySql>::new(
            "INSERT INTO view_run_step (product_id, session_id, agent_id, seq, run_id,
                 type, step, source_key, format_version, content, content_digest, occurred_at,
                 approval_config, approval_config_digest) ",
        );
        statement.push_values(chunk, |mut out, &(seq, _, kind, step, source, format, content, digest, time)| {
            let approval_config = frozen.get(&(seq as u64));
            out.push_bind(product_id)
                .push_bind(target.session_id)
                .push_bind(target.agent_id)
                .push_bind(seq)
                .push_bind(run_id)
                .push_bind(kind)
                .push_bind(step)
                .push_bind(source)
                .push_bind(format)
                .push_bind(content)
                .push_bind(digest)
                .push_bind(time)
                .push_bind(approval_config.map(|pair| &pair.0))
                .push_bind(approval_config.map(|pair| &pair.1));
        });
        let inserted = statement.build().execute(&mut *conn).await.map_err(backend)?;
        if inserted.rows_affected() != chunk.len() as u64 {
            return Err(StoreError::InconsistentState);
        }
    }
    Ok(None)
}

struct ParentProjection<'a> {
    agent_id: &'a str,
    revision: i64,
    journal_head: u64,
}

async fn project_agent(
    conn: &mut MySqlConnection,
    checkpoint: &Checkpoint<'_>,
    previous: RunVersion,
    plan: &CommitPlan<'_>,
    transport: (bool, Option<String>),
    registered_process: bool,
    records_overflow: bool,
    tool_sources: Option<&str>,
    environment_notice_step: Option<u64>,
    main_head: Option<i64>,
    parent: Option<ParentProjection<'_>>,
    // SA-04: Some updates the candidate or terminal preview and its public
    // card coordinate. Some((None, None)) clears both on an unsuccessful Run.
    answer: Option<(Option<&str>, Option<i64>)>,
    projection_receipt: Option<&(run_source::ReceiptFields<'_>, Option<&LeaseToken>)>,
    recovery: Option<&str>,
) -> Result<(), StoreError> {
    let target = checkpoint.target;
    let occurred_at = checkpoint.batch.occurred_at;
    let open = plan.open.as_ref();
    let terminal = plan.terminal.as_ref();
    let revision = sql_sequence(plan.version.revision)?;
    let outcome = terminal.map(|terminal| terminal.outcome);
    let pending = pending_columns(open)?;
    let step = sql_sequence(plan.step)?;
    let final_sequence = sql_sequence(plan.version.journal_seq)?;
    // Keep the answer columns out of the UPDATE for batches that leave them untouched.
    macro_rules! project_sql {
        ($join:expr, $companion_set:expr, $companion_check:expr,
         $answer_set:literal, $answer_check:literal) => { concat!(
        "UPDATE view_agent AS a", $join, " SET a.step = ?, a.open_model_seq = ?, a.open_model_outcome = ?,
           a.open_tools = ?, a.blocks = ?, a.block_deadline = ?, a.block_inbox_wait = ?,
           a.last_step_end_seq = ?, a.step_recovery = ?, a.folded_through = ?, a.rev = ?,
           a.agent_rev = CASE WHEN ? THEN ? ELSE a.agent_rev END,
           a.status = CASE WHEN ? THEN 'idle' ELSE a.status END,
           a.last_outcome = COALESCE(?, a.last_outcome), a.last_reason = COALESCE(?, a.last_reason),
           a.finished_at = COALESCE(?, a.finished_at), a.last_completed = COALESCE(?, a.last_completed),
           a.dispatch_run = CASE WHEN ? IS NOT NULL
               AND JSON_TYPE(JSON_EXTRACT(a.dispatch_run, '$.run_id')) = 'STRING'
               AND CAST(JSON_UNQUOTE(JSON_EXTRACT(a.dispatch_run, '$.run_id')) AS BINARY) = CAST(? AS BINARY)
               AND JSON_TYPE(JSON_EXTRACT(a.dispatch_run, '$.outcome')) = 'NULL'
               THEN JSON_SET(a.dispatch_run,
                   '$.outcome', CAST(? AS CHAR CHARACTER SET utf8mb4), '$.finished_at', CAST(? AS DOUBLE))
               ELSE a.dispatch_run END,
           a.first_round_finished_at = CASE WHEN a.first_round_started_at IS NOT NULL
               THEN COALESCE(a.first_round_finished_at, ?) ELSE a.first_round_finished_at END,
           a.last_model_transport = CASE WHEN ? THEN ? ELSE a.last_model_transport END,
           a.model_metrics = ?, a.context_used = ?, a.context_archive_seq = COALESCE(?, a.context_archive_seq), a.processes_rev = CASE WHEN ? THEN ? ELSE a.processes_rev END,
           a.reactive_overflow_step = COALESCE(?, a.reactive_overflow_step),
           a.tool_sources = COALESCE(?, a.tool_sources), a.environment_notice_step = ?,
           a.journal_head = COALESCE(?, a.journal_head)", $companion_set, $answer_set, "
         WHERE a.session_id = ? AND a.agent_id = ? AND a.product_id = ? AND a.folded_through = ? AND a.rev = ?
           AND (? IS NULL OR (a.parent_agent_id IS NULL AND a.journal_head = ? AND a.journal_head > 0))", $companion_check, $answer_check, "
           AND (NOT ? OR (a.run_purpose = 'normal' AND a.reactive_overflow_step IS NULL
                             AND a.reactive_compaction_outcome IS NULL))"
        ) };
    }
    macro_rules! with_answer {
        ($join:expr, $set:expr, $check:expr) => {
            if answer.is_some() {
                project_sql!($join, $set, $check, ", a.subagent_result = ?, a.answer_seq = ?", " AND a.run_id = ?")
            } else {
                project_sql!($join, $set, $check, "", "")
            }
        };
    }
    let seal_lease = projection_receipt.and_then(|(_, token)| *token);
    macro_rules! with_receipt {
        ($join:literal, $set:literal, $check:literal) => {{
            macro_rules! receipt_sql {
                ($lease_join:literal, $lease_check:expr) => {
                    with_answer!(
                        concat!($join, " JOIN run_source_identity AS j ON j.product_id = a.product_id
                            AND j.session_id = a.session_id AND j.agent_id = a.agent_id", $lease_join),
                        concat!($set, ", j.first_seq = ?, j.revision = ?, j.preceding_seq = ?, j.batch_digest = ?"),
                        concat!($check, " AND j.seq = ? AND j.batch_digest IS NULL AND ", journal_source_matches!(j, "?"), $lease_check)
                    )
                };
            }
            if seal_lease.is_some() {
                receipt_sql!(" JOIN lease AS l ON l.product_id = a.product_id AND l.session_id = a.session_id
                    AND l.agent_id = a.agent_id", concat!(" AND l.token = ? AND l.expires_at > ", comparison_now!()))
            } else if projection_receipt.is_some() {
                receipt_sql!("", "")
            } else {
                with_answer!($join, $set, $check)
            }
        }};
    }
    let mut statement = query(if parent.is_some() {
        with_receipt!(
            " JOIN view_agent AS m ON m.product_id = a.product_id AND m.session_id = a.session_id
                 AND m.agent_id = a.parent_agent_id",
            ", m.journal_head = ?, m.rev = ?, a.subagent_change_rev = ?",
            " AND m.main_session_id = ? AND m.agent_id = ? AND m.parent_agent_id IS NULL
               AND m.creation_state = 'created' AND m.journal_head = ? AND m.journal_head > 0 AND m.rev = ?"
        )
    } else {
        with_receipt!("", "", "")
    })
    .bind(step)
    .bind(open.map(|open| sql_sequence(open.model_seq)).transpose()?)
    .bind(open.map(|open| open.outcome.as_str()))
    .bind(open.map(|open| open.encode_tools()))
    .bind(pending.blocks)
    .bind(pending.deadline)
    .bind(pending.inbox_wait)
    .bind(plan.last_step_end.map(sql_sequence).transpose()?)
    .bind(recovery)
    .bind(final_sequence)
    .bind(revision)
    .bind(plan.version.revision != previous.revision)
    .bind(revision)
    .bind(terminal.is_some())
    .bind(outcome)
    .bind(terminal.map(|terminal| terminal.reason_text()))
    .bind(terminal.map(|_| occurred_at))
    .bind((outcome == Some("completed")).then_some(occurred_at))
    .bind(outcome)
    .bind(checkpoint.run_id)
    .bind(outcome)
    .bind(occurred_at)
    .bind(terminal.map(|_| occurred_at))
    .bind(transport.0)
    .bind(transport.1)
    .bind(plan.model_metrics.as_deref())
    .bind(plan.delta.context_used.map(sql_sequence).transpose()?)
    .bind(plan.context_archive_seq()?)
    .bind(registered_process)
    .bind(revision)
    .bind(records_overflow.then_some(step))
    .bind(tool_sources)
    .bind(environment_notice_step.map(sql_sequence).transpose()?)
    .bind(main_head.map(|_| final_sequence));
    if let Some(parent) = &parent {
        statement = statement.bind(final_sequence).bind(parent.revision).bind(parent.revision);
    }
    if let Some((receipt, _)) = projection_receipt {
        statement = statement.bind(sql_sequence(plan.first_seq)?).bind(revision)
            .bind((previous.journal_seq != 0).then_some(previous.journal_seq).map(sql_sequence).transpose()?)
            .bind(receipt.digest.as_slice());
    }
    if let Some((text, seq)) = answer {
        statement = statement.bind(text).bind(seq);
    }
    statement = statement.bind(target.session_id)
    .bind(target.agent_id)
    .bind(checkpoint.product_id)
    .bind(sql_sequence(previous.journal_seq)?)
    .bind(sql_sequence(previous.revision)?)
    .bind(main_head)
    .bind(main_head);
    if let Some(parent) = &parent {
        statement = statement.bind(target.session_id).bind(parent.agent_id)
            .bind(sql_sequence(parent.journal_head)?).bind(parent.revision - 1);
    }
    if let Some((receipt, _)) = projection_receipt {
        statement = statement.bind(final_sequence).bind(receipt.source_key).bind(receipt.source_key);
    }
    if let Some(token) = seal_lease {
        statement = statement.bind(&token.0);
    }
    if answer.is_some() {
        statement = statement.bind(checkpoint.run_id);
    }
    let result = statement.bind(records_overflow)
    .execute(&mut *conn)
    .await
    .map_err(backend)?;
    if result.rows_affected() != 1 + u64::from(parent.is_some()) + u64::from(projection_receipt.is_some()) {
        if let Some(token) = seal_lease {
            return Err(super::lease::classify_seal_miss(
                conn, checkpoint.product_id, target.session_id, target.agent_id, token,
            ).await);
        }
        // This transaction already holds the versioned agent row. Only a
        // reactive checkpoint has an additional predicate that can reject it.
        return Err(if records_overflow { StoreError::RequestConflict } else { StoreError::InconsistentState });
    }
    Ok(())
}
