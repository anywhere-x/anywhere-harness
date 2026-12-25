//! Durable source acceptance and target effects for cross-agent delivery.

use std::sync::Arc;

use serde_json::{Map, Value};
use sqlx_core::{query::query, query_as::query_as, query_builder::QueryBuilder, query_scalar::query_scalar};
use sqlx_mysql::{MySql, MySqlConnection};

use crate::store::{
    DeliveryCommitStore, DeliveryEffect, ReplayReceipt, RunCommit, RunCommitOutcome,
    RunWriteGuard, StopInitiator, StoreError, ToolDelivery, ToolDeliveryAction,
    delivery::{
        AcceptedDelivery, ChildDispatch, ChildDispatchConfig, ChildDispatchPlan, ChildDispatchSource,
        PreparedToolDelivery, StopSubagentBy, plan_child_dispatch, validate_child_dispatch_group,
        StoppedDelivery, child_agent_id_for, delivery_id_for, plan_child_result, prepare_tool_delivery,
    },
    journal::{JOURNAL_FORMAT_VERSION, canonical_object, creation_identity_digest},
};

use super::{
    database::{MysqlProvider, backend, db_now},
    delivery::{PendingDelivery, StoredDelivery, prepare_insert, prepare_planned_inserts},
    internal_inbox::{identity_insert_error, put_for_product},
    run_facts::journal_source_matches,
    run_state::{Target, sql_sequence},
    stop::close_delivered_run,
};

impl DeliveryCommitStore for MysqlProvider {
    async fn commit_run_with_delivery(
        &self,
        request: RunCommit<'_>,
        delivery: ToolDelivery<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        let (request, delivery) = prepare_tool_delivery(request, delivery)?;
        self.commit_run_prepared(request, &guard, Some(Arc::new(delivery))).await
    }

    async fn confirm_run_with_delivery(
        &self,
        request: RunCommit<'_>,
        delivery: ToolDelivery<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        let (request, delivery) = prepare_tool_delivery(request, delivery)?;
        self.confirm_run_prepared(&request, Some(&delivery)).await
    }
}

#[derive(Clone, Copy)]
pub(super) struct DispatchSource<'a> {
    pub(super) parent: Option<&'a str>,
    pub(super) principal: Option<&'a str>,
    pub(super) definitions: Option<&'a str>,
}

pub(super) struct CreateRequest<'a> {
    pub(super) source: Target<'a>,
    pub(super) product_id: &'a str,
    pub(super) seq: u64,
    pub(super) revision: u64,
    pub(super) dispatch: &'a PreparedToolDelivery,
    pub(super) facts: DispatchSource<'a>,
}

struct DispatchedChild<'a> {
    request: CreateRequest<'a>,
    plan: ChildDispatchPlan,
}

impl<'a> DispatchedChild<'a> {
    fn prepare(request: CreateRequest<'a>) -> Result<Self, StoreError> {
        let plan = plan_child_dispatch(
            ChildDispatchSource {
                product_id: request.product_id,
                session_id: request.source.session_id,
                agent_id: request.source.agent_id,
                parent_agent_id: request.facts.parent,
                principal: request.facts.principal,
                config: ChildDispatchConfig::Definitions(request.facts.definitions),
            },
            request.seq,
            sql_sequence(request.revision)?,
            request.dispatch,
        )?;
        Ok(Self { request, plan })
    }
}

async fn insert_dispatched_children(
    conn: &mut MySqlConnection,
    children: &[ChildDispatchPlan],
) -> Result<(), StoreError> {
    let mut insert = QueryBuilder::<MySql>::new(
        "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, parent_call_id,
            definition_name, agent_name, task_title, creation_state, status, folded_through, rev, agent_rev, inbox_rev,
            subagent_change_rev) ",
    );
    insert.push_values(children, |mut row, child| {
        let child = &child.child;
        row.push_bind(child.session_id.as_str())
            .push_bind(child.agent_id.as_str())
            .push_bind(child.product_id.as_str())
            .push_bind(child.parent_agent_id.as_str())
            .push_bind(child.parent_call_id.as_str())
            .push_bind(child.definition_name.as_str())
            .push_bind(child.agent_name.as_deref())
            .push_bind(child.task_title.as_deref())
            .push_bind(child.creation_state)
            .push_bind(child.status)
            .push("0, 0, 0, 0")
            .push_bind(child.subagent_change_rev);
    });
    let inserted = insert.build().execute(conn).await.map_err(identity_insert_error)?;
    if inserted.rows_affected() != children.len() as u64 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

/// Prepare child rows and outbox entries under the caller's session locks.
/// The caller owns batch sizing by bytes, publication, and rollback.
pub(super) async fn prepare_creates<'a>(
    conn: &mut MySqlConnection,
    requests: Vec<CreateRequest<'a>>,
) -> Result<Vec<PendingDelivery<'a>>, StoreError> {
    let (sources, plans): (Vec<_>, Vec<_>) = requests.into_iter().map(|request| {
        DispatchedChild::prepare(request).map(|child| (child.request.source, child.plan))
    }).collect::<Result<Vec<_>, _>>()?.into_iter().unzip();
    // The common plan owns group compatibility; the adapter only encodes rows.
    validate_child_dispatch_group(&plans)?;
    if plans.is_empty() {
        return Ok(Vec::new());
    }
    insert_dispatched_children(conn, &plans).await?;
    prepare_planned_inserts(conn, sources.into_iter().zip(plans.into_iter().map(|plan| plan.outbox)).collect()).await
}

pub(super) async fn prepare_dispatch<'a>(
    conn: &mut MySqlConnection,
    source: Target<'a>,
    product_id: &str,
    seq: u64,
    revision: u64,
    dispatch: &PreparedToolDelivery,
    facts: DispatchSource<'_>,
) -> Result<Option<PendingDelivery<'a>>, StoreError> {
    if matches!(&dispatch.action, ToolDeliveryAction::CreateSubagent(_)) {
        let child = DispatchedChild::prepare(CreateRequest {
            source, product_id, seq, revision, dispatch, facts,
        })?;
        insert_dispatched_children(conn, std::slice::from_ref(&child.plan)).await?;
        let mut pending = prepare_planned_inserts(conn, vec![(source, child.plan.outbox)]).await?;
        return Ok(pending.pop());
    }
    let DispatchSource { parent, principal, .. } = facts;
    validate_dispatch_principal(principal)?;
    let (target, action) = match &dispatch.action {
        ToolDeliveryAction::CreateSubagent(_) => return Err(StoreError::InconsistentState),
        ToolDeliveryAction::Resume(resume) => {
            if parent.is_some() {
                return Err(StoreError::Forbidden);
            }
            require_child(conn, source, product_id, &resume.child_agent_id).await?;
            (resume.child_agent_id.as_str(), AcceptedDelivery::Resume(resume.clone()))
        }
        ToolDeliveryAction::SubagentMessage(progress) => {
            let parent = parent.ok_or(StoreError::Forbidden)?;
            (parent, AcceptedDelivery::SubagentMessage(progress.clone()))
        }
        ToolDeliveryAction::StopSubagent { child_agent_id } => {
            if parent.is_some() {
                return Err(StoreError::Forbidden);
            }
            let hint_run_id = require_child(conn, source, product_id, child_agent_id).await?;
            (child_agent_id.as_str(), AcceptedDelivery::StopSubagent {
                stopped_by: StopSubagentBy::Parent, run_id: None, hint_run_id,
            })
        }
    };
    prepare_dispatch_outbox(conn, source, product_id, seq, target, &action, principal).await
}

async fn prepare_dispatch_outbox<'a>(
    conn: &mut MySqlConnection,
    source: Target<'a>,
    product_id: &str,
    seq: u64,
    target: &str,
    action: &AcceptedDelivery,
    principal: Option<&str>,
) -> Result<Option<PendingDelivery<'a>>, StoreError> {
    let id = delivery_id_for(source.session_id, source.agent_id, seq, action.kind());
    prepare_insert(conn, product_id, id, source, target, action, principal.map(str::to_owned)).await
}

fn validate_dispatch_principal(principal: Option<&str>) -> Result<(), StoreError> {
    if let Some(principal) = principal {
        let _: Map<String, Value> =
            serde_json::from_str(principal).map_err(|_| StoreError::InconsistentState)?;
    }
    Ok(())
}


async fn require_child(conn: &mut MySqlConnection, source: Target<'_>, product_id: &str, child: &str) -> Result<Option<String>, StoreError> {
    query_scalar(
        "SELECT (CASE WHEN status = 'running' THEN run_id END) COLLATE utf8mb4_0900_ai_ci FROM view_agent
         WHERE session_id = ? AND agent_id = ? AND parent_agent_id = ? AND product_id = ?",
    )
    .bind(source.session_id)
    .bind(child)
    .bind(source.agent_id)
    .bind(product_id)
    .fetch_optional(conn)
    .await
    .map_err(backend)?
    .ok_or(StoreError::AgentNotFound)
}

pub(super) struct ChildResultSource {
    pub(super) title: Option<String>,
    pub(super) answer: Option<String>,
    pub(super) answer_seq: Option<i64>,
}

pub(super) struct PreparedChildResult<'a> {
    pub(super) delivery: Option<PendingDelivery<'a>>,
    pub(super) preview: Option<String>,
    pub(super) answer_seq: Option<i64>,
}

/// Prepare the child result from the locked source row and this batch's answer.
pub(super) async fn prepare_result<'a>(
    conn: &mut MySqlConnection,
    source: Target<'a>,
    product_id: &str,
    parent: &str,
    seq: u64,
    outcome: &str,
    answer: Option<(u64, &str)>,
    facts: ChildResultSource,
    principal: Option<String>,
) -> Result<PreparedChildResult<'a>, StoreError> {
    let title = facts.title.ok_or(StoreError::InconsistentState)?;
    let result = plan_child_result(
        source.session_id, source.agent_id, seq, title, outcome, answer,
        (facts.answer, facts.answer_seq),
    )?;
    let delivery = prepare_insert(conn, product_id, result.id, source, parent, &result.action, principal).await?;
    Ok(PreparedChildResult { delivery, preview: result.preview, answer_seq: result.answer_seq })
}

pub(super) async fn apply(
    conn: &mut MySqlConnection,
    row: &StoredDelivery,
    holder: &str,
    partial: Option<&crate::store::StopPartialOutput>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<DeliveryEffect, StoreError> {
    let target = Target { session_id: &row.session_id, agent_id: &row.target_agent };
    let action = row.action()?;
    let (inbox, stopped_run) = match &action {
        AcceptedDelivery::StopSubagent { stopped_by, run_id, .. } => {
            (None, apply_stop(conn, target, row, *stopped_by, run_id.as_deref(), holder, partial, masks).await?)
        }
        _ => {
            let principal = row.principal()?;
            if let AcceptedDelivery::CreateSubagent { dispatch, parent_call_id } = &action {
                create_child(conn, target, row, dispatch, parent_call_id, principal.as_ref()).await?;
            }
            let message = action.message(&row.delivery_id, &row.source_agent, principal)
                .ok_or(StoreError::InconsistentState)?;
            (Some(put_for_product(conn, target, &row.product_id, &message).await?), None)
        }
    };
    Ok(DeliveryEffect::Applied {
        session_id: row.session_id.clone(), agent_id: row.target_agent.clone(), inbox, stopped_run,
    })
}

async fn create_child(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    row: &StoredDelivery,
    dispatch: &ChildDispatch,
    parent_call_id: &str,
    principal: Option<&Map<String, Value>>,
) -> Result<(), StoreError> {
    if child_agent_id_for(target.session_id, parent_call_id)? != target.agent_id {
        return Err(StoreError::RequestConflict);
    }
    match super::delivery::create_child_with_batch(
        conn, row, dispatch, parent_call_id, principal,
    ).await {
        Ok(()) => return Ok(()),
        Err(StoreError::RequestConflict) => (),
        Err(error) => return Err(error),
    }
    // The batch path rejects a created replay. Preserve the exact replay
    // identity check below for that rare path; normal dispatched children never
    // execute the legacy multi-statement materialization.
    // The session fence already protects the main row's allocation watermark.
    let (state, owner, head): (String, String, Option<i64>) = query_as(
        "SELECT child.creation_state COLLATE utf8mb4_0900_ai_ci, child.product_id COLLATE utf8mb4_0900_ai_ci,
                CASE WHEN child.creation_state = 'dispatched' THEN (
                    SELECT main.journal_head FROM view_agent AS main
                    WHERE main.product_id = child.product_id AND main.main_session_id = child.session_id
                      AND main.parent_agent_id IS NULL AND main.creation_state = 'created'
                ) END
         FROM view_agent AS child
         WHERE child.session_id = ? AND child.agent_id = ? AND child.parent_agent_id = ?
           AND child.product_id = ? AND CAST(child.parent_call_id AS BINARY) = CAST(? AS BINARY)
           AND CAST(child.definition_name AS BINARY) = CAST(? AS BINARY)
           AND CAST(child.task_title AS BINARY) <=> CAST(? AS BINARY)
         FOR UPDATE OF child",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&row.source_agent)
    .bind(&row.product_id)
    .bind(parent_call_id)
    .bind(&dispatch.definition_name)
    .bind(dispatch.title.as_deref())
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?
    .ok_or(StoreError::RequestConflict)?;
    let fact = dispatch.creation_fact(&row.product_id, &row.source_agent, parent_call_id, principal)?;
    if state == "created" {
        let same: bool = query_scalar(concat!(
            "SELECT EXISTS (SELECT 1 FROM run_source_identity AS identity
               WHERE identity.product_id = ? AND identity.session_id = ? AND identity.agent_id = ?
                 AND identity.kind = 'session.created' AND identity.creation_digest = ?
                 AND identity.creation_format_version = ? AND ",
            journal_source_matches!(identity, "?"), ")"
        ))
        .bind(&row.product_id)
        .bind(target.session_id)
        .bind(target.agent_id)
        .bind(creation_identity_digest(&fact.content).as_slice())
        .bind(JOURNAL_FORMAT_VERSION)
        .bind(&row.delivery_id)
        .bind(&row.delivery_id)
        .fetch_one(conn)
        .await
        .map_err(backend)?;
        return if same { Ok(()) } else { Err(StoreError::RequestConflict) };
    }
    if state != "dispatched" {
        return Err(StoreError::InconsistentState);
    }
    let head = u64::try_from(head.ok_or(StoreError::InconsistentState)?)
        .map_err(|_| StoreError::InconsistentState)?;
    let seq = super::commit::reserve_session_head(conn, &owner, target.session_id, head, 0, 1).await? + 1;
    query(concat!(
        "INSERT INTO journal (session_id, agent_id, seq, type, source_key, occurred_at, format_version, content, content_digest, product_id)
         VALUES (?, ?, ?, 'session.created', ?, ", db_now!(), ", ?, ?, ?, ?)"
    ))
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(seq)
    .bind(&row.delivery_id)
    .bind(JOURNAL_FORMAT_VERSION)
    .bind(&fact.content)
    .bind(&fact.digest)
    .bind(&row.product_id)
    .execute(&mut *conn)
    .await
    .map_err(identity_insert_error)?;
    let changed = query(
        "UPDATE view_agent SET creation_state = 'created', metadata = ?, source_principal = ?,
                               dispatch_run = JSON_OBJECT(
                                   'parent_call_id', CAST(? AS CHAR CHARACTER SET utf8mb4),
                                   'trigger_request_id', CAST(? AS CHAR CHARACTER SET utf8mb4),
                                   'run_id', NULL, 'outcome', NULL, 'started_at', NULL, 'finished_at', NULL),
                               folded_through = ?, rev = 1, agent_rev = 1
         WHERE session_id = ? AND agent_id = ? AND product_id = ? AND creation_state = 'dispatched'",
    )
    .bind(fact.metadata_json())
    .bind(principal.map(canonical_object))
    .bind(parent_call_id)
    .bind(&row.delivery_id)
    .bind(seq)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&row.product_id)
    .execute(&mut *conn)
    .await
    .map_err(backend)?;
    if changed.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    if !dispatch.background.is_empty() {
        let raw: Vec<_> = dispatch.background.iter().map(Value::to_string).collect();
        let raw = serde_json::to_string(&raw).map_err(|_| StoreError::InconsistentState)?;
        let inserted = query(
            "INSERT INTO view_context (session_id, agent_id, seq, idx, entry_key, last_seq, message, product_id)
             SELECT ?, ?, ?, ord - 1, CONCAT('ctx:', ?, ':', ord - 1), ?, message, ?
             FROM JSON_TABLE(?, '$[*]' COLUMNS (
                 ord FOR ORDINALITY, message LONGTEXT CHARACTER SET utf8mb4 PATH '$' ERROR ON ERROR
             )) AS background",
        )
        .bind(target.session_id)
        .bind(target.agent_id)
        .bind(seq)
        .bind(seq)
        .bind(seq)
        .bind(&row.product_id)
        .bind(raw)
        .execute(&mut *conn)
        .await
        .map_err(backend)?;
        if inserted.rows_affected() != dispatch.background.len() as u64 {
            return Err(StoreError::InconsistentState);
        }
    }
    Ok(())
}

async fn apply_stop(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    row: &StoredDelivery,
    by: StopSubagentBy,
    expected_run: Option<&str>,
    holder: &str,
    partial: Option<&crate::store::StopPartialOutput>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<Option<StoppedDelivery>, StoreError> {
    let prior: Option<(String, Option<String>, Option<String>, Option<String>)> = query_as(concat!(
        "SELECT identity.kind COLLATE utf8mb4_0900_ai_ci,
                identity.run_id COLLATE utf8mb4_0900_ai_ci,
                CAST(JSON_UNQUOTE(JSON_EXTRACT(terminal.payload, '$.outcome')) AS CHAR CHARACTER SET utf8mb4)
                    COLLATE utf8mb4_0900_ai_ci,
                CAST(JSON_UNQUOTE(JSON_EXTRACT(terminal.payload, '$.stop_reason.kind')) AS CHAR CHARACTER SET utf8mb4)
                    COLLATE utf8mb4_0900_ai_ci
         FROM run_source_identity AS identity
         LEFT JOIN view_timeline AS terminal
           ON terminal.product_id = identity.product_id
          AND terminal.session_id = identity.session_id AND terminal.agent_id = identity.agent_id
          AND terminal.entry_key_digest = UNHEX(SHA2(CAST(identity.run_id AS BINARY), 256))
          AND terminal.entry_key = identity.run_id AND terminal.run_id = identity.run_id
          AND terminal.kind = 'run' AND terminal.last_seq = identity.seq
         WHERE identity.session_id = ? AND identity.agent_id = ? AND identity.product_id = ? AND ",
        journal_source_matches!(identity, "?")
    ))
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&row.product_id)
    .bind(&row.delivery_id)
    .bind(&row.delivery_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?;
    let (initiator, reason) = match by {
        StopSubagentBy::User => (StopInitiator::User, "user_stopped"),
        StopSubagentBy::Parent => (StopInitiator::Parent, "parent_stopped"),
    };
    if let Some((kind, run, outcome, stop_reason)) = prior {
        if kind != "run.ended"
            || outcome.as_deref() != Some("interrupted")
            || stop_reason.as_deref() != Some(reason)
            || expected_run.is_some_and(|expected| run.as_deref() != Some(expected))
        {
            return Err(StoreError::RequestConflict);
        }
        return Ok(None);
    }
    if by == StopSubagentBy::User && expected_run.is_none() {
        return Ok(None);
    }
    let (status, run, product_id): (String, Option<String>, String) = query_as(
        "SELECT status COLLATE utf8mb4_0900_ai_ci, run_id COLLATE utf8mb4_0900_ai_ci,
                product_id COLLATE utf8mb4_0900_ai_ci
         FROM view_agent WHERE session_id = ? AND agent_id = ? AND parent_agent_id = ? AND product_id = ?",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&row.source_agent)
    .bind(&row.product_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?
    .ok_or(StoreError::AgentNotFound)?;
    if status == "idle" || expected_run.is_some_and(|expected| Some(expected) != run.as_deref()) {
        return Ok(None);
    }
    if status != "running" {
        return Err(StoreError::InconsistentState);
    }
    // The product is the stopped agent's own, read from its committed row in this
    // transaction alongside the status that authorized the stop.
    // Settling a delivered stop writes the verdict, not new model-output text.
    let stopped = close_delivered_run(
        conn, target, &product_id, holder, initiator, &row.delivery_id, partial, masks,
    ).await?;
    Ok(Some(StoppedDelivery {
        run_id: stopped.run_id,
        product_id,
        version: stopped.version,
        session_became_idle: stopped.session_became_idle,
    }))
}

#[cfg(all(test, feature = "database-contract-tests"))]
mod tests {
    use std::{env, num::NonZeroU32, time::Duration};

    use serde_json::json;
    use sqlx_core::connection::{ConnectOptions, Connection};
    use sqlx_mysql::MySqlConnectOptions;

    use super::*;
    use crate::store::{CrossAgentDeliveryStore, ProductSource, QueueSubagentStop};

    #[tokio::test]
    #[ignore = "requires an isolated loopback MySQL fixture"]
    async fn stop_replay_preserves_outbox_for_wrong_run() {
        let options = env::var("ANYWHERE_TEST_MYSQL_URL")
            .expect("set an isolated loopback MySQL fixture")
            .parse::<MySqlConnectOptions>()
            .expect("invalid isolated fixture options")
            .disable_statement_logging();
        assert_eq!(options.get_host(), "127.0.0.1");
        let mut setup = MySqlConnection::connect_with(&options).await.unwrap();
        let nonce: String = query_scalar("SELECT HEX(RANDOM_BYTES(16))")
            .fetch_one(&mut setup)
            .await
            .unwrap();
        assert!(nonce.len() == 32 && nonce.bytes().all(|byte| byte.is_ascii_hexdigit()));
        let schema = format!("contract_stop_replay_{}", nonce.to_ascii_lowercase());
        query(&format!("CREATE DATABASE {schema}"))
            .execute(&mut setup)
            .await
            .unwrap();
        let test = tokio::spawn(test_stop_replay(options.database(&schema))).await;
        query(&format!("DROP DATABASE {schema}"))
            .execute(&mut setup)
            .await
            .unwrap();
        test.unwrap();
    }

    async fn test_stop_replay(options: MySqlConnectOptions) {
        let provider =
            MysqlProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(5))
                .await
                .unwrap();
        provider.initialize_schema().await.unwrap();
        let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
        query(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('fixture', 'fixture', 'fixture', 'fixture')",
        )
        .execute(&mut inspect)
        .await
        .unwrap();
        query(
            "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id,
                 creation_state, status, run_id, folded_through, rev, agent_rev, inbox_rev)
             VALUES ('session', 'parent', 'fixture', NULL, 'created', 'idle', NULL, 1, 1, 1, 0),
                    ('session', 'child', 'fixture', 'parent', 'created', 'idle', 'run-expected', 1, 1, 1, 0)",
        )
        .execute(&mut inspect)
        .await
        .unwrap();
        let id = provider
            .enqueue_subagent_stop(QueueSubagentStop {
                product: ProductSource {
                    product_id: "fixture",
                    product_auth_version: 1,
                    product_key_version: 1,
                    expires_at: f64::MAX,
                },
                session_id: "session",
                child_agent_id: "child",
            })
            .await
            .unwrap()
            .unwrap();
        let claim = provider.claim_delivery(&id).await.unwrap().unwrap();
        let content = json!({
            "outcome": "interrupted",
            "stop_reason": {"kind": "user_stopped", "text": "fixture"},
        })
        .to_string();
        // Simulate a prior commit using the two projections read during replay.
        // Give the differently cased Run a terminal card so its rejection
        // exercises the Run identity check even when the outcome is valid.
        query(
            "INSERT INTO run_source_identity (product_id, session_id, agent_id, source_key, run_id, kind, seq)
             VALUES ('fixture', 'session', 'child', ?, 'run-Expected', 'run.ended', 2)",
        )
        .bind(&id)
        .execute(&mut inspect)
        .await
        .unwrap();
        query(
            "INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx, entry_key, last_seq,
                 rev, run_id, kind, payload, completed)
             VALUES ('fixture', 'session', 'child', 1, 0, 'run-Expected', 2, 2,
                 'run-Expected', 'run', ?, TRUE)",
        )
        .bind(content)
        .execute(&mut inspect)
        .await
        .unwrap();

        // Use the public apply transaction and verify that a rejected replay
        // preserves the original outbox claim, retry state, and declaration.
        const OUTBOX: &str = "SELECT recorded_seq, content, claim_token COLLATE utf8mb4_0900_ai_ci,
                                   claim_until, attempts, next_attempt_at FROM delivery_outbox";
        type Outbox = (i64, String, String, f64, i64, f64);
        let before: Outbox = query_as(OUTBOX).fetch_one(&mut inspect).await.unwrap();
        for recorded_run in [Some("run-Expected"), None] {
            query("UPDATE run_source_identity SET run_id = ? WHERE product_id = 'fixture'")
                .bind(recorded_run)
                .execute(&mut inspect)
                .await
                .unwrap();
            let result = provider.apply_delivery(&claim, "pump").await;
            let after: Option<Outbox> = query_as(OUTBOX).fetch_optional(&mut inspect).await.unwrap();
            assert!(
                matches!(result, Err(StoreError::RequestConflict)) && after.as_ref() == Some(&before),
                "expected conflict and the original outbox row, got {result:?}, row present: {}",
                after.is_some(),
            );
        }

        query("UPDATE run_source_identity SET run_id = 'run-expected' WHERE product_id = 'fixture'")
            .execute(&mut inspect)
            .await
            .unwrap();
        query("UPDATE view_timeline SET entry_key = 'run-expected', run_id = 'run-expected' WHERE product_id = 'fixture'")
            .execute(&mut inspect)
            .await
            .unwrap();
        assert!(matches!(
            provider.apply_delivery(&claim, "pump").await.unwrap(),
            DeliveryEffect::Applied { stopped_run: None, inbox: None, .. },
        ));
        let rows: i64 = query_scalar("SELECT CAST(COUNT(*) AS SIGNED) FROM delivery_outbox")
            .fetch_one(&mut inspect)
            .await
            .unwrap();
        assert_eq!(rows, 0);
    }
}
