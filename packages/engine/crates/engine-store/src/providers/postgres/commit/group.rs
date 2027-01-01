//! Group compatible checkpoints, never across one session's
//! side-effect boundary. The shared queue owns member ordering and replies.
use super::{
    super::database::comparison_now,
    *,
};
use crate::store::{
    RunVersion,
    commit::{checkpoint::CheckpointKind, queue::Batch},
    compaction::usage::needs_usage_config,
    step_mask::MaskState,
};
use std::sync::Arc;
use tokio::time::Instant;

pub(super) async fn commit(
    provider: &PostgresProvider,
    request: PreparedRunCommit,
    kind: CheckpointKind,
    guard: RunWriteGuard,
    delivery: Option<PreparedToolDelivery>,
) -> Result<RunCommitOutcome, StoreError> {
    let deadline = provider.write_deadline()?;
    let admission = Arc::new(
        provider
            .within_write(deadline, provider.closes.admit())
            .await?,
    );
    let request = Arc::new(request);
    let delivery = delivery.map(Arc::new);
    let mut ticket = provider.closes.enqueue(
        request.clone(),
        delivery.clone(),
        kind,
        guard.clone(),
        admission.clone(),
    );
    let phase = ticket.phase();
    let mut turn = None;
    let mut started = None;
    let grouped = provider
        .within_write(deadline, async {
            let now = Instant::now();
            let until = now + deadline.saturating_duration_since(now) / 4;
            let checkout = async {
                // A hot PG checkout can complete without yielding. Give other
                // ready requests one scheduling turn without holding a socket.
                tokio::task::yield_now().await;
                provider.checkout_write(deadline).await
            };
            if let Some((conn, batch)) = ticket.collect(until, &mut turn, checkout).await? {
                let Some(batch) = batch else {
                    started = Some(conn);
                    return Ok(None);
                };
                let batch = Arc::new(batch);
                let sessions: Vec<_> = batch
                    .members()
                    .iter()
                    .map(|m| m.request.session_id.as_str())
                    .collect();
                let writer = batch.clone();
                let masks = provider.masks.clone();
                // Keep the last batch owner here until rollback or connection
                // discard. Never retry a group that might have reached COMMIT.
                let result = provider
                    .write_on_checkout(&sessions, conn, until, move |connection| {
                        Box::pin(async move {
                            let outcomes = write(connection, &writer, &masks).await?;
                            writer.issue_commit(&outcomes)?;
                            Ok(outcomes)
                        })
                    })
                    .await;
                match result {
                    Ok(outcomes) => batch.publish(outcomes),
                    Err(error) if phase.issued() => return Err(error),
                    Err(_) => {} // A rolled-back group releases each caller to its own transaction.
                }
            }
            ticket.receive(Ok(())).await
        })
        .await;
    match grouped {
        Ok(Some(outcome)) => return Ok(outcome),
        Err(error) => return phase.classify(Err(error)),
        Ok(None) => {}
    }
    let conn = match started {
        Some(conn) => conn,
        None => provider.checkout_write(deadline).await?,
    };
    let request = Arc::try_unwrap(request).map_err(|_| StoreError::InconsistentState)?;
    let session = request.session_id.clone();
    let masks = provider.masks.clone();
    // This caller now executes its own transaction. It is the leader of a
    // single-member batch, whether it queued alone or a group released it.
        crate::bench_sql::note_solo_batch(crate::bench_sql::BatchQueue::Commit);
    provider
        .write_on_checkout(&[&session], conn, deadline, move |connection| {
            Box::pin(async move {
                commit_run(connection, request, guard, delivery.as_deref(), &masks).await
            })
        })
        .await
}

#[derive(Default)]
pub(super) struct Pending {
    pub(super) seals: Vec<Seal>,
    pub(super) cards: ToolCardGroup,
    pub(super) terminals: Vec<TextTerminal>,
    pub(super) details: Vec<SubagentDetail>,
    pub(super) child_dispatches: Vec<ChildDispatchPlan>,
    pub(super) child_results: Vec<PlannedDelivery>,
}

pub(super) struct Seal {
    pub(super) has_hook_notices: bool,
    pub(super) first_seq: u64,
    pub(super) version: RunVersion,
    pub(super) preceding: Option<u64>,
    pub(super) digest: [u8; 32],
}

async fn write(
    connection: &mut PgConnection,
    batch: &Batch,
    masks: &MaskState,
) -> Result<Vec<RunCommitOutcome>, StoreError> {
    let members = batch.members();
    let states = measure(
        Phase::AgentFence,
        guard::read_group_guards(connection, members, masks),
    )
    .await?;
    // Resolve every replay before invoking a producer guard. Plan and validate
    // the entire group before issuing one journal/context/recovery statement.
    let mut heads = states.into_iter().map(|state| match state {
        Guarded::Fresh(head) => Ok(head),
        Guarded::Replay(_) => Err(StoreError::RequestConflict),
    }).collect::<Result<Vec<_>, _>>()?;
    if heads.len() != members.len() { return Err(StoreError::InconsistentState); }
    let plans = members.iter().zip(&heads).map(|(member, head)| {
        plan_fresh(&member.request, &head.state, Some(member.kind))
    }).collect::<Result<Vec<_>, _>>()?;
    // W10. The context meter of a member whose batch adds a message after a
    // model sample needs that agent's configuration, and the guard statement
    // carries it only for a batch with model output. Read it here, once for
    // every such member, after every fence is held and the whole group is
    // known to be fresh. The meter then folds in memory per member, exactly
    // as it does from a configuration the guard carried.
    let needs_config: Vec<bool> = heads.iter().zip(&plans)
        .map(|(head, plan)| {
            Ok(head.state.config.is_none()
                && needs_usage_config(head.state.context_used, &plan.rows)?)
        })
        .collect::<Result<_, StoreError>>()?;
    let targets: Vec<_> = members.iter().zip(&needs_config).filter(|(_, needed)| **needed)
        .map(|(member, _)| Target { session_id: &member.request.session_id, agent_id: &member.request.agent_id })
        .collect();
    let mut usage_configs = measure(
        Phase::AgentFence,
        super::super::compaction_state::read_usage_configs(connection, &members[0].request.product_id, &targets),
    ).await?.into_iter();
    let receipts = {
        let mut journals = Vec::with_capacity(members.len());
        let mut tool_puts = Vec::new();
        for (((member, head), plan), needed) in members.iter().zip(&mut heads).zip(&plans).zip(&needs_config) {
            if *needed {
                // A member that needs a configuration must get its own. A
                // missing one may not fall back to the per-member read: the
                // group then settles on an answer it never took together.
                head.usage_config = Some(
                    usage_configs
                        .next()
                        .ok_or(StoreError::InconsistentState)?,
                );
            }
            plan.collect_tool_puts(&member.request.session_id, &member.request.agent_id, &mut tool_puts)?;
            journals.push(Box::pin(prepare_fresh(
                connection, &member.request, head, plan, member.delivery.as_deref(),
            )).await?);
        }
        if usage_configs.next().is_some() { return Err(StoreError::InconsistentState); }
        Box::pin(write_journals(connection, &mut journals, &tool_puts, ParentAdvance::First, || batch.check_guards())).await?
    };
    let mut outcomes = Vec::with_capacity(members.len());
    let mut pending = Pending::default();
    for (((member, head), plan), receipt) in members.iter().zip(&heads).zip(plans).zip(receipts) {
        outcomes.push(Box::pin(finish_fresh(
            connection, &member.request, member.delivery.as_deref(),
            masks, head, plan, receipt, None, Some((member.kind, &mut pending)),
        )).await?);
    }
    if members[0].kind == CheckpointKind::ChildDispatch && pending.child_dispatches.len() != members.len() {
        return Err(StoreError::InconsistentState);
    }
    delivery_facts::write_child_dispatches(connection, &pending.child_dispatches).await?;
    // A text terminal group can contain children without a routing hint.
    // The locked parent relation decided which members queued a result.
    // Preserve the order of those members when assigning outbox positions.
    let results = pending.child_results.iter().collect::<Vec<_>>();
    super::super::delivery::insert_planned(connection, &results).await?;
    // Answers/outbox use the validated plan and view_agent, not the detail
    // projection. Persist every owned row before the final lease clock/seal.
    measure(Phase::TimelineProjection, super::super::observe::insert_subagent_details(
        connection, &members[0].request.product_id, &pending.details,
    )).await?;
    let direct = batch.can_project_directly(heads.iter().map(|head| head.state.parent_agent_id.is_none()));
    let returning = direct.then(|| {
        if heads.iter().all(|h| h.state.config.is_some() || h.usage_config.is_some()) {
            DirectConfig::Locked
        } else {
            DirectConfig::Returned
        }
    });
    let product = &members[0].request.product_id;
    let projections = if members[0].kind.uses_tool_card_group() {
        measure(
            Phase::TimelineProjection,
            super::super::observe::project_tool_group(connection, product, pending.cards, returning),
        ).await?
    } else {
        if pending.terminals.len() != members.len() {
            return Err(StoreError::InconsistentState);
        }
        measure(
            Phase::TimelineProjection,
            project_text_terminals(connection, product, pending.terminals, returning),
        ).await?
    };
    if !projections.is_empty() && projections.len() != members.len() {
        return Err(StoreError::InconsistentState);
    }
    for (((member, head), outcome), projected) in members.iter().zip(&heads).zip(&mut outcomes).zip(projections) {
        let RunCommitOutcome::Committed { previous, version, delta, .. } = outcome else {
            return Err(StoreError::InconsistentState);
        };
        delta.observation = direct_commit_docs(
            &member.request.session_id, &member.request.agent_id,
            signed(previous.revision)?, signed(version.revision)?, &projected,
            head.state.config.as_deref().or(head.usage_config.as_deref()),
        );
    }
    measure(
        Phase::FinalFence,
        seal(connection, batch, &pending.seals, &mut outcomes),
    )
    .await?;
    Ok(outcomes)
}

// All lease rows are already locked by read_group_guards. Take one *new*
// database clock after all writes, and seal only the exact live identities.
// A missing row aborts the group including all previous projections.
async fn seal(
    connection: &mut PgConnection,
    batch: &Batch,
    seals: &[Seal],
    outcomes: &mut [RunCommitOutcome],
) -> Result<(), StoreError> {
    let members = batch.members();
    if seals.len() != members.len() || outcomes.len() != seals.len() {
        return Err(StoreError::InconsistentState);
    }
    let kind = members[0].kind;
    if members.iter().any(|m| !m.kind.compatible_with(kind)) {
        return Err(StoreError::InconsistentState);
    }
    // HK-14: retire only this Run's hook notices, before the last clock sample.
    if members[0].request.retired_hook_run().is_some() && seals.iter().any(|s| s.has_hook_notices) {
        query(
            "DELETE FROM inbox i USING unnest($2::text[], $3::text[], $4::text[])
                AS r(session_id, agent_id, run_id)
               WHERE i.product_id=$1 AND i.session_id=r.session_id
                 AND i.agent_id=r.agent_id AND i.hook_run_id=r.run_id",
        )
        .bind(&members[0].request.product_id)
        .bind(
            members
                .iter()
                .map(|m| m.request.session_id.as_str())
                .collect::<Vec<_>>(),
        )
        .bind(
            members
                .iter()
                .map(|m| m.request.agent_id.as_str())
                .collect::<Vec<_>>(),
        )
        .bind(
            members
                .iter()
                .map(|m| m.request.retired_hook_run().ok_or(StoreError::InconsistentState))
                .collect::<Result<Vec<_>, _>>()?,
        )
        .execute(&mut *connection)
        .await
        .map_err(StoreError::backend)?;
    }
    let rows: Vec<(i64, f64)> = query_as(concat!(
        "WITH clock AS MATERIALIZED (SELECT ", comparison_now!(), " AS now),
         supplied AS MATERIALIZED (
            SELECT * FROM unnest($2::text[], $3::text[], $4::text[], $5::text[], $6::bigint[],
                $7::bigint[], $8::bigint[], $9::bigint[], $10::bytea[]) WITH ORDINALITY
            AS x(session_id,agent_id,token,source_key,seq,first_seq,revision,preceding_seq,digest,pos)
         ), sealed AS (
            UPDATE run_source_identity j SET first_seq=x.first_seq, revision=x.revision,
                preceding_seq=x.preceding_seq, batch_digest=x.digest
            FROM supplied x JOIN lease l ON l.product_id=$1 AND l.session_id=x.session_id
              AND l.agent_id=x.agent_id AND l.token=x.token CROSS JOIN clock
            WHERE j.product_id=$1 AND j.session_id=x.session_id AND j.agent_id=x.agent_id
              AND j.source_key=x.source_key AND j.seq=x.seq AND j.batch_digest IS NULL
              AND l.expires_at > clock.now
            RETURNING x.pos, l.expires_at - clock.now AS remaining, x.session_id, x.agent_id, x.token
         ), released AS (
            DELETE FROM lease l USING sealed s
            WHERE $11 AND l.product_id=$1 AND l.session_id=s.session_id
              AND l.agent_id=s.agent_id AND l.token=s.token
            RETURNING s.pos
         ) SELECT pos, remaining FROM sealed
           WHERE NOT $11 OR pos IN (SELECT pos FROM released) ORDER BY pos"
    ))
    .bind(&members[0].request.product_id)
    .bind(members.iter().map(|m| m.request.session_id.as_str()).collect::<Vec<_>>())
    .bind(members.iter().map(|m| m.request.agent_id.as_str()).collect::<Vec<_>>())
    .bind(members.iter().map(|m| m.request.lease.0.as_str()).collect::<Vec<_>>())
    .bind(members.iter().map(|m| m.request.rows.last().map(|r| r.source_key.as_str()).ok_or(StoreError::InconsistentState)).collect::<Result<Vec<_>,_>>()?)
    .bind(seals.iter().map(|s| signed(s.version.journal_seq)).collect::<Result<Vec<_>,_>>()?)
    .bind(seals.iter().map(|s| signed(s.first_seq)).collect::<Result<Vec<_>,_>>()?)
    .bind(seals.iter().map(|s| signed(s.version.revision)).collect::<Result<Vec<_>,_>>()?)
    .bind(seals.iter().map(|s| s.preceding.map(signed).transpose()).collect::<Result<Vec<_>,_>>()?)
    .bind(seals.iter().map(|s| s.digest.as_slice()).collect::<Vec<_>>())
    .bind(kind.tail().releases_lease())
    .fetch_all(connection).await.map_err(StoreError::backend)?;
    if rows.len() != members.len() {
        return Err(StoreError::LeaseDenied);
    }
    for (index, ((pos, remaining), outcome)) in rows.into_iter().zip(outcomes).enumerate() {
        if pos != index as i64 + 1 || !remaining.is_finite() || remaining <= 0.0 {
            return Err(StoreError::InconsistentState);
        }
        let RunCommitOutcome::Committed {
            lease_remaining_seconds,
            ..
        } = outcome
        else {
            return Err(StoreError::InconsistentState);
        };
        *lease_remaining_seconds = kind.tail().lease_sample(remaining);
    }
    Ok(())
}
