//! C-02 / L-04. Concurrent closes keep their own receipts and lease fences.
//! A batch holds at most one subject of each session. Only a complete direct
//! child creation can carry a typed delivery into a group.
use super::super::database::Checkout;
use super::*;
pub(super) use crate::store::commit::checkpoint::CheckpointKind;
use crate::store::commit::{checkpoint::single_dispatch, queue::{Batch, Member, Ticket}};
pub(super) use crate::store::commit::queue::MAX_CLOSES;
use tokio::{sync::OwnedSemaphorePermit, time::{Instant, timeout_at}};

#[path = "close_guard.rs"]
mod guard;
#[path = "close_seal.rs"]
mod seal;
#[path = "close_writes.rs"]
mod writes;

// The group's checkout future, boxed in its own function so its state is built
// off the commit chain's poll stack. That chain sits close to a debug worker's
// stack limit on Windows, and `Ticket::collect` carries this future inline.
pub(super) fn begin_write(
    provider: &MysqlProvider,
) -> std::pin::Pin<Box<impl std::future::Future<Output = Result<Checkout, StoreError>> + '_>> {
    Box::pin(provider.begin_write())
}

// Keep group checkout, write and retry state out of the caller's poll frame.
pub(super) fn run<'a>(
    mut ticket: Ticket,
    provider: &'a MysqlProvider,
    started: &'a mut Option<Checkout>,
    turn: &'a mut Option<OwnedSemaphorePermit>,
) -> std::pin::Pin<Box<impl std::future::Future<Output = Result<Option<RunCommitOutcome>, StoreError>> + 'a>> {
    Box::pin(async move {
        let deadline = Instant::now() + provider.group_write_budget();
        let mut cleanup = Ok(());
        if let Some((mut conn, batch)) = ticket.collect(deadline, turn, begin_write(provider)).await? {
            let Some(batch) = batch else {
                *started = Some(conn);
                return Ok(None);
            };
            conn.discard_on_drop();
            match timeout_at(deadline, group_write(provider, &mut conn, &batch)).await {
                Err(_) => drop(conn), // Never reuse a checkout with an interrupted statement.
                Ok(Ok(outcomes)) if batch.issue_commit(&outcomes).is_ok() => {
                    conn.commit().await?;
                    batch.publish(outcomes);
                }
                // The probe made no durable change. Isolate blocked, stale or
                // conflicting sessions by retrying their original requests alone.
                _ => cleanup = rollback_before(conn, deadline).await,
            }
        }
        ticket.receive(cleanup).await
    })
}

fn group_write<'a>(
    provider: &'a MysqlProvider,
    conn: &'a mut Checkout,
    batch: &'a Batch,
) -> std::pin::Pin<Box<impl std::future::Future<Output = Result<Vec<RunCommitOutcome>, StoreError>> + 'a>> {
    Box::pin(write(provider, conn, batch))
}

async fn rollback_before(conn: Checkout, deadline: Instant) -> Result<(), StoreError> {
    // Rollback waits for acknowledgement with discard-on-drop enabled. If the
    // deadline wins, closing the socket leaves no COMMIT and no reusable checkout.
    timeout_at(deadline, async {
        conn.rollback_probe().await?.finish_autocommit_read().await
    }).await.unwrap_or(Ok(()))
}

pub(super) struct ClosePlan<'a> {
    pub(super) request: &'a PreparedRunCommit,
    pub(super) kind: CheckpointKind,
    pub(super) delivery: Option<&'a PreparedToolDelivery>,
    pub(super) child_result: Option<super::super::delivery_facts::PreparedChildResult<'a>>,
    parent: Option<ParentProjection<'a>>,
    tool_sources: Option<String>,
    pub(super) checkpoint: Checkpoint<'a>,
    pub(super) plan: CommitPlan<'a>,
    previous: RunVersion,
    journal_head: u64,
    environment_notice_step: Option<u64>,
    previous_closed_step: Option<u64>,
    recovery: Option<String>,
    remaining: f64,
    publication: Option<Option<Publication>>,
}

fn target(request: &PreparedRunCommit) -> Target<'_> {
    Target {
        session_id: &request.session_id,
        agent_id: &request.agent_id,
    }
}

async fn write(
    provider: &MysqlProvider,
    conn: &mut Checkout,
    batch: &Batch,
) -> Result<Vec<RunCommitOutcome>, StoreError> {
    let members = batch.members();
    let (mut heads, clocks) = guard::lock(provider, conn, members).await?;
    // A tool close with a row-backed snapshot must delete the previous
    // recovery rows. Leave that write to the single-session transaction.
    if members.iter().zip(&heads).any(|(member, head)| {
        member.kind == CheckpointKind::ToolClose && head.step_recovery.is_none()
    }) {
        return Err(StoreError::RequestConflict);
    }
    let mut catalogues: Vec<_> = (0..members.len())
        .map(|_| crate::store::tool_sources::CatalogueCommit::default())
        .collect();
    let mut closes = Vec::with_capacity(members.len());
    let mut result_sources = Vec::with_capacity(members.len());
    let mut creates = Vec::new();
    for (((member, head), (now, remaining, withheld, last_running)), catalogue) in
        members.iter().zip(&mut heads).zip(clocks).zip(&mut catalogues)
    {
        let request = &member.request;
        let target = target(request);
        let kind = member.kind;
        let mut plan = kind.plan_locked_member(
            request,
            head.version,
            head.journal_head,
            head.step,
            head.open.take(),
            head.last_step_end_seq,
        )?;
        if withheld {
            head.publication = Some(None);
        }
        plan.fold_metrics(head.model_metrics.as_deref(), &request.run_id)?;
        plan.delta.context_used = fold_run_usage(
            conn,
            target,
            head.product_id,
            head.context_used,
            head.step_config.as_deref(),
            &plan.rows,
        )
        .await?;
        plan.delta.context_archive_seq = plan.context_archive_seq()?.map(|seq| seq as u64);
        plan.delta.session_became_idle = kind.terminal() && last_running;
        plan.delta.occurred_at = now;
        plan.stamp_messages(now);
        *catalogue = plan.catalogue(
            head.stored_tool_sources.as_deref(),
            head.step_config.as_deref(),
            head.mcp_config_source,
        )?;
        let parent = match head.parent_agent_id.as_deref() {
            Some(agent_id) => {
                if !ParentAdvance::First.should_raise(head.version, plan.version) {
                    return Err(StoreError::RequestConflict);
                }
                let revision = head
                    .locked_parent_rev
                    .and_then(|n| n.checked_add(1))
                    .filter(|n| *n > 0)
                    .ok_or(StoreError::InconsistentState)?;
                Some(ParentProjection {
                    agent_id,
                    revision,
                    journal_head: head.journal_head,
                })
            }
            None => None,
        };
        let environment_notice_step = plan.environment_notice_step(head.step, head.environment_notice_step);
        let checkpoint = Checkpoint {
            target,
            product_id: head.product_id,
            run_id: &request.run_id,
            limits: head.limits.ok_or(StoreError::InconsistentState)?,
            is_main: parent.is_none(),
            masks: head.masks.clone(),
            mask_config: crate::store::step_mask::MaskConfig::read(head.step_config.as_deref(), head.config_seq),
            batch: FactBatch {
                first_seq: plan.first_seq,
                version: plan.version,
                occurred_at: now,
            },
            catalogue_facts: &catalogue.facts,
            capture_public_entries: head.publication.as_ref().is_some_and(Option::is_some)
                && plan.delta.context_used.is_some(),
        };
        if kind == CheckpointKind::ChildDispatch {
            if parent.is_some() || !projects_complete_dispatch(&plan.rows, member.delivery.as_deref()) {
                return Err(StoreError::RequestConflict);
            }
            creates.push(super::super::delivery_facts::CreateRequest {
                source: target, product_id: head.product_id, seq: plan.rows[2].seq, revision: plan.version.revision,
                dispatch: member.delivery.as_deref().ok_or(StoreError::InconsistentState)?,
                facts: DispatchSource {
                    parent: None, principal: head.source_principal.as_deref(),
                    definitions: head.subagent_definitions.as_deref(),
                },
            });
        } else if kind == CheckpointKind::ChildTerminal {
            result_sources.push((head.child_result.take(), head.source_principal.take()));
        }
        closes.push(ClosePlan {
            delivery: member.delivery.as_deref(),
            child_result: None,
            checkpoint,
            request,
            plan,
            previous: head.version,
            journal_head: head.journal_head,
            environment_notice_step,
            previous_closed_step: head.last_step_end_seq,
            recovery: head.step_recovery.take(),
            parent,
            kind,
            tool_sources: catalogue.projection.take(),
            publication: head.publication.take(),
            remaining,
        });
    }
    batch.check_guards()?;
    // Use the ordinary recovery planner. A boundary must validate the last
    // closed step even when it does not change a single recovery coordinate.
    // No new fact is admitted until every member has passed its guard.
    for close in &mut closes {
        close.recovery = project_step_recovery(
            conn, &close.checkpoint, &close.plan, close.kind == CheckpointKind::ToolClose,
            close.previous_closed_step, close.recovery.as_deref(),
        ).await?;
    }
    writes::append_closes(conn, &closes).await?;
    let dispatched = if creates.is_empty() { Vec::new() } else {
        super::super::delivery_facts::prepare_creates(conn, creates).await?
    };
    let entries = commit_projection::project_closes(conn, &closes).await?;
    if entries.len() != closes.len() {
        return Err(StoreError::InconsistentState);
    }
    for (close, entries) in closes.iter_mut().zip(entries) {
        if let Some(sources) = &close.tool_sources
            && let Some(Some(publication)) = &mut close.publication
        {
            publication.tool_sources = Some(sources.clone());
        }
        close.plan.delta.observation = direct_observation(
            close.publication.as_ref(),
            ObserveTarget {
                session_id: close.checkpoint.target.session_id,
                agent_id: close.checkpoint.target.agent_id,
            },
            &close.request.run_id,
            close.previous,
            &close.plan,
            entries,
        );
    }
    if closes[0].kind == CheckpointKind::ChildTerminal {
        let mut deliveries = Vec::with_capacity(closes.len());
        for (close, (source, principal)) in closes.iter_mut().zip(result_sources) {
            let parent = close.parent.as_ref().ok_or(StoreError::InconsistentState)?;
            let answer = close.plan.subagent_answer().ok_or(StoreError::InconsistentState)?;
            let mut result = prepare_result(
                conn, close.checkpoint.target, close.checkpoint.product_id, parent.agent_id,
                close.plan.version.journal_seq, "completed", Some(answer),
                source.ok_or(StoreError::InconsistentState)?, principal,
            ).await?;
            deliveries.extend(result.delivery.take());
            close.child_result = Some(result);
            close.plan.delta.result_delivery_queued = true;
        }
        super::super::delivery::publish_independent(conn, deliveries).await?;
    }
    if !dispatched.is_empty() {
        super::super::delivery::publish_independent(conn, dispatched).await?;
    }
    seal::project_and_seal(conn, &closes).await?;
    #[cfg(feature = "exact-fault-hooks")]
    for close in &closes {
        if close.checkpoint.is_main
            && let Some(cut) = crate::exact_fault::commit_cut(
                close.kind == CheckpointKind::TextTerminal,
                close.kind.dispatches_tool() || close.kind == CheckpointKind::ChildDispatch,
                close.request.tail() == crate::store::commit::CommitTail::Suspend,
            )
        {
            crate::exact_fault::pause(cut, &close.request.session_id, &close.request.agent_id);
        }
    }
    // Internal test fixture (`exact-fault-hooks`): the member carrying the
    // environment boundary notice has written its row and re-checked the
    // lease inside this transaction; COMMIT has not been issued. The notice
    // never shares a checkpoint with a text close, a dispatch or a lease
    // release, so it cannot reach the gate above.
    #[cfg(feature = "exact-fault-hooks")]
    for close in &closes {
        if close.checkpoint.is_main
            && crate::exact_fault::is_prepared_boundary_notice(&close.request.rows)
        {
            crate::exact_fault::pause(
                crate::exact_fault::Cut::BeforeBoundaryNoticeCommit,
                &close.request.session_id,
                &close.request.agent_id,
            );
        }
    }
    let results = closes
        .into_iter()
        .map(|close| RunCommitOutcome::Committed {
            previous: close.previous,
            version: close.plan.version,
            delta: close.plan.delta,
            lease_remaining_seconds: close.kind.tail().lease_sample(close.remaining),
            parent_revision: close.parent.map(|parent| crate::store::observe::docs::ParentRevision {
                agent_id: parent.agent_id.to_owned(),
                revision: parent.revision,
            }),
            product_auth: None,
        })
        .collect();
    Ok(results)
}
