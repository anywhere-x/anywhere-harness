//! MySQL transaction adapter for the Store's bounded request groups.
use super::{
    super::{
        admission,
        database::{Checkout, MysqlProvider, WriteStage},
        delivery,
    },
    ResultIntake, StartRequest, start_batch,
};
use crate::store::{
    ClaimedRun, DeliveryClaim, DeliveryEffect, ScheduledAdmission, StoreError,
    admission::PendingMessage,
    commit::queue::PhaseGate,
    start_queue::{FirstStartQueue, GroupQueue, GroupRequest, Member, Ticket},
};
use sqlx_mysql::MySqlConnection;
use std::{sync::Arc, time::Duration};
use tokio::time::{Instant, timeout_at};

pub(in crate::providers::mysql) struct StartQueue {
    groups: FirstStartQueue,
    admissions: GroupQueue<Arc<PendingMessage>>,
    results: GroupQueue<ResultIntake>,
}

pub(in crate::providers::mysql) struct DeliveryQueue {
    groups: GroupQueue<DeliveryClaim>,
}

trait MysqlWrite: GroupRequest {
    const LOCK_SESSIONS: bool = false;
    // The driver owns the transaction. Outcomes follow request order.
    fn write<'a>(
        conn: &'a mut MySqlConnection,
        requests: &'a [&'a Self],
    ) -> impl Future<Output = Result<Vec<Self::Outcome>, StoreError>> + Send + 'a;
}

impl MysqlWrite for ResultIntake {
    const LOCK_SESSIONS: bool = true;
    fn write<'a>(
        conn: &'a mut MySqlConnection,
        requests: &'a [&'a Self],
    ) -> impl Future<Output = Result<Vec<Self::Outcome>, StoreError>> + Send + 'a {
        start_batch::consume_results(conn, requests)
    }
}

impl MysqlWrite for StartRequest {
    fn write<'a>(
        conn: &'a mut MySqlConnection,
        requests: &'a [&'a Self],
    ) -> impl Future<Output = Result<Vec<Self::Outcome>, StoreError>> + Send + 'a {
        start_batch::write(conn, requests)
    }
}

impl MysqlWrite for Arc<PendingMessage> {
    fn write<'a>(
        conn: &'a mut MySqlConnection,
        requests: &'a [&'a Self],
    ) -> impl Future<Output = Result<Vec<Self::Outcome>, StoreError>> + Send + 'a {
        admission::write_pending_group(conn, requests)
    }
}

impl MysqlWrite for DeliveryClaim {
    fn write<'a>(
        conn: &'a mut MySqlConnection,
        requests: &'a [&'a Self],
    ) -> impl Future<Output = Result<Vec<Self::Outcome>, StoreError>> + Send + 'a {
        delivery::apply_group(conn, requests)
    }
}

pub(in crate::providers::mysql) struct StartPhase(Arc<PhaseGate>);
impl StartPhase {
    pub(in crate::providers::mysql) fn classify<T>(
        &self,
        result: Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        if self.0.issued() {
            self.0.classify(result)
        } else {
            WriteStage::BeforeCommit.classify(result)
        }
    }
}

fn unknown_commit(error: StoreError) -> StoreError {
    match error {
        StoreError::CommitUnknown(_) => error,
        other => StoreError::CommitUnknown(Box::new(other)),
    }
}

impl StartQueue {
    pub(in crate::providers::mysql) fn new(connections: u32) -> Self {
        let groups = GroupQueue::new(connections);
        // Each write shape has its own lane. All share one pending limit.
        let admissions = groups.sibling();
        let results = groups.sibling();
        Self {
            groups: FirstStartQueue::separate_children(groups),
            admissions,
            results,
        }
    }

    pub(super) async fn try_results(
        &self,
        provider: &MysqlProvider,
        request: ResultIntake,
        phase: &mut Option<StartPhase>,
    ) -> Result<Option<crate::store::StepIntake>, StoreError> {
        let ticket = self
            .results
            .enqueue(request, Some(Duration::from_millis(1)));
        run_with_phase(ticket, provider, phase).await
    }

    pub(in crate::providers::mysql) async fn try_admission(
        &self,
        provider: &MysqlProvider,
        request: &Arc<PendingMessage>,
        phase: &mut Option<StartPhase>,
    ) -> Result<Option<(String, ScheduledAdmission)>, StoreError> {
        let ticket = self.admissions.admission(request, provider.packet_limit());
        run_with_phase(ticket, provider, phase).await
    }

    pub(in crate::providers::mysql) fn note_wake(
        &self,
        target: &crate::store::WakeTarget,
        first: bool,
        child: bool,
    ) {
        self.groups.note_wake(target, first, child);
    }

    /// Call inside the provider deadline. After it returns, classify its result
    /// with the surviving phase handle. A safe fallback clears the handle.
    pub(super) async fn try_group(
        &self,
        provider: &MysqlProvider,
        request: StartRequest,
        phase: &mut Option<StartPhase>,
    ) -> Result<Option<ClaimedRun>, StoreError> {
        run_with_phase(self.groups.enqueue(request), provider, phase).await
    }
}

impl DeliveryQueue {
    pub(in crate::providers::mysql) fn new(connections: u32) -> Self {
        Self {
            groups: GroupQueue::new(connections),
        }
    }

    /// Call and classify within the same provider deadline protocol as a start.
    pub(in crate::providers::mysql) async fn try_group(
        &self,
        provider: &MysqlProvider,
        request: DeliveryClaim,
        phase: &mut Option<StartPhase>,
    ) -> Result<Option<DeliveryEffect>, StoreError> {
        let ticket = if request.stop_scope.is_none() {
            self.groups.enqueue(request, None)
        } else {
            None
        };
        run_with_phase(ticket, provider, phase).await
    }
}

async fn run_with_phase<R: MysqlWrite>(
    ticket: Option<Ticket<R>>,
    provider: &MysqlProvider,
    phase: &mut Option<StartPhase>,
) -> Result<Option<R::Outcome>, StoreError> {
    *phase = None;
    let Some(mut ticket) = ticket else {
        return Ok(None);
    };
    let gate = ticket.phase();
    *phase = Some(StartPhase(gate.clone()));
    let deadline = Instant::now() + provider.group_write_budget();
    let cleanup = if let Some(members) = ticket.collect().await {
        drive(provider, deadline, members, &gate).await
    } else {
        Ok(())
    };
    let result = ticket.receive(cleanup).await;
    if matches!(&result, Ok(None)) {
        *phase = None;
        // The group released this caller, which now runs its own single-session
        // transaction: it is the leader of a single-member batch, not a peer.
                crate::bench_sql::note_solo_batch(crate::bench_sql::BatchQueue::Start);
    }
    result
}

async fn drive<R: MysqlWrite>(
    provider: &MysqlProvider,
    deadline: Instant,
    mut members: Vec<Member<R>>,
    phase: &PhaseGate,
) -> Result<(), StoreError> {
    // Leave the ordinary path most of its deadline even if the shared
    // checkout is queued behind another workload.
    let checkout_until = deadline.min(Instant::now() + Duration::from_millis(100));
    let Ok(conn) = timeout_at(checkout_until, provider.checkout()).await else {
        return Ok(());
    };
    let mut conn = conn?;
    members.retain(|member| !member.cancelled());
    if members.len() < 2 {
        return conn.finish_autocommit_read().await;
    }
    conn.discard_on_drop();
    let mut conn = if R::LOCK_SESSIONS {
        let sessions: Vec<_> = members.iter().map(|m| m.request.member_key()).collect();
        match timeout_at(deadline, provider.begin_intake_group(conn, &sessions)).await {
            Ok(Ok(conn)) => conn,
            _ => return Ok(()),
        }
    } else {
        let Ok(conn) = timeout_at(deadline, provider.begin_write_on(conn)).await else {
            return Ok(());
        };
        conn?
    };
    if members.iter().any(|member| member.cancelled()) {
        return rollback_before(conn, deadline).await;
    }
    let requests: Vec<_> = members.iter().map(|member| &member.request).collect();
    let outcomes = match timeout_at(deadline, R::write(&mut conn, &requests)).await {
        Ok(Ok(outcomes)) if outcomes.len() == members.len() => outcomes,
        Ok(Err(error)) if matches!(error, StoreError::CommitUnknown(_)) => {
            phase.issue_if(|| true);
            return Err(error);
        }
        Ok(_) => return rollback_before(conn, deadline).await,
        Err(_) => {
            // A timed-out command can still be on the wire. Drop its socket
            // before closing reply channels and letting peers retry.
            drop(conn);
            return Ok(());
        }
    };
    let can_commit =
        phase.issue_if(|| Instant::now() < deadline && !members.iter().any(Member::cancelled));
    if !can_commit {
        return rollback_before(conn, deadline).await;
    }
    conn.commit().await.map_err(unknown_commit)?;
    for (member, outcome) in members.into_iter().zip(outcomes) {
        member.publish(outcome);
    }
    Ok(())
}

async fn rollback_before(conn: Checkout, deadline: Instant) -> Result<(), StoreError> {
    timeout_at(deadline, conn.rollback_group())
        .await
        .unwrap_or(Ok(()))
}
