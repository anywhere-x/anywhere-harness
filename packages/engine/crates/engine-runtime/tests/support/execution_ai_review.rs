//! The reviewer handoff is gated by the exact lease that wrote its start.

use anywhere_engine_store::store::{ApprovalReviewer, ApprovedAction, ai_review::AiReviewTarget};

use super::*;

#[derive(Default)]
struct ReviewTool(AtomicUsize);

impl RunTools for ReviewTool {
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async {
            Ok(ToolAuthorization::Ask {
                action: ApprovedAction {
                    name: call.name.clone(),
                    title: "Fixture Effect".into(),
                    arguments: Map::new(),
                    resolved_paths: None,
                    resolved_file: None,
                    bash_execution: None,
                    device_directories: None,
                    mcp_execution: None,
                },
                basis: Map::new(),
                reviewer: ApprovalReviewer::Ai,
                timeout: Duration::from_secs(60),
            })
        })
    }

    fn submit_ai_review(&self, _: AiReviewTarget) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }

    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        panic!("the fixture must settle through the separate reviewer")
    }
}

// @proves RV-05 L-04
// The replacement takes the lease after `approval.started` is durable and
// before the reviewer handoff. That commit's receipt declared the credential
// held (L-04), so inside the 1-second freshness (L-03) the sample is the
// pre-dispatch confirmation: the handoff is submitted once and no lease is
// read. The handoff carries only a frozen approval ID and never the Runtime or
// its lease (RV-05), and the stale owner's next commit is what the Store's
// in-transaction check refuses (L-04): it writes no dispatch and no result.
#[tokio::test]
async fn replacement_after_the_approval_commit_prevents_the_reviewer_handoff() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let gate = CommitGate::new(RunRowKind::ApprovalStarted, GateAt::BeforeReceipt);
    let store = ProbeStore { gate: Some(&gate), ..ProbeStore::new(&fixture) };
    let replacement = provider(&store.path).await;
    let tools = ReviewTool::default();
    let mut old = pin!(advance(&store, fixture.target(), &RecoveryModel, &tools, pending()));
    until_gate(&gate.entered, old.as_mut()).await;
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'approval.started'"), 1);
    assert_eq!(tools.0.load(Ordering::SeqCst), 0);

    expire(&fixture);
    let grant = replacement.acquire_lease(&fixture.session, "m", "replacement")
        .await.unwrap().unwrap();
    gate.resume.notify_one();
    let error = tokio::time::timeout(LIMIT, old).await.unwrap().unwrap_err();
    assert_eq!(error.downcast_ref::<RunStateError>(), Some(&RunStateError::LeaseLost));
    assert_eq!(gate.attempts.load(Ordering::SeqCst), 1);
    // The fresh receipt sample stood in for the pre-dispatch confirmation.
    assert_eq!(store.status_queries.load(Ordering::SeqCst), 0);
    // Submitted exactly once: the handoff is an in-memory notification that
    // carries no execution right, and the refused commit ends the stale owner.
    assert_eq!(tools.0.load(Ordering::SeqCst), 1);
    assert_eq!(store.releases.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type IN ('approval.ended', 'tool.dispatched')"), 0);
    assert!(matches!(replacement.lease_status(&fixture.session, "m", &grant.token).await.unwrap(), LeaseStatus::Held { .. }));
}
