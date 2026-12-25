//! AR-03, CP-10, CP-11, CP-12: the manual compaction request contract of the
//! current entry, and a queued request surviving an archive and restore.
//!
//! A compaction request is an instruction that never enters the model input
//! (CP-11: `admission.rs` sets `into_model_input: !request.compaction`), so it
//! has a single shape. The v1 "visible" compaction request -- a compaction
//! intent that also entered the model input -- is not part of the current
//! public contract and retired with the v1 entry.
//!
//! CP-12, as the Store applies it: a later compaction request waits in the
//! inbox until the one before it has a durable outcome (`read_inputs` runs
//! `pending_before_next_compaction` before a start or a step boundary sees any
//! input). Each step therefore reads at most one compaction request.
use anywhere_engine_store::store::{
    ArchiveError, ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground,
    CreationBackground, LeaseStore, MessageAdmission, NewSession, OpenedRunKind,
    PendingCompactionConfig, PreparedUserMessage, ProductSource, RunIntakeStore, RunPurpose,
    ScheduledAdmissionStore, SessionAdmission, WakeStore,
    observe::{ObserveStore, SessionStatusItem},
};
use serde_json::json;

/// A complete next-generation declaration: the policy names the one catalogue
/// entry. A session's first input is the one that declares its configuration.
fn declaration() -> serde_json::Map<String, serde_json::Value> {
    json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone()
}

async fn create<S: CreateSessionWithBackground>(worker: &S, product: ProductSource<'_>, agent: &str, request_id: &str) -> String {
    let SessionAdmission::Created(session) = worker
        .create_session_current(
            NewSession {
                product,
                request_id,
                main_agent_id: agent,
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("expected a new fixture session");
    };
    session
}

/// Submit a compaction request and assert it is a new delivery to the
/// session's main agent. The public entry addresses the session: the main
/// agent is located inside the write and comes back.
async fn compaction<S: ScheduledAdmissionStore>(
    worker: &S,
    agent: &str,
    request: PreparedUserMessage<'_>,
    config: PendingCompactionConfig<'_>,
    instruction: Option<&str>,
) -> anywhere_engine_store::store::InboxReceipt {
    let (agent_id, scheduled) = worker
        .submit_pending_compaction(request, config, instruction)
        .await
        .unwrap();
    assert_eq!(agent_id, agent, "the main agent is located inside the write");
    let MessageAdmission::Delivered(receipt) = scheduled.admission else {
        panic!("expected a fresh compaction request, got {:?}", scheduled.admission);
    };
    receipt
}

pub(super) async fn pending_compaction_roundtrip<S>(
    worker: &S,
    archiver: &S,
    product: ProductSource<'_>,
    agent: &str,
) where
    S: CreateSessionWithBackground
        + ArchiveStore
        + LeaseStore
        + ObserveStore
        + RunIntakeStore
        + ScheduledAdmissionStore
        + WakeStore,
{
    // ---- The request contract on a session that was never archived ---------
    let plain = create(worker, product, agent, "compaction-request-contract").await;
    let request = PreparedUserMessage {
        product,
        session_id: &plain,
        agent_id: "",
        request_id: "manual-compaction",
        body: "Keep this input only if explicitly requested",
        title: Some("Compact context"),
        config: &declaration(),
        metadata: None,
    };
    let first = compaction(worker, agent, request, PendingCompactionConfig::Config, None).await;
    assert!(
        worker.wake_target(&plain, agent).await.unwrap().is_some(),
        "manual compaction wakes an idle agent"
    );
    // A second request queued behind the first.
    let later = PreparedUserMessage { request_id: "later-compaction", ..request };
    let second = compaction(worker, agent, later, PendingCompactionConfig::Inherited, None).await;
    assert!(second.arrival > first.arrival);

    let lease = worker
        .acquire_lease(&plain, agent, "compaction-worker")
        .await
        .unwrap()
        .unwrap()
        .token;
    let opened = worker
        .open_run(&plain, agent, "compaction-run", &lease)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(opened.kind, OpenedRunKind::Started);
    let snapshot = opened.snapshot;
    assert_eq!(snapshot.step, 0);
    // The Run exists for the one request it read, and that request is an
    // instruction: it opens no model input (CP-11).
    assert_eq!(snapshot.compaction.purpose, RunPurpose::CompactionOnly);
    assert_eq!(snapshot.compaction.intent_through, Some(snapshot.version.journal_seq));
    assert!(snapshot.context.is_empty(), "{}", json!(snapshot.context));
    // CP-12: the later request waited in the inbox, and the next step boundary
    // reads it alone -- again as an instruction -- so nothing wakes afterwards.
    let step = worker
        .intake_step(&plain, agent, "compaction-run", &lease)
        .await
        .unwrap();
    assert!(step.messages.is_empty(), "no compaction request enters the model input");
    assert!(step.config.is_none(), "an inherited compaction changes no configuration");
    assert_eq!(step.intent_through, Some(step.version.journal_seq));
    assert_eq!(step.version.journal_seq, snapshot.version.journal_seq + 1);
    assert!(worker.wake_target(&plain, agent).await.unwrap().is_none());
    // Both requests have been read, so the first request number is free again:
    // the same request is a NEW input, with a later inbox position.
    let read_again = compaction(worker, agent, request, PendingCompactionConfig::Config, None).await;
    assert!(
        read_again.arrival > second.arrival,
        "a read request number admits a new input: {} > {}",
        read_again.arrival, second.arrival
    );

    // ---- The same request through an archive and restore -------------------
    let session = create(worker, product, agent, "archive-compaction-request").await;
    let request = PreparedUserMessage { session_id: &session, ..request };
    let receipt = compaction(worker, agent, request, PendingCompactionConfig::Config, None).await;
    let target = ArchiveTarget {
        product,
        session_id: &session,
    };
    let archive = ArchiveSession {
        target,
        retention_seconds: 120.0,
        close_active: false,
        holder: "archive-compaction-node",
    };
    assert!(matches!(
        archiver.archive_current(archive, "archive-compaction-check").await,
        Err(ArchiveError::CurrentBlocked {
            queued_input_count: 1, pending_block_count: 0, ..
        })
    ));
    let archived = archiver
        .archive_current(ArchiveSession { close_active: true, ..archive }, "archive-compaction")
        .await
        .unwrap();
    assert_eq!(archived.agents, [agent]);
    assert_eq!(archived.rows_packed, 2);
    assert_eq!(archiver.restore_current(target, "restore-compaction").await.unwrap(), [agent]);
    let statuses = worker.session_status_read(product, std::slice::from_ref(&session))
        .await
        .unwrap();
    let [SessionStatusItem::Found(status)] = statuses.as_slice() else {
        panic!("expected the restored session");
    };
    assert_eq!(status.summary.as_ref().unwrap().last_activity_at, Some(receipt.received_at));
    assert_eq!(
        worker.wake_target(&session, agent).await.unwrap(),
        None,
        "a restored input waits for a fresh request"
    );

    // The request number is still queued with the restored request: the same
    // request answers with that request's receipt and wakes nobody.
    let replay = worker
        .submit_pending_compaction(request, PendingCompactionConfig::Config, None)
        .await;
    assert!(
        matches!(replay, Ok((_, ref reply)) if reply.admission == MessageAdmission::AlreadyDelivered(receipt)
            && reply.wake.is_none()),
        "the restored request must keep its original receipt: {replay:?}"
    );
    // The same number naming something else -- another instruction, or an
    // ordinary message -- answers with the queued request's receipt, writes
    // nothing and wakes nobody: nothing is delivered twice, nothing conflicts.
    for other in [
        worker
            .submit_pending_compaction(request, PendingCompactionConfig::Config, Some("another instruction"))
            .await
            .unwrap()
            .1,
        worker.submit_pending_message(request).await.unwrap().1,
    ] {
        assert_eq!(other.admission, MessageAdmission::AlreadyDelivered(receipt));
        assert!(other.wake.is_none() && other.projection.is_none());
    }

    // CP-12: a compaction request queued behind the restored one does not
    // start a Run. Each write says on its own that its request could advance
    // an idle agent; what decides a start is the read. `read_inputs` applies
    // `pending_before_next_compaction` before the start transaction sees any
    // input: the restored request is first in the inbox and does not wake, and
    // the later request waits behind it, so it is never offered to this start.
    // The agent stays idle, nothing is read, and the credential is released
    // without a fact.
    let queued = compaction(
        worker,
        agent,
        PreparedUserMessage { request_id: "later-compaction", ..request },
        PendingCompactionConfig::Config,
        None,
    )
    .await;
    assert!(queued.arrival > receipt.arrival);
    let lease = worker
        .acquire_lease(&session, agent, "archive-compaction-worker")
        .await
        .unwrap()
        .unwrap()
        .token;
    assert!(
        worker
            .open_run(&session, agent, "archive-compaction-run", &lease)
            .await
            .unwrap()
            .is_none(),
        "a compaction request queued behind an unfinished one does not start a Run"
    );
    assert_eq!(
        count_queued(worker, product, &session).await,
        2,
        "both requests are still queued, the restored one first"
    );
    assert_eq!(
        worker.session_status_read(product, std::slice::from_ref(&session)).await.unwrap().len(),
        1,
        "the session is unchanged"
    );
}

/// How many inputs are queued for the agent, read through the public inbox.
async fn count_queued<S: ObserveStore>(worker: &S, product: ProductSource<'_>, session: &str) -> usize {
    worker
        .session_timeline(product, session, 20, None)
        .await
        .unwrap()
        .opening
        .unwrap()
        .inbox
        .items
        .len()
}
