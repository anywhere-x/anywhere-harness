// Constraints touched here (marks: observe_postgres.rs): SK-09 V-13 V-20 SV-01 SV-02 SV-12 AR-03
//! The next-generation timeline read (`POST /sessions/timeline/read`) and the
//! session observation cursor (`ObserveStore::session_timeline` /
//! `session_watermark`) on the PostgreSQL image. Every assertion goes through
//! the real provider against a real database. Seeded rows appear only where a
//! test deliberately needs a shape the provider would not produce cheaply (a
//! custom main agent id, two bare cards); everything about the opening page's
//! alignment, the inbox, a pending approval and the archive gate is driven by
//! the provider's own admission, commit, blocking and archive ports.
use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        ApprovalReviewer, ApprovedAction, ArchiveSession, ArchiveStore,
        CreateSessionWithBackground, CreationBackground,
        ArchiveTarget, BlockRun, BlockStart, BlockingStore, LeaseStore, LeaseToken, MessageAdmission,
        NewSession, PreparedUserMessage, ProductSource, RunCommit, RunCommitOutcome, RunCommitRow,
        RunCommitStore, RunIntakeStore, RunRowKind, RunVersion, ScheduledAdmissionStore,
        SessionAdmission, StoreError, SuspendOutcome,
        observe::{
            AgentStatus, ObserveAuthorization, ObserveError, ObserveStore, ObservationWatermark,
            ObserveTarget, RevisionFloor, SessionHistoryCursor, SessionHistoryRead,
            SessionObservationTarget, SessionTimelinePage, Timeline, TimelineCoordinate, TimelineEntry,
        },
    },
};
use serde_json::{Map, Value, json};
use sqlx_core::query::query;
use sqlx_postgres::PgConnection;

const AGENT: &str = "m";

pub async fn assert_session_timeline(
    writer: &PostgresProvider,
    reader: &PostgresProvider,
    fixture: &mut PgConnection,
    owner: ProductSource<'_>,
    other: ProductSource<'_>,
) {
    assert_seeded_pages(reader, fixture, owner, other).await;
    assert_agent_targets(reader, fixture, owner, other).await;
    assert_real_opening(writer, reader, owner, other).await;
    assert_catalog_model_identity(writer, reader, fixture, owner).await;
    assert_archive_gate(writer, reader, owner).await;
}

async fn assert_agent_targets(
    reader: &PostgresProvider,
    fixture: &mut PgConnection,
    owner: ProductSource<'_>,
    other: ProductSource<'_>,
) {
    let session = "timeline-agent-targets";
    for product in [owner, other] {
        query(
            "INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id,
                    definition_name, creation_state, status, metadata, folded_through, rev, agent_rev, inbox_rev)
             VALUES ($1, $2, 'main', NULL, NULL, 'created', 'idle', $3, 1, 7, 7, 0),
                    ($1, $2, 'left', 'main', 'reader', 'created', 'idle', NULL, 4, 4, 4, 0),
                    ($1, $2, 'right', 'main', 'reader', 'created', 'idle', NULL, 6, 6, 6, 0)",
        )
        .bind(product.product_id)
        .bind(session)
        .bind(json!({"owner": product.product_id}).to_string())
        .execute(&mut *fixture)
        .await
        .unwrap();
        for (agent, first) in [("left", 3_i64), ("right", 5)] {
            let answer = format!("{}/{agent}", product.product_id);
            query(
                "INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx,
                        entry_key, last_seq, rev, run_id, kind, payload)
                 VALUES ($1, $2, $3, $4 - 1, 0, 'older', $4 - 1, $4 - 1, 'older', 'run', '{\"outcome\":\"completed\"}'),
                        ($1, $2, $3, $4, 0, $3, $4, $4, $3, 'run', $5),
                        ($1, $2, $3, $4 + 1, 0, $6, $4 + 1, $4 + 1, $3, 'model.call.content', $7)",
            )
            .bind(product.product_id)
            .bind(session)
            .bind(agent)
            .bind(first)
            .bind(json!({"title": agent, "outcome": "completed"}).to_string())
            .bind(&answer)
            .bind(json!({"content": answer}).to_string())
            .execute(&mut *fixture)
            .await
            .unwrap();
        }
    }

    for product in [owner, other] {
        for (agent, sibling) in [("left", "right"), ("right", "left")] {
            let target = SessionObservationTarget { session_id: session, agent_id: Some(agent) };
            let SessionHistoryRead::Page { page, target_agent_id, watermark } =
                reader.session_observation_history(product, target, 1, 0, None).await.unwrap()
            else { panic!("opening should return a page") };
            assert_eq!(target_agent_id, agent);
            assert_eq!(page.items[1].entry_key, format!("{}/{agent}", product.product_id));
            assert!(page.complete_run_ids.is_empty());
            let SessionHistoryRead::Page { page: expanded, .. } =
                reader.session_observation_history(product, target, 2, 2, None).await.unwrap()
            else { panic!("expected preloaded opening") };
            assert_eq!(expanded.complete_run_ids, ["older", agent]);
            assert!(expanded.before.is_none());
            assert_eq!(expanded.items.len(), 3);
            let before = SessionHistoryCursor {
                agent_id: agent,
                timeline_reset_rev: watermark.timeline_reset_rev,
                before: page.before.unwrap(),
            };
            let snapshot = page.opening.unwrap().into_snapshot(session);
            assert_eq!(snapshot["agent_id"], agent);
            assert_eq!(snapshot["main_agent_id"], "main");
            assert_eq!(snapshot["metadata"], json!({"owner": product.product_id}));

            let auth = ObserveAuthorization::Request(product);
            assert_eq!(reader.session_observation_watermark(auth, target).await.unwrap(), (target_agent_id, watermark));
            let recovered = reader.timeline_changes(
                auth, ObserveTarget { session_id: session, agent_id: agent }, Some(RevisionFloor::After(0)),
            ).await.unwrap();
            assert_eq!(recovered.into_session_update(session).0, snapshot);

            let SessionHistoryRead::Page { page, .. } =
                reader.session_observation_history(product, target, 1, 0, Some(before)).await.unwrap()
            else { panic!("current cursor should return a page") };
            assert!(page.opening.is_none() && page.before.is_none());
            assert_eq!(page.items[0].entry_key, "older");
            let sibling = SessionObservationTarget { agent_id: Some(sibling), ..target };
            assert!(matches!(reader.session_observation_history(product, sibling, 1, 0, Some(before)).await,
                Err(ObserveError::InvalidArgument)));
            assert!(matches!(reader.session_observation_run(product, sibling, agent).await,
                Err(ObserveError::RunNotFound)));
            let Timeline::Run { run, items, .. } =
                reader.session_observation_run(product, target, agent).await.unwrap()
            else { panic!("expected Run detail") };
            assert_eq!(run.agent_id, agent);
            assert_eq!(items[0].entry_key, format!("{}/{agent}", product.product_id));
        }
    }
}

/// The page as the route publishes it: the opening as a snapshot value (none
/// on a history page), the items as formal session items, and the cursor.
fn published(page: SessionTimelinePage, session_id: &str) -> (Option<Value>, Vec<Value>, Option<String>) {
    let items = page.items.into_iter().map(TimelineEntry::into_session_item).collect::<Vec<_>>();
    let before = page.before.map(|coordinate| coordinate.to_string());
    let snapshot = page.opening.map(|opening| opening.into_snapshot(session_id));
    (snapshot, items, before)
}

fn item_ids(items: &[Value]) -> Vec<&str> {
    items.iter().map(|item| item["item_id"].as_str().unwrap()).collect()
}

// A seeded session with a custom main agent id and two cards: the opening page
// is read on the owner's snapshot, names the main agent from the directory's
// main row (never a guess), carries the row's revisions, and pages strictly
// below the cursor by item; a history page carries no opening; another
// product, an unknown session and bad arguments are refused.
// Constraints touched here (marks: observe_postgres.rs): SK-09 SV-02 V-20
async fn assert_seeded_pages(
    reader: &PostgresProvider,
    fixture: &mut PgConnection,
    owner: ProductSource<'_>,
    other: ProductSource<'_>,
) {
    query(
        "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                                  folded_through, rev, agent_rev, inbox_rev, timeline_reset_rev)
         VALUES ('timeline-seeded', 'custom-main', $1, 'created', 'idle', 4, 9, 9, 8, 6),
                ('timeline-foreign', 'main', $2, 'created', 'idle', 1, 3, 3, 3, 0),
                ('timeline-dispatched', 'main', $1, 'dispatched', 'idle', 1, 1, 0, 0, 0)",
    )
    .bind(owner.product_id)
    .bind(other.product_id)
    .execute(&mut *fixture)
    .await
    .unwrap();
    query(
        "INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, rev, kind, payload)
         VALUES ($1, 'timeline-seeded', 'custom-main', 3, 0, 'card:3', 3, 7, 'model.call.content', '{\"content\":\"older\"}'),
                ($1, 'timeline-seeded', 'custom-main', 4, 0, 'card:4', 4, 9, 'model.call.content', '{\"content\":\"newer\"}')",
    )
    .bind(owner.product_id)
    .execute(&mut *fixture)
    .await
    .unwrap();

    let auth = ObserveAuthorization::Request(owner);
    let (main, watermark) = reader.session_watermark(auth, "timeline-seeded").await.unwrap();
    assert_eq!(main, "custom-main");
    assert_eq!(
        watermark,
        ObservationWatermark { revision: 9, timeline_reset_rev: 6 }
    );

    // The opening page: one snapshot, the newest item, a cursor for the rest.
    let page = reader.session_timeline(owner, "timeline-seeded", 1, None).await.unwrap();
    {
        let opening = page.opening.as_ref().expect("the first page opens the session");
        assert_eq!(opening.main_agent_id, "custom-main");
        // The cursor the opening carries is the one the session read answers.
        assert_eq!(opening.watermark, watermark);
        assert_eq!(opening.inbox.rev, 8);
        assert_eq!(opening.agent.agent_id, "custom-main");
    }
    let (snapshot, items, before) = published(page, "timeline-seeded");
    let snapshot = snapshot.unwrap();
    assert_eq!(snapshot["session_id"], "timeline-seeded");
    assert_eq!(snapshot["main_agent_id"], "custom-main");
    assert_eq!(snapshot["lifecycle"], "active");
    assert_eq!(snapshot["activity"], "idle");
    assert_eq!(snapshot["queued_inputs"], json!([]));
    assert_eq!(snapshot["pending_blocks"], json!([]));
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["item_id"], "card:4");
    // A formal item's `rev` is the sequence of the last fact that changed it,
    // not the commit version the card is stored with.
    assert_eq!(items[0]["rev"], 4);
    assert_eq!(items[0]["kind"], "assistant_message");
    assert_eq!(items[0]["text"], "newer");
    assert_eq!(items[0]["agent_id"], "custom-main");
    assert_eq!(before.as_deref(), Some("4:0"));

    // The history page: no opening, only the older item, no further cursor.
    let cursor = TimelineCoordinate::parse(before.as_deref().unwrap()).unwrap();
    let page = reader.session_timeline(owner, "timeline-seeded", 1, Some(cursor)).await.unwrap();
    let (snapshot, items, before) = published(page, "timeline-seeded");
    assert!(snapshot.is_none(), "a history page carries no opening");
    assert_eq!(item_ids(&items), ["card:3"]);
    assert_eq!(items[0]["rev"], 3);
    assert_eq!(items[0]["text"], "older");
    assert_eq!(before, None, "nothing older is stored");

    // Both items fit one page: every item in order and no cursor.
    let page = reader.session_timeline(owner, "timeline-seeded", 2, None).await.unwrap();
    let (_, items, before) = published(page, "timeline-seeded");
    assert_eq!(item_ids(&items), ["card:3", "card:4"], "items are oldest-first");
    assert_eq!(before, None);

    // A cursor above the stored range opens at the newest item, like no
    // cursor, and is still a history page.
    let above = TimelineCoordinate { seq: i64::MAX, idx: i64::MAX };
    let page = reader.session_timeline(owner, "timeline-seeded", 1, Some(Some(above))).await.unwrap();
    let (snapshot, items, before) = published(page, "timeline-seeded");
    assert!(snapshot.is_none(), "a supplied cursor denotes a history page");
    assert_eq!(item_ids(&items), ["card:4"]);
    assert_eq!(before.as_deref(), Some("4:0"));

    // Another product, an unknown session, a dispatched-only session: all the
    // same not-found, never a hint about which is which.
    for (product, session) in [
        (other, "timeline-seeded"),
        (owner, "timeline-foreign"),
        (owner, "timeline-dispatched"),
        (owner, "timeline-missing"),
    ] {
        assert!(
            matches!(
                reader.session_timeline(product, session, 1, None).await,
                Err(ObserveError::Store(StoreError::AgentNotFound))
            ),
            "{session} must not be readable as a hot session of this product"
        );
        assert!(
            matches!(
                reader.session_watermark(ObserveAuthorization::Request(product), session).await,
                Err(ObserveError::Store(StoreError::AgentNotFound))
            ),
            "{session} must not answer its cursor to this product"
        );
    }
    // An expired principal is refused, never answered not-found.
    let expired = ProductSource { expires_at: 0.0, ..owner };
    assert!(matches!(
        reader.session_timeline(expired, "timeline-seeded", 1, None).await,
        Err(ObserveError::Store(StoreError::UnverifiedProduct))
    ));
    assert!(matches!(
        reader.session_watermark(ObserveAuthorization::Request(expired), "timeline-seeded").await,
        Err(ObserveError::Store(StoreError::UnverifiedProduct))
    ));
    // Arguments: an identifier is non-empty and free of ASCII control
    // characters; `limit` is 1..=MAX_TIMELINE_RUNS.
    for (limit, session) in [(0, "timeline-seeded"), (101, "timeline-seeded"), (1, ""), (1, "timeline\u{7f}")] {
        assert!(
            matches!(
                reader.session_timeline(owner, session, limit, None).await,
                Err(ObserveError::InvalidArgument)
            ),
            "{limit} {session:?} must be refused"
        );
    }
    assert!(matches!(
        reader.session_watermark(auth, "").await,
        Err(ObserveError::InvalidArgument)
    ));
    // The bounds themselves are accepted.
    assert!(reader.session_timeline(owner, "timeline-seeded", 1, None).await.is_ok());
    assert!(reader.session_timeline(owner, "timeline-seeded", 100, None).await.is_ok());
}

// The real path: an input is admitted, a Run opens, the model proposes a tool
// that needs a human approval, the Run parks. The opening page reads the
// queued input, the pending block, the items and the cursor from one snapshot,
// and the cursor equals what the session read answers. Once the input is read
// into the Run the queue empties; formal items keep `rev` = the last fact's
// sequence, and paging by a smaller limit loses, repeats and reorders nothing.
// Constraints touched here (marks: observe_postgres.rs): SV-01 SV-12 V-13 SK-09
async fn assert_real_opening(
    writer: &PostgresProvider,
    reader: &PostgresProvider,
    owner: ProductSource<'_>,
    other: ProductSource<'_>,
) {
    let SessionAdmission::Created(session) = (writer
        .create_session_current(
            NewSession {
            product: owner,
            request_id: "timeline-create",
            main_agent_id: AGENT,
            metadata: Some(json!({"source": "timeline-fixture"}).as_object().unwrap()),
        },
            CreationBackground::default(),
        )
        .await)
        .unwrap()
    else {
        panic!("fresh session")
    };
    let auth = ObserveAuthorization::Request(owner);
    // Before any input: an empty, idle opening carrying its own cursor.
    let (main, empty) = reader.session_watermark(auth, &session).await.unwrap();
    assert_eq!(main, AGENT);
    let page = reader.session_timeline(owner, &session, 20, None).await.unwrap();
    {
        let opening = page.opening.as_ref().unwrap();
        assert_eq!(opening.watermark, empty);
        assert!(opening.inbox.items.is_empty());
        assert_eq!(opening.agent.summary.status, AgentStatus::Idle);
    }
    assert!(page.items.is_empty());
    assert_eq!(page.before, None);

    // The input enters through the current entry.
    send(writer, owner, &session, "input-1", "First question").await;
    // The input sits in the queue. Nothing has run, so the timeline is still
    // empty and the session is idle: a queued input does not make it run.
    let page = reader.session_timeline(owner, &session, 20, None).await.unwrap();
    {
        let opening = page.opening.as_ref().unwrap();
        assert!(page.items.is_empty(), "an input alone writes no card");
        let queued: Vec<Value> = opening
            .inbox
            .items
            .iter()
            .map(|item| json!({"request_id": item.request_id, "kind": item.kind, "title": item.title, "content": item.content}))
            .collect();
        assert_eq!(queued, [json!({"request_id": "input-1", "kind": "user_message", "title": "First question", "content": "First question"})]);
    }
    let (snapshot, _, _) = published(page, &session);
    let snapshot = snapshot.unwrap();
    assert_eq!(snapshot["activity"], "idle");
    assert_eq!(snapshot["metadata"], json!({"source": "timeline-fixture"}));
    assert_eq!(snapshot["agents"][0]["agent_id"], AGENT);

    // Open the Run, let the model propose a tool, park on a human approval.
    let lease = writer.acquire_lease(&session, AGENT, "timeline-writer").await.unwrap().unwrap().token;
    let opened = writer.open_run(&session, AGENT, "run-1", &lease).await.unwrap().unwrap();
    let version = commit(
        writer,
        owner.product_id,
        &session,
        &lease,
        opened.snapshot.version,
        &[
            fact(RunRowKind::StepStarted, "step", json!({})),
            fact(
                RunRowKind::ModelCall,
                "model",
                json!({
                    "outcome":"completed", "attempts":1, "retries":[],
                    "message":{"role":"assistant", "content":"I will read it.",
                        "tool_calls":[{"id":"call-read", "name":"Read", "arguments":{"path":"fixture"}}]},
                }),
            ),
        ],
    )
    .await;
    let approval = BlockStart::Approval {
        action: ApprovedAction {
            name: "Read".into(),
            title: "Read fixture".into(),
            arguments: Map::from_iter([("path".into(), json!("fixture"))]),
            resolved_paths: None,
            resolved_file: None,
            bash_execution: None,
            device_directories: None,
            mcp_execution: None,
        },
        reason: Map::new(),
        reviewer: ApprovalReviewer::User,
        deadline: writer.block_clock().await.unwrap() + 120.0,
    }
    .row("b-read", "call-read")
    .unwrap();
    let parked = commit(writer, owner.product_id, &session, &lease, version, &[approval]).await;
    assert_eq!(
        writer.suspend_run(BlockRun { session_id: &session, agent_id: AGENT, run_id: "run-1", lease: &lease }).await.unwrap(),
        SuspendOutcome::Parked
    );

    // The opening page while the Run waits on the human: running, one pending
    // block, the input card and the Run's cards, all from one snapshot.
    let (main, watermark) = reader.session_watermark(auth, &session).await.unwrap();
    assert_eq!(main, AGENT);
    assert_eq!(watermark.revision, parked.revision as i64);
    let (_, matches) = reader.search_messages(owner, &session, TimelineCoordinate { seq: i64::MAX, idx: i64::MAX }, 32).await.unwrap();
    assert!(matches.into_iter().any(|row| row.into_session_item()["input"]["text"] == "First question"));
    let page = reader.session_timeline(owner, &session, 20, None).await.unwrap();
    {
        let opening = page.opening.as_ref().unwrap();
        assert_eq!(opening.watermark, watermark, "the page's cursor is the session read's cursor");
        assert!(opening.inbox.items.is_empty(), "the input was read into the Run");
        assert_eq!(opening.agent.summary.status, AgentStatus::Running);
    }
    let (snapshot, items, before) = published(page, &session);
    let snapshot = snapshot.unwrap();
    assert_eq!(before, None, "every item fits");
    assert_eq!(snapshot["activity"], "running");
    assert_eq!(snapshot["agents"][0]["run_id"], "run-1");
    let blocks = snapshot["pending_blocks"].as_array().unwrap();
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0]["block_id"], "b-read");
    assert_eq!(blocks[0]["kind"], "approval");
    assert_eq!(blocks[0]["run_id"], "run-1");
    assert_eq!(blocks[0]["agent_id"], AGENT);
    // The Run card, the input it read, the model's reply, and the one tool card
    // the approval merged into (`approval.started` updates `tool:call-read` in
    // place: one item id, a higher `rev`).
    let ids = ["run-1", "card:3", "card:5", "tool:call-read"];
    assert_eq!(item_ids(&items), ids, "items are oldest-first");
    let input = &items[1];
    assert_eq!(input["kind"], "input");
    assert_eq!(input["input"]["kind"], "message");
    assert_eq!(input["input"]["text"], "First question");
    assert_eq!(input["request_id"], "input-1");
    assert_eq!(input["run_id"], "run-1");
    assert_eq!(items[0]["kind"], "run");
    assert_eq!(items[0]["run_id"], "run-1");
    assert!(items[0].get("outcome").is_none(), "the Run has not ended");
    assert_eq!(items[2]["kind"], "assistant_message");
    assert_eq!(items[2]["text"], "I will read it.");
    assert_eq!(items[3]["kind"], "approval.started");
    assert_eq!(items[3]["approval_request"]["block_id"], "b-read");
    // A formal item's `rev` is the sequence of the last fact that changed it:
    // strictly increasing with the timeline order, and never the commit
    // version the cards are stored with (the Run's cards share one version).
    let revs: Vec<u64> = items.iter().map(|item| item["rev"].as_u64().unwrap()).collect();
    assert!(revs.windows(2).all(|pair| pair[0] < pair[1]), "{revs:?}");
    assert!(revs.iter().all(|rev| *rev <= parked.journal_seq), "{revs:?} <= {}", parked.journal_seq);
    assert!(items.iter().all(|item| item["agent_id"] == AGENT));
    assert!(items.iter().all(|item| item["run_id"] == "run-1"));

    // Paging by two does not lose, repeat or reorder an item, and only the
    // first page opens. Each page is oldest-first; later pages walk back in
    // time, so the whole timeline is the pages joined newest-page-last.
    let mut pages_seen: Vec<Vec<String>> = Vec::new();
    let mut cursor: Option<Option<TimelineCoordinate>> = None;
    loop {
        let page = reader.session_timeline(owner, &session, 2, cursor).await.unwrap();
        assert_eq!(page.opening.is_some(), cursor.is_none());
        let (_, items, before) = published(page, &session);
        assert!(items.len() <= 2);
        pages_seen.push(item_ids(&items).into_iter().map(str::to_owned).collect());
        match before {
            Some(next) => cursor = Some(TimelineCoordinate::parse(&next).unwrap()),
            None => break,
        }
    }
    assert_eq!(pages_seen, [["card:5", "tool:call-read"], ["run-1", "card:3"]]);
    let mut whole: Vec<String> = Vec::new();
    for page in pages_seen.iter().rev() {
        whole.extend(page.iter().cloned());
    }
    assert_eq!(whole, ids);

    // The other product sees nothing of this session.
    assert!(matches!(
        reader.session_timeline(other, &session, 20, None).await,
        Err(ObserveError::Store(StoreError::AgentNotFound))
    ));
}

// The real path with a next-generation declaration: the input carries a model
// catalogue and the main agent's policy instead of a flat `model`. Once the
// input is read into the Run, the opening snapshot names the catalogue entry
// the policy selects (`model_id`), its effective thinking level, and the
// `request_id` of the input that configured it. The entry's credential never
// reaches the snapshot, the items, or any public projection of the row.
// A legacy flat `model` declaration still reads as before.
// Constraints touched here (marks: observe_postgres.rs): CF-23 SV-01 SK-09
// CF-11 is not exercised (no subagent definition inheritance here).
async fn assert_catalog_model_identity(
    writer: &PostgresProvider,
    reader: &PostgresProvider,
    fixture: &mut PgConnection,
    owner: ProductSource<'_>,
) {
    const SECRET: &str = "timeline-catalog-secret-7f3a";
    let SessionAdmission::Created(session) = (writer
        .create_session_current(
            NewSession { product: owner, request_id: "timeline-catalog", main_agent_id: AGENT, metadata: None },
            CreationBackground::default(),
        )
        .await)
        .unwrap()
    else {
        panic!("fresh session")
    };
    let declaration = json!({
        "models": [{
            "id": "catalog-deep", "name": "Deep Fixture", "provider": "openai-responses",
            "base_url": "https://model.example.com/v1",
            "api_key": {"$secret": {"kid": "fixture", "nonce": "AAAAAAAAAAAAAAAA", "ct": SECRET}},
            "context_window_tokens": 64000, "max_tokens": 4096, "input_types": ["text/plain"],
            "default_thinking_level": "medium",
            "thinking_levels": [
                {"id": "medium", "extra_body": {"reasoning": {"effort": "medium"}}},
                {"id": "high", "extra_body": {"reasoning": {"effort": "high"}}},
            ],
        }],
        "agent": {
            "name": "assistant", "system_prompt": "Answer briefly.",
            "model_policy": {"model_id": "catalog-deep", "thinking_level": "high"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    });
    // Before the declaration is read in, no model identity is published.
    let page = reader.session_timeline(owner, &session, 20, None).await.unwrap();
    let (snapshot, _, _) = published(page, &session);
    let snapshot = snapshot.unwrap();
    assert_eq!(snapshot["agents"][0], json!({
        "agent_id": AGENT, "rev": 1, "status": "idle", "suspended": false, "stage": null,
        "tool_sources": [], "inherited_subagents": [], "context_usage": null
    }));
    assert_eq!(snapshot["model_id"], Value::Null);

    // A next-generation declaration enters through the pending-input admission:
    // that is the path that records `input_format = 2`, so the open reads it
    // as a catalogue declaration rather than a flat legacy configuration.
    submit_pending(writer, owner, &session, "catalog-input", "Use the deep model", declaration.as_object().unwrap()).await;
    // The declaration sits in the queue unread: it is not yet in force, so the
    // snapshot still publishes no model identity.
    let page = reader.session_timeline(owner, &session, 20, None).await.unwrap();
    let (snapshot, _, _) = published(page, &session);
    let snapshot = snapshot.unwrap();
    assert_eq!(snapshot["agents"][0], json!({
        "agent_id": AGENT, "rev": 2, "status": "idle", "suspended": false, "stage": null,
        "tool_sources": [], "inherited_subagents": [], "context_usage": null
    }));

    // The open reads the declaration in. The committed configuration is the
    // declaration itself with its format marker, never the resolved `model`.
    let lease = writer.acquire_lease(&session, AGENT, "catalog-writer").await.unwrap().unwrap().token;
    let opened = writer.open_run(&session, AGENT, "run-catalog", &lease).await.unwrap().unwrap();
    assert_eq!(opened.snapshot.config["model"]["id"], "catalog-deep", "Runtime runs the entry the policy selects");
    let persisted: String = sqlx_core::query_scalar::query_scalar(
        "SELECT config FROM view_agent WHERE product_id = $1 AND session_id = $2 AND agent_id = $3",
    )
    .bind(owner.product_id)
    .bind(&session)
    .bind(AGENT)
    .fetch_one(&mut *fixture)
    .await
    .unwrap();
    let persisted: Value = serde_json::from_str(&persisted).unwrap();
    assert_eq!(persisted["__input_format"], 2, "the format marker travels with the committed declaration");
    assert!(persisted.get("models").is_some(), "the catalogue is kept as declared");
    assert!(persisted.get("model").is_none(), "no derived model is persisted");
    assert!(persisted.to_string().contains(SECRET), "the fixture must actually store the credential");

    // The opening snapshot names the selected entry, the policy's level, and
    // the input that configured it — and nothing of the credential.
    let page = reader.session_timeline(owner, &session, 20, None).await.unwrap();
    let agent_rev = page.opening.as_ref().unwrap().agent.summary.rev;
    {
        let opening = page.opening.as_ref().unwrap();
        let model = opening.agent.model.as_ref().expect("the selected catalogue entry is published");
        assert_eq!(model.id.as_deref(), Some("catalog-deep"));
        assert_eq!(model.name, "Deep Fixture");
        assert_eq!(model.provider, "openai-responses");
        assert_eq!(model.thinking_level.as_deref(), Some("high"));
        assert_eq!(opening.agent.config_request_id.as_deref(), Some("catalog-input"));
    }
    let (snapshot, items, _) = published(page, &session);
    let snapshot = snapshot.unwrap();
    assert_eq!(
        snapshot["agents"][0],
        json!({"agent_id": AGENT, "rev": agent_rev, "status": "running", "run_id": "run-catalog",
               "last_title": "Use the deep model",
               "suspended": false, "stage": null, "tool_sources": [], "inherited_subagents": [],
               "model_id": "catalog-deep", "thinking_level": "high", "config_request_id": "catalog-input",
               "model": {"id":"catalog-deep", "name":"Deep Fixture", "provider":"openai-responses", "thinking_level":"high"},
               "context_usage": snapshot["agents"][0]["context_usage"]})
    );
    assert_eq!(snapshot["agents"][0]["context_usage"]["basis"], "estimate");
    // No public byte carries the credential: not the sealed envelope, not its
    // ciphertext, not the catalogue entry's other private fields.
    let public = json!({"snapshot": snapshot, "items": items}).to_string();
    for forbidden in [SECRET, "$secret", "\"ct\"", "AAAAAAAAAAAAAAAA", "api_key", "base_url", "extra_body", "reasoning"] {
        assert!(!public.contains(forbidden), "public projection leaks {forbidden:?}: {public}");
    }
    // The same identity reaches the other public reads of the row (the agent
    // document and the changes feed), none of them carrying the credential.
    let agents = reader.agents(owner, &session).await.unwrap();
    assert_eq!(agents[0].model.as_ref().unwrap().id.as_deref(), Some("catalog-deep"));
    assert_eq!(agents[0].model.as_ref().unwrap().thinking_level.as_deref(), Some("high"));
    assert_eq!(agents[0].config_request_id.as_deref(), Some("catalog-input"));
    let target = anywhere_engine_store::store::observe::ObserveTarget { session_id: &session, agent_id: AGENT };
    let changes = reader
        .timeline_changes(ObserveAuthorization::Request(owner), target, None)
        .await
        .unwrap()
        .into_docs_json()
        .to_string();
    for forbidden in [SECRET, "$secret", "api_key"] {
        assert!(!changes.contains(forbidden), "docs feed leaks {forbidden:?}");
    }
    assert!(changes.contains("catalog-deep"), "the docs feed names the selected entry");
}

/// Admit one input through the pending-input admission (`input_format = 2`):
/// the path a next-generation declaration takes, and the one the product's
/// `POST /sessions/inputs/submit` uses.
async fn submit_pending(
    store: &PostgresProvider,
    product: ProductSource<'_>,
    session: &str,
    request: &str,
    body: &str,
    config: &Map<String, Value>,
) {
    let (_, scheduled) = store
        .submit_pending_message(PreparedUserMessage {
            product,
            session_id: session,
            agent_id: AGENT,
            request_id: request,
            body,
            title: None,
            config,
            metadata: None,
        })
        .await
        .unwrap();
    assert!(scheduled.projection.is_some(), "a new delivery advances the documents");
    assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)), "{:?}", scheduled.admission);
}

// A real archive removes the session from the hot read: neither the timeline
// nor the cursor answers, exactly like every other hot reader's archive gate.
// Constraints touched here (marks: observe_postgres.rs): AR-03
async fn assert_archive_gate(
    writer: &PostgresProvider,
    reader: &PostgresProvider,
    owner: ProductSource<'_>,
) {
    let SessionAdmission::Created(session) = (writer
        .create_session_current(
            NewSession { product: owner, request_id: "timeline-archive", main_agent_id: AGENT, metadata: None },
            CreationBackground::default(),
        )
        .await)
        .unwrap()
    else {
        panic!("fresh session")
    };
    let auth = ObserveAuthorization::Request(owner);
    assert!(reader.session_watermark(auth, &session).await.is_ok());
    assert!(reader.session_timeline(owner, &session, 5, None).await.is_ok());
    writer
        .archive_current(ArchiveSession {
            target: ArchiveTarget { product: owner, session_id: &session },
            retention_seconds: 300.0,
            close_active: false,
            holder: "timeline-fixture",
        }, "archive-session-timeline")
        .await
        .unwrap();
    assert!(matches!(
        reader.session_timeline(owner, &session, 5, None).await,
        Err(ObserveError::Store(StoreError::AgentNotFound))
    ));
    assert!(matches!(
        reader.session_watermark(auth, &session).await,
        Err(ObserveError::Store(StoreError::AgentNotFound))
    ));
}

/// Commit one fresh batch of `run-1` and return the version it committed at.
async fn commit(
    store: &PostgresProvider,
    product_id: &str,
    session: &str,
    lease: &LeaseToken,
    expected: RunVersion,
    rows: &[RunCommitRow],
) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = store
        .commit_run(RunCommit { product_id: product_id, session_id: session, agent_id: AGENT, run_id: "run-1", lease, expected, rows })
        .await
        .unwrap()
    else {
        panic!("fresh commit")
    };
    version
}

/// Admit one input through the current entry (`submit_pending_message`) with a
/// complete next-generation declaration: the path the product's
/// `POST /sessions/inputs/submit` uses.
async fn send(
    store: &PostgresProvider,
    product: ProductSource<'_>,
    session: &str,
    request: &str,
    body: &str,
) {
    let config = json!({
        "models": [{
            "id": "fixture-model", "name": "fixture", "provider": "openai-chat",
            "base_url": "https://fixture.invalid",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": "fixture-model"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    });
    // The public entry addresses the session: the main agent is located
    // inside the write transaction.
    let (located, scheduled) = store
        .submit_pending_message(PreparedUserMessage {
            product,
            session_id: session,
            agent_id: "",
            request_id: request,
            body,
            title: None,
            config: config.as_object().unwrap(),
            metadata: None,
        })
        .await
        .unwrap();
    assert_eq!(located, AGENT, "the main agent is located inside the write");
    assert!(
        matches!(scheduled.admission, MessageAdmission::Delivered(_)),
        "the input is a new delivery, got {:?}",
        scheduled.admission
    );
}

fn fact(kind: RunRowKind, source: &str, content: Value) -> RunCommitRow {
    RunCommitRow { kind, source_key: format!("timeline:{source}"), content: content.as_object().unwrap().clone() }
}
