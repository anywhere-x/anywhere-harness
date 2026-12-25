#![cfg(feature = "database-contract-tests")]
// @proves J-03 C-02 L-01 L-04 L-05

use std::{
    env,
    num::{NonZeroU32, NonZeroU64},
    time::Duration,
};

use anywhere_engine_store::{
    providers::mysql::MysqlProvider,
    store::{
        ApprovalAnswer, ApprovalDispatchScope, ApprovalReviewer, ApprovedAction,
        BlockRun, BlockStart, BlockingStore, ChildDispatchScope, ClaimedRun, ConfigProvenanceScope,
        ConfigProvenanceStore, LeaseClaim, LeaseStatus, LeaseStore, LeaseToken, MessageAdmission,
        CreateSessionWithBackground, CreationBackground, NewSession, NotifyConfigStore,
        OpenedRunKind, PreparedUserMessage, ProductSource, RunClaimStore, RunCommit,
        RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunObservationClosure,
        RunObservationStore, RunObservationTarget, RunRowKind, RunWriteGuard,
        ScheduledAdmissionStore, SessionAdmission, SessionBlockAnswer, SessionBlockResolution,
        SessionBlockTarget, SuspendOutcome, WithdrawPendingInput, WithdrawPendingOutcome,
        WithdrawStore, observe::{
            ObserveAuthorization, ObserveStore, ObserveTarget, RevisionFloor, SessionStatusItem,
            TimelineSelection,
            docs::{CommittedDocsStore, DocsDelivery, DocsScope},
        },
    },
};
use serde_json::{Map, Value, json};
use sqlx_core::{
    connection::{ConnectOptions, Connection},
    query::query,
    query_scalar::query_scalar,
};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};

const FIRST: ProductSource<'static> = ProductSource {
    product_id: "numbering-first",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const SECOND: ProductSource<'static> = ProductSource {
    product_id: "numbering-second",
    ..FIRST
};
const AGENT: &str = "main";
const RUN: &str = "shared-run";

#[tokio::test]
async fn mysql_isolates_products_using_the_same_local_ids() {
    with_mysql(check_isolation).await;
}

#[tokio::test]
async fn mysql_isolates_pending_admission_using_the_same_local_ids() {
    with_mysql(check_pending_admission).await;
}

// @proves SK-09 SV-12
#[tokio::test]
async fn mysql_open_approvals_are_isolated_with_identical_local_ids() {
    with_mysql(check_open_approvals).await;
}

async fn check_open_approvals(options: MySqlConnectOptions) {
    let provider = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(10))
        .await
        .unwrap();
    provider.initialize_schema().await.unwrap();
    let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
    let session = create_same_local_ids(&provider, &mut inspect).await;
    let target = ObserveTarget { session_id: &session, agent_id: AGENT };
    let products = [(FIRST, "first approval"), (SECOND, "second approval")];
    let deadline = provider.block_clock().await.unwrap() + 300.0;
    let config = declaration_naming("fixture");
    let (block_id, [first_lease, second_lease]) =
        for_each_open_approval(&provider, &session, config.as_object().unwrap(), products, deadline).await;
    assert_config_lease_scope(&provider, &mut inspect, &session, [&first_lease, &second_lease])
        .await;

    for (product, title) in products {
        let page = provider.session_timeline(product, &session, 20, None).await.unwrap();
        let pending = &page.opening.unwrap().into_snapshot(&session)["pending_blocks"];
        assert_eq!(pending.as_array().unwrap().len(), 1);
        assert_eq!(pending[0]["block_id"], block_id);
        assert_eq!(pending[0]["request"]["tool"]["title"], title);

        let auth = ObserveAuthorization::Request(product);
        let changes = provider.timeline_changes(auth, target, Some(RevisionFloor::After(0)))
            .await.unwrap();
        let revision = changes.rev;
        let snapshot = changes.into_docs_json();
        assert_eq!(snapshot["pending"]["items"], *pending);
        let approvals: Vec<_> = snapshot["timeline"].as_array().unwrap().iter()
            .filter(|item| item["payload"].get("approval_request").is_some())
            .collect();
        assert_eq!(approvals.len(), 1);
        assert_eq!(approvals[0]["payload"]["title"], title);

        let docs = provider.committed_docs(product.product_id, target, 0, revision).await.unwrap();
        let scope = DocsScope::new(target, product.product_id);
        let DocsDelivery::Send(frame) = docs.delivery_after(&scope, 0, revision).unwrap() else {
            panic!("expected this product's committed document frame");
        };
        let frame = frame.to_json();
        assert_eq!(frame["pending"]["items"], *pending);
        assert_eq!(frame["timeline"], snapshot["timeline"]);

        let statuses = provider.session_status_read(product, std::slice::from_ref(&session))
            .await.unwrap();
        let [SessionStatusItem::Found(status)] = statuses.as_slice() else {
            panic!("expected this product's session status");
        };
        assert_eq!(status.pending_block_count, 1);
    }

    let SessionBlockResolution::Recorded { version, .. } = provider.respond_to_session_block(
        SessionBlockTarget { config_update: None, product: FIRST, session_id: &session, block_id: &block_id },
        SessionBlockAnswer::Approval(ApprovalAnswer::Approved),
    ).await.unwrap() else { panic!("first product approval must resolve") };
    let suspend = |lease| BlockRun { session_id: &session, agent_id: AGENT, run_id: RUN, lease };
    assert_eq!(provider.suspend_run(suspend(&second_lease)).await.unwrap(), SuspendOutcome::Parked);
    assert_eq!(provider.lease_status(&session, AGENT, &second_lease).await.unwrap(), LeaseStatus::Lost);
    query("INSERT INTO archive_block (product_id, session_id, agent_id, packed_at) VALUES (?, ?, ?, 0)")
        .bind(SECOND.product_id).bind(&session).bind(AGENT)
        .execute(&mut inspect).await.unwrap();
    assert_eq!(provider.suspend_run(suspend(&first_lease)).await.unwrap(), SuspendOutcome::WakeInline(version));
    assert!(matches!(provider.lease_status(&session, AGENT, &first_lease).await.unwrap(), LeaseStatus::Held { .. }));
    let snapshot = provider.read_run_snapshot(&session, AGENT, RUN, &first_lease).await.unwrap();
    assert_eq!(snapshot.version, version);
    let span = provider.read_subject_span(
        FIRST.product_id, &session, AGENT, RUN, &first_lease, version.journal_seq - 1,
    ).await.unwrap();
    assert_eq!(span.version, version);
    assert_eq!(span.answers.as_ref().map(Vec::len), Some(1));
}

async fn assert_config_lease_scope(
    provider: &MysqlProvider,
    inspect: &mut MySqlConnection,
    session: &str,
    main_leases: [&LeaseToken; 2],
) {
    const CHILD: &str = "same-child";
    const CHILD_RUN: &str = "same-child-run";
    let config = serde_json::to_string(&declaration_naming("fixture")).unwrap();
    let mut child_leases = Vec::new();
    for product in [FIRST, SECOND] {
        let principal = json!({
            "product_id": product.product_id,
            "product_auth_version": "1",
            "product_key_version": "1",
        });
        query(
            "INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id, run_id,
                                     creation_state, status, config, config_seq, source_principal,
                                     folded_through, rev, agent_rev, inbox_rev)
             VALUES (?, ?, ?, ?, ?, 'created', 'running', ?, 3, ?, 3, 1, 1, 0)",
        )
        .bind(product.product_id)
        .bind(session)
        .bind(CHILD)
        .bind(AGENT)
        .bind(CHILD_RUN)
        .bind(&config)
        .bind(principal.to_string())
        .execute(&mut *inspect)
        .await
        .unwrap();
        let LeaseClaim::Granted(grant) = provider
            .claim_lease(product.product_id, session, CHILD, "child-holder")
            .await
            .unwrap()
        else {
            panic!("each child needs its own lease");
        };
        child_leases.push(grant.token);
    }

    for (index, product) in [FIRST, SECOND].into_iter().enumerate() {
        let main = ConfigProvenanceScope {
            session_id: session,
            agent_id: AGENT,
            product_id: product.product_id,
            config_seq: NonZeroU64::new(3).unwrap(),
        };
        let source = provider.config_provenance(main).await.unwrap().unwrap();
        assert_eq!(source.product_id, product.product_id);
        let own_main = provider.dispatch_config_provenance(main, main_leases[index]).await;
        let foreign_main = provider.dispatch_config_provenance(main, main_leases[1 - index]).await;
        assert_eq!(own_main.unwrap(), Some(source.clone()));
        assert_eq!(foreign_main.unwrap(), None);

        let child = ChildDispatchScope {
            session_id: session,
            agent_id: CHILD,
            product_id: product.product_id,
            config_seq: main.config_seq,
            run_id: CHILD_RUN,
        };
        let own_child = provider.dispatch_child_config_provenance(child, &child_leases[index]).await;
        let foreign_child = provider.dispatch_child_config_provenance(child, &child_leases[1 - index]).await;
        assert_eq!(own_child.unwrap(), Some(source.clone()));
        assert_eq!(foreign_child.unwrap(), None);

        let approval = ApprovalDispatchScope {
            session_id: session,
            agent_id: CHILD,
            product_id: product.product_id,
            run_id: CHILD_RUN,
        };
        let own_approval = provider.approval_dispatch_current(approval, &source, &child_leases[index]).await;
        let foreign_approval = provider.approval_dispatch_current(approval, &source, &child_leases[1 - index]).await;
        assert!(own_approval.unwrap());
        assert!(!foreign_approval.unwrap());
    }
    for token in child_leases {
        assert!(provider.release_lease(session, CHILD, &token).await.unwrap());
    }
    query("DELETE FROM view_agent WHERE session_id = ? AND agent_id = ?")
        .bind(session)
        .bind(CHILD)
        .execute(inspect)
        .await
        .unwrap();
}

async fn for_each_open_approval(
    provider: &MysqlProvider,
    session: &str,
    config: &Map<String, Value>,
    products: [(ProductSource<'_>, &str); 2],
    deadline: f64,
) -> (String, [LeaseToken; 2]) {
    let call_id = "shared-call";
    let mut block_id = None;
    let mut leases = Vec::with_capacity(products.len());
    for (product, title) in products {
        // The public entry addresses the session: the main agent is located
        // inside the write transaction.
        let message = PreparedUserMessage {
            product,
            session_id: session,
            agent_id: "",
            request_id: "shared-approval-input",
            title: None,
            body: "read data",
            config,
            metadata: None,
        };
        let (located, scheduled) = provider.submit_pending_message(message).await.unwrap();
        assert_eq!(located, AGENT);
        assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)));
        let ClaimedRun::Opened { grant, run } = provider
            .claim_and_open_run_guarded(product.product_id, session, AGENT, RUN, product.product_id, RunWriteGuard::unrestricted())
            .await.unwrap()
        else {
            panic!("each product must open its own Run");
        };
        let args = Map::from_iter([("path".into(), json!("fixture.txt"))]);
        let start = BlockStart::Approval {
            action: ApprovedAction {
                name: "Read".into(),
                title: title.into(),
                arguments: args.clone(),
                resolved_paths: None,
                resolved_file: None,
                bash_execution: None,
                device_directories: None,
                mcp_execution: None,
            },
            reason: Map::new(),
            reviewer: ApprovalReviewer::User,
            deadline,
        };
        let id = start.id(RUN, call_id);
        let rows = [
            RunCommitRow { kind: RunRowKind::StepStarted, source_key: "shared-step".into(), content: Map::new() },
            RunCommitRow {
                kind: RunRowKind::ModelCall,
                source_key: "shared-model".into(),
                content: json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "", "tool_calls": [
                        {"id": call_id, "name": "Read", "arguments": args}
                    ]},
                }).as_object().unwrap().clone(),
            },
            start.row(&id, call_id).unwrap(),
        ];
        let commit = RunCommit {
            product_id: product.product_id,
            session_id: session,
            agent_id: AGENT,
            run_id: RUN,
            lease: &grant.token,
            expected: run.snapshot.version,
            rows: &rows,
        };
        assert!(matches!(provider.commit_run(commit).await.unwrap(), RunCommitOutcome::Committed { .. }));
        if let Some(expected) = &block_id {
            assert_eq!(&id, expected);
        }
        block_id = Some(id);
        leases.push(grant.token);
    }
    (block_id.unwrap(), leases.try_into().ok().unwrap())
}

async fn with_mysql<F, Fut>(test: F)
where
    F: FnOnce(MySqlConnectOptions) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let options = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("database contract tests require an isolated ANYWHERE_TEST_MYSQL_URL")
        .parse::<MySqlConnectOptions>()
        .expect("invalid MySQL fixture configuration")
        .disable_statement_logging();
    let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
    let suffix: String = query_scalar("SELECT HEX(RANDOM_BYTES(12))")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    assert!(suffix.len() == 24 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let database = format!("product_isolation_{suffix}");
    query(&format!("CREATE DATABASE {database}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let result = tokio::spawn(test(options.database(&database))).await;
    query(&format!("DROP DATABASE {database}"))
        .execute(&mut admin)
        .await
        .unwrap();
    result.unwrap();
}

async fn check_isolation(options: MySqlConnectOptions) {
    let budget = Duration::from_secs(10);
    let first = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, budget)
        .await
        .unwrap();
    first.initialize_schema().await.unwrap();
    let second = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, budget)
        .await
        .unwrap();
    let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
    let products = [
        (&first, FIRST, "first question", "first answer"),
        (&second, SECOND, "second question", "second answer"),
    ];
    let session = create_same_local_ids(&first, &mut inspect).await;
    let session = session.as_str();

    for (provider, product, question, _) in products {
        // Each product declares its own catalogue entry. The public entry
        // addresses the session: the main agent is located inside the write.
        let config = declaration_naming(product.product_id);
        let request = PreparedUserMessage {
            product,
            session_id: session,
            agent_id: "",
            request_id: "shared-input",
            title: None,
            body: question,
            config: config.as_object().unwrap(),
            metadata: None,
        };
        let (located, scheduled) = provider.submit_pending_message(request).await.unwrap();
        assert_eq!(located, AGENT);
        let MessageAdmission::Delivered(receipt) = scheduled.admission
        else {
            panic!("each product must receive a new admission");
        };
        // The two products submit the same request number to the same session
        // id. A queued row is matched by product as well, so each product
        // replays its own first receipt and nothing is written a second time.
        let (replay_agent, replay) = provider.submit_pending_message(request).await.unwrap();
        assert_eq!(replay_agent, AGENT);
        assert_eq!(replay.admission, MessageAdmission::AlreadyDelivered(receipt));
        assert!(replay.projection.is_none());
        assert!(replay.wake.is_none());
    }

    let mut opened = Vec::new();
    for (provider, product, question, _) in products {
        let opening = provider
            .session_timeline(product, session, 20, None)
            .await
            .unwrap()
            .opening
            .unwrap();
        assert_eq!(opening.main_agent_id, AGENT);
        assert_eq!(opening.inbox.items.len(), 1);
        assert_eq!(opening.inbox.items[0].content, question);
        let ClaimedRun::Opened { grant, run } = provider
            .claim_and_open_run_guarded(
                product.product_id,
                session,
                AGENT,
                RUN,
                product.product_id,
                RunWriteGuard::unrestricted(),
            )
            .await
            .unwrap()
        else {
            panic!("each product must open a Run on its own lease");
        };
        assert_eq!(run.kind, OpenedRunKind::Started);
        assert_eq!(run.run_id, RUN);
        let user_text: Vec<_> = run
            .snapshot
            .context
            .iter()
            .filter(|message| message["role"] == "user")
            .map(|message| message["content"].as_str().unwrap())
            .collect();
        assert_eq!(user_text, [question]);
        opened.push((grant, run));
    }
    assert_ne!(opened[0].0.token, opened[1].0.token);

    for (provider, product, _, _) in products {
        // The effective configuration is the declaration the committing
        // product's own input established: its catalogue holds exactly the one
        // entry that product named, and the main agent's policy points at it.
        let config = provider.notify_session_config(product.product_id, session)
            .await.unwrap().expect("the committing product has an effective configuration");
        let models = config["models"].as_array().expect("the declaration carries a catalogue");
        assert_eq!(models.len(), 1, "the product's own catalogue entry and nothing else");
        assert_eq!(models[0]["name"], product.product_id);
        assert_eq!(models[0]["id"], product.product_id);
        assert_eq!(config["agent"]["model_policy"]["model_id"], models[0]["id"]);
        assert!(provider.notify_session_config("unknown-product", session).await.unwrap().is_none());
    }

    let (grant, run) = &opened[0];
    let notice = [RunCommitRow {
        kind: RunRowKind::BoundaryNotice,
        source_key: anywhere_engine_store::store::environment_source_key(RUN, 0),
        content: json!({"kind":"system_notice","source":"environment","title":"Environment Notice",
            "messages":[{"role":"system-reminder","kind":"workspace_init","title":"Workspace","content":"First product workspace"}]
        }).as_object().unwrap().clone(),
    }];
    let RunCommitOutcome::Committed { version: first_version, .. } = first.commit_run(RunCommit {
        product_id: FIRST.product_id, session_id: session, agent_id: AGENT, run_id: RUN,
        lease: &grant.token, expected: run.snapshot.version, rows: &notice,
    }).await.unwrap() else { panic!("expected the first product's environment notice to commit") };
    for (index, (provider, _, _, _)) in products.iter().enumerate() {
        let snapshot = provider.read_run_snapshot(session, AGENT, RUN, &opened[index].0.token)
            .await.unwrap();
        assert_eq!(snapshot.environment_notice_committed, index == 0,
            "recovery recognizes the environment notice only for its own product");
    }

    let (grant, run) = &opened[1];
    let mut second_notice = notice.clone();
    second_notice[0].content.get_mut("messages").unwrap()[0]["content"] =
        json!("Second product workspace");
    let RunCommitOutcome::Committed { version: second_version, .. } = second.commit_run(RunCommit {
        product_id: SECOND.product_id, session_id: session, agent_id: AGENT, run_id: RUN,
        lease: &grant.token, expected: run.snapshot.version, rows: &second_notice,
    }).await.unwrap() else { panic!("expected the second product's environment notice to commit") };
    assert_eq!(first_version.journal_seq, second_version.journal_seq);

    let mut open_versions = Vec::new();
    for ((provider, product, _, answer), ((grant, _), expected)) in products.into_iter()
        .zip(opened.iter().zip([first_version, second_version]))
    {
        let rows = closing_rows(answer);
        let RunCommitOutcome::Committed { version, .. } = provider.commit_run(RunCommit {
            product_id: product.product_id, session_id: session, agent_id: AGENT, run_id: RUN,
            lease: &grant.token, expected, rows: &rows[..2],
        }).await.unwrap() else { panic!("expected each product to open its own step") };
        open_versions.push(version);
    }
    assert_eq!(open_versions[0].journal_seq, open_versions[1].journal_seq);
    for ((provider, _, _, answer), (grant, _)) in products.into_iter().zip(&opened) {
        let snapshot = provider.read_run_snapshot(session, AGENT, RUN, &grant.token).await.unwrap();
        assert_eq!(snapshot.open_step.unwrap().reply.unwrap()["content"], answer);
    }

    for (index, (provider, product, _, answer)) in products.into_iter().enumerate() {
        let (grant, _) = &opened[index];
        let rows = closing_rows(answer);
        let request = RunCommit {
            product_id: product.product_id,
            session_id: session,
            agent_id: AGENT,
            run_id: RUN,
            lease: &grant.token,
            expected: open_versions[index],
            rows: &rows[2..],
        };
        let RunCommitOutcome::Committed { version, delta, .. } =
            provider.commit_run(request).await.unwrap()
        else {
            panic!("each product must commit its own terminal batch");
        };
        assert_eq!(delta.first_seq.get(), 7);
        assert_eq!(version.journal_seq, 8);
        let target = RunObservationTarget {
            product_id: product.product_id,
            session_id: session,
            agent_id: AGENT,
            run_id: RUN,
        };
        assert_eq!(
            provider.run_observation_closure(target).await.unwrap(),
            Some(RunObservationClosure::Ended {
                revision: i64::try_from(version.revision).unwrap(),
            }),
        );
        if index == 0 {
            assert_eq!(
                provider.run_observation_closure(RunObservationTarget {
                    product_id: SECOND.product_id,
                    ..target
                }).await.unwrap(),
                Some(RunObservationClosure::ModelCommitted {
                    revision: i64::try_from(open_versions[1].revision).unwrap(),
                    through_step: 1,
                }),
                "the other product's identically named Run is still active",
            );
        }
        assert_eq!(
            provider
                .lease_status(session, AGENT, &grant.token)
                .await
                .unwrap(),
            LeaseStatus::Lost
        );
        if index == 0 {
            assert!(matches!(
                second
                    .lease_status(session, AGENT, &opened[1].0.token)
                    .await
                    .unwrap(),
                LeaseStatus::Held { .. }
            ));
        }
        assert!(matches!(
            provider.commit_run(request).await.unwrap(),
            RunCommitOutcome::AlreadyCommitted { .. }
        ));
    }

    for (provider, product, question, answer) in products {
        let page = provider
            .session_timeline(product, session, 20, None)
            .await
            .unwrap();
        let opening = page.opening.unwrap();
        assert!(opening.inbox.items.is_empty());
        assert_eq!(
            opening.agent.summary.last_outcome.as_deref(),
            Some("completed")
        );
        let items: Vec<_> = page
            .items
            .into_iter()
            .map(|item| item.into_session_item())
            .collect();
        let inputs: Vec<_> = items
            .iter()
            .filter(|item| item["kind"] == "input")
            .map(|item| item["input"]["text"].as_str().unwrap())
            .collect();
        let replies: Vec<_> = items
            .iter()
            .filter(|item| item["kind"] == "assistant_message")
            .map(|item| item["text"].as_str().unwrap())
            .collect();
        assert_eq!(inputs, [question]);
        assert_eq!(replies, [answer]);
        let target = ObserveTarget { session_id: session, agent_id: AGENT };
        let context = provider.context(product, target).await.unwrap()
            .into_json(session, AGENT, true);
        let messages: Vec<_> = context["entries"].as_array().unwrap().iter()
            .filter_map(|entry| entry["content"].as_str())
            .collect();
        let workspace_notice = if product.product_id == FIRST.product_id {
            "First product workspace"
        } else {
            "Second product workspace"
        };
        assert_eq!(messages, [question, workspace_notice, answer]);
        let run = provider.timeline(product, target, TimelineSelection::Run { run_id: RUN })
            .await.unwrap().into_json();
        let responses: Vec<_> = run["items"].as_array().unwrap().iter()
            .filter(|item| item["kind"] == "model.call.content")
            .map(|item| item["payload"]["content"].as_str().unwrap())
            .collect();
        assert_eq!(responses, [answer]);
        let positions: Vec<i64> = query_scalar(
            "SELECT seq FROM journal WHERE product_id = ? AND session_id = ? ORDER BY seq",
        )
        .bind(product.product_id)
        .bind(session)
        .fetch_all(&mut inspect)
        .await
        .unwrap();
        assert_eq!(positions, (1..=8).collect::<Vec<_>>());
    }

    // A purge marker belonging to the second product cannot shadow the first
    // product's identically numbered session on either observation path.
    query("INSERT INTO archive_block (product_id, session_id, agent_id, packed_at) VALUES (?, ?, ?, 0)")
        .bind(SECOND.product_id).bind(session).bind(AGENT)
        .execute(&mut inspect).await.unwrap();
    let auth = ObserveAuthorization::Request(FIRST);
    let target = ObserveTarget { session_id: session, agent_id: AGENT };
    let (_, session_watermark) = first.session_watermark(auth, session).await.unwrap();
    let agent_watermark = first.observation_watermark_with_reset(auth, target).await.unwrap();
    assert_eq!(session_watermark, agent_watermark);
}

/// A complete next-generation declaration: the policy names the one catalogue
/// entry `model_id`. A session's first product input is the one that declares
/// its configuration.
fn declaration_naming(model_id: &str) -> Value {
    json!({
        "models": [{
            "id": model_id, "name": model_id, "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": model_id}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
}

async fn create_same_local_ids(provider: &MysqlProvider, inspect: &mut MySqlConnection) -> String {
    let mut sessions = Vec::new();
    for product in [FIRST, SECOND] {
        query(
            "INSERT INTO products (id, name, public_key_pem, created_at)
               VALUES (?, ?, 'fixture', 'fixture')",
        )
        .bind(product.product_id)
        .bind(product.product_id)
        .execute(&mut *inspect)
        .await
        .unwrap();
        // The session is created the way `POST /sessions/create` does: through
        // the current entry, with a fresh ID the store allocates.
        let SessionAdmission::Created(session) = provider
            .create_session_current(
                NewSession {
                    product,
                    request_id: "shared-create",
                    main_agent_id: AGENT,
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("expected a new session for each product");
        };
        sessions.push(session);
    }
    let [session, original]: [String; 2] = sessions.try_into().unwrap();
    force_local_id_collision(inspect, &session, &original).await;
    session
}

async fn check_pending_admission(options: MySqlConnectOptions) {
    let provider =
        MysqlProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(10))
            .await
            .unwrap();
    provider.initialize_schema().await.unwrap();
    let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
    let session = create_same_local_ids(&provider, &mut inspect).await;
    // A complete declaration, the shape every current-entry input carries.
    let config = declaration_naming("fixture");
    let messages = [(FIRST, "first pending"), (SECOND, "second pending")];
    for (product, body) in messages {
        let request = PreparedUserMessage {
            product,
            session_id: &session,
            agent_id: AGENT,
            request_id: "shared-input",
            title: None,
            body,
            config: config.as_object().unwrap(),
            metadata: None,
        };
        let (agent, admitted) = provider.submit_pending_message(request).await.unwrap();
        assert_eq!(agent, AGENT);
        let MessageAdmission::Delivered(receipt) = admitted.admission else {
            panic!("each product must receive a new admission");
        };
        assert_eq!(admitted.wake.unwrap().product_id, product.product_id);
        assert_eq!(
            provider
                .submit_pending_message(request)
                .await
                .unwrap()
                .1
                .admission,
            MessageAdmission::AlreadyDelivered(receipt)
        );
    }
    for (product, body) in messages {
        let actual: Vec<String> =
            query_scalar("SELECT body FROM inbox WHERE product_id = ? AND session_id = ?")
                .bind(product.product_id)
                .bind(&session)
                .fetch_all(&mut inspect)
                .await
                .unwrap();
        assert_eq!(actual, [body]);
    }

    let patch = json!({"agent": {"label": "second only"}});
    provider
        .submit_pending_config_patch(
            PreparedUserMessage {
                product: SECOND,
                session_id: &session,
                agent_id: AGENT,
                request_id: "patch-to-withdraw",
                title: None,
                body: "second patch",
                config: config.as_object().unwrap(),
                metadata: None,
            },
            patch.as_object().unwrap(),
        )
        .await
        .unwrap();
    let withdraw = |product| WithdrawPendingInput {
        product,
        session_id: &session,
        input_request_id: "patch-to-withdraw",
        expected_arrival: None,
    };
    assert_eq!(
        provider.withdraw_pending_input(withdraw(FIRST)).await.unwrap(),
        WithdrawPendingOutcome::NotFound
    );
    assert!(matches!(
        provider.withdraw_pending_input(withdraw(SECOND)).await.unwrap(),
        WithdrawPendingOutcome::Withdrawn { .. }
    ));
    assert_eq!(
        provider.withdraw_pending_input(withdraw(SECOND)).await.unwrap(),
        WithdrawPendingOutcome::NotFound
    );

    let withdraw = WithdrawPendingInput {
        product: SECOND,
        session_id: &session,
        input_request_id: "shared-input",
        expected_arrival: None,
    };
    assert!(matches!(
        provider.withdraw_pending_input(withdraw).await.unwrap(),
        WithdrawPendingOutcome::Withdrawn { .. }
    ));
    let first_page = provider.session_timeline(FIRST, &session, 20, None).await.unwrap();
    assert_eq!(first_page.opening.unwrap().inbox.items[0].content, "first pending");
    let second_page = provider.session_timeline(SECOND, &session, 20, None).await.unwrap();
    assert!(second_page.opening.unwrap().inbox.items.is_empty());
}

#[tokio::test]
async fn mysql_isolates_config_patches_during_runs_using_the_same_local_ids() {
    with_mysql(check_config_patch_intake).await;
}

async fn check_config_patch_intake(options: MySqlConnectOptions) {
    let provider = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(10))
        .await
        .unwrap();
    provider.initialize_schema().await.unwrap();
    let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
    let session = create_same_local_ids(&provider, &mut inspect).await;
    let config = json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "https://model.example.com/v1",
            "api_key": {"$secret": {"kid": "fixture", "nonce": "AAAAAAAAAAAAAAAA", "ct": "opaque"}},
            "context_window_tokens": 64000, "max_tokens": 4096, "input_types": ["text/plain"]
        }],
        "agent": {"name": "assistant", "model_policy": {"model_id": "fixture"}}
    });
    let mut active = Vec::new();
    for (product, label) in [(FIRST, "first"), (SECOND, "second")] {
        let submit = PreparedUserMessage {
            product,
            session_id: &session,
            agent_id: AGENT,
            request_id: "shared-input",
            title: None,
            body: "start",
            config: config.as_object().unwrap(),
            metadata: None,
        };
        provider.submit_pending_message(submit).await.unwrap();
        let ClaimedRun::Opened { grant, .. } = provider.claim_and_open_run_guarded(
            product.product_id, &session, AGENT, RUN, product.product_id, RunWriteGuard::unrestricted(),
        ).await.unwrap() else {
            panic!("each product must open its own Run");
        };
        let patch = json!({"agent": {"label": label}});
        provider
            .submit_pending_config_patch(
                PreparedUserMessage { request_id: "shared-patch", body: label, ..submit },
                patch.as_object().unwrap(),
            )
            .await
            .unwrap();
        active.push((label, grant.token));
    }
    for (label, token) in active.into_iter().rev() {
        let intake = provider.intake_step(&session, AGENT, RUN, &token).await.unwrap();
        assert_eq!(intake.version.journal_seq, 4);
        assert_eq!(intake.config.unwrap()["agent"]["label"], label);
        assert_eq!(intake.messages.len(), 1);
    }
}

async fn force_local_id_collision(inspect: &mut MySqlConnection, shared: &str, original: &str) {
    assert_ne!(shared, original);
    let mut tx = inspect.begin().await.unwrap();
    // Move the second product's freshly created session and its first fact.
    // Production creation generates unique IDs before they reach storage.
    let moved =
        query("UPDATE view_agent SET session_id = ? WHERE session_id = ? AND product_id = ?")
            .bind(shared)
            .bind(original)
            .bind(SECOND.product_id)
            .execute(&mut *tx)
            .await
            .expect("the second product must be able to store the same session and agent IDs");
    assert_eq!(moved.rows_affected(), 1);
    let moved = query("UPDATE journal SET session_id = ? WHERE session_id = ? AND product_id = ?")
        .bind(shared)
        .bind(original)
        .bind(SECOND.product_id)
        .execute(&mut *tx)
        .await
        .expect("the second product must also own position 1");
    assert_eq!(moved.rows_affected(), 1);
    tx.commit().await.unwrap();
}

fn closing_rows(answer: &str) -> [RunCommitRow; 4] {
    [
        (RunRowKind::StepStarted, "shared-step", json!({})),
        (
            RunRowKind::ModelCall,
            "shared-answer",
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "tool_calls": [], "content": answer},
            }),
        ),
        (RunRowKind::StepEnded, "shared-end-step", json!({"outcome": "completed"})),
        (
            RunRowKind::RunEnded,
            "shared-end-run",
            json!({"outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Complete"}}),
        ),
    ]
    .map(|(kind, source_key, content): (_, _, Value)| RunCommitRow {
        kind,
        source_key: source_key.into(),
        content: content.as_object().unwrap().clone(),
    })
}
