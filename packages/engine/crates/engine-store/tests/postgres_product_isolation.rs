#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;
// @proves J-03 C-02 L-01 L-04 L-05 IB-07

use std::{env, num::{NonZeroU32, NonZeroU64}, time::Duration};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        ApprovalDispatchScope, ChildDispatchScope, ClaimedRun, ConfigProvenanceScope,
        ConfigProvenanceStore, CreateSessionWithBackground, CreationBackground, LeaseClaim, LeaseStatus,
        LeaseStore, MessageAdmission, NewSession, NotifyConfigStore,
        OpenedRunKind, PreparedUserMessage, ProductSource, RunClaimStore, RunCommit,
        RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunObservationClosure,
        RunObservationStore, RunObservationTarget, RunRowKind, RunWriteGuard,
        ScheduledAdmissionStore, WithdrawPendingInput, WithdrawPendingOutcome, WithdrawStore,
        observe::{
            ObserveAuthorization, ObserveError, ObserveStore, ObserveTarget, RevisionFloor, docs::CommittedDocsStore,
            SessionHistoryCursor, SessionHistoryRead, SessionObservationTarget, Timeline,
        },
    },
};
use serde_json::{Value, json};
use sqlx_core::{connection::Connection, query::query, query_scalar::query_scalar};
use sqlx_postgres::{PgConnectOptions, PgConnection};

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
async fn postgres_isolates_products_using_the_same_local_ids() {
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require an isolated ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .expect("invalid PostgreSQL fixture configuration");
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let suffix: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert!(suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let schema = format!("product_isolation_{suffix}");

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let result = tokio::spawn(check_isolation(scoped)).await;
    pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    result.unwrap();
}

async fn check_isolation(options: PgConnectOptions) {
    let budget = Duration::from_secs(10);
    let first = PostgresProvider::connect(options.clone(), NonZeroU32::MIN, budget)
        .await
        .unwrap();
    first.initialize_schema().await.unwrap();
    let second = PostgresProvider::connect(options.clone(), NonZeroU32::MIN, budget)
        .await
        .unwrap();
    let mut inspect = PgConnection::connect_with(&options).await.unwrap();
    query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public").execute(&mut inspect).await.unwrap();
    let mut sessions = Vec::new();
    for (provider, product) in [(&first, FIRST), (&second, SECOND)] {
        query(
            "INSERT INTO products (id, name, public_key_pem, created_at)
               VALUES ($1, $1, 'fixture', 'fixture')",
        )
        .bind(product.product_id)
        .execute(&mut inspect)
        .await
        .unwrap();
        // The session is created the way `POST /sessions/create` does: through
        // the current entry, with a fresh ID the store allocates.
        let anywhere_engine_store::store::SessionAdmission::Created(session) = provider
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
    let session = sessions[0].as_str();
    force_local_id_collision(&mut inspect, session, &sessions[1]).await;

    // A complete declaration, the shape every current-entry input carries.
    let config = declaration_naming("fixture");
    let withdraw = |product| WithdrawPendingInput {
        product,
        session_id: session,
        input_request_id: "shared-withdrawal",
        expected_arrival: None,
    };
    for (provider, product, body) in [
        (&first, FIRST, "first pending"),
        (&second, SECOND, "second pending"),
    ] {
        let (_, admitted) = provider
            .submit_pending_message(PreparedUserMessage {
                product,
                session_id: session,
                // The public entry addresses the session: the main agent is
                // located inside the write transaction.
                agent_id: "",
                request_id: "shared-withdrawal",
                title: None,
                body,
                config: config.as_object().unwrap(),
                metadata: None,
            })
            .await
            .unwrap();
        assert!(matches!(admitted.admission, MessageAdmission::Delivered(_)));
    }
    let first_before = first
        .session_timeline(FIRST, session, 20, None)
        .await
        .unwrap()
        .opening
        .unwrap();
    assert!(matches!(
        second
            .withdraw_pending_input(withdraw(SECOND))
            .await
            .unwrap(),
        WithdrawPendingOutcome::Withdrawn { .. }
    ));
    let first_after = first
        .session_timeline(FIRST, session, 20, None)
        .await
        .unwrap()
        .opening
        .unwrap();
    assert_eq!(first_after.inbox.items.len(), 1);
    assert_eq!(first_after.inbox.items[0].content, "first pending");
    assert_eq!(first_after.watermark, first_before.watermark);
    let second_after = second
        .session_timeline(SECOND, session, 20, None)
        .await
        .unwrap();
    assert!(second_after.opening.unwrap().inbox.items.is_empty());
    assert_eq!(
        second
            .withdraw_pending_input(withdraw(SECOND))
            .await
            .unwrap(),
        WithdrawPendingOutcome::NotFound
    );
    assert!(matches!(
        first.withdraw_pending_input(withdraw(FIRST)).await.unwrap(),
        WithdrawPendingOutcome::Withdrawn { .. }
    ));

    let inputs = [
        (&first, FIRST, "first question"),
        (&second, SECOND, "second question"),
    ];
    for (provider, product, body) in inputs {
        // Each product declares its own catalogue entry. The public entry
        // addresses the session: the main agent is located inside the write.
        let config = declaration_naming(product.product_id);
        let request = PreparedUserMessage {
            product,
            session_id: session,
            agent_id: "",
            request_id: "shared-input",
            title: None,
            body,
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
    for (provider, product, body) in inputs {
        let opening = provider
            .session_timeline(product, session, 20, None)
            .await
            .unwrap()
            .opening
            .unwrap();
        assert_eq!(opening.main_agent_id, AGENT);
        assert_eq!(opening.inbox.items.len(), 1);
        assert_eq!(opening.inbox.items[0].content, body);
    }

    let mut opened = Vec::new();
    for (provider, product, body) in inputs {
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
        assert_eq!(run.snapshot.version.journal_seq, 3);
        let user_text: Vec<_> = run
            .snapshot
            .context
            .iter()
            .filter(|message| message["role"] == "user")
            .map(|message| message["content"].as_str().unwrap())
            .collect();
        assert_eq!(user_text, [body]);
        opened.push((grant, run));
    }
    assert_ne!(opened[0].0.token, opened[1].0.token);

    let mut child_leases = Vec::new();
    const CHILD: &str = "same-child";
    const CHILD_RUN: &str = "same-child-run";
    for (index, (provider, product, _)) in inputs.iter().enumerate() {
        // The main Run established a verified configuration source. Give the
        // corresponding child its own committed source and product-owned lease.
        let inserted = query(
            "INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id,
                     creation_state, status, run_id, config, config_seq, source_principal,
                     folded_through, rev, agent_rev, inbox_rev)
             SELECT product_id, session_id, $4, agent_id, 'created', 'running', $5,
                     config, config_seq, source_principal, folded_through, rev, agent_rev, 0
             FROM view_agent WHERE product_id = $1 AND session_id = $2 AND agent_id = $3",
        )
        .bind(product.product_id).bind(session).bind(AGENT).bind(CHILD).bind(CHILD_RUN)
        .execute(&mut inspect).await.unwrap();
        assert_eq!(inserted.rows_affected(), 1);
        let LeaseClaim::Granted(lease) = provider
            .claim_lease(product.product_id, session, CHILD, "child-worker")
            .await.unwrap()
        else { panic!("each product must lease its own child") };
        assert_ne!(lease.token, opened[index].0.token);
        child_leases.push(lease.token);
    }
    for (index, (provider, product, _)) in inputs.iter().enumerate() {
        let (grant, run) = &opened[index];
        let other = 1 - index;
        let scope = ConfigProvenanceScope {
            session_id: session, agent_id: AGENT, product_id: product.product_id,
            config_seq: NonZeroU64::new(run.snapshot.config_seq).unwrap(),
        };
        let source = provider.config_provenance(scope).await.unwrap().unwrap();
        assert_eq!(source.product_id, product.product_id);
        assert_eq!(provider.dispatch_config_provenance(scope, &grant.token).await.unwrap(), Some(source.clone()));
        assert_eq!(provider.dispatch_config_provenance(scope, &opened[other].0.token).await.unwrap(), None);

        let child_scope = ChildDispatchScope {
            session_id: session, agent_id: CHILD, product_id: product.product_id,
            run_id: CHILD_RUN, config_seq: scope.config_seq,
        };
        assert_eq!(provider.dispatch_child_config_provenance(child_scope, &child_leases[index]).await.unwrap(), Some(source.clone()));
        assert_eq!(provider.dispatch_child_config_provenance(child_scope, &child_leases[other]).await.unwrap(), None);

        // The same local IDs must remain isolated even when these six checks
        // share a statement. Measure executions, not the number of API calls.
        let before = pg_statement_counts::monotonic_total(&mut inspect, "dispatch", "calls", "true").await;
        let (initial, current, stale, child, stolen, other_product) = tokio::join!(
            provider.config_provenance(scope),
            provider.dispatch_config_provenance(scope, &grant.token),
            provider.dispatch_config_provenance(scope, &opened[other].0.token),
            provider.dispatch_child_config_provenance(child_scope, &child_leases[index]),
            provider.dispatch_child_config_provenance(child_scope, &child_leases[other]),
            provider.dispatch_config_provenance(ConfigProvenanceScope {
                product_id: inputs[other].1.product_id, ..scope
            }, &opened[other].0.token),
        );
        let after = pg_statement_counts::monotonic_total(&mut inspect, "dispatch", "calls", "true").await;
        assert_eq!(initial.unwrap(), Some(source.clone()));
        assert_eq!(current.unwrap(), Some(source.clone()));
        assert_eq!(stale.unwrap(), None);
        assert_eq!(child.unwrap(), Some(source.clone()));
        assert_eq!(stolen.unwrap(), None);
        assert_eq!(other_product.unwrap().unwrap().product_id, inputs[other].1.product_id);
        assert_eq!(after - before, 1, "concurrent dispatch checks must share one statement");

        let before = pg_statement_counts::monotonic_total(&mut inspect, "lease_checks", "calls", "true").await;
        let (main, wrong, child, absent, repeated) = tokio::join!(
            provider.lease_status(session, AGENT, &grant.token),
            provider.lease_status(session, CHILD, &grant.token),
            provider.lease_status(session, CHILD, &child_leases[index]),
            provider.lease_status("absent", AGENT, &grant.token),
            provider.lease_status(session, AGENT, &grant.token),
        );
        let after = pg_statement_counts::monotonic_total(&mut inspect, "lease_checks", "calls", "true").await;
        for status in [main, child, repeated] {
            assert!(matches!(status.unwrap(), LeaseStatus::Held { remaining_seconds } if remaining_seconds > 0.0));
        }
        for status in [wrong, absent] {
            assert_eq!(status.unwrap(), LeaseStatus::Lost);
        }
        assert_eq!(after - before, 1, "concurrent lease reads must share a statement");

        let before = pg_statement_counts::monotonic_total(&mut inspect, "parents", "calls", "true").await;
        let (parent, main, absent, other_parent) = tokio::join!(
            provider.parent_revision(product.product_id, session, CHILD),
            provider.parent_revision(product.product_id, session, AGENT),
            provider.parent_revision("absent", session, CHILD),
            provider.parent_revision(inputs[other].1.product_id, session, CHILD),
        );
        let after = pg_statement_counts::monotonic_total(&mut inspect, "parents", "calls", "true").await;
        assert_eq!(parent.unwrap().unwrap().agent_id, AGENT);
        assert_eq!(other_parent.unwrap().unwrap().agent_id, AGENT);
        assert_eq!(main.unwrap(), None);
        assert_eq!(absent.unwrap(), None);
        assert_eq!(after - before, 1, "parallel parent lookups use one statement snapshot");

        let approval = ApprovalDispatchScope {
            session_id: session, agent_id: CHILD, product_id: product.product_id, run_id: CHILD_RUN,
        };
        assert!(provider.approval_dispatch_current(approval, &source, &child_leases[index]).await.unwrap());
        assert!(!provider.approval_dispatch_current(approval, &source, &child_leases[other]).await.unwrap());
    }

    // Keep the authorization fixtures out of the session timeline checks below.
    for ((provider, product, _), token) in inputs.iter().zip(&child_leases) {
        assert!(provider.release_lease(session, CHILD, token).await.unwrap());
        let removed = query(
            "DELETE FROM view_agent WHERE product_id = $1 AND session_id = $2 AND agent_id = $3",
        )
        .bind(product.product_id)
        .bind(session)
        .bind(CHILD)
        .execute(&mut inspect)
        .await
        .unwrap();
        assert_eq!(removed.rows_affected(), 1);
    }

    for (provider, product, _) in inputs {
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

    for (index, (provider, product, _)) in inputs.iter().enumerate() {
        let (grant, run) = &opened[index];
        let snapshot = provider
            .read_run_snapshot(session, AGENT, RUN, &grant.token)
            .await
            .unwrap();
        assert_eq!(snapshot.context, run.snapshot.context);
        let span = provider
            .read_subject_span(product.product_id, session, AGENT, RUN, &grant.token, 1)
            .await
            .unwrap();
        assert_eq!(span.version, snapshot.version);
        assert!(span.answers.is_none());
    }

    let answers = ["first answer", "second answer"];
    for (index, (provider, product, _)) in inputs.into_iter().enumerate() {
        let (grant, run) = &opened[index];
        let rows = closing_rows(answers[index]);
        let request = RunCommit {
            product_id: product.product_id,
            session_id: session,
            agent_id: AGENT,
            run_id: RUN,
            lease: &grant.token,
            expected: run.snapshot.version,
            rows: &rows,
        };
        let RunCommitOutcome::Committed { version, delta, .. } =
            provider.commit_run(request).await.unwrap()
        else {
            panic!("each product must commit its own terminal batch");
        };
        assert_eq!(delta.first_seq.get(), 4);
        assert_eq!(version.journal_seq, 7);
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
                None,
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

    for (index, (provider, product, body)) in inputs.into_iter().enumerate() {
        let main = SessionObservationTarget { session_id: session, agent_id: None };
        let SessionHistoryRead::Page { page, target_agent_id, .. } = provider
            .session_observation_history(product, main, 20, 0, None)
            .await.unwrap()
        else { panic!("expected the main agent's history") };
        assert_eq!(target_agent_id, AGENT);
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
        assert_eq!(inputs, [body]);
        assert_eq!(replies, [answers[index]]);
        let positions: Vec<i64> = query_scalar(
            "SELECT seq FROM journal WHERE product_id = $1 AND session_id = $2 ORDER BY seq",
        )
        .bind(product.product_id)
        .bind(session)
        .fetch_all(&mut inspect)
        .await
        .unwrap();
        assert_eq!(positions, [1, 2, 3, 4, 5, 6, 7]);
    }
    check_observation_targets(&first, &mut inspect, session).await;
}

async fn check_observation_targets(
    provider: &PostgresProvider,
    inspect: &mut PgConnection,
    session: &str,
) {
    for (product, agent, seq, title) in [
        (FIRST, "left", 8_i64, "First product left"),
        (FIRST, "right", 10, "First product right"),
        (SECOND, "left", 8, "Second product left"),
    ] {
        query("INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id,
                definition_name, creation_state, status, last_title, folded_through,
                rev, agent_rev, inbox_rev)
            VALUES ($1, $2, $3, $4, 'worker', 'created', 'idle', $5, $6, $6, $6, 0)")
            .bind(product.product_id).bind(session).bind(agent).bind(AGENT)
            .bind(title.as_bytes()).bind(seq + 1).execute(&mut *inspect).await.unwrap();
        for (position, run) in [(seq, "older"), (seq + 1, "latest")] {
            query("INSERT INTO view_timeline (product_id, session_id, agent_id, seq,
                    idx, entry_key, last_seq, rev, run_id, kind, payload)
                VALUES ($1, $2, $3, $4, 0, $5, $4, $4, $5, 'run', $6)")
                .bind(product.product_id).bind(session).bind(agent).bind(position).bind(run)
                .bind(json!({"title": title, "outcome": "completed"}).to_string())
                .execute(&mut *inspect).await.unwrap();
        }
    }

    let target = |agent_id| SessionObservationTarget { session_id: session, agent_id: Some(agent_id) };
    let mut observers = Vec::new();
    for (product, agent, title) in [
        (FIRST, "left", "First product left"),
        (FIRST, "right", "First product right"),
        (SECOND, "left", "Second product left"),
    ] {
        let selected = target(agent);
        let SessionHistoryRead::Page { page, target_agent_id, watermark } = provider
            .session_observation_history(product, selected, 1, 0, None).await.unwrap()
        else { panic!("expected the child agent's history") };
        let snapshot = page.opening.unwrap().into_snapshot(session);
        assert_eq!(snapshot["main_agent_id"], AGENT);
        assert_eq!(snapshot["agent_id"], agent);
        assert_eq!(snapshot["agents"][0]["last_title"], title);
        assert_eq!(page.items[0].entry_key, "latest");
        let auth = ObserveAuthorization::Request(product);
        assert_eq!(
            provider.session_observation_watermark(auth, selected).await.unwrap(),
            (target_agent_id, watermark)
        );
        let cursor = SessionHistoryCursor {
            agent_id: agent,
            timeline_reset_rev: watermark.timeline_reset_rev,
            before: page.before.unwrap(),
        };
        let SessionHistoryRead::Page { page, .. } = provider
            .session_observation_history(product, selected, 1, 0, Some(cursor)).await.unwrap()
        else { panic!("expected the older Run") };
        assert_eq!(page.items[0].entry_key, "older");
        assert!(page.before.is_none());
        if product.product_id == FIRST.product_id && agent == "left" {
            assert!(matches!(
                provider.session_observation_history(product, target("right"), 1, 0, Some(cursor)).await,
                Err(ObserveError::InvalidArgument)
            ));
        }
        let Timeline::Run { run, .. } = provider.session_observation_run(product, selected, "latest").await.unwrap()
        else { panic!("expected the selected Run") };
        assert_eq!(run.agent_id, agent);
        assert_eq!(run.into_session_item()["title"], title);
        observers.push((product, agent, watermark, snapshot));
    }

    // Commit an update without publishing a bus notification, as seen by a
    // client that reconnects with its last acknowledged observation position.
    let mut tx = inspect.begin().await.unwrap();
    let title = "First product left updated";
    query("UPDATE view_agent SET rev = 12, agent_rev = 12,
                 folded_through = 12, last_title = $3
           WHERE product_id = $1 AND session_id = $2 AND agent_id = 'left'")
        .bind(FIRST.product_id).bind(session).bind(title.as_bytes())
        .execute(&mut *tx).await.unwrap();
    query("UPDATE view_timeline SET rev = 12, last_seq = 12, payload = $3
           WHERE product_id = $1 AND session_id = $2 AND agent_id = 'left'
             AND entry_key = 'latest'")
        .bind(FIRST.product_id).bind(session)
        .bind(json!({"title": title, "outcome": "completed"}).to_string())
        .execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();

    for (product, agent, watermark, previous) in observers {
        let auth = ObserveAuthorization::Request(product);
        let (snapshot, items) = provider.timeline_changes(
            auth,
            ObserveTarget { session_id: session, agent_id: agent },
            Some(RevisionFloor::After(watermark.revision)),
        ).await.unwrap().into_session_update(session);
        if product.product_id == FIRST.product_id && agent == "left" {
            let SessionHistoryRead::Page { page, .. } = provider
                .session_observation_history(product, target(agent), 1, 0, None).await.unwrap()
            else { panic!("expected the current history after reconnect") };
            assert_eq!(snapshot, page.opening.unwrap().into_snapshot(session));
            assert_eq!(snapshot["agents"][0]["last_title"], title);
            assert_eq!(items.len(), 1);
            assert_eq!(items[0]["item_id"], "latest");
            assert_eq!(items[0]["title"], title);
        } else {
            assert_eq!(snapshot, previous);
            assert!(items.is_empty());
        }
    }
}

async fn force_local_id_collision(inspect: &mut PgConnection, shared: &str, original: &str) {
    assert_ne!(shared, original);
    let mut tx = inspect.begin().await.unwrap();
    // Move only the second product's freshly created session and its first fact.
    // The production create path generates unique IDs before they reach storage.
    let moved =
        query("UPDATE view_agent SET session_id = $1 WHERE session_id = $2 AND product_id = $3")
            .bind(shared)
            .bind(original)
            .bind(SECOND.product_id)
            .execute(&mut *tx)
            .await
            .expect("the second product must be able to store the same session and agent IDs");
    assert_eq!(moved.rows_affected(), 1);
    let moved = query("UPDATE journal SET session_id = $1 WHERE session_id = $2")
        .bind(shared)
        .bind(original)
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
