//! First SQLite slice for `config_patch` intake, test-first.
//!
//! Every test goes through the next-generation entry (`input_format = 3`
//! rows carry a patch) and asserts the composed `view_agent.config`, the
//! journal delta, and the configuration source. Legacy rows keep their own
//! contract and are not touched here.
//!
//! The same batch is the cross-database acceptance text: PostgreSQL and
//! MySQL add the identical three scenarios against their own fixtures.

use serde_json::{Value, json};

use crate::store::{
    ArchiveSession, ArchiveStore, ArchiveTarget, ClaimedRun, LeaseToken, PreparedUserMessage,
    RewindForkStore, RunIntakeStore, ScheduledAdmissionStore, SessionRewind, StopAgent, StopOutcome,
    StopStore,
};

use super::{AGENT, PENDING_PRODUCT, PendingFixture, resolvable_config};

/// The composed `view_agent.config` as JSON.
fn persisted(f: &PendingFixture) -> Value {
    let raw: Option<String> = f
        .inspector()
        .query_row(
            "SELECT config FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
            [&f.session, AGENT],
            |row| row.get(0),
        )
        .unwrap();
    serde_json::from_str(&raw.unwrap()).unwrap()
}

fn source(f: &PendingFixture) -> Option<String> {
    f.inspector()
        .query_row(
            "SELECT config_request_id FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
            [&f.session, AGENT],
            |row| row.get(0),
        )
        .unwrap()
}

/// Submit a next-generation `config_patch` input and return its receipt.
async fn patch(f: &PendingFixture, request_id: &str, patch: &Value) {
    f.provider
        .submit_pending_config_patch(
            PreparedUserMessage {
                product: PENDING_PRODUCT,
                session_id: &f.session,
                agent_id: AGENT,
                request_id,
                body: "patch message",
                title: None,
                config: &serde_json::Map::new(),
                metadata: None,
            },
            patch.as_object().unwrap(),
        )
        .await
        .unwrap();
}

/// A patch input composes against the committed view and records the
/// recursive delta under `config_patch`.
#[tokio::test]
async fn a_patch_composes_against_the_committed_view_and_records_the_recursive_delta() {
    let f = PendingFixture::open().await;
    f.submit("initial", "first message", &resolvable_config())
        .await;
    let ClaimedRun::Opened { grant, .. } = f.claim("active-run").await.unwrap() else {
        panic!("the first input must start the Run");
    };

    patch(
        &f,
        "patch-label",
        &json!({"agent": {"label": "新名", "context": {"trigger_ratio": 0.7}}}),
    )
    .await;
    f.provider
        .intake_step(&f.session, AGENT, "active-run", &grant.token)
        .await
        .unwrap();

    let config = persisted(&f);
    assert_eq!(config["agent"]["label"], "新名");
    assert_eq!(config["agent"]["context"]["trigger_ratio"], 0.7);
    // Omitted siblings keep the committed value.
    assert_eq!(config["agent"]["name"], "assistant");
    assert_eq!(config["agent"]["model_policy"]["model_id"], "deep");
    assert_eq!(config["models"][0]["id"], "deep");

    let facts = f.facts("input.received");
    assert_eq!(facts[1].4["request_id"], "patch-label");
    assert_eq!(
        facts[1].4["config_patch"],
        json!({"agent": {"label": "新名", "context": {"trigger_ratio": 0.7}}})
    );
    assert!(
        facts[1].4.get("config").is_none(),
        "the legacy delta key is not written"
    );
    assert_eq!(source(&f).as_deref(), Some("patch-label"));
}

/// A patch whose removal crosses an existing array is refused at intake:
/// the configuration and its source stay as they were.
#[tokio::test]
async fn a_refused_patch_leaves_the_configuration_and_its_source_untouched() {
    let f = PendingFixture::open().await;
    f.submit("initial", "first message", &resolvable_config())
        .await;
    let ClaimedRun::Opened { grant, .. } = f.claim("active-run").await.unwrap() else {
        panic!("the first input must start the Run");
    };
    let before = persisted(&f);

    patch(&f, "bad-remove", &json!({"remove": ["/models/0"]})).await;
    f.provider
        .intake_step(&f.session, AGENT, "active-run", &grant.token)
        .await
        .unwrap();

    assert_eq!(persisted(&f), before);
    assert_eq!(source(&f).as_deref(), Some("initial"));
    let rejected = f.facts("input.rejected");
    assert_eq!(rejected.len(), 1);
    assert_eq!(rejected[0].4["request_id"], "bad-remove");
    assert_eq!(rejected[0].4["error"]["code"], "INVALID_CONFIG");
    assert_eq!(
        f.facts("input.received").len(),
        1,
        "a refused input is not received"
    );
}

/// Two patches in one batch chain: the second composes on the first's
/// result, and the journal records each delta against its own baseline.
#[tokio::test]
async fn two_patches_in_one_batch_chain_on_each_others_result() {
    let f = PendingFixture::open().await;
    f.submit("initial", "first message", &resolvable_config())
        .await;
    let ClaimedRun::Opened { grant, .. } = f.claim("active-run").await.unwrap() else {
        panic!("the first input must start the Run");
    };
    patch(&f, "first-patch", &json!({"agent": {"label": "A"}})).await;
    patch(
        &f,
        "second-patch",
        &json!({"agent": {"context": {"trigger_ratio": 0.5}}}),
    )
    .await;
    f.provider
        .intake_step(&f.session, AGENT, "active-run", &grant.token)
        .await
        .unwrap();

    let config = persisted(&f);
    assert_eq!(config["agent"]["label"], "A");
    assert_eq!(config["agent"]["context"]["trigger_ratio"], 0.5);
    let facts = f.facts("input.received");
    assert_eq!(facts[1].4["config_patch"], json!({"agent": {"label": "A"}}));
    assert_eq!(
        facts[2].4["config_patch"],
        json!({"agent": {"context": {"trigger_ratio": 0.5}}})
    );
    assert_eq!(source(&f).as_deref(), Some("second-patch"));
}

/// A patch equivalent to the committed view records no delta and keeps the
/// configuration source.
#[tokio::test]
async fn an_equivalent_patch_records_no_delta_and_keeps_the_source() {
    let f = PendingFixture::open().await;
    f.submit("initial", "first message", &resolvable_config())
        .await;
    let ClaimedRun::Opened { grant, .. } = f.claim("active-run").await.unwrap() else {
        panic!("the first input must start the Run");
    };
    patch(&f, "same", &json!({"agent": {"name": "assistant"}})).await;
    f.provider
        .intake_step(&f.session, AGENT, "active-run", &grant.token)
        .await
        .unwrap();

    let facts = f.facts("input.received");
    assert_eq!(facts.len(), 2);
    assert!(facts[1].4.get("config_patch").is_none());
    assert_eq!(source(&f).as_deref(), Some("initial"));
}

// ---------------------------------------------------------------------------
// Replay: what is written must be readable back (archive, rewind, fork share
// one fold; a row nobody can replay must never reach the journal)
// ---------------------------------------------------------------------------

/// `(format_version, content)` of every `input.received` row, oldest first.
fn received_rows(f: &PendingFixture) -> Vec<(i64, Value)> {
    f.inspector()
        .prepare_cached(
            "SELECT format_version, content FROM journal
             WHERE session_id = ?1 AND agent_id = ?2 AND type = 'input.received' ORDER BY seq",
        )
        .unwrap()
        .query_map([&f.session, AGENT], |row| {
            Ok((
                row.get(0)?,
                serde_json::from_str(&row.get::<_, String>(1)?).unwrap(),
            ))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// The committed configuration after a patch, as the exact persisted text.
fn persisted_text(f: &PendingFixture) -> String {
    f.inspector()
        .query_row(
            "SELECT config FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
            [&f.session, AGENT],
            |row| row.get(0),
        )
        .unwrap()
}

/// A session with a complete configuration, then one applied patch, then the
/// Run left active. Returns the fixture and the lease.
async fn patched_session() -> (PendingFixture, LeaseToken) {
    let f = PendingFixture::open().await;
    f.submit("initial", "first message", &resolvable_config())
        .await;
    let ClaimedRun::Opened { grant, .. } = f.claim("active-run").await.unwrap() else {
        panic!("the first input must start the Run");
    };
    patch(&f, "patch-label", &json!({"agent": {"label": "新名"}})).await;
    f.provider
        .intake_step(&f.session, AGENT, "active-run", &grant.token)
        .await
        .unwrap();
    (f, grant.token)
}

// A `config_patch` row is stamped with its own format version (4) and
// carries the recursive encoding under its own key, never the legacy one.
// The version alone decides how a row is parsed: a version-3 row with the
// recursive key, or a version-4 row with the legacy key, is refused.
#[tokio::test]
async fn a_patch_row_is_stamped_with_its_own_version_and_only_the_recursive_key() {
    let (f, _token) = patched_session().await;
    let rows = received_rows(&f);
    assert_eq!(rows.len(), 2);
    // The complete configuration row keeps the journal's version and encoding.
    assert_eq!(rows[0].0, crate::store::journal::JOURNAL_FORMAT_VERSION);
    assert!(rows[0].1.get("config").is_some());
    assert!(rows[0].1.get("config_patch").is_none());
    // The patch row is stamped 4 and carries only `config_patch`.
    assert_eq!(
        rows[1].0,
        crate::store::journal::PATCH_JOURNAL_FORMAT_VERSION
    );
    assert!(
        rows[1].1.get("config").is_none(),
        "the legacy key is never written on a patch row"
    );
    assert_eq!(
        rows[1].1["config_patch"],
        json!({"agent": {"label": "新名"}})
    );
}

/// Archive and restore round-trips a configuration that a patch composed:
/// the restored `view_agent.config` is byte-identical to the one archived.
#[tokio::test]
async fn archive_then_restore_replays_a_patched_configuration_byte_for_byte() {
    let (f, _token) = patched_session().await;
    let before = persisted_text(&f);
    let target = ArchiveTarget {
        product: PENDING_PRODUCT,
        session_id: &f.session,
    };
    f.provider
        .archive_current(ArchiveSession {
            target,
            close_active: true,
            retention_seconds: 3600.0,
            holder: "archive-node",
        }, "archive-config-patch")
        .await
        .unwrap();
    f.provider.restore_current(target, "restore-config-patch").await.unwrap();
    assert_eq!(persisted_text(&f), before);
    assert_eq!(source(&f).as_deref(), Some("patch-label"));
}

/// Rewinding to before a patch restores the configuration the view had at
/// that point: the fold replays the rows live at `to_seq`, with the patch row
/// gone. A rewind target must be a `run.ended` row, so each step closes its
/// Run first.
#[tokio::test]
async fn rewinding_past_a_patch_restores_the_configuration_it_replaced() {
    let f = PendingFixture::open().await;
    f.submit("initial", "first message", &resolvable_config())
        .await;
    let ClaimedRun::Opened { grant, .. } = f.claim("first-run").await.unwrap() else {
        panic!("the first input must start the Run");
    };
    f.provider
        .intake_step(&f.session, AGENT, "first-run", &grant.token)
        .await
        .unwrap();
    let original = persisted_text(&f);
    let StopOutcome::Accepted {
        version: first_end, ..
    } = f
        .provider
        .stop_agent(StopAgent {
            product: PENDING_PRODUCT,
            session_id: &f.session,
            agent_id: AGENT,
            holder: "fixture-node",
        })
        .await
        .unwrap()
    else {
        panic!("the first Run must end with a terminal boundary");
    };

    patch(&f, "patch-label", &json!({"agent": {"label": "新名"}})).await;
    let ClaimedRun::Opened { grant, .. } = f.claim("second-run").await.unwrap() else {
        panic!("the patch must start a new Run");
    };
    f.provider
        .intake_step(&f.session, AGENT, "second-run", &grant.token)
        .await
        .unwrap();
    assert_ne!(persisted_text(&f), original);
    assert_eq!(source(&f).as_deref(), Some("patch-label"));
    let StopOutcome::Accepted { .. } = f
        .provider
        .stop_agent(StopAgent {
            product: PENDING_PRODUCT,
            session_id: &f.session,
            agent_id: AGENT,
            holder: "fixture-node",
        })
        .await
        .unwrap()
    else {
        panic!("the second Run must end with a terminal boundary");
    };

    f.provider
        .rewind_session(SessionRewind {
            product: PENDING_PRODUCT,
            session_id: &f.session,
            request_id: "rewind",
            checkpoint_id: &format!("cp-{}", first_end.journal_seq),
        })
        .await
        .unwrap();
    assert_eq!(persisted_text(&f), original);
    assert_eq!(source(&f).as_deref(), Some("initial"));
}

/// Evidence for the sealed-value seam: with byte equality (no injected
/// comparator yet) a re-sealed same secret is recorded as a change and the
/// new envelope is persisted. This is the current behaviour the production
/// comparator must turn into "equivalent, keep the baseline envelope"; the
/// assertion is deliberately on the byte level so the flip is visible.
#[tokio::test]
async fn a_resealed_envelope_is_persisted_as_the_new_envelope_until_a_comparator_is_injected() {
    let f = PendingFixture::open().await;
    let mut config = resolvable_config();
    config["models"] = json!([{
        "id": "deep", "name": "fixture-model", "provider": "openai-responses",
        "base_url": "https://model.example.com/v1",
        "api_key": {"$secret": {"kid": "fixture", "nonce": "AAAAAAAAAAAAAAAA", "ct": "same"}},
        "context_window_tokens": 64000, "max_tokens": 4096, "input_types": ["text/plain"],
    }]);
    f.submit("initial", "first message", &config).await;
    let ClaimedRun::Opened { grant, .. } = f.claim("active-run").await.unwrap() else {
        panic!("the first input must start the Run");
    };
    f.provider
        .intake_step(&f.session, AGENT, "active-run", &grant.token)
        .await
        .unwrap();
    let before = persisted(&f);

    // Same plaintext, new nonce, sent as a patch on the catalogue entry.
    let resealed = json!([{
        "id": "deep", "name": "fixture-model", "provider": "openai-responses",
        "base_url": "https://model.example.com/v1",
        "api_key": {"$secret": {"kid": "fixture", "nonce": "BBBBBBBBBBBBBBBB", "ct": "same"}},
        "context_window_tokens": 64000, "max_tokens": 4096, "input_types": ["text/plain"],
    }]);
    patch(&f, "resealed", &json!({"models": resealed})).await;
    f.provider
        .intake_step(&f.session, AGENT, "active-run", &grant.token)
        .await
        .unwrap();

    let after = persisted(&f);
    // Current (ByteEqual) behaviour: the array differs, so it is written
    // whole with the new envelope, and the source advances.
    assert_eq!(
        after["models"][0]["api_key"]["$secret"]["nonce"],
        "BBBBBBBBBBBBBBBB"
    );
    assert_ne!(after["models"], before["models"]);
    assert_eq!(source(&f).as_deref(), Some("resealed"));
    let rows = received_rows(&f);
    assert_eq!(
        rows[1].1["config_patch"]["models"][0]["api_key"]["$secret"]["nonce"],
        "BBBBBBBBBBBBBBBB"
    );
}

// ---------------------------------------------------------------------------
// Two identities, two contracts: a legacy `rq-` key is confirmed against
// history; a next-generation `product-input:` key only ever consults the
// pending queue
// ---------------------------------------------------------------------------

// Next generation: the request identity never consults consumed facts. A
// patch input that was already read in, re-submitted under the same
// `request_id`, is admitted again as a new delivery with its own source key
// and is read in a second time — no historical confirmation, no conflict.
#[tokio::test]
async fn a_next_generation_patch_re_submitted_after_it_was_read_in_is_admitted_again() {
    let (f, token) = patched_session().await;
    let before = f.facts("input.received").len();
    assert_eq!(source(&f).as_deref(), Some("patch-label"));

    // Same request_id, same patch, after the row was consumed.
    patch(&f, "patch-label", &json!({"agent": {"label": "新名"}})).await;
    f.provider
        .intake_step(&f.session, AGENT, "active-run", &token)
        .await
        .unwrap();
    let rows = f.facts("input.received");
    assert_eq!(
        rows.len(),
        before + 1,
        "admitted and read in as a new delivery"
    );
    assert_eq!(rows[before].4["request_id"], "patch-label");
    // The source keys are distinct: a fresh `product-input:` key per delivery.
    assert_ne!(rows[1].3, rows[before].3);
    // An equivalent re-delivery of the same patch records no delta and keeps
    // the source.
    assert!(rows[before].4.get("config_patch").is_none());
    assert_eq!(source(&f).as_deref(), Some("patch-label"));
}

// While the row is still pending, the same `request_id` deduplicates against
// the queue (one point lookup): the second submission is `AlreadyDelivered`
// and nothing new is queued.
#[tokio::test]
async fn a_next_generation_patch_re_submitted_while_pending_deduplicates_against_the_queue() {
    let f = PendingFixture::open().await;
    f.submit("initial", "first message", &resolvable_config())
        .await;
    let ClaimedRun::Opened { grant, .. } = f.claim("active-run").await.unwrap() else {
        panic!("the first input must start the Run");
    };
    f.provider
        .intake_step(&f.session, AGENT, "active-run", &grant.token)
        .await
        .unwrap();

    // Submitted but not yet read: pending.
    let (_agent, first) = f
        .provider
        .submit_pending_config_patch(
            PreparedUserMessage {
                product: PENDING_PRODUCT,
                session_id: &f.session,
                agent_id: AGENT,
                request_id: "queued",
                body: "patch message",
                title: None,
                config: &serde_json::Map::new(),
                metadata: None,
            },
            json!({"agent": {"label": "queued"}}).as_object().unwrap(),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            first.admission,
            crate::store::MessageAdmission::Delivered(_)
        ),
        "the first submission is delivered"
    );
    let queued: i64 = f
        .inspector()
        .query_row(
            "SELECT count(*) FROM inbox WHERE request_id = 'queued'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(queued, 1);
    let (_agent, again) = f
        .provider
        .submit_pending_config_patch(
            PreparedUserMessage {
                product: PENDING_PRODUCT,
                session_id: &f.session,
                agent_id: AGENT,
                request_id: "queued",
                body: "patch message",
                title: None,
                config: &serde_json::Map::new(),
                metadata: None,
            },
            json!({"agent": {"label": "queued"}}).as_object().unwrap(),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            again.admission,
            crate::store::MessageAdmission::AlreadyDelivered(_)
        ),
        "a pending row deduplicates against the queue: {:?}",
        again.admission
    );
    let queued: i64 = f
        .inspector()
        .query_row(
            "SELECT count(*) FROM inbox WHERE request_id = 'queued'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(queued, 1, "the duplicate is not queued twice");
}

// README.md "撤回输入": withdrawal and intake lock the same pending input,
// and a target still in the inbox is deleted and reported `withdrawn`. There
// is no exception for a configuration patch (input_format = 3), so a pending
// patch input is withdrawn like any other product input. The lookup and the
// delete must agree on the formats they see, or the row is found and then
// not deleted.
#[tokio::test]
async fn a_pending_patch_input_is_withdrawn_like_any_other_product_input() {
    use crate::store::{WithdrawPendingInput, WithdrawPendingOutcome, WithdrawStore};

    let f = PendingFixture::open().await;
    f.submit("initial", "first message", &resolvable_config())
        .await;
    let ClaimedRun::Opened { grant, .. } = f.claim("active-run").await.unwrap() else {
        panic!("the first input must start the Run");
    };
    f.provider
        .intake_step(&f.session, AGENT, "active-run", &grant.token)
        .await
        .unwrap();
    f.provider
        .submit_pending_config_patch(
            PreparedUserMessage {
                product: PENDING_PRODUCT,
                session_id: &f.session,
                agent_id: AGENT,
                request_id: "pending-patch",
                body: "patch message",
                title: None,
                config: &serde_json::Map::new(),
                metadata: None,
            },
            json!({"agent": {"label": "pending"}}).as_object().unwrap(),
        )
        .await
        .unwrap();
    let queued = |f: &PendingFixture| -> i64 {
        f.inspector()
            .query_row(
                "SELECT count(*) FROM inbox WHERE request_id = 'pending-patch'",
                [],
                |row| row.get(0),
            )
            .unwrap()
    };
    assert_eq!(queued(&f), 1, "the patch input is queued");
    let before: String = f
        .inspector()
        .query_row(
            "SELECT config FROM view_agent WHERE agent_id = ?1",
            [AGENT],
            |row| row.get(0),
        )
        .unwrap();

    let WithdrawPendingOutcome::Withdrawn { agent_id, versions } = f
        .provider
        .withdraw_pending_input(WithdrawPendingInput {
            product: PENDING_PRODUCT,
            session_id: &f.session,
            input_request_id: "pending-patch",
            expected_arrival: None,
        })
        .await
        .unwrap()
    else {
        panic!("a pending patch input must be withdrawn");
    };
    assert_eq!(agent_id, AGENT);
    assert!(
        versions.committed > versions.previous,
        "the inbox revision moves: {versions:?}"
    );
    assert_eq!(queued(&f), 0, "the row is deleted");
    let after: String = f
        .inspector()
        .query_row(
            "SELECT config FROM view_agent WHERE agent_id = ?1",
            [AGENT],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        after, before,
        "a withdrawn patch never reaches the configuration"
    );

    // Withdrawn: the same as an unknown id (README.md "撤回输入").
    assert_eq!(
        f.provider
            .withdraw_pending_input(WithdrawPendingInput {
                product: PENDING_PRODUCT,
                session_id: &f.session,
                input_request_id: "pending-patch",
                expected_arrival: None,
            })
            .await
            .unwrap(),
        WithdrawPendingOutcome::NotFound
    );
}

// The withdrawal of a product input keeps machine rows apart: only
// `user_message` rows of formats 2 and 3 are candidates, so a machine row
// carrying the same request_id stays.
#[tokio::test]
async fn withdrawing_a_patch_input_leaves_a_machine_row_with_the_same_id_alone() {
    use crate::store::{WithdrawPendingInput, WithdrawPendingOutcome, WithdrawStore};

    let f = PendingFixture::open().await;
    f.submit("initial", "first message", &resolvable_config())
        .await;
    let ClaimedRun::Opened { grant, .. } = f.claim("active-run").await.unwrap() else {
        panic!("the first input must start the Run");
    };
    f.provider
        .intake_step(&f.session, AGENT, "active-run", &grant.token)
        .await
        .unwrap();
    f.provider
        .submit_pending_config_patch(
            PreparedUserMessage {
                product: PENDING_PRODUCT,
                session_id: &f.session,
                agent_id: AGENT,
                request_id: "same-id",
                body: "patch message",
                title: None,
                config: &serde_json::Map::new(),
                metadata: None,
            },
            json!({"agent": {"label": "pending"}}).as_object().unwrap(),
        )
        .await
        .unwrap();
    // A machine row carrying the same request_id under the legacy format: a
    // copy of the patch row with only the kind, format and source key changed,
    // so every NOT NULL column is satisfied by construction.
    let columns: Vec<String> = {
        let inspector = f.inspector();
        let mut statement = inspector
            .prepare("SELECT name FROM pragma_table_info('inbox') ORDER BY cid")
            .unwrap();
        let names = statement
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        statement.finalize().unwrap();
        names
    };
    let select: Vec<String> = columns
        .iter()
        .map(|c| match c.as_str() {
            "source_key" => "'machine:same-id'".to_string(),
            "kind" => "'tool_result'".to_string(),
            "input_format" => "1".to_string(),
            "arrival" => "(SELECT max(arrival) + 1 FROM inbox)".to_string(),
            other => format!("\"{other}\""),
        })
        .collect();
    f.inspector()
        .execute(
            &format!(
                "INSERT INTO inbox ({}) SELECT {} FROM inbox WHERE request_id = 'same-id' AND kind = 'user_message'",
                columns.iter().map(|c| format!("\"{c}\"")).collect::<Vec<_>>().join(", "),
                select.join(", ")
            ),
            [],
        )
        .unwrap();
    let count = |f: &PendingFixture, what: &str| -> i64 {
        f.inspector()
            .query_row(
                &format!("SELECT count(*) FROM inbox WHERE {what}"),
                [],
                |row| row.get(0),
            )
            .unwrap()
    };
    assert_eq!(count(&f, "request_id = 'same-id'"), 2);

    let outcome = f
        .provider
        .withdraw_pending_input(WithdrawPendingInput {
            product: PENDING_PRODUCT,
            session_id: &f.session,
            input_request_id: "same-id",
            expected_arrival: None,
        })
        .await
        .unwrap();
    assert!(
        matches!(outcome, WithdrawPendingOutcome::Withdrawn { .. }),
        "the patch row is withdrawn"
    );
    assert_eq!(
        count(&f, "request_id = 'same-id' AND kind = 'user_message'"),
        0
    );
    assert_eq!(
        count(&f, "request_id = 'same-id' AND kind = 'tool_result'"),
        1,
        "the machine row with the same id stays"
    );
}
