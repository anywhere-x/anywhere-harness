use anywhere_engine_store::store::{
    CreateSessionWithBackground, CreationBackground, LeaseStore, NewSession, PreparedUserMessage,
    ProductSource, RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind,
    ScheduledAdmissionStore, SessionAdmission, StoreError,
    observe::{ObserveError, ObserveStore, ObserveTarget},
};
use serde_json::{Value, json};

pub async fn assert_context_usage(
    writer: &(impl CreateSessionWithBackground + ScheduledAdmissionStore + LeaseStore + RunIntakeStore + RunCommitStore),
    reader: &impl ObserveStore,
    owner: ProductSource<'_>,
    other: ProductSource<'_>,
) {
    let SessionAdmission::Created(session) = writer
        .create_session_current(
            NewSession {
                product: owner,
                request_id: "context-usage-baseline",
                main_agent_id: "m",
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("fresh context metering fixture");
    };
    let target = ObserveTarget { session_id: &session, agent_id: "m" };
    assert!(reader.context_with_wire(owner, target).await.unwrap().wire_source().is_none());
    assert!(matches!(
        reader.context_with_wire(other, target).await,
        Err(ObserveError::Store(StoreError::AgentNotFound))
    ));
    assert!(matches!(
        reader.context_with_wire(ProductSource { expires_at: 0.0, ..owner }, target).await,
        Err(ObserveError::Store(StoreError::UnverifiedProduct))
    ));

    // A complete declaration: the window and trigger ratio live under the agent
    // and are derived to the Runtime view; the policy names the one catalogue
    // entry so the resolver accepts the input when it is read.
    let mut config = json!({
        "models": [{
            "id": "fixture", "name": "fixture", "provider": "openai-chat",
            "base_url": "http://example.invalid",
            "api_key": {"$secret": {"kid": "fixture", "nonce": "AAAAAAAAAAAAAAAA", "ct": "opaque"}},
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "context": {"window": 1000, "trigger_ratio": 0.85},
            "model_policy": {"model_id": "fixture"},
        },
        "permission": {"preset": "readonly"},
    });
    for (run, usage, at_open, at_close) in [
        ("partial-first", json!({"prompt_tokens": 20, "completion_tokens": null}), None, None),
        ("zero", json!({"prompt_tokens": 0, "completion_tokens": 0}), None, Some(0)),
        ("complete", json!({"prompt_tokens": 32, "completion_tokens": 10}), Some(2), Some(42)),
        ("partial-later", json!({"prompt_tokens": null, "completion_tokens": 999}), Some(44), Some(45)),
        ("new-prompt", Value::Null, None, None),
    ] {
        if run == "new-prompt" {
            config["agent"]["system_prompt"] = json!("Replacement prompt");
        }
        let (_, scheduled) = writer.submit_pending_message(PreparedUserMessage {
            product: owner,
            session_id: &session,
            agent_id: "",
            request_id: run,
            body: "12345678",
            title: None,
            config: config.as_object().unwrap(),
            metadata: None,
        }).await.unwrap();
        assert!(
            matches!(scheduled.admission, anywhere_engine_store::store::MessageAdmission::Delivered(_)),
            "each run's input is a new delivery, got {:?}",
            scheduled.admission
        );
        let lease = writer.acquire_lease(&session, target.agent_id, "context-usage-fixture")
            .await.unwrap().unwrap().token;
        let opened = writer.open_run(&session, target.agent_id, run, &lease)
            .await.unwrap().unwrap();
        let mut expected = opened.snapshot.version;
        let config_seq = opened.snapshot.config_seq;
        assert_meter(reader, owner, target, expected.revision, config_seq, at_open).await;

        let fact = |kind, suffix, content: Value| RunCommitRow {
            kind,
            source_key: format!("{run}-{suffix}"),
            content: content.as_object().unwrap().clone(),
        };
        let rows = [
            fact(RunRowKind::StepStarted, "step", json!({})),
            fact(RunRowKind::ModelCall, "model", json!({
                "outcome": "completed", "attempts": 1, "retries": [], "usage": usage,
                "message": {"role": "assistant", "content": "done", "tool_calls": []},
            })),
            fact(RunRowKind::StepEnded, "step-end", json!({"outcome": "completed"})),
            fact(RunRowKind::RunEnded, "run-end", json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Done"},
            })),
        ];
        for rows in [&rows[..2], &rows[2..]] {
            let RunCommitOutcome::Committed { version, .. } = writer.commit_run(RunCommit {
                product_id: owner.product_id,
                session_id: &session,
                agent_id: target.agent_id,
                run_id: run,
                lease: &lease,
                expected,
                rows,
            }).await.unwrap() else {
                panic!("new fixture rows must commit");
            };
            expected = version;
        }
        assert_meter(reader, owner, target, expected.revision, config_seq, at_close).await;
    }
}

async fn assert_meter(
    reader: &impl ObserveStore,
    owner: ProductSource<'_>,
    target: ObserveTarget<'_>,
    revision: u64,
    config_seq: u64,
    baseline: Option<u64>,
) {
    let context = reader.context_with_wire(owner, target).await.unwrap();
    assert_eq!(context.rev as u64, revision);
    let wire = context.wire_source().unwrap();
    assert!(wire.is_main());
    assert_eq!(wire.tool_declaration_input().0.get(), config_seq);
    assert_eq!(
        wire.usage_baseline(),
        baseline,
        "usage baseline at revision {revision} (config_seq {config_seq})"
    );

    let mut agents = reader.agents(owner, target.session_id).await.unwrap();
    let agent = agents.pop().unwrap().into_json(false);
    assert_eq!(agent["rev"], revision);
    let usage = &agent["context_usage"];
    assert_eq!(usage["used"], json!(baseline));
    if baseline.is_none() {
        assert_eq!(usage["basis"], "estimate");
        assert_eq!(usage["reason"], "projection_unavailable");
    } else {
        assert_eq!(usage["basis"], "usage");
    }
}
