use anywhere_engine_store::store::{
    ApprovalDispatchScope, ChildConfigUpdate, ChildDispatch, ChildDispatchScope, ChildPermission,
    ChildResume, CrossAgentDeliveryStore, DeliveryEffect, RunCommit, RunCommitOutcome, RunCommitRow,
    RunCommitStore, RunRowKind, RunWriteGuard, ToolDelivery, ToolDeliveryAction,
};
use serde_json::Value;

use super::*;

fn fact(kind: RunRowKind, source_key: &str, content: Value) -> RunCommitRow {
    RunCommitRow { kind, source_key: source_key.into(), content: content.as_object().unwrap().clone() }
}

pub(super) async fn contract<S>(writer: &S, reader: &S, db: &mut FixtureDb, shifted: Option<&S>)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + ConfigProvenanceStore + CrossAgentDeliveryStore
        + LeaseStore + ProductStore + RunCommitStore + RunIntakeStore,
{
    const PARENT_RUN: &str = "child-fixture-parent-run";
    const CHILD_RUN: &str = "child-fixture-run";
    let SessionAdmission::Created(session) = writer.create_session_current(NewSession {
        product: PRODUCT,
        request_id: "child-fixture-create",
        main_agent_id: AGENT,
        metadata: None,
    }, CreationBackground::default()).await.unwrap() else { panic!("fresh child fixture") };
    // A complete declaration carrying the subagent definition this fixture dispatches.
    let config = json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {"name": "assistant", "label": "Fixture", "model_policy": {"model_id": "fixture"}, "tools": ["Read"]},
        "permission": {"preset": "readonly"},
        "subagents": [{"name":"reader"}],
    });
    let (_, scheduled) = writer.submit_pending_message(PreparedUserMessage {
        product: PRODUCT, session_id: &session, agent_id: "",
        request_id: "parent-input", body: "create the child", title: None,
        config: config.as_object().unwrap(), metadata: None,
    }).await.unwrap();
    assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)),
        "the parent input is a new delivery, got {:?}", scheduled.admission);
    let parent = writer.acquire_lease(&session, AGENT, "parent-node").await.unwrap().unwrap().token;
    let before = writer.open_run(&session, AGENT, PARENT_RUN, &parent).await.unwrap().unwrap().snapshot;
    let rows = [
        fact(RunRowKind::StepStarted, "child-step", json!({})),
        fact(RunRowKind::ModelCall, "child-model", json!({
            "outcome":"completed", "attempts":1, "retries":[],
            "message":{"role":"assistant", "content":"", "tool_calls":[
                {"id":"child-call", "name":"DispatchSubagent", "arguments":{}},
                {"id":"resume-call", "name":"SendSubagentMessage", "arguments":{}}
            ]},
        })),
        fact(RunRowKind::ToolDispatched, "child-dispatch", json!({
            "call_id":"child-call", "arguments":{}, "allow_basis":{},
        })),
    ];
    let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
        definition_name: "reader".into(), agent_name: None, title: Some("Read the fixture".into()),
        task: "Read the fixture".into(),
        config: json!({"skills":[{"name":"sample"}]}).as_object().unwrap().clone(),
        permission: ChildPermission::Inherit, background: Vec::new(), workspaces: None,
    });
    let request = RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session, agent_id: AGENT, run_id: PARENT_RUN, lease: &parent,
        expected: before.version, rows: &rows,
    };
    let RunCommitOutcome::Committed { version: parent_version, .. } = writer.commit_run_with_delivery(request, ToolDelivery {
        dispatch_source_key: "child-dispatch", action: &action,
    }, RunWriteGuard::unrestricted()).await.unwrap() else { panic!("child dispatch commits") };
    let due = reader.due_deliveries(reader.delivery_scan_boundary().await.unwrap(), None, 2).await.unwrap();
    let [pending] = due.as_slice() else { panic!("one real child delivery") };
    let claim = reader.claim_delivery(&pending.delivery_id).await.unwrap().unwrap();
    let DeliveryEffect::Applied { agent_id: child, inbox: Some(_), .. } =
        reader.apply_delivery(&claim, "delivery-node").await.unwrap()
    else { panic!("delivery must create the child and its initial configuration input") };
    let lease = reader.acquire_lease(&session, &child, "child-node").await.unwrap().unwrap().token;
    let unopened = ChildDispatchScope {
        session_id: &session, agent_id: &child, product_id: PRODUCT.product_id,
        run_id: CHILD_RUN, config_seq: NonZeroU64::MIN,
    };
    assert_eq!(writer.dispatch_child_config_provenance(unopened, &lease).await.unwrap(), None);
    let opened = reader.open_run(&session, &child, CHILD_RUN, &lease).await.unwrap().unwrap();
    assert!(!opened.is_main);
    let scope = ChildDispatchScope { config_seq: NonZeroU64::new(opened.snapshot.config_seq).unwrap(), ..unopened };
    let source = writer.dispatch_child_config_provenance(scope, &lease).await.unwrap().unwrap();
    assert_eq!((&*source.product_id, source.product_auth_version, source.product_key_version), (PRODUCT.product_id, 1, 1));
    assert_eq!(writer.child_config_provenance(scope).await.unwrap(), Some(source.clone()));
    let approval = ApprovalDispatchScope {
        session_id: &session, agent_id: &child, product_id: PRODUCT.product_id, run_id: CHILD_RUN,
    };
    assert!(writer.approval_dispatch_current(approval, &source, &lease).await.unwrap());
    assert!(!writer.approval_dispatch_current(approval, &source, &parent).await.unwrap());
    for wrong in [
        ApprovalDispatchScope { session_id: "other-session", ..approval },
        ApprovalDispatchScope { product_id: "other-product", ..approval },
        ApprovalDispatchScope { run_id: "other-run", ..approval },
    ] {
        assert!(!writer.approval_dispatch_current(wrong, &source, &lease).await.unwrap());
    }

    let main = ConfigProvenanceScope {
        session_id: &session, agent_id: AGENT, product_id: PRODUCT.product_id,
        config_seq: NonZeroU64::new(before.config_seq).unwrap(),
    };
    assert_eq!(writer.dispatch_config_provenance(main, &parent).await.unwrap(), Some(source.clone()));
    if let Some(shifted) = shifted {
        assert_eq!(shifted.config_provenance(main).await.unwrap(), Some(source.clone()));
        assert_eq!(shifted.child_config_provenance(scope).await.unwrap(), Some(source.clone()));
        assert_eq!(shifted.dispatch_config_provenance(main, &parent).await.unwrap(), None);
        assert_eq!(shifted.dispatch_child_config_provenance(scope, &lease).await.unwrap(), None);
        assert!(!shifted.approval_dispatch_current(approval, &source, &lease).await.unwrap());
        assert!(matches!(reader.lease_status(&session, &child, &lease).await.unwrap(), LeaseStatus::Held { .. }));
    }
    let child_for_main = ConfigProvenanceScope { agent_id: &child, config_seq: scope.config_seq, ..main };
    assert_eq!(writer.dispatch_config_provenance(child_for_main, &lease).await.unwrap(), None);
    let parent_for_child = ChildDispatchScope { agent_id: AGENT, run_id: PARENT_RUN, config_seq: main.config_seq, ..scope };
    assert_eq!(writer.dispatch_child_config_provenance(parent_for_child, &parent).await.unwrap(), None);
    assert_eq!(writer.dispatch_child_config_provenance(scope, &parent).await.unwrap(), None);
    for wrong in [
        ChildDispatchScope { session_id: "other-session", ..scope },
        ChildDispatchScope { product_id: "other-product", ..scope },
        ChildDispatchScope { run_id: "other-run", ..scope },
        ChildDispatchScope { config_seq: NonZeroU64::new(scope.config_seq.get() + 1).unwrap(), ..scope },
    ] {
        assert_eq!(writer.dispatch_child_config_provenance(wrong, &lease).await.unwrap(), None);
    }

    let config = serde_json::to_string(&opened.snapshot.config).unwrap();
    for empty in [None, Some("{}")] {
        db.set_child_config(&session, &child, empty).await;
        assert_eq!(writer.dispatch_child_config_provenance(scope, &lease).await.unwrap(), None);
        assert_eq!(writer.child_config_provenance(scope).await.unwrap(), None);
        // The already validated historical approval retains its own configuration.
        assert!(writer.approval_dispatch_current(approval, &source, &lease).await.unwrap());
    }
    db.set_child_config(&session, &child, Some(&config)).await;
    for (status, auth, key) in [("enabled", 2, 1), ("enabled", 1, 2), ("disabled", 1, 1)] {
        db.set_product_versions(status, auth, key).await;
        assert_eq!(writer.dispatch_child_config_provenance(scope, &lease).await.unwrap(), None);
        assert_eq!(writer.child_config_provenance(scope).await.unwrap(), None);
        assert!(!writer.approval_dispatch_current(approval, &source, &lease).await.unwrap());
    }
    db.set_product_versions("enabled", 1, 1).await;
    assert_eq!(writer.dispatch_child_config_provenance(scope, &lease).await.unwrap(), Some(source.clone()));
    assert!(reader.release_lease(&session, &child, &lease).await.unwrap());
    let replacement = reader.acquire_lease(&session, &child, "replacement").await.unwrap().unwrap().token;
    assert_eq!(writer.dispatch_child_config_provenance(scope, &lease).await.unwrap(), None);
    assert!(!writer.approval_dispatch_current(approval, &source, &lease).await.unwrap());
    assert!(writer.dispatch_child_config_provenance(scope, &replacement).await.unwrap().is_some());
    assert!(writer.approval_dispatch_current(approval, &source, &replacement).await.unwrap());

    // M-11: the child already has a Run when its parent sends another user
    // message. Neither delivery nor recovery may replace that Run identity.
    const FOLLOWUP: &str = "Read the second fixture";
    let resume = ToolDeliveryAction::Resume(ChildResume {
        child_agent_id: child.clone(), title: FOLLOWUP.into(), body: FOLLOWUP.into(),
        update: ChildConfigUpdate { changed: Default::default(), removed: Vec::new(), workspace_fallback: None },
        permission: ChildPermission::Inherit,
    });
    let rows = [fact(RunRowKind::ToolDispatched, "resume-dispatch", json!({
        "call_id":"resume-call", "arguments":{}, "allow_basis":{},
    }))];
    let request = RunCommit {
        product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT,
        run_id: PARENT_RUN, lease: &parent, expected: parent_version, rows: &rows,
    };
    assert!(matches!(writer.commit_run_with_delivery(request, ToolDelivery {
        dispatch_source_key: "resume-dispatch", action: &resume,
    }, RunWriteGuard::unrestricted()).await.unwrap(), RunCommitOutcome::Committed { .. }));
    let due = reader.due_deliveries(reader.delivery_scan_boundary().await.unwrap(), None, 2).await.unwrap();
    let [pending] = due.as_slice() else { panic!("one real follow-up delivery") };
    let claim = reader.claim_delivery(&pending.delivery_id).await.unwrap().unwrap();
    assert!(matches!(reader.apply_delivery(&claim, "delivery-node").await.unwrap(),
        DeliveryEffect::Applied { agent_id, inbox: Some(_), .. } if agent_id == child));
    let intake = reader.intake_step(&session, &child, CHILD_RUN, &replacement).await.unwrap();
    assert_eq!(intake.messages.len(), 1);
    assert_eq!(intake.messages[0]["content"], FOLLOWUP);
    assert_eq!(intake.messages[0]["mid_run"], true);
    let seq = i64::try_from(intake.message_coordinates[0].seq).unwrap();
    let persisted: String = match db {
        FixtureDb::Sqlite(connection) => connection.query_row(
            "SELECT content FROM journal WHERE session_id=?1 AND agent_id=?2 AND seq=?3 AND type='input.received'",
            params![session, child, seq], |row| row.get(0),
        ).unwrap(),
        #[cfg(feature = "database-contract-tests")]
        FixtureDb::Postgres(connection) => sqlx_core::query_scalar::query_scalar(
            "SELECT content FROM journal WHERE session_id=$1 AND agent_id=$2 AND seq=$3 AND type='input.received'",
        ).bind(&session).bind(&child).bind(seq).fetch_one(connection).await.unwrap(),
        #[cfg(feature = "database-contract-tests")]
        FixtureDb::Mysql(connection) => sqlx_core::query_scalar::query_scalar(
            "SELECT content FROM journal WHERE session_id=? AND agent_id=? AND seq=? AND type='input.received'",
        ).bind(&session).bind(&child).bind(seq).fetch_one(connection).await.unwrap(),
    };
    let persisted: Value = serde_json::from_str(&persisted).unwrap();
    assert_eq!(persisted["mid_run"], true);
    assert_eq!(persisted["messages"][0], intake.messages[0]);
    let continued = reader.open_run(&session, &child, "wrong-new-id", &replacement).await.unwrap().unwrap();
    assert_eq!(continued.run_id, CHILD_RUN);
    assert_eq!(continued.snapshot.context.iter().find(|entry| entry["content"] == FOLLOWUP), intake.messages.first());
    let initial = continued.snapshot.context.iter().find(|entry| entry["content"] == "Read the fixture").unwrap();
    assert!(initial.get("mid_run").is_none());
}
