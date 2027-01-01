use serde_json::json;

use super::*;
use crate::store::observe::{
    AgentSnapshot, AgentStatus, AgentSummary, InboxItem, InboxSnapshot, SubagentRow,
    SubagentsSnapshot,
};

#[test]
fn a_direct_interval_requires_a_stable_directory_and_no_pending_children() {
    let head = CommitHead {
        owner_enabled: true, main: true, suspended: false,
        rev: 7, agent_rev: 7, inbox_rev: 5,
        last_child_change: Some(5), pending_children: false,
    };
    assert!(head.direct_plan(5, 7).unwrap().agent);
    assert!(!CommitHead { last_child_change: None, agent_rev: 5, ..head }
        .direct_plan(5, 7).unwrap().agent);
    for stale in [
        CommitHead { last_child_change: Some(6), ..head },
        CommitHead { last_child_change: Some(-1), ..head },
        CommitHead { pending_children: true, ..head },
        CommitHead { inbox_rev: 6, ..head },
        CommitHead { inbox_rev: -1, ..head },
        CommitHead { agent_rev: 8, ..head },
        CommitHead { rev: 8, ..head },
        CommitHead { main: false, ..head },
        CommitHead { suspended: true, ..head },
        CommitHead { owner_enabled: false, ..head },
    ] {
        assert!(stale.direct_plan(5, 7).is_none());
    }
}

fn scope() -> DocsScope {
    DocsScope::new(
        ObserveTarget {
            session_id: "session",
            agent_id: "m",
        },
        "product",
    )
}

fn snapshot(
    rev: i64,
    agent_rev: i64,
    inbox_rev: i64,
    entries: Vec<TimelineEntry>,
) -> TimelineChanges {
    TimelineChanges {
        main_agent_id: "m".into(),
        session_metadata: None,
        rev,
        timeline_reset_rev: 0,
        agent: AgentSnapshot {
            model_metrics: Default::default(),
            agent_id: "m".into(),
            last_activity_at: Some(10.0),
            summary: AgentSummary {
                rev: agent_rev,
                status: AgentStatus::Running,
                run_id: Some("run".into()),
                suspended: false,
                last_title: Some("Fixture".into()),
                last_outcome: None,
                started_at: Some(10.0),
                finished_at: None,
                last_completed: None,
                metadata: Some(Map::new()),
            },
            step: 1,
            tool_call_ids: vec![],
            tool_sources: Vec::new(),
            inherited_subagents: Vec::new(),
            config_request_id: None,
            model: None,
            permission: None,
            workspace: None,
            context_usage: None,
        },
        inbox: InboxSnapshot {
            rev: inbox_rev,
            items: Vec::<InboxItem>::new(),
        },
        subagents: SubagentsSnapshot::fold("m", [], None, rev).unwrap(),
        external_waits: Default::default(),
        entries,
    }
}

/// The same fixture with a registered child per listed index, so a batch can carry
/// the SV-10 document. The children's own `agent_rev` counters are left far from
/// the parent's revision on purpose: the directory is versioned by the parent's
/// revision and must not depend on them.
fn with_children(mut snapshot: TimelineChanges, children: &[i64]) -> TimelineChanges {
    snapshot.subagents = SubagentsSnapshot::fold(
        "m",
        children.iter().map(|index| SubagentRow {
            agent_id: format!("child-{index}"),
            definition_name: Some("reader".into()),
            agent_name: None,
            label: None,
            parent_call_id: Some(format!("call-{index}")),
            status: AgentStatus::Running,
            run_id: Some(format!("run-{index}")),
            last_title: Some("Fixture task".into()),
            last_outcome: None,
            suspended: false,
            started_at: Some(10.0),
            finished_at: None,
            dispatch_run: None,
            first_round_started_at: None,
            first_round_finished_at: None,
            last_reason: None,
            result_preview: String::new(),
            agent_rev: 3 + index,
            change_rev: snapshot.rev,
        }),
        None,
        snapshot.rev,
    )
    .unwrap();
    snapshot
}

fn entry(key: &str, seq: i64, rev: i64, text: &str) -> TimelineEntry {
    let kind = TimelineKind::ModelContent;
    TimelineEntry {
        agent_id: "m".into(),
        coordinate: super::super::TimelineCoordinate { seq, idx: 0 },
        entry_key: key.into(),
        last_seq: seq + rev,
        rev,
        run_id: Some("run".into()),
        step: Some(1),
        kind,
        replaces: vec![],
        payload: timeline_fields(kind, json!({"content": text}).as_object().unwrap()),
    }
}

fn batch(from: i64, snapshot: TimelineChanges) -> DocsBatch {
    DocsBatch::from_snapshot(scope(), from, snapshot).unwrap()
}

// @proves V-20
#[test]
fn commit_docs_reject_invalid_coverage_and_oversized_batches_before_decoding() {
    for (from, to, count) in [
        (-1, 1, 1),
        (1, 1, 1),
        (2, 1, 1),
        (0, MAX_DOCS_REVISION + 1, 1),
        (0, 1, MAX_TIMELINE_CHANGES + 1),
    ] {
        assert!(
            CommitDocs::capture(scope(), from, to, count, || panic!("must not decode cards"))
                .is_none()
        );
    }
}

// @proves SV-12 V-20
#[test]
fn commit_docs_require_all_cards_and_no_missing_wait_document() {
    assert!(CommitDocs::capture(scope(), 10, 11, 1, || None).is_none());
    assert!(CommitDocs::capture(scope(), 10, 11, 1, || Some(Vec::new())).is_none());
    let mut wait = entry("wait", 8, 11, "unused");
    wait.kind = TimelineKind::WaitStart;
    wait.payload = timeline_fields(
        wait.kind,
        json!({"wait_request":{"block_id":"block","call_id":"call"}})
            .as_object()
            .unwrap(),
    );
    assert!(CommitDocs::capture(scope(), 10, 11, 1, || Some(vec![wait])).is_none());

    let read = || snapshot(11, 11, 10, vec![entry("answer", 8, 11, "done")]);
    let projected = read();
    let direct = CommitDocs::capture(scope(), 10, 11, 1, || Some(projected.entries))
        .unwrap()
        .finish(Some(projected.agent))
        .unwrap();
    assert_eq!(*direct, batch(10, read()));
}

fn frame(batch: &DocsBatch, safe: i64, authorized_rev: i64) -> Value {
    let DocsDelivery::Send(frame) = batch
        .delivery_after(&scope(), safe, authorized_rev)
        .unwrap()
    else {
        panic!("expected covered changes");
    };
    frame.to_json()
}

// @proves SV-10 SV-12
#[test]
fn directory_only_publication_requires_complete_parent_and_wait_evidence() {
    use crate::store::blocking::projection::{PendingBlock, PendingKind};
    let read = DirectoryRead::bounded("product", "session", "m", 10, 11).unwrap();
    let child = || with_children(snapshot(11, 10, 10, Vec::new()), &[1]).subagents;
    let pending = PendingBlock {
        block_id: "block".into(),
        call_id: "call".into(),
        kind: PendingKind::ExternalWait,
        deadline: None,
    };
    let external = serde_json::to_string(&[&pending]).unwrap();
    let duplicates = serde_json::to_string(&[&pending, &pending]).unwrap();
    for (agent_rev, inbox_rev, blocks) in [
        (11, 10, None),
        (10, 11, None),
        (10, 10, Some(external.as_str())),
    ] {
        let result = read.project(11, agent_rev, inbox_rev, blocks, None, |_, _, _| {
            panic!("incomplete head")
        });
        assert!(result.unwrap().is_none());
    }
    assert!(matches!(
        read.project(11, 10, 10, Some(&duplicates), None, |_, _, _| Ok(child())),
        Err(ObserveError::Store(StoreError::InconsistentState))
    ));
    let selected = read
        .project(11, 10, 10, None, None, |_, _, _| Ok(child()))
        .unwrap()
        .unwrap();
    assert_eq!(
        selected.coverage(),
        DocsCoverage {
            from_rev: 10,
            to_rev: 11
        }
    );
    assert_eq!(
        frame(&selected, 10, 11)["pending"],
        json!({"rev":11,"items":[]})
    );
    assert!(
        read.project(11, 10, 10, None, None, |_, _, _| {
            let mut stale = child();
            stale.items[0].change_rev = 10;
            Ok(stale)
        })
        .is_err()
    );
}

// @proves SV-03 V-19
#[test]
fn inline_context_requires_a_complete_ordered_image() {
    let message = json!({"role": "user", "content": "工具\u{0}\n🧭"}).to_string();
    let summary = json!({"role": "summary-info", "content": "earlier"}).to_string();
    let rows = json!([
        ["second", 4, 1, message], ["summary", 8, 0, summary],
        ["first", 4, 0, message], ["earliest", 2, 0, message]
    ]).to_string();
    let entries = decode_inline_context(Some(&rows)).unwrap().unwrap();
    assert_eq!(entries.iter().map(|entry| entry.key.as_str()).collect::<Vec<_>>(),
        ["summary", "earliest", "first", "second"]);
    assert_eq!(entries[2].message["content"], "工具\u{0}\n🧭");
    assert!(decode_inline_context(None).unwrap().is_none());
    assert!(decode_inline_context(Some("[]")).unwrap().unwrap().is_empty());
    let partial = json!([["first", 4, 0, message], ["second", 4, 1, null]]).to_string();
    assert!(decode_inline_context(Some(&partial)).unwrap().is_none());
    let overflow = vec![("entry", 1, 0, &message); PUBLICATION_CONTEXT_ROWS + 1];
    assert!(decode_inline_context(Some(&serde_json::to_string(&overflow).unwrap())).unwrap().is_none());
}

// @proves SV-03 V-20
#[test]
fn incomplete_publication_material_never_escapes_as_a_complete_page() {
    let request = PublicationRead("product".into(), "session".into(), "m".into(), 10, 11);
    let pending = |suspended| crate::store::observe::external_waits::WaitHead {
        suspended,
        blocks: None,
        pending_children: false,
    };
    let head = || PublicationHead {
        rev: 11,
        agent_rev: 11,
        inbox_rev: 10,
        children_changed: false,
        inbox_count: 0,
        card_count: 0,
        card_bytes: 0,
        needs_archive_directory: false,
        pending: pending(false),
    };
    let mut budget = MAX_DOCS_BATCH_BYTES;
    let agent = || Ok((snapshot(11, 11, 10, Vec::new()).agent, None));
    for data in [
        PublicationHead {
            children_changed: true,
            ..head()
        },
        PublicationHead {
            inbox_count: 1,
            ..head()
        },
    ] {
        assert!(
            PublicationPage::prepare(&request, data, &mut budget, None, || panic!(
                "needs full snapshot"
            ))
            .unwrap()
            .is_none()
        );
    }
    let page = PublicationPage::prepare(&request, head(), &mut budget, None, agent)
        .unwrap()
        .unwrap();
    assert!(
        page.finish(vec![entry("unexpected", 8, 11, "extra")], None)
            .is_err()
    );
    let mut wait = entry("wait", 8, 11, "unused");
    wait.kind = TimelineKind::WaitStart;
    wait.payload = timeline_fields(
        wait.kind,
        json!({"wait_request": {"block_id":"block","call_id":"call"}})
            .as_object()
            .unwrap(),
    );
    let page = PublicationPage::prepare(
        &request,
        PublicationHead {
            card_count: 1,
            pending: pending(true),
            ..head()
        },
        &mut budget,
        None,
        agent,
    )
    .unwrap()
    .unwrap();
    assert!(page.finish(vec![wait], None).unwrap().is_none());
}

// @proves V-20
#[test]
fn overlapping_read_snapshots_fold_to_the_latest_version_per_identity() {
    let first = batch(
        10,
        snapshot(
            12,
            11,
            11,
            vec![entry("a", 5, 11, "first"), entry("b", 8, 12, "unchanged")],
        ),
    );
    let second = batch(
        11,
        snapshot(
            14,
            14,
            11,
            vec![entry("a", 5, 13, "updated"), entry("b", 8, 12, "unchanged")],
        ),
    );
    let folded = first.merge(&second).unwrap();
    assert_eq!(
        folded.coverage(),
        DocsCoverage {
            from_rev: 10,
            to_rev: 14
        }
    );
    let from_ten = frame(&folded, 10, 14);
    let from_twelve = frame(&folded, 12, 15);
    assert_eq!(from_ten["agent"]["rev"], 14);
    assert_eq!(from_ten["inbox"]["rev"], 11);
    assert_eq!(from_ten["timeline"][0]["seq"], 5);
    assert_eq!(from_ten["timeline"][0]["payload"]["content"], "updated");
    assert_eq!(from_ten["timeline"][1]["entry_key"], "b");
    assert_eq!(from_twelve["timeline"].as_array().unwrap().len(), 1);
    assert!(from_twelve.get("inbox").is_none());
    assert!(from_ten.get("live").is_none());
    assert_eq!(
        folded.encode().unwrap(),
        second.merge(&first).unwrap().encode().unwrap()
    );
    assert_eq!(
        folded.encode().unwrap(),
        folded.merge(&folded).unwrap().encode().unwrap()
    );
}

#[test]
fn merges_adjacent_authoritative_receipts_and_detects_version_holes_and_conflicts() {
    let first = batch(10, snapshot(11, 11, 11, vec![entry("a", 5, 11, "first")]));
    let next = batch(11, snapshot(12, 11, 11, vec![entry("b", 8, 12, "second")]));
    let folded = first.merge(&next).unwrap();
    assert_eq!(
        frame(&folded, 10, 14)["timeline"].as_array().unwrap().len(),
        2
    );
    let gap = batch(12, snapshot(13, 11, 11, vec![entry("b", 8, 13, "second")]));
    assert!(matches!(first.merge(&gap), Err(DocsBatchError::Gap)));
    let conflict = batch(
        10,
        snapshot(11, 11, 11, vec![entry("a", 5, 11, "conflicting")]),
    );
    assert!(matches!(
        first.merge(&conflict),
        Err(DocsBatchError::Conflict)
    ));
    let missing = batch(10, snapshot(12, 12, 11, vec![entry("b", 8, 12, "second")]));
    assert!(matches!(
        first.merge(&missing),
        Err(DocsBatchError::Conflict)
    ));
    let moved = batch(11, snapshot(12, 11, 11, vec![entry("a", 9, 12, "moved")]));
    assert!(matches!(first.merge(&moved), Err(DocsBatchError::Conflict)));
    let collision = batch(
        11,
        snapshot(12, 11, 11, vec![entry("b", 5, 12, "collision")]),
    );
    assert!(matches!(
        first.merge(&collision),
        Err(DocsBatchError::Conflict)
    ));
}

#[test]
fn each_delivery_checks_scope_coverage_and_the_authorized_database_revision() {
    let candidate = batch(10, snapshot(11, 11, 11, vec![entry("a", 5, 11, "first")]));
    let foreign = DocsScope::new(
        ObserveTarget {
            session_id: "session",
            agent_id: "m",
        },
        "other",
    );
    assert!(matches!(
        candidate.delivery_after(&foreign, 10, 11),
        Err(DocsBatchError::ScopeMismatch)
    ));
    assert!(matches!(
        candidate.delivery_after(&scope(), 10, 10),
        Err(DocsBatchError::InvalidCoverage)
    ));
    assert!(matches!(
        candidate.delivery_after(&scope(), 9, 11).unwrap(),
        DocsDelivery::NeedsCatchUp
    ));
    assert!(matches!(
        candidate.delivery_after(&scope(), 11, 11).unwrap(),
        DocsDelivery::AlreadyCovered
    ));
    assert!(matches!(
        candidate.delivery_after(&scope(), 10, 11).unwrap(),
        DocsDelivery::Send(_)
    ));
}

#[test]
fn transport_contract_bounds_and_revalidates_the_public_projection() {
    let contract: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../../semantic/specs/05-sdk/contracts/agent-stream.schema.json"
    )))
    .unwrap();
    let limits = &contract["x-committed-docs"];
    assert_eq!(limits["max_revision"], MAX_DOCS_REVISION);
    assert_eq!(limits["max_batch_bytes"], MAX_DOCS_BATCH_BYTES);
    assert_eq!(limits["max_timeline_entries"], MAX_TIMELINE_CHANGES);
    let example = batch(
        10,
        snapshot(11, 11, 11, vec![entry("a", 5, 11, "visible body")]),
    );
    let bytes = example.encode().unwrap();
    let decoded = DocsBatch::decode(&bytes).unwrap();
    assert_eq!(decoded, example);
    assert!(Arc::ptr_eq(&decoded.packet, &decoded.clone().packet));
    assert_eq!(frame(&decoded, 10, 11), frame(&example, 10, 11));
    let public = frame(&decoded, 10, 11);
    let authoritative =
        snapshot(11, 11, 11, vec![entry("a", 5, 11, "visible body")]).into_docs_json();
    for field in ["agent_id", "rev", "timeline", "agent", "inbox"] {
        assert_eq!(public[field], authoritative[field]);
    }
    assert!(public.get("product_id").is_none());
    assert!(public.get("from_rev").is_none());
    let envelope: Value = serde_json::from_slice(&bytes).unwrap();
    let schema = &contract["$defs"]["committedDocsBatch"];
    let names = envelope
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    let required = schema["required"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap())
        .collect::<BTreeSet<_>>();
    assert_eq!(names, required);
    for patch in [
        (vec!["docs", "live"], json!({"rev":0,"items":{}})),
        (
            vec!["docs", "agent", "config"],
            json!({"api_key":"fixture"}),
        ),
        (
            vec!["docs", "agent", "model"],
            json!({"id":null,"name":"m","provider":"openai-chat","base_url":"fixture"}),
        ),
        (vec!["scope", "key_version"], json!(1)),
        (vec!["from_rev"], json!(11)),
        (vec!["to_rev"], json!(MAX_DOCS_REVISION + 1)),
    ] {
        let mut modified = envelope.clone();
        let mut target = &mut modified;
        for key in patch.0 {
            target = &mut target[key];
        }
        *target = patch.1;
        assert!(DocsBatch::decode(&serde_json::to_vec(&modified).unwrap()).is_err());
    }
    let mut modified = envelope.clone();
    modified["docs"]["timeline"][0]["payload"]["result_seq"] = json!(4);
    assert!(DocsBatch::decode(&serde_json::to_vec(&modified).unwrap()).is_err());
    let mut modified = envelope;
    modified["docs"]["timeline"][0]["agent_id"] = json!("other-agent");
    assert!(DocsBatch::decode(&serde_json::to_vec(&modified).unwrap()).is_err());
    assert!(matches!(
        DocsBatch::decode(&vec![0; MAX_DOCS_BATCH_BYTES + 1]),
        Err(DocsBatchError::TooLarge)
    ));
    let no_terminal_change = snapshot(12, 11, 11, vec![entry("a", 5, 11, "visible body")]);
    assert!(DocsBatch::from_snapshot(scope(), 10, no_terminal_change).is_err());
}

#[test]
fn committed_docs_carry_only_the_applied_workspace_fields() {
    let mut snapshot = snapshot(11, 11, 11, vec![]);
    let config = r#"{"workspaces":{"active":"second","list":[
        {"id":"first","path":"/one","device":"first-device","name":"First"},
        {"id":"second","path":"/two","device":"second-device","token":"private-fixture"}
    ]},"devices":{"list":[{"id":"second-device","token":"private-fixture"}]}}"#;
    let fields = super::super::raw_fields(config).unwrap();
    snapshot.agent.workspace = super::super::WorkspaceSummary::from_config(&fields);
    let bytes = batch(10, snapshot).encode().unwrap();
    assert!(
        !std::str::from_utf8(&bytes)
            .unwrap()
            .contains("private-fixture")
    );
    let decoded = DocsBatch::decode(&bytes).unwrap();
    let workspace = json!({
        "id":"second", "cwd":"/two", "cwd_uri":"file://second-device/two", "list":[
            {"id":"first", "cwd":"/one", "device":"first-device", "name":"First",
                "root_uri":"file://first-device/one", "cwd_uri":"file://first-device/one"},
            {"id":"second", "cwd":"/two", "device":"second-device",
                "root_uri":"file://second-device/two", "cwd_uri":"file://second-device/two"},
        ],
    });
    assert_eq!(frame(&decoded, 10, 11)["agent"]["workspace"], workspace);
    let mut session = json!({});
    let DocsDelivery::Send(update) = decoded.delivery_after(&scope(), 10, 11).unwrap() else {
        panic!("expected committed workspace update");
    };
    let update = update.session_update(&mut session);
    assert_eq!(update["snapshot"]["agents"][0]["workspace"], workspace);
    assert!(!update.to_string().contains("private-fixture"));

    let mut envelope: Value = serde_json::from_slice(&bytes).unwrap();
    envelope["docs"]["agent"]["workspace"]["list"][0]["token"] = json!("private-fixture");
    assert!(DocsBatch::decode(&serde_json::to_vec(&envelope).unwrap()).is_err());
}

// @proves SV-03 SV-10 V-20
#[test]
fn rejected_session_frames_do_not_move_the_baseline_or_lose_the_directory() {
    let (mut opening, _) = with_children(snapshot(10, 10, 10, vec![]), &[0]).into_session_update("session");
    for changes in [
        snapshot(11, 11, 10, vec![]),
        with_children(snapshot(11, 11, 10, vec![]), &[1]),
        snapshot(11, 10, 10, vec![entry("reply", 7, 11, "visible reply")]),
    ] {
        let committed = batch(10, changes);
        let DocsDelivery::Send(frame) = committed.delivery_after(&scope(), 10, 11).unwrap() else {
            panic!("expected a committed update");
        };
        let original = opening.clone();
        let mut expected = original.clone();
        let data = frame.session_update(&mut expected);
        assert_eq!(frame.try_session_update(&mut opening, |attempt| {
            assert_eq!(attempt, &data);
            Err::<(), _>("encoding rejected")
        }), Err("encoding rejected"));
        assert_eq!(opening, original);
        let encoded = frame.try_session_update(&mut opening, |attempt| serde_json::to_vec(attempt)).unwrap();
        assert_eq!(encoded, serde_json::to_vec(&data).unwrap());
        assert_eq!(opening, expected);
        opening = original;
    }
}

#[test]
fn session_observation_carries_agent_state_and_replaces_cleared_tool_stage() {
    fn with_inherited(mut changes: TimelineChanges) -> TimelineChanges {
        changes.agent.inherited_subagents = serde_json::from_value(json!([{
            "source_session_id": "origin-session", "agent_id": "child", "name": "reviewer",
            "task_title": "Review the contract"
        }]))
        .unwrap();
        changes
    }

    let mut changes = with_inherited(snapshot(11, 11, 10, vec![]));
    changes.agent.tool_call_ids = vec!["call-1".into()];
    changes.agent.tool_sources = serde_json::from_value(json!([{
        "name": "fixture", "kind": "mcp", "status": "failed",
        "reason": "tool_unavailable", "tool_count": 0,
    }]))
    .unwrap();
    let expected = changes.agent.into_json(false);
    let mut running = with_inherited(snapshot(11, 11, 10, vec![]));
    running.agent.tool_call_ids = vec!["call-1".into()];
    running.agent.tool_sources = serde_json::from_value(expected["tool_sources"].clone()).unwrap();
    let (mut opened, _) = running.into_session_update("session");
    let agent = &opened["agents"][0];
    for field in ["rev", "stage", "tool_sources", "inherited_subagents"] {
        assert_eq!(agent[field], expected[field], "opening field {field}");
    }

    let committed = batch(11, with_inherited(snapshot(12, 12, 11, vec![])));
    let DocsDelivery::Send(frame) = committed.delivery_after(&scope(), 11, 12).unwrap() else {
        panic!("expected a committed agent update");
    };
    let update = frame.session_update(&mut opened);
    let (reopened, _) = with_inherited(snapshot(12, 12, 11, vec![])).into_session_update("session");
    assert_eq!(update["snapshot"], reopened);
    let agent = &reopened["agents"][0];
    assert_eq!(agent["rev"], 12);
    assert_eq!(agent["stage"], Value::Null);
    assert_eq!(agent["tool_sources"], json!([]));
    assert_eq!(
        agent["inherited_subagents"],
        expected["inherited_subagents"]
    );
}

// @proves SV-09 SV-10 SV-12
#[test]
fn session_observation_preserves_the_committed_agent_and_document_versions() {
    fn state(rev: i64, agent_rev: i64, waits_rev: i64, suspended: bool) -> TimelineChanges {
        let mut state = with_children(snapshot(rev, agent_rev, 10, vec![]), &[0]);
        state.agent.summary.suspended = suspended;
        state.external_waits = super::super::external_waits::ExternalWaits::new(waits_rev);
        state
    }

    let (mut opening, _) = state(14, 12, 13, true).into_session_update("session");
    assert_eq!(opening["rev"], 14);
    assert_eq!(opening["agents"][0]["rev"], 12);
    assert_eq!(opening["agents"][0]["suspended"], true);
    assert_eq!(opening["subagents_rev"], 14);
    assert_eq!(opening["pending_blocks"], json!([]));

    let committed = batch(14, state(19, 16, 17, false));
    let DocsDelivery::Send(frame) = committed.delivery_after(&scope(), 14, 19).unwrap() else {
        panic!("expected a committed update");
    };
    let update = frame.session_update(&mut opening);
    let (reopened, _) = state(19, 16, 17, false).into_session_update("session");
    assert_eq!(opening, reopened);
    assert_eq!(update["subagent_changes"]["upsert"], reopened["subagents"]);
    assert_eq!(reopened["rev"], 19);
    assert_eq!(reopened["agents"][0]["rev"], 16);
    assert_eq!(reopened["agents"][0]["suspended"], false);
    assert_eq!(reopened["subagents_rev"], 19);
    assert_eq!(reopened["pending_blocks"], json!([]));

    let child_changed = with_children(state(20, 16, 20, false), &[0, 1]);
    let (reopened, _) = child_changed.into_session_update("session");
    let committed = batch(19, with_children(state(20, 16, 20, false), &[0, 1]));
    let DocsDelivery::Send(frame) = committed.delivery_after(&scope(), 19, 20).unwrap() else {
        panic!("expected a committed child update");
    };
    let update = frame.session_update(&mut opening);
    assert_eq!(opening, reopened);
    assert_eq!(update["subagent_changes"]["upsert"], reopened["subagents"]);
    assert_eq!(reopened["rev"], 20);
    assert_eq!(reopened["agents"][0]["rev"], 16);

    let (mut opening, _) = snapshot(20, 16, 10, vec![]).into_session_update("session");
    let committed = batch(
        20,
        snapshot(21, 16, 10, vec![entry("reply", 7, 21, "visible reply")]),
    );
    let DocsDelivery::Send(frame) = committed.delivery_after(&scope(), 20, 21).unwrap() else {
        panic!("expected a committed timeline update");
    };
    let update = frame.session_update(&mut opening);
    assert_eq!(update["upsert_items"][0]["item_id"], "reply");
    assert!(update.get("snapshot").is_none());
    assert_eq!(opening["rev"], 20);
}

// @scenario inbox-delivery-origin@0cb9bf2cfe6234c6
#[test]
fn committed_inbox_accepts_only_the_declared_origin_for_its_kind() {
    let mut snapshot = snapshot(11, 11, 11, vec![]);
    let origin = json!({
        "process_id":"fixture", "device_id":"device", "call_id":"start/call", "outcome":"lost",
        "reason":"runtime_ended", "stable_device_id":"device", "runtime_instance_id":"retired",
        "started_at":4.0, "finished_at":null,
    });
    snapshot.inbox.items.push(InboxItem {
        arrival: 1,
        received_at: Some(10.0),
        kind: "background_process".into(),
        title: "Fixture".into(),
        content: "Ended".into(),
        request_id: "received-fixture".into(),
        compaction_intent: false,
        origin: Some(origin.clone()),
        metadata: None,
        attachments: vec![],
    });
    let batch = batch(10, snapshot);
    let wire = batch.encode().unwrap();
    let decoded = DocsBatch::decode(&wire).unwrap();
    assert_eq!(
        frame(&decoded, 10, 11)["inbox"]["items"][0]["origin"],
        origin
    );

    let mut envelope: Value = serde_json::from_slice(&wire).unwrap();
    envelope["docs"]["inbox"]["items"][0]["origin"] = json!({"agent_id":"parent"});
    let encode = |envelope: &Value| serde_json::to_vec(envelope).unwrap();
    assert!(DocsBatch::decode(&encode(&envelope)).is_err());
    envelope["docs"]["inbox"]["items"][0]["kind"] = json!("subagent_result");
    assert!(DocsBatch::decode(&encode(&envelope)).is_ok());
    for origin in [
        json!(["parent"]),
        json!({"agent_id":"parent", "token":"unexpected"}),
        json!({"agent_id":{"$secret":{"kid":"unexpected"}}}),
    ] {
        envelope["docs"]["inbox"]["items"][0]["origin"] = origin;
        assert!(DocsBatch::decode(&encode(&envelope)).is_err());
    }
}

// @proves SV-10
// @scenario list-subagents-committed-directory@b95852b368679400
#[test]
fn committed_docs_carry_the_subagent_snapshot_versioned_by_the_parent_revision() {
    // No child: the document is absent from an incremental batch (its rev is 0) and
    // the opening snapshot reports an explicit empty list.
    assert!(
        frame(
            &batch(10, snapshot(11, 11, 11, vec![entry("a", 5, 11, "first")])),
            10,
            11
        )
        .get("subagents")
        .is_none()
    );
    assert_eq!(
        snapshot(11, 11, 11, vec![]).into_docs_json()["subagents"],
        json!({"rev": 0, "items": []})
    );

    // A child exists. The document's rev is the parent's revision the directory was
    // read at, which is the batch endpoint, so it is always inside the batch's
    // coverage. The children's own counters (3 and 4 here) take no part: a parent
    // whose revision has grown far past them still delivers its directory.
    let changed = with_children(
        snapshot(140, 140, 11, vec![entry("a", 5, 120, "first")]),
        &[0, 1],
    );
    let public = frame(&batch(11, changed), 11, 140);
    assert_eq!(public["subagents"]["rev"], 140);
    assert_eq!(public["subagents"]["items"].as_array().unwrap().len(), 2);
    assert_eq!(public["subagents"]["items"][0]["parent_call_id"], "call-0");
    assert_eq!(public["subagents"]["items"][1]["parent_call_id"], "call-1");
    assert_eq!(public["subagents"]["items"][0]["status"], "running");
    // The snapshot path agrees with the published batch on the same document.
    let expected = with_children(snapshot(140, 140, 11, vec![]), &[0, 1]).into_docs_json();
    assert_eq!(public["subagents"], expected["subagents"]);

    // A later batch of the same parent carries the directory again at the new
    // revision. The document is versioned by the parent's revision rather than by a
    // column of its own, so it is not narrowed to the intervals a child changed in
    // (see `SubagentsSnapshot`). A connection at the earlier revision must receive
    // it: this is the frame that carries a child's status change.
    let later = batch(
        11,
        with_children(
            snapshot(160, 160, 11, vec![entry("a", 5, 160, "later")]),
            &[0, 1],
        ),
    );
    let next = frame(&later, 140, 160);
    assert_eq!(next["subagents"]["rev"], 160);
    assert_eq!(next["subagents"]["items"].as_array().unwrap().len(), 2);
    // A connection already at the batch endpoint has covered it: nothing is sent.
    assert!(matches!(
        later.delivery_after(&scope(), 160, 160),
        Ok(DocsDelivery::AlreadyCovered)
    ));

    // A directory that is unchanged between two adjacent batches folds to the
    // later revision without a conflict, whichever side the merge starts from.
    let children = |rev, seq| {
        with_children(
            snapshot(rev, rev, 11, vec![entry("a", 5, seq, "later")]),
            &[0, 1],
        )
    };
    let early = batch(11, children(140, 120));
    let folded = frame(&early.merge(&later).unwrap(), 11, 160);
    assert_eq!(folded["subagents"]["rev"], 160);
    assert_eq!(folded["subagents"]["items"].as_array().unwrap().len(), 2);
    assert_eq!(
        early.merge(&later).unwrap().encode().unwrap(),
        later.merge(&early).unwrap().encode().unwrap()
    );
}

// @proves SV-10
#[test]
fn the_subagent_document_keeps_the_declared_row_shape_and_rejects_other_keys() {
    let contract: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../../semantic/specs/05-sdk/contracts/agent-stream.schema.json"
    )))
    .unwrap();
    let defs = &contract["$defs"];
    assert_eq!(
        defs["committedDocsBatch"]["properties"]["docs"]["properties"]["subagents"]["items"]["$ref"],
        "#/$defs/committedSubagentChange"
    );

    let changed = with_children(
        snapshot(140, 140, 11, vec![entry("a", 5, 120, "first")]),
        &[0],
    );
    let bytes = batch(11, changed).encode().unwrap();
    let decoded = DocsBatch::decode(&bytes).unwrap();
    let item = &frame(&decoded, 11, 140)["subagents"]["items"][0];
    let schema = &defs["committedSubagent"];
    let keys = item
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    let declared = schema["properties"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    let required = schema["required"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap())
        .collect::<BTreeSet<_>>();
    assert_eq!(
        keys, declared,
        "the public row carries exactly the contract keys"
    );
    assert!(
        keys.is_superset(&required),
        "every contract-required key is present"
    );

    let mut envelope: Value = serde_json::from_slice(&bytes).unwrap();
    let encode = |envelope: &Value| serde_json::to_vec(envelope).unwrap();
    let set = |envelope: &Value, pointer: &str, value: Value| {
        let mut modified = envelope.clone();
        // pointer_mut inserts a missing object key, so an undeclared key can be added.
        match modified.pointer_mut(pointer) {
            Some(target) => *target = value,
            None => {
                let (parent, key) = pointer.rsplit_once('/').expect("pointer with a leaf");
                modified
                    .pointer_mut(parent)
                    .expect("parent exists")
                    .as_object_mut()
                    .unwrap()
                    .insert(key.to_owned(), value);
            }
        }
        modified
    };
    for (pointer, value) in [
        ("/docs/subagents/0/item/permission_policy", json!("custom")),
        ("/docs/subagents/0/item/status", json!("paused")),
        ("/docs/subagents/0/item/parent_call_id", json!(null)),
        ("/docs/subagents/0/item/result_preview", json!(null)),
        ("/docs/subagents/0/item/config", json!("private-fixture")),
        // Above the batch endpoint, or negative: outside the batch coverage.
        ("/docs/subagents/0/rev", json!(141)),
        ("/docs/subagents/0/rev", json!(-1)),
        ("/docs/subagents/0/item/label", json!(7)),
    ] {
        assert!(
            DocsBatch::decode(&encode(&set(&envelope, pointer, value))).is_err(),
            "{pointer}"
        );
    }
    // A duplicated child id is a conflicting directory.
    let first = envelope.pointer("/docs/subagents/0").unwrap().clone();
    envelope["docs"]["subagents"] = json!([first.clone(), first]);
    assert!(DocsBatch::decode(&encode(&envelope)).is_err());
    assert!(
        !std::str::from_utf8(&bytes)
            .unwrap()
            .contains("private-fixture")
    );
}

// @proves SV-12
#[test]
fn the_pending_document_keeps_the_declared_item_shape_and_names_its_document_in_the_contract() {
    let contract: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../../semantic/specs/05-sdk/contracts/agent-stream.schema.json"
    )))
    .unwrap();
    let defs = &contract["$defs"];
    let docs = &defs["committedDocsBatch"]["properties"]["docs"]["properties"];
    assert_eq!(docs["external_waits"]["$ref"], "#/$defs/committedPending");
    assert_eq!(
        defs["committedPending"]["properties"]["items"]["items"]["$ref"],
        "#/$defs/committedPendingItem"
    );

    let approval = super::super::Fields::from_iter([
        ("call_id".into(), json!("call-w")),
        ("name".into(), json!("Write")),
        ("title".into(), json!("Write File")),
        ("arguments".into(), json!({"path": "/desk/bbb.txt"})),
        (
            "approval_request".into(),
            json!({
                "block_id": "b-call-w", "call_id": "call-w", "reviewer": "user", "deadline": 1_795_751_271.05,
                "reason": {"source": "path", "decision": "undecided", "disposition": "ask", "reason": "outside the scope"},
            }),
        ),
    ]);
    let wait = super::super::Fields::from_iter([
        ("call_id".into(), json!("call-q")),
        (
            "wait_request".into(),
            json!({
                "block_id": "b-call-q", "call_id": "call-q", "awaiting": "external_result",
                "block": {"kind": "question", "payload": {"questions": []}},
            }),
        ),
    ]);
    let mut changed = snapshot(150, 150, 11, vec![entry("a", 5, 120, "first")]);
    changed.external_waits = super::super::external_waits::ExternalWaits::from_cards(
        150,
        "m",
        Some("run"),
        vec![
            crate::store::blocking::projection::PendingBlock {
                block_id: "b-call-w".into(),
                call_id: "call-w".into(),
                kind: crate::store::blocking::projection::PendingKind::Approval(
                    crate::store::ApprovalReviewer::User,
                ),
                deadline: Some(1_795_751_271.05),
            },
            crate::store::blocking::projection::PendingBlock {
                block_id: "b-call-q".into(),
                call_id: "call-q".into(),
                kind: crate::store::blocking::projection::PendingKind::ExternalWait,
                deadline: None,
            },
        ],
        [
            (0, Some("run".into()), wait),
            (1, Some("run".into()), approval),
        ],
    )
    .unwrap();
    let bytes = batch(11, changed).encode().unwrap();
    let decoded = DocsBatch::decode(&bytes).unwrap();
    let public = frame(&decoded, 11, 150);

    // The wire frame names the document `pending`; the envelope carries it as the typed field.
    assert_eq!(public["pending"]["rev"], 150);
    let items = public["pending"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    let (wait_item, approval_item) = (&items[0], &items[1]);
    assert_eq!(wait_item["kind"], "wait");
    assert_eq!(approval_item["kind"], "approval");

    let item_schema = &defs["committedPendingItem"];
    let declared = item_schema["properties"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    let required = item_schema["required"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap())
        .collect::<BTreeSet<_>>();
    for item in [wait_item, approval_item] {
        let keys = item
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>();
        assert!(
            keys.is_subset(&declared),
            "an item carries only contract keys: {keys:?}"
        );
        assert!(
            keys.is_superset(&required),
            "every contract-required key is present: {keys:?}"
        );
    }
    // The structured request carries exactly the declared shape.
    let request = &approval_item["request"];
    let request_schema = &defs["committedApprovalRequest"];
    let request_keys = request
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    let request_declared = request_schema["properties"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    let request_required = request_schema["required"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap())
        .collect::<BTreeSet<_>>();
    assert_eq!(
        request_keys, request_declared,
        "the request carries exactly the contract keys"
    );
    assert!(request_keys.is_superset(&request_required));
    assert!(
        ["write", "edit", "read", "bash", "bash_escape", "generic"]
            .contains(&request["question"]["kind"].as_str().unwrap())
    );
    assert_eq!(request["escalated"], false);

    // The envelope rejects what the contract forbids: an unknown kind, an item of another agent.
    let mut envelope: Value = serde_json::from_slice(&bytes).unwrap();
    let encode = |envelope: &Value| serde_json::to_vec(envelope).unwrap();
    let original = envelope.clone();
    envelope["docs"]["external_waits"]["items"][1]["kind"] = json!("inbox_wait");
    assert!(
        DocsBatch::decode(&encode(&envelope)).is_err(),
        "an undeclared kind"
    );
    let mut duplicate = original.clone();
    duplicate["docs"]["external_waits"]["items"][1]["block_id"] = json!("b-call-q");
    assert!(
        DocsBatch::decode(&encode(&duplicate)).is_err(),
        "duplicate block identities are invalid"
    );
}
