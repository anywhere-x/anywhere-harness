//! Shared eligibility and compatibility for cross-session commit groups.

use super::{
    CommitTail, PreparedRow, PreparedRunCommit, RunRowKind,
    projection::{CommitPlan, OpenPointers, plan_commit_with_process_registry},
};
use crate::store::{
    RunVersion, StoreError,
    delivery::{PreparedToolDelivery, ToolDeliveryAction},
};

pub(super) const MAX_MEMBER_BYTES: usize = 24 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CheckpointKind {
    Boundary,
    ToolClose,
    ToolDispatch,
    InboxPark,
    TextTerminal,
    ChildTerminal,
    ChildDispatch,
}

impl CheckpointKind {
    // Only these two shapes share the same lease and receipt protocol while
    // projecting different cards. No dispatch may join its own result.
    pub(crate) fn compatible_with(self, other: Self) -> bool {
        self == other
            || matches!(
                (self, other),
                (Self::ToolDispatch, Self::ToolClose) | (Self::ToolClose, Self::ToolDispatch)
            )
    }

    /// Fold a group member using the session allocation head and its subject's
    /// locked version. Other subjects may have advanced the allocation head.
    pub(crate) fn plan_locked_member<'a>(
        self,
        request: &'a PreparedRunCommit,
        previous: RunVersion,
        journal_head: u64,
        step: u64,
        open: Option<OpenPointers>,
        last_step_end_seq: Option<u64>,
    ) -> Result<CommitPlan<'a>, StoreError> {
        let mut plan = plan_commit_with_process_registry(
            previous,
            journal_head,
            step,
            open,
            last_step_end_seq,
            &request.rows,
            true,
        )?;
        // Checkpoint validation must see projected state changes, including deletions.
        plan.record_tool_state(&request.run_id)?;
        self.validate_plan(request, step, &plan)?;
        Ok(plan)
    }

    // A shape match alone is not enough. Validate the fold against the locked
    // head before sharing writes. A mismatch falls back to the ordinary path.
    fn validate_plan(
        self,
        request: &PreparedRunCommit,
        previous_step: u64,
        plan: &CommitPlan<'_>,
    ) -> Result<(), StoreError> {
        use crate::store::{ReactiveCompaction, compaction::facts::reactive_checkpoint};

        let dispatch = self.dispatches_tool();
        let terminal = self.terminal();
        let model = dispatch || terminal || self == Self::ChildDispatch;
        if dispatch {
            let open = plan.open.as_ref().ok_or(StoreError::RequestConflict)?;
            let [tool] = open.tools.as_slice() else {
                return Err(StoreError::RequestConflict);
            };
            let park = self == Self::InboxPark;
            let waiting = tool.block.as_ref().is_some_and(|block| {
                block.started == plan.version.journal_seq
                    && block.ended.is_none()
                    && block.block.kind
                        == crate::store::blocking::projection::PendingKind::InboxWait
            });
            if tool.dispatched != plan.version.journal_seq.checked_sub(u64::from(park))
                || tool.ended.is_some()
                || tool.block.is_some() != park
                || waiting != park
                || plan.subagent_answer().is_some()
            {
                return Err(StoreError::RequestConflict);
            }
        }
        if !plan.unchecked_calls(request.proposed_call()).is_empty()
            || request.tail() != self.tail()
            || plan.open.is_some() != dispatch
            || plan.terminal.is_some() != terminal
            || Some(plan.step) != previous_step.checked_add(u64::from(model))
            || plan
                .delta
                .tool_state
                .iter()
                .any(|entry| entry.entry.is_none())
            || plan.delta.workspaces.is_some()
            || (self != Self::Boundary && !plan.delta.tool_sources.is_empty())
            || (!model && plan.context_archive_seq()?.is_some())
            || plan.transport_update(&request.run_id)?.into_columns().0 != model
            || plan.rows.iter().any(|row| row.background_process.is_some())
            || reactive_checkpoint(&request.rows, ReactiveCompaction::None)?
        {
            return Err(StoreError::RequestConflict);
        }
        Ok(())
    }

    // Only a Run terminal needs the prior Run card and its rewind coordinate.
    // A delivery or lease release does not change how a tool card folds.
    pub(crate) fn uses_tool_card_group(self) -> bool {
        !self.terminal()
    }

    pub(crate) fn dispatches_tool(self) -> bool {
        matches!(self, Self::ToolDispatch | Self::InboxPark)
    }

    pub(crate) fn tail(self) -> CommitTail {
        match self {
            Self::TextTerminal | Self::ChildTerminal => CommitTail::EndRun,
            Self::InboxPark => CommitTail::Suspend,
            Self::ToolDispatch | Self::ToolClose | Self::Boundary | Self::ChildDispatch => {
                CommitTail::Continue
            }
        }
    }

    pub(crate) fn terminal(self) -> bool {
        self.tail().ends_run()
    }
}

/// Queued payload cost, including a declaration not necessarily in the journal.
/// The same accounting bounds each member and each common Store group.
pub(super) fn member_bytes(
    request: &PreparedRunCommit,
    delivery: Option<&PreparedToolDelivery>,
) -> Option<usize> {
    let mut bytes = request
        .product_id
        .len()
        .saturating_add(request.session_id.len())
        .saturating_add(request.agent_id.len())
        .saturating_add(request.run_id.len());
    for row in &request.rows {
        bytes = bytes
            .saturating_add(row.serialized.len())
            .saturating_add(row.source_key.len());
    }
    if let Some(delivery) = delivery {
        bytes = bytes.saturating_add(serde_json::to_vec(&delivery.action).ok()?.len());
    }
    Some(bytes)
}

/// Classify the prepared write shape and enforce the per-member payload limit.
/// Providers still validate the locked session and decide whether a terminal
/// checkpoint belongs to a child. A typed delivery must match its dispatch.
pub(crate) fn classify(
    request: &PreparedRunCommit,
    delivery: Option<&PreparedToolDelivery>,
) -> Option<CheckpointKind> {
    if request.rows.len() > 5 {
        return None;
    }
    let bytes = member_bytes(request, None)?;
    if bytes > MAX_MEMBER_BYTES {
        return None;
    }
    if let Some(delivery) = delivery {
        let [start, model, dispatch, result, end] = request.rows.as_slice() else {
            return None;
        };
        if !matches!(delivery.action, ToolDeliveryAction::CreateSubagent(_))
            || request.tail().releases_lease()
            || !single_dispatch(start, model, dispatch)
            || dispatch.source_key != delivery.source_key
            || result.kind != RunRowKind::ToolEnded
            || result.content["call_id"] != delivery.call_id
            || result.content["outcome"] != "completed"
            || end.kind != RunRowKind::StepEnded
            || end.content["outcome"] != "completed"
        {
            return None;
        }
        // The declaration can carry workspace and background data not present
        // in the journal. Bound the queued payload, including that declaration.
        return (member_bytes(request, Some(delivery))? <= MAX_MEMBER_BYTES)
            .then_some(CheckpointKind::ChildDispatch);
    }
    if request.tail() == CommitTail::Suspend {
        let [start, model, dispatch, wait] = request.rows.as_slice() else {
            return None;
        };
        return (single_dispatch(start, model, dispatch)
            && wait.kind == RunRowKind::WaitStarted
            && wait.content["awaiting"] == "inbox"
            && wait.content["call_id"] == dispatch.content["call_id"]
            && wait.content["lease_released"] == true)
            .then_some(CheckpointKind::InboxPark);
    }
    match request.rows.as_slice() {
        [start, ..]
            if request.rows.len() == 4
                && start.kind == RunRowKind::StepStarted
                && request.closes_text_step() =>
        {
            Some(CheckpointKind::TextTerminal)
        }
        [tool, step]
            if tool.kind == RunRowKind::ToolEnded && step.kind == RunRowKind::StepEnded =>
        {
            Some(CheckpointKind::ToolClose)
        }
        [notice] if notice.kind == RunRowKind::BoundaryNotice => Some(CheckpointKind::Boundary),
        [resolved, notice]
            if resolved.kind == RunRowKind::ToolsResolved
                && notice.kind == RunRowKind::BoundaryNotice =>
        {
            Some(CheckpointKind::Boundary)
        }
        [start, model, tool] if single_dispatch(start, model, tool) => {
            Some(CheckpointKind::ToolDispatch)
        }
        _ => None,
    }
}

impl PreparedRunCommit {
    /// A single proposal and its matching dispatch can check the result identity
    /// with the locked agent head. Other shapes use the complete planned list.
    pub(crate) fn proposed_call(&self) -> Option<&str> {
        let [start, model, dispatch, ..] = self.rows.as_slice() else {
            return None;
        };
        single_dispatch(start, model, dispatch)
            .then(|| dispatch.content["call_id"].as_str())
            .flatten()
    }
}

pub(crate) fn single_dispatch(
    start: &PreparedRow,
    model: &PreparedRow,
    tool: &PreparedRow,
) -> bool {
    start.kind == RunRowKind::StepStarted
        && model.kind == RunRowKind::ModelCall
        && model.content["outcome"] == "completed"
        && model.content["message"]["tool_calls"]
            .as_array()
            .is_some_and(|calls| calls.len() == 1)
        && tool.kind == RunRowKind::ToolDispatched
        && model.content["message"]["tool_calls"][0]["id"].is_string()
        && model.content["message"]["tool_calls"][0]["id"] == tool.content["call_id"]
        && tool.content["allow_basis"].is_object()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{ContextCoordinate, ENVIRONMENT_SOURCE, LeaseToken, environment_source_key};
    use serde_json::{Value, json};

    fn row(kind: RunRowKind, content: Value) -> PreparedRow {
        PreparedRow::build(
            kind,
            kind.name().into(),
            content.as_object().unwrap().clone(),
        )
    }

    fn request(rows: Vec<PreparedRow>) -> PreparedRunCommit {
        PreparedRunCommit {
            product_id: "product".into(),
            session_id: "session".into(),
            agent_id: "agent".into(),
            run_id: "run".into(),
            lease: LeaseToken("lease".into()),
            expected: RunVersion {
                revision: 1,
                journal_seq: 1,
            },
            rows,
            release_lease: false,
        }
    }

    fn dispatch() -> PreparedRunCommit {
        request(vec![
            row(RunRowKind::StepStarted, json!({})),
            row(
                RunRowKind::ModelCall,
                json!({
                    "outcome": "completed", "message": {"tool_calls": [{"id": "call"}]},
                }),
            ),
            row(
                RunRowKind::ToolDispatched,
                json!({"call_id": "call", "allow_basis": {}}),
            ),
        ])
    }

    fn boundary(step: u64, state: Value) -> PreparedRunCommit {
        let content = json!({
            "kind": "system_notice",
            "source": ENVIRONMENT_SOURCE,
            "title": "Environment",
            "messages": [{
                "role": "system-reminder",
                "kind": "environment",
                "title": "Environment",
                "content": "fixture",
            }],
            "tool_state_update": {"cursor": state},
        });
        request(vec![PreparedRow::build(
            RunRowKind::BoundaryNotice,
            environment_source_key("run", step),
            content.as_object().unwrap().clone(),
        )])
    }

    // @proves R-06 SV-03
    #[test]
    fn observation_prefetch_is_not_permission_to_publish() {
        let mut tool = dispatch();
        let capture = tool.observation_capture(false).unwrap();
        assert!(tool.direct_observation_candidate(false));
        assert!(tool.observation_capture(true).is_none());
        tool.rows[2] = row(RunRowKind::ToolDispatched, json!({"call_id":"call"}));
        assert_eq!(tool.observation_capture(false), Some(capture));
        assert!(!tool.direct_observation_candidate(false));
        tool.rows
            .push(row(RunRowKind::WaitStarted, json!({"awaiting":"inbox"})));
        assert!(tool.observation_capture(false).is_none());
        assert!(!tool.direct_observation_candidate(false));

        let reply = request(vec![
            row(RunRowKind::StepStarted, json!({})),
            row(
                RunRowKind::ModelCall,
                json!({"outcome":"completed","message":{"tool_calls":[]}}),
            ),
            row(RunRowKind::StepEnded, json!({"outcome":"completed"})),
        ]);
        assert!(reply.observation_capture(false).is_none());
        assert!(reply.direct_observation_candidate(false));
    }

    // @proves R-06 SV-03
    #[test]
    fn observation_capture_requires_a_complete_locked_head() {
        use crate::store::commit::ObservationHead;
        let head = ObservationHead {
            is_child: false,
            has_blocks: false,
            has_previous_completion: false,
            context_used: Some(0),
            context_archive_seq: 0,
        };
        let boundary = boundary(1, json!({})).observation_capture(false).unwrap();
        let tools = dispatch().observation_capture(false).unwrap();
        for capture in [boundary, tools] {
            assert!(capture.complete(head));
            assert!(!capture.complete(ObservationHead {
                is_child: true,
                ..head
            }));
            assert!(!capture.complete(ObservationHead {
                has_blocks: true,
                ..head
            }));
            assert!(!capture.complete(ObservationHead {
                has_previous_completion: true,
                ..head
            }));
            assert!(!capture.complete(ObservationHead {
                context_archive_seq: 7,
                ..head
            }));
        }
        let unmetered = ObservationHead {
            context_used: None,
            ..head
        };
        assert!(!boundary.complete(unmetered));
        assert!(tools.complete(unmetered));
        let mut close = request(vec![
            row(RunRowKind::ToolEnded, json!({})),
            row(RunRowKind::StepEnded, json!({"outcome":"completed"})),
            row(RunRowKind::RunEnded, json!({"outcome":"completed"})),
        ]);
        let completed = close.observation_capture(false).unwrap();
        assert!(completed.complete(ObservationHead {
            has_previous_completion: true,
            ..head
        }));
        assert!(!completed.complete(ObservationHead {
            context_archive_seq: 7,
            ..head
        }));
        close.rows[2] = row(RunRowKind::RunEnded, json!({"outcome":"failed"}));
        assert!(close.observation_capture(false).is_none());
    }

    // @proves R-06 SA-04
    #[test]
    fn observation_text_close_and_empty_answer_have_distinct_read_requirements() {
        let mut close = request(vec![
            row(RunRowKind::StepStarted, json!({})),
            row(
                RunRowKind::ModelCall,
                json!({"outcome":"completed","message":{"content":"ok","tool_calls":[]}}),
            ),
            row(RunRowKind::StepEnded, json!({"outcome":"completed"})),
            row(
                RunRowKind::RunEnded,
                json!({"outcome":"completed","stop_reason":{"kind":"model_completed"}}),
            ),
        ]);
        assert!(close.observation_capture(false).is_some());
        assert!(!close.needs_prior_answer());
        close.rows[1] = row(
            RunRowKind::ModelCall,
            json!({"outcome":"completed","message":{"content":"","tool_calls":[]}}),
        );
        assert!(close.observation_capture(false).is_none());
        assert!(!close.needs_prior_answer());
        close.rows[1] = row(RunRowKind::ModelCall, json!({"outcome":"failed"}));
        assert!(close.needs_prior_answer());
        assert!(!dispatch().needs_prior_answer());
    }

    #[test]
    fn locked_member_uses_session_allocation_head_and_records_one_state_put() {
        let step = 2;
        let value = json!({"offset": 5});
        let request = boundary(step, value.clone());
        let kind = classify(&request, None).unwrap();
        assert_eq!(kind, CheckpointKind::Boundary);
        let previous = request.expected;
        let plan = kind
            .plan_locked_member(&request, previous, 7, step, None, Some(1))
            .unwrap();

        assert_eq!(plan.rows[0].seq, 8);
        assert_eq!(plan.version.journal_seq, 8);
        assert_eq!(plan.delta.first_seq.get(), 8);
        assert_eq!(
            plan.delta.batch_range(previous, plan.version, 1),
            Some(8..=8)
        );
        assert_eq!(
            plan.delta.message_coordinates,
            [ContextCoordinate { seq: 8, idx: 0 }]
        );
        let [change] = plan.delta.tool_state.as_slice() else {
            panic!("one state update must produce exactly one delta entry");
        };
        assert_eq!(change.key, "cursor");
        let entry = change.entry.as_ref().unwrap();
        assert_eq!(entry.value, value);
        assert_eq!(entry.updated_run, request.run_id);
        assert_eq!(entry.updated_step, step);
    }

    #[test]
    fn locked_member_rejects_a_state_deletion_after_recording_it() {
        let step = 2;
        let request = boundary(step, Value::Null);
        let kind = classify(&request, None).unwrap();
        let previous = request.expected;
        let mut plan = plan_commit_with_process_registry(
            previous,
            7,
            step,
            None,
            Some(1),
            &request.rows,
            true,
        )
        .unwrap();
        // The unrecorded plan passes the checkpoint gate. The deletion only
        // becomes visible to that gate after the tool state is recorded.
        assert!(kind.validate_plan(&request, step, &plan).is_ok());
        plan.record_tool_state(&request.run_id).unwrap();
        let [change] = plan.delta.tool_state.as_slice() else {
            panic!("one state deletion must produce exactly one delta entry");
        };
        assert_eq!(change.key, "cursor");
        assert!(change.entry.is_none());
        assert!(matches!(
            kind.validate_plan(&request, step, &plan),
            Err(StoreError::RequestConflict),
        ));
        assert!(matches!(
            kind.plan_locked_member(&request, previous, 7, step, None, Some(1)),
            Err(StoreError::RequestConflict),
        ));
    }

    #[test]
    fn tool_dispatch_requires_one_matching_call_and_an_allow_basis() {
        let mut request = dispatch();
        assert_eq!(request.proposed_call(), Some("call"));
        assert_eq!(classify(&request, None), Some(CheckpointKind::ToolDispatch));

        request.rows[2] = row(
            RunRowKind::ToolDispatched,
            json!({"call_id": "other", "allow_basis": {}}),
        );
        assert_eq!(classify(&request, None), None);
        assert_eq!(request.proposed_call(), None);
        request.rows[2] = row(RunRowKind::ToolDispatched, json!({"call_id": "call"}));
        assert_eq!(classify(&request, None), None);
        request.rows[2] = dispatch().rows.pop().unwrap();
        request.rows[1] = row(
            RunRowKind::ModelCall,
            json!({
                "outcome": "completed", "message": {"tool_calls": [{"id": "call"}, {"id": "other"}]},
            }),
        );
        assert_eq!(classify(&request, None), None);
        assert_eq!(request.proposed_call(), None);
    }

    #[test]
    fn commit_tail_distinguishes_a_wait_from_a_declared_suspension_and_a_terminal() {
        let mut wait = dispatch();
        wait.rows.push(row(
            RunRowKind::WaitStarted,
            json!({"call_id":"call","awaiting":"inbox"}),
        ));
        let original = wait.rows.last().unwrap().digest.clone();
        assert_eq!(wait.tail(), CommitTail::Continue);
        assert_eq!(wait.tail().lease_sample(3.0), Some(3.0));
        assert_eq!(wait.retired_hook_run(), None);
        assert_eq!(classify(&wait, None), None);

        let parked = wait.releasing_lease().unwrap();
        assert_ne!(parked.rows.last().unwrap().digest, original);
        assert_eq!(parked.tail(), CommitTail::Suspend);
        assert_eq!(parked.tail().lease_sample(3.0), None);
        assert_eq!(parked.retired_hook_run(), None);
        assert_eq!(classify(&parked, None), Some(CheckpointKind::InboxPark));
        assert_eq!(CheckpointKind::InboxPark.tail(), parked.tail());

        for outcome in ["completed", "failed", "interrupted"] {
            let end = request(vec![row(RunRowKind::RunEnded, json!({"outcome":outcome}))]);
            assert_eq!(end.tail(), CommitTail::EndRun);
            assert_eq!(end.tail().lease_sample(3.0), None);
            assert_eq!(end.retired_hook_run(), Some("run"));
            assert_eq!(CheckpointKind::TextTerminal.tail(), end.tail());
            assert_eq!(CheckpointKind::ChildTerminal.tail(), end.tail());
        }
    }

    #[test]
    fn tool_close_requires_the_result_and_step_end_without_lease_release() {
        let mut request = request(vec![
            row(
                RunRowKind::ToolEnded,
                json!({"call_id": "call", "outcome": "failed"}),
            ),
            row(RunRowKind::StepEnded, json!({"outcome": "failed"})),
        ]);
        assert_eq!(classify(&request, None), Some(CheckpointKind::ToolClose));
        request.release_lease = true;
        assert_eq!(classify(&request, None), None);
        request.release_lease = false;
        request.rows.pop();
        assert_eq!(classify(&request, None), None);
    }

    #[test]
    fn only_dispatch_and_close_can_mix_checkpoint_kinds() {
        use CheckpointKind::*;
        let kinds = [
            Boundary,
            ToolClose,
            ToolDispatch,
            InboxPark,
            TextTerminal,
            ChildTerminal,
            ChildDispatch,
        ];
        for left in kinds {
            for right in kinds {
                let expected = left == right
                    || [left, right].contains(&ToolClose) && [left, right].contains(&ToolDispatch);
                assert_eq!(
                    left.compatible_with(right),
                    expected,
                    "{left:?} with {right:?}"
                );
                if expected {
                    assert_eq!(left.tail(), right.tail());
                }
            }
        }
    }

    #[test]
    fn checkpoint_member_budget_includes_serialized_payload_and_identity() {
        let mut request = dispatch();
        let fixed_bytes = request.product_id.len()
            + request.session_id.len()
            + request.agent_id.len()
            + request.run_id.len()
            + request
                .rows
                .iter()
                .map(|row| row.serialized.len() + row.source_key.len())
                .sum::<usize>();
        request
            .run_id
            .push_str(&"x".repeat(MAX_MEMBER_BYTES - fixed_bytes));
        assert_eq!(classify(&request, None), Some(CheckpointKind::ToolDispatch));
        request.rows[0] = row(RunRowKind::StepStarted, json!({"extra": "x"}));
        assert_eq!(classify(&request, None), None);
    }
}
