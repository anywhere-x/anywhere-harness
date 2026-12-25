//! The pending-block snapshot (SV-12): the blocks this agent holds that only the product can end
//! through the answer entry, over the existing tool cards.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::store::{
    ApprovalReviewer, ExternalWaitBlock, StoreError,
    blocking::projection::{PendingBlock, PendingKind},
    valid_identifier,
};

use super::{Fields, SessionStatusAttention, SessionStatusAttentionKind, TimelineEntry};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ExternalWaits {
    pub(super) rev: i64,
    pub(super) items: Vec<ExternalWaitItem>,
}

/// One product-answerable block. The shared identity travels as plain fields; what each kind
/// additionally carries is flattened beside them, so the wire shape stays one flat object.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct ExternalWaitItem {
    agent_id: String,
    block_id: String,
    call_id: String,
    run_id: String,
    deadline: Option<f64>,
    #[serde(flatten)]
    body: Body,
}

/// `wait`: a product tool parked on an answer, carrying the block the tool declared (TL-10).
/// `approval`: a verdict the harness left to a human, carrying the verdict basis and the structured
/// decision request the product renders (the product never assembles it from the arguments).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(super) enum Body {
    Wait {
        block: ExternalWaitBlock,
    },
    Approval {
        reason: Value,
        request: Map<String, Value>,
    },
}

/// The verdict layer's basis, as the approval tools write it: a flat object of scalars. Only these
/// names travel, and only as scalars (see `observe::REASON_KEYS`).
const BASIS_KEYS: &[&str] = &[
    "source",
    "decision",
    "disposition",
    "reason",
    "rule_index",
    "verdict",
    "in_sandbox",
    "code",
    "escalated",
];

impl ExternalWaits {
    pub(crate) fn new(rev: i64) -> Self {
        Self {
            rev,
            items: Vec::new(),
        }
    }

    /// How many product-answerable blocks the snapshot holds: the count the
    /// session status publishes as `pending_block_count`.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    pub(crate) fn add(&mut self, other: Self) {
        self.rev = self.rev.max(other.rev);
        self.items.extend(other.items);
    }

    /// Fold the agent's open blocks with the tool cards they were declared on. Every block the
    /// snapshot selects must find exactly one card, and vice versa: a block without its card, or a
    /// card contradicting its block, is an inconsistent projection rather than a partial snapshot.
    pub(crate) fn from_cards(
        rev: i64,
        agent: &str,
        run: Option<&str>,
        blocks: Vec<PendingBlock>,
        cards: impl IntoIterator<Item = (i64, Option<String>, Fields)>,
    ) -> Result<Self, StoreError> {
        let by_call = blocks
            .iter()
            .filter(|block| selects(block.kind))
            .map(|block| (block.call_id.as_str(), block))
            .collect::<std::collections::BTreeMap<_, _>>();
        let mut items = Vec::with_capacity(by_call.len());
        for (seq, card_run, card) in cards {
            let run = run
                .filter(|run| card_run.as_deref() == Some(*run))
                .ok_or(StoreError::InconsistentState)?;
            let pending = by_call
                .get(
                    card.get("call_id")
                        .and_then(Value::as_str)
                        .ok_or(StoreError::InconsistentState)?,
                )
                .ok_or(StoreError::InconsistentState)?;
            let body = match pending.kind {
                PendingKind::ExternalWait => {
                    let request = card
                        .get("wait_request")
                        .and_then(Value::as_object)
                        .ok_or(StoreError::InconsistentState)?;
                    if request.get("awaiting").and_then(Value::as_str) != Some("external_result")
                        || request.get("block_id").and_then(Value::as_str)
                            != Some(&pending.block_id)
                        || card.contains_key("wait_result")
                    {
                        return Err(StoreError::InconsistentState);
                    }
                    let block = serde_json::from_value(
                        request
                            .get("block")
                            .cloned()
                            .ok_or(StoreError::InconsistentState)?,
                    )
                    .map_err(|_| StoreError::InconsistentState)?;
                    Body::Wait { block }
                }
                PendingKind::Approval(reviewer) => {
                    let request = card
                        .get("approval_request")
                        .and_then(Value::as_object)
                        .ok_or(StoreError::InconsistentState)?;
                    if request.get("block_id").and_then(Value::as_str) != Some(&pending.block_id)
                        || request.get("reviewer").and_then(Value::as_str)
                            != Some(reviewer_name(reviewer))
                        || card.contains_key("approval_result")
                    {
                        return Err(StoreError::InconsistentState);
                    }
                    Body::Approval {
                        reason: basis(request.get("reason")),
                        request: decision_request(&card),
                    }
                }
                // Inbox waits end on their own (A-06) and are never the product's to answer.
                PendingKind::InboxWait => return Err(StoreError::InconsistentState),
            };
            items.push((
                seq,
                ExternalWaitItem {
                    agent_id: agent.to_owned(),
                    block_id: pending.block_id.clone(),
                    call_id: pending.call_id.clone(),
                    run_id: run.to_owned(),
                    deadline: pending.deadline,
                    body,
                },
            ));
        }
        if items.len() != by_call.len() {
            return Err(StoreError::InconsistentState);
        }
        items.sort_unstable_by_key(|item| item.0);
        let result = Self {
            rev,
            items: items.into_iter().map(|(_, item)| item).collect(),
        };
        result
            .valid()
            .then_some(result)
            .ok_or(StoreError::InconsistentState)
    }

    /// The `waits` view of the status endpoint: the tool waits with their answer coordinate spelled
    /// out. A human approval is not a tool wait and is not listed here.
    pub(super) fn waits_json(&self) -> Value {
        let mut value = serde_json::to_value(self).expect("typed external waits");
        if let Some(items) = value.get_mut("items").and_then(Value::as_array_mut) {
            items.retain(|item| item.get("kind").and_then(Value::as_str) == Some("wait"));
            for item in items {
                item["awaiting"] = Value::String("external_result".into());
                item["reviewer"] = Value::Null;
            }
        }
        value
    }

    pub(super) fn session_status_attention(
        &self,
    ) -> impl Iterator<Item = SessionStatusAttention> + '_ {
        self.items.iter().filter_map(|item| {
            let kind = match &item.body {
                Body::Approval { .. } => SessionStatusAttentionKind::Approval,
                Body::Wait { block } if block.kind == "question" => {
                    SessionStatusAttentionKind::Question
                }
                Body::Wait { .. } => return None,
            };
            Some(SessionStatusAttention {
                agent_id: item.agent_id.clone(),
                block_id: item.block_id.clone(),
                kind,
            })
        })
    }

    // The provider scopes child waits by parent, product and session in the
    // read transaction. The transport also checks their shape and uniqueness.
    pub(super) fn valid_for_publication(&self) -> bool {
        let mut blocks = std::collections::HashSet::new();
        self.valid()
            && self
                .items
                .iter()
                .all(|item| blocks.insert(item.block_id.as_str()))
    }

    fn valid(&self) -> bool {
        self.rev >= 0
            && self.items.iter().all(|item| {
                [&item.agent_id, &item.block_id, &item.call_id, &item.run_id]
                    .into_iter()
                    .all(|id| valid_identifier(id))
                    && item
                        .deadline
                        .is_none_or(|deadline| deadline.is_finite() && deadline >= 0.0)
                    && match &item.body {
                        Body::Wait { block } => !block.kind.trim().is_empty(),
                        Body::Approval { reason, request } => {
                            reason.is_object()
                                && request.get("tool").and_then(Value::as_object).is_some_and(
                                    |tool| {
                                        tool.get("name")
                                            .and_then(Value::as_str)
                                            .is_some_and(|name| !name.is_empty())
                                    },
                                )
                        }
                    }
            })
    }
}

/// Bound the optional pending projection in an authorized agent head. The
/// separate suspension bit distinguishes an absent list from an oversized one.
pub(crate) const INLINE_BLOCK_BYTES: usize = 8192;

/// SV-12. An inbox wait or AI review suspends execution but cannot be answered
/// by the product. Only a complete, valid list can rule out all answerable
/// blocks. A child probe is independent of the agent's own pending projection.
pub(crate) struct WaitReads {
    pub(crate) agent: PendingRead,
    pub(crate) children: bool,
}

pub(crate) enum PendingRead {
    Empty,
    Inline(Vec<PendingBlock>),
    Fetch,
}

impl PendingRead {
    pub(crate) fn without_projection(suspended: bool) -> Self {
        if suspended { Self::Fetch } else { Self::Empty }
    }
}

/// Keep the bounded fields from this snapshot, not a decision from an
/// earlier read. Decode only if the interval needs a pending document.
pub(crate) struct WaitHead {
    pub(crate) suspended: bool,
    pub(crate) blocks: Option<String>,
    pub(crate) pending_children: bool,
}

impl WaitHead {
    pub(crate) fn plan(self) -> Result<WaitReads, StoreError> {
        let agent = match (self.suspended, self.blocks.as_deref()) {
            (suspended, None) => PendingRead::without_projection(suspended),
            (false, Some(_)) => return Err(StoreError::InconsistentState),
            (true, Some(raw)) => {
                let blocks = crate::store::blocking::projection::decode_pending(Some(raw))?;
                if blocks.iter().any(|block| selects(block.kind)) {
                    PendingRead::Inline(blocks)
                } else {
                    PendingRead::Empty
                }
            }
        };
        Ok(WaitReads {
            agent,
            children: self.pending_children,
        })
    }
}

impl WaitReads {
    pub(crate) fn needs_details(&self) -> bool {
        self.children || !matches!(self.agent, PendingRead::Empty)
    }
}

/// Whether a block is the product's to end (SV-12): a human approval, or a tool wait on an external
/// answer. An AI-reviewed approval is settled by the reviewer (SV-06) and an inbox wait by the engine.
fn selects(kind: PendingKind) -> bool {
    matches!(
        kind,
        PendingKind::Approval(ApprovalReviewer::User) | PendingKind::ExternalWait
    )
}

fn reviewer_name(reviewer: ApprovalReviewer) -> &'static str {
    match reviewer {
        ApprovalReviewer::User => "user",
        ApprovalReviewer::Ai => "ai",
    }
}

/// The verdict basis as the card carries it: the allowlisted scalars, nothing nested.
fn basis(reason: Option<&Value>) -> Value {
    let Some(Value::Object(reason)) = reason else {
        return Value::Object(Map::new());
    };
    Value::Object(
        reason
            .iter()
            .filter(|(key, value)| {
                BASIS_KEYS.contains(&key.as_str())
                    && !matches!(value, Value::Object(_) | Value::Array(_))
            })
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
    )
}

/// The structured decision request (SV-12): what to decide and why, phrased from the engine's own
/// facts. `tool` repeats the call's public identity so the product never joins the timeline by
/// `call_id`. The closed `question.kind` names the tool family, and a command that leaves the sandbox
/// asks as `bash_escape` — a heavier decision, so the question itself says so (SV-12 `escalated`).
/// The closed `basis.code` names the axis the verdict layer decided on, read from the basis the tools
/// wrote: the engine's own `code` when it names the sandbox escape, a rule hit `rule_ask`, a path
/// compared against the declared scopes `outside_workspace`, an external tool source `external_operation`,
/// and anything else `unknown` (the product
/// then falls back to the engine's own sentences, so the two sides can ship separately).
fn decision_request(card: &Fields) -> Map<String, Value> {
    let string = |key: &str| card.get(key).and_then(Value::as_str).map(str::to_owned);
    let name = string("name").unwrap_or_default();
    let title = string("title").unwrap_or_else(|| name.clone());
    let arguments = card
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));
    let argument = |keys: &[&str]| {
        keys.iter().find_map(|key| {
            card.get("arguments")
                .and_then(|args| args.get(*key))
                .and_then(Value::as_str)
        })
    };
    let verdict = card
        .get("approval_request")
        .and_then(|request| request.get("reason"))
        .and_then(Value::as_object);
    let basis_string = |key: &str| {
        verdict
            .and_then(|basis| basis.get(key))
            .and_then(Value::as_str)
    };
    let reads = matches!(
        name.to_ascii_lowercase().as_str(),
        "read" | "list" | "glob" | "grep"
    );
    let command = name.eq_ignore_ascii_case("bash");
    let object = argument(&["path", "file_path"]).map(str::to_owned);
    // A command leaves the sandbox when the tool said so: its own code, or the escape flag.
    let escalated = command
        && (verdict
            .and_then(|basis| basis.get("escalated"))
            .and_then(Value::as_bool)
            == Some(true)
            || basis_string("code") == Some("sandbox_escape"));
    let (question, phrase) = match (command, name.to_ascii_lowercase().as_str()) {
        // The escape reason the model wrote is the intent of the heavier question.
        (true, _) if escalated => (
            "bash_escape",
            argument(&["sandbox_escape_reason", "description", "intent"])
                .map(str::to_owned)
                .map(|intent| ("intent", intent)),
        ),
        (true, _) => (
            "bash",
            argument(&["description", "intent"])
                .map(str::to_owned)
                .map(|intent| ("intent", intent)),
        ),
        (_, "write" | "edit" | "copyfile") => {
            ("write", object.clone().map(|path| ("object", path)))
        }
        _ => ("generic", Some(("title", title.clone()))),
    };
    let mut params = Map::new();
    if let Some((key, value)) =
        phrase.filter(|(_, value): &(&str, String)| !value.trim().is_empty())
    {
        params.insert(key.into(), Value::String(value));
    }
    let code = match basis_string("code") {
        Some("sandbox_escape") => "sandbox_escape",
        _ => match basis_string("source") {
            Some("rule") => "rule_ask",
            Some("path") => "outside_workspace",
            Some("tool_source") => "external_operation",
            _ => "unknown",
        },
    };
    let mut basis_params = Map::new();
    if let Some(path) = &object {
        basis_params.insert("path".into(), Value::String(path.clone()));
    }
    basis_params.insert(
        "axis".into(),
        Value::String(if reads { "read" } else { "write" }.into()),
    );
    if let Some(index) = verdict
        .and_then(|basis| basis.get("rule_index"))
        .filter(|index| index.is_number())
    {
        basis_params.insert("rule_index".into(), index.clone());
    }
    let object = object.unwrap_or_default();
    let intent = params
        .get("intent")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    Map::from_iter([
        (
            "tool".into(),
            serde_json::json!({"name": name, "title": title, "arguments": arguments}),
        ),
        (
            "question".into(),
            serde_json::json!({"kind": question, "params": params}),
        ),
        (
            "basis".into(),
            serde_json::json!({"code": code, "params": basis_params}),
        ),
        (
            "question_text".into(),
            Value::String(match question {
                "write" => format!("Allow writing to {object}?"),
                "bash" => "Allow running this command?".to_owned(),
                // The escape is named in the question itself: it is the heavier decision.
                "bash_escape" if intent.is_empty() => {
                    "Allow running this command outside the sandbox?".to_owned()
                }
                "bash_escape" => format!("Allow running outside the sandbox: {intent}?"),
                _ => format!("Allow {title}?"),
            }),
        ),
        (
            "why_text".into(),
            Value::String(basis_string("reason").unwrap_or_default().to_owned()),
        ),
        ("escalated".into(), Value::Bool(escalated)),
    ])
}

/// Whether this batch of timeline entries moved a pending block: a wait or an approval started or
/// ended. The pending snapshot is versioned by the agent revision, and these are the entries whose
/// transactions raise it for that reason (SV-12).
pub(crate) fn changed(entries: &[TimelineEntry]) -> bool {
    entries.iter().any(|entry| {
        [
            "wait_request",
            "wait_result",
            "approval_request",
            "approval_result",
        ]
        .iter()
        .any(|key| entry.payload.0.contains_key(*key))
    })
}

/// The tool cards the selected blocks were declared on.
pub(crate) fn external_keys(blocks: &[PendingBlock]) -> Vec<String> {
    blocks
        .iter()
        .filter(|block| selects(block.kind))
        .map(|block| format!("tool:{}", block.call_id))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const RUN: &str = "r-run";

    fn block(call: &str, kind: PendingKind) -> PendingBlock {
        PendingBlock {
            block_id: format!("b-{call}"),
            call_id: call.into(),
            kind,
            deadline: Some(1_795_751_271.05),
        }
    }

    // @proves SV-12
    #[test]
    fn pending_read_elision_requires_complete_evidence_for_each_scope() {
        let plan = |suspended, blocks: Option<&str>, pending_children| {
            WaitHead {
                suspended,
                blocks: blocks.map(str::to_owned),
                pending_children,
            }
            .plan()
        };
        let inbox = block("mail", PendingKind::InboxWait);
        let ai = block("review", PendingKind::Approval(ApprovalReviewer::Ai));
        let internal = serde_json::to_string(&[&inbox, &ai]).unwrap();
        assert!(!plan(true, Some(&internal), false).unwrap().needs_details());
        let child = plan(true, Some(&internal), true).unwrap();
        assert!(
            child.children && matches!(child.agent, PendingRead::Empty) && child.needs_details()
        );
        assert!(matches!(
            plan(true, None, false).unwrap().agent,
            PendingRead::Fetch
        ));
        for kind in [
            PendingKind::ExternalWait,
            PendingKind::Approval(ApprovalReviewer::User),
        ] {
            let mixed = serde_json::to_string(&[&inbox, &block("product", kind)]).unwrap();
            assert!(matches!(
                plan(true, Some(&mixed), false).unwrap().agent,
                PendingRead::Inline(_)
            ));
        }
        let invalid = serde_json::to_string(&[&inbox, &inbox]).unwrap();
        assert!(plan(true, Some(&invalid), false).is_err());
        assert!(plan(false, Some(&internal), false).is_err());
    }

    fn approval_card(call: &str, reviewer: &str, reason: Value) -> Fields {
        Map::from_iter([
            ("call_id".into(), Value::String(call.into())),
            ("name".into(), Value::String("Write".into())),
            ("title".into(), Value::String("Write File".into())),
            (
                "arguments".into(),
                serde_json::json!({"path": "/desk/bbb.txt", "content": "bbb"}),
            ),
            (
                "approval_request".into(),
                serde_json::json!({
                    "block_id": format!("b-{call}"), "call_id": call, "reviewer": reviewer,
                    "deadline": 1_795_751_271.05, "reason": reason,
                }),
            ),
        ])
    }

    fn wait_card(call: &str) -> Fields {
        Map::from_iter([
            ("call_id".into(), Value::String(call.into())),
            (
                "wait_request".into(),
                serde_json::json!({
                    "block_id": format!("b-{call}"), "call_id": call, "awaiting": "external_result",
                    "block": {"kind": "question", "payload": {"questions": []}},
                }),
            ),
        ])
    }

    fn fold(blocks: Vec<PendingBlock>, cards: Vec<(&str, Fields)>) -> ExternalWaits {
        ExternalWaits::from_cards(
            19,
            "m",
            Some(RUN),
            blocks,
            cards.into_iter().enumerate().map(|(index, (call, card))| {
                (index as i64, Some(RUN.to_owned()), {
                    let _ = call;
                    card
                })
            }),
        )
        .unwrap()
    }

    // @proves SV-12
    #[test]
    fn a_human_approval_enters_the_pending_snapshot_with_its_basis_and_request() {
        let waits = fold(
            vec![block(
                "call-w",
                PendingKind::Approval(ApprovalReviewer::User),
            )],
            vec![(
                "call-w",
                approval_card(
                    "call-w",
                    "user",
                    serde_json::json!({
                        "source": "path", "decision": "undecided", "disposition": "ask",
                        "reason": "A permission rule requires human approval.", "config": {"private": 1},
                    }),
                ),
            )],
        );
        assert_eq!(waits.items.len(), 1);
        let item = &waits.items[0];
        assert_eq!(item.kind_name(), "approval");
        assert_eq!(item.block_id, "b-call-w");
        assert_eq!(item.call_id, "call-w");
        assert_eq!(item.run_id, RUN);
        assert_eq!(item.deadline, Some(1_795_751_271.05));
        let Body::Approval { reason, request } = &item.body else {
            panic!("an approval item")
        };
        assert_eq!(
            reason,
            &serde_json::json!({"source": "path", "decision": "undecided", "disposition": "ask",
                "reason": "A permission rule requires human approval."})
        );
        assert_eq!(
            request["tool"],
            serde_json::json!({"name": "Write", "title": "Write File",
                "arguments": {"path": "/desk/bbb.txt", "content": "bbb"}})
        );
        assert_eq!(
            request["question"],
            serde_json::json!({"kind": "write", "params": {"object": "/desk/bbb.txt"}})
        );
        assert_eq!(request["basis"]["code"], "outside_workspace");
        assert_eq!(request["basis"]["params"]["path"], "/desk/bbb.txt");
        assert_eq!(request["basis"]["params"]["axis"], "write");
        assert_eq!(request["question_text"], "Allow writing to /desk/bbb.txt?");
        assert_eq!(
            request["why_text"],
            "A permission rule requires human approval."
        );
        assert_eq!(request["escalated"], false);
        assert!(!serde_json::to_string(&waits).unwrap().contains("private"));
    }

    // @proves SV-12
    #[test]
    fn an_ai_reviewed_approval_is_not_the_product_s_to_answer() {
        // The provider only reads the cards `external_keys` selects, so an AI-reviewed approval never
        // reaches the fold; with nothing selected the snapshot is empty while the agent stays suspended.
        let blocks = vec![block(
            "call-ai",
            PendingKind::Approval(ApprovalReviewer::Ai),
        )];
        assert!(external_keys(&blocks).is_empty());
        let waits = ExternalWaits::from_cards(19, "m", Some(RUN), blocks, []).unwrap();
        assert!(
            waits.items.is_empty(),
            "an AI-reviewed approval must not enter pending"
        );
    }

    // @proves SV-12
    #[test]
    fn an_open_block_is_the_authority_over_what_its_card_claims() {
        // A card saying "user" cannot promote a block the engine opened as AI-reviewed: the fold
        // only ever sees the selected blocks, and a selected block rejects a card of another reviewer.
        assert!(
            ExternalWaits::from_cards(
                19,
                "m",
                Some(RUN),
                vec![block(
                    "call-w",
                    PendingKind::Approval(ApprovalReviewer::User)
                )],
                [(
                    0,
                    Some(RUN.to_owned()),
                    approval_card("call-w", "ai", serde_json::json!({}))
                )],
            )
            .is_err()
        );
    }

    // @proves SV-12
    #[test]
    fn a_tool_wait_keeps_its_declared_block_and_shape() {
        let waits = fold(
            vec![block("call-q", PendingKind::ExternalWait)],
            vec![("call-q", wait_card("call-q"))],
        );
        assert_eq!(
            serde_json::to_value(&waits).unwrap()["items"][0],
            serde_json::json!({
                "agent_id": "m", "block_id": "b-call-q", "call_id": "call-q", "run_id": RUN,
                "deadline": 1_795_751_271.05, "kind": "wait",
                "block": {"kind": "question", "payload": {"questions": []}},
            })
        );
        assert_eq!(
            waits.waits_json()["items"][0]["awaiting"],
            "external_result"
        );
    }

    // @proves SV-12
    #[test]
    fn the_status_view_lists_tool_waits_only() {
        let waits = fold(
            vec![
                block("call-q", PendingKind::ExternalWait),
                block("call-w", PendingKind::Approval(ApprovalReviewer::User)),
            ],
            vec![
                ("call-q", wait_card("call-q")),
                (
                    "call-w",
                    approval_card("call-w", "user", serde_json::json!({"source": "path"})),
                ),
            ],
        );
        let status = waits.waits_json();
        assert_eq!(status["items"].as_array().unwrap().len(), 1);
        assert_eq!(status["items"][0]["kind"], "wait");
        assert_eq!(
            serde_json::to_value(&waits).unwrap()["items"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
    }

    // @proves SV-12
    #[test]
    fn items_follow_their_start_order() {
        // Declared late in the list but started first: the card's sequence, not the block list, orders.
        let waits = fold(
            vec![
                block("call-late", PendingKind::Approval(ApprovalReviewer::User)),
                block("call-early", PendingKind::ExternalWait),
            ],
            vec![
                ("call-early", wait_card("call-early")),
                (
                    "call-late",
                    approval_card("call-late", "user", serde_json::json!({})),
                ),
            ],
        );
        assert_eq!(
            waits
                .items
                .iter()
                .map(|item| item.call_id.as_str())
                .collect::<Vec<_>>(),
            ["call-early", "call-late"]
        );
    }

    #[test]
    fn a_block_whose_card_contradicts_it_is_an_inconsistent_projection() {
        let mut card = approval_card("call-w", "user", serde_json::json!({}));
        card.insert(
            "approval_result".into(),
            serde_json::json!({"outcome": "approved"}),
        );
        assert!(
            ExternalWaits::from_cards(
                19,
                "m",
                Some(RUN),
                vec![block(
                    "call-w",
                    PendingKind::Approval(ApprovalReviewer::User)
                )],
                [(0, Some(RUN.to_owned()), card)],
            )
            .is_err()
        );
        // A reviewer mismatch between the open block and its card is the same contradiction.
        assert!(
            ExternalWaits::from_cards(
                19,
                "m",
                Some(RUN),
                vec![block(
                    "call-w",
                    PendingKind::Approval(ApprovalReviewer::User)
                )],
                [(
                    0,
                    Some(RUN.to_owned()),
                    approval_card("call-w", "ai", serde_json::json!({}))
                )],
            )
            .is_err()
        );
        // A selected block whose card did not arrive in this read is not silently dropped.
        assert!(
            ExternalWaits::from_cards(
                19,
                "m",
                Some(RUN),
                vec![block(
                    "call-w",
                    PendingKind::Approval(ApprovalReviewer::User)
                )],
                [],
            )
            .is_err()
        );
    }

    #[test]
    fn a_card_of_another_run_is_not_folded_into_this_one() {
        assert!(
            ExternalWaits::from_cards(
                19,
                "m",
                Some("r-other"),
                vec![block(
                    "call-w",
                    PendingKind::Approval(ApprovalReviewer::User)
                )],
                [(
                    0,
                    Some(RUN.to_owned()),
                    approval_card("call-w", "user", serde_json::json!({}))
                )],
            )
            .is_err()
        );
    }

    // @proves SV-12
    #[test]
    fn starting_or_ending_a_wait_or_an_approval_moves_the_pending_snapshot() {
        let entry = |payload: serde_json::Value| TimelineEntry {
            agent_id: "m".into(),
            coordinate: super::super::TimelineCoordinate { seq: 1, idx: 0 },
            entry_key: "tool:call".into(),
            last_seq: 1,
            rev: 1,
            run_id: Some(RUN.into()),
            step: Some(1),
            kind: super::super::TimelineKind::ApprovalStart,
            replaces: vec![],
            payload: super::super::PublicFields(payload.as_object().unwrap().clone()),
        };
        let started = entry(
            serde_json::json!({"approval_request": {"block_id": "b-call", "reviewer": "user"}}),
        );
        let ended = entry(
            serde_json::json!({"approval_result": {"block_id": "b-call", "outcome": "approved"}}),
        );
        assert!(
            changed(&[started]),
            "an approval start raises the pending revision"
        );
        assert!(
            changed(&[ended]),
            "an approval end raises the pending revision"
        );
        assert!(changed(&[entry(
            serde_json::json!({"wait_request": {"awaiting": "external_result"}})
        )]));
        assert!(changed(&[entry(
            serde_json::json!({"wait_result": {"outcome": "resolved"}})
        )]));
        assert!(
            !changed(&[entry(serde_json::json!({"outcome": "completed"}))]),
            "an ordinary tool end does not"
        );
        assert!(!changed(&[]));
    }

    // @proves SV-12
    #[test]
    fn the_selected_cards_are_the_human_approvals_and_tool_waits() {
        let keys = external_keys(&[
            block("call-w", PendingKind::Approval(ApprovalReviewer::User)),
            block("call-ai", PendingKind::Approval(ApprovalReviewer::Ai)),
            block("call-q", PendingKind::ExternalWait),
            block("call-inbox", PendingKind::InboxWait),
        ]);
        assert_eq!(keys, ["tool:call-w", "tool:call-q"]);
    }

    #[test]
    fn a_command_approval_phrases_its_intent_and_the_basis_names_its_axis() {
        let card = |name: &str, reason: serde_json::Value| {
            Map::from_iter([
                ("call_id".into(), Value::String("call-b".into())),
                ("name".into(), Value::String(name.into())),
                ("title".into(), Value::String("Run Command".into())),
                (
                    "arguments".into(),
                    serde_json::json!({"command": "ls", "intent": "list the desk"}),
                ),
                (
                    "approval_request".into(),
                    serde_json::json!({
                        "block_id": "b-call-b", "call_id": "call-b", "reviewer": "user", "deadline": 1.0, "reason": reason,
                    }),
                ),
            ])
        };
        let request = decision_request(&card(
            "Bash",
            serde_json::json!({"source": "path", "reason": "No boundary."}),
        ));
        assert_eq!(
            request["question"],
            serde_json::json!({"kind": "bash", "params": {"intent": "list the desk"}})
        );
        assert_eq!(request["question_text"], "Allow running this command?");
        assert_eq!(request["why_text"], "No boundary.");
        assert_eq!(request["escalated"], false);
        // The closed basis codes cover the axes the approval tools decide on today.
        assert_eq!(request["basis"]["code"], "outside_workspace");
        assert_eq!(
            decision_request(&card(
                "Bash",
                serde_json::json!({"source": "rule", "rule_index": 3})
            ))["basis"]["code"],
            "rule_ask"
        );
        assert_eq!(
            decision_request(&card("Bash", serde_json::json!({"source": "hook"})))["basis"]["code"],
            "unknown"
        );
        let mcp = decision_request(&card(
            "anywhere.create_session",
            serde_json::json!({
                "source": "tool_source",
                "reason": "The external operation requires approval.",
            }),
        ));
        assert_eq!(mcp["basis"]["code"], "external_operation");
        assert_eq!(mcp["why_text"], "The external operation requires approval.");
        // A tool outside the file and command families asks generically, by its engine title.
        let request = decision_request(&card(
            "anywhere.ask_user_question",
            serde_json::json!({"source": "path"}),
        ));
        assert_eq!(
            request["question"],
            serde_json::json!({"kind": "generic", "params": {"title": "Run Command"}})
        );
        assert_eq!(request["question_text"], "Allow Run Command?");
    }

    // @proves SV-12
    #[test]
    fn a_sandbox_escape_asks_as_the_heavier_decision_with_the_models_own_reason() {
        // The basis `ask()` writes for an escape (device_tools/bash.rs): the model's reason travels.
        let card = Map::from_iter([
            ("call_id".into(), Value::String("call-e".into())),
            ("name".into(), Value::String("Bash".into())),
            (
                "title".into(),
                Value::String("install the fixture dependency".into()),
            ),
            (
                "arguments".into(),
                serde_json::json!({
                    "command": "npm install", "intent": "install the fixture dependency",
                    "sandbox_escape_reason": "the package cache lives outside the workspace",
                }),
            ),
            (
                "approval_request".into(),
                serde_json::json!({
                    "block_id": "b-call-e", "call_id": "call-e", "reviewer": "user", "deadline": 1.0,
                    "reason": {
                        "source": "command", "code": "sandbox_escape", "decision": "ask", "disposition": "ask",
                        "reason": "requesting to run outside the sandbox: the package cache lives outside the workspace",
                        "in_sandbox": false, "escalated": true,
                    },
                }),
            ),
        ]);
        let request = decision_request(&card);
        assert_eq!(request["escalated"], true);
        assert_eq!(request["question"]["kind"], "bash_escape");
        assert_eq!(
            request["question"]["params"]["intent"],
            "the package cache lives outside the workspace"
        );
        assert_eq!(
            request["question_text"],
            "Allow running outside the sandbox: the package cache lives outside the workspace?"
        );
        assert_eq!(
            request["why_text"],
            "requesting to run outside the sandbox: the package cache lives outside the workspace"
        );
        assert_eq!(request["basis"]["code"], "sandbox_escape");
        // Without a reason from the model the question still names the escape rather than dropping it.
        let mut bare = card.clone();
        bare.insert(
            "arguments".into(),
            serde_json::json!({"command": "npm install"}),
        );
        bare.insert("approval_request".into(), serde_json::json!({
            "block_id": "b-call-e", "call_id": "call-e", "reviewer": "user", "deadline": 1.0,
            "reason": {"source": "command", "code": "sandbox_escape", "reason": "requesting to run outside the sandbox"},
        }));
        let request = decision_request(&bare);
        assert_eq!(request["escalated"], true);
        assert_eq!(request["question"]["params"], serde_json::json!({}));
        assert_eq!(
            request["question_text"],
            "Allow running this command outside the sandbox?"
        );
        // A file tool is never an escape, whatever its basis says.
        let mut file = card.clone();
        file.insert("name".into(), Value::String("Write".into()));
        file.insert(
            "arguments".into(),
            serde_json::json!({"path": "/desk/bbb.txt"}),
        );
        assert_eq!(decision_request(&file)["escalated"], false);
        assert_eq!(decision_request(&file)["question"]["kind"], "write");
    }

    impl ExternalWaitItem {
        fn kind_name(&self) -> &'static str {
            match self.body {
                Body::Wait { .. } => "wait",
                Body::Approval { .. } => "approval",
            }
        }
    }
}
