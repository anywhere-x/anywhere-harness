use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::store::{RunCommitRow, RunRowKind, StoreError, valid_identifier};

use super::{
    ApprovalEnd, ApprovalReviewer, ApprovedAction, BlockEnd, BlockStart, ExternalWaitBlock,
    TIMEOUT_RESULT_MAX_CHARS, WaitEnd, WaitResult, WaitStart, valid_block_id,
};

pub(crate) fn start_key(block_id: &str) -> String {
    format!("block-start:{block_id}")
}

impl BlockStart {
    /// Stable for this call and stage, including a retry after takeover.
    pub fn id(&self, run_id: &str, call_id: &str) -> String {
        let mut digest = Sha256::new();
        for part in [
            "anywhere-engine.block.v1",
            self.kind().name(),
            run_id,
            call_id,
        ] {
            digest.update((part.len() as u64).to_be_bytes());
            digest.update(part);
        }
        let hex = format!("{:x}", digest.finalize());
        format!("b-{}", &hex[..32])
    }

    pub fn row(&self, block_id: &str, call_id: &str) -> Result<RunCommitRow, StoreError> {
        if !valid_block_id(block_id) || !valid_identifier(call_id) {
            return Err(StoreError::InvalidIdentity);
        }
        let mut content = match self {
            Self::Approval {
                action,
                reason,
                reviewer,
                deadline,
            } => {
                if !valid_identifier(&action.name) || !valid_deadline(*deadline) {
                    return Err(StoreError::RequestConflict);
                }
                json!({"action": action, "reason": reason, "reviewer": reviewer, "deadline": deadline})
            }
            Self::Wait(WaitStart::External { block, deadline }) => {
                let valid_sentence = block.timeout_result.as_ref().is_none_or(|text| {
                    deadline.is_some()
                        && !text.trim().is_empty()
                        && text.chars().count() <= TIMEOUT_RESULT_MAX_CHARS
                });
                if block.kind.trim().is_empty()
                    || deadline.is_some_and(|at| !valid_deadline(at))
                    || !valid_sentence
                {
                    return Err(StoreError::RequestConflict);
                }
                let mut value = json!({"awaiting": "external_result", "block": block});
                if let Some(deadline) = deadline {
                    value["deadline"] = json!(deadline);
                }
                value
            }
            Self::Wait(WaitStart::Inbox { deadline }) => {
                if !valid_deadline(*deadline) {
                    return Err(StoreError::RequestConflict);
                }
                json!({"awaiting": "inbox", "deadline": deadline})
            }
        };
        content["block_id"] = json!(block_id);
        content["call_id"] = json!(call_id);
        Ok(make_row(self.kind(), start_key(block_id), content))
    }

    pub(crate) fn kind(&self) -> RunRowKind {
        match self {
            Self::Approval { .. } => RunRowKind::ApprovalStarted,
            Self::Wait(_) => RunRowKind::WaitStarted,
        }
    }

    pub(crate) fn deadline(&self) -> Option<f64> {
        match self {
            Self::Approval { deadline, .. } | Self::Wait(WaitStart::Inbox { deadline }) => {
                Some(*deadline)
            }
            Self::Wait(WaitStart::External { deadline, .. }) => *deadline,
        }
    }
}

impl BlockEnd {
    pub(crate) fn row(&self, block_id: &str, call_id: &str) -> RunCommitRow {
        let mut content =
            json!({"block_id": block_id, "call_id": call_id, "outcome": self.outcome()});
        let kind = match self {
            Self::Approval(answer) => {
                match answer {
                    ApprovalEnd::Approved { reason, review }
                    | ApprovalEnd::Rejected { reason, review } => {
                        if let Some(reason) = reason {
                            content["reason"] = json!(reason);
                        }
                        if let Some(review) = review {
                            content["review"] = json!(review);
                        }
                    }
                    ApprovalEnd::Unavailable { reason } => content["reason"] = json!(reason),
                    ApprovalEnd::TimedOut | ApprovalEnd::Cancelled => {}
                }
                RunRowKind::ApprovalEnded
            }
            Self::Wait(answer) => {
                if let WaitEnd::Resolved(result) = answer {
                    content["result"] = match result {
                        WaitResult::External { content } => json!({"content": content}),
                        WaitResult::Inbox => json!({"awaiting": "inbox"}),
                    };
                }
                RunRowKind::WaitEnded
            }
        };
        make_row(kind, block_id.to_owned(), content)
    }

    pub fn outcome(&self) -> &'static str {
        match self {
            Self::Approval(ApprovalEnd::Approved { .. }) => "approved",
            Self::Approval(ApprovalEnd::Rejected { .. }) => "rejected",
            Self::Approval(ApprovalEnd::Unavailable { .. }) => "unavailable",
            Self::Approval(ApprovalEnd::TimedOut) | Self::Wait(WaitEnd::TimedOut) => "timed_out",
            Self::Approval(ApprovalEnd::Cancelled) | Self::Wait(WaitEnd::Cancelled) => "cancelled",
            Self::Wait(WaitEnd::Resolved(_)) => "resolved",
        }
    }
}

fn make_row(kind: RunRowKind, source_key: String, content: Value) -> RunCommitRow {
    let Value::Object(content) = content else {
        unreachable!("blocking facts are objects")
    };
    RunCommitRow {
        kind,
        source_key,
        content,
    }
}

pub(crate) fn decode_start(
    kind: RunRowKind,
    content: &Value,
) -> Result<(&str, &str, BlockStart), StoreError> {
    let (block_id, call_id) = identities(content)?;
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Approval {
        #[serde(rename = "block_id")]
        _block_id: String,
        #[serde(rename = "call_id")]
        _call_id: String,
        action: ApprovedAction,
        reason: Map<String, Value>,
        reviewer: ApprovalReviewer,
        deadline: f64,
        // CF-30: the row carries no masked copy of the action. `deny_unknown_fields`
        // above refuses a row that still brings `public_output`: the contract has
        // no such field (config.md CF-30 — no journal mirror), and a public copy
        // is made once, at projection, from the original `action`.
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Wait {
        #[serde(rename = "block_id")]
        _block_id: String,
        #[serde(rename = "call_id")]
        _call_id: String,
        awaiting: String,
        lease_released: Option<bool>,
        block: Option<ExternalWaitBlock>,
        deadline: Option<f64>,
    }
    let invalid = StoreError::RequestConflict;
    let start = match kind {
        RunRowKind::ApprovalStarted => {
            let Approval {
                action,
                reason,
                reviewer,
                deadline,
                ..
            } = serde_json::from_value(content.clone()).map_err(|_| StoreError::RequestConflict)?;
            if !valid_identifier(&action.name) || !valid_deadline(deadline) {
                return Err(invalid);
            }
            BlockStart::Approval {
                action,
                reason,
                reviewer,
                deadline,
            }
        }
        RunRowKind::WaitStarted => {
            let wait: Wait =
                serde_json::from_value(content.clone()).map_err(|_| StoreError::RequestConflict)?;
            if content.get("lease_released").is_some()
                && (wait.lease_released != Some(true) || wait.awaiting != "inbox")
            {
                return Err(invalid);
            }
            if wait.deadline.is_some_and(|at| !valid_deadline(at)) {
                return Err(invalid);
            }
            let start = match (wait.awaiting.as_str(), wait.block, wait.deadline) {
                ("external_result", Some(block), deadline) if !block.kind.trim().is_empty() => {
                    WaitStart::External { block, deadline }
                }
                ("inbox", None, Some(deadline)) if content.get("block").is_none() => {
                    WaitStart::Inbox { deadline }
                }
                _ => return Err(invalid),
            };
            BlockStart::Wait(start)
        }
        _ => return Err(invalid),
    };
    Ok((block_id, call_id, start))
}

pub(crate) fn decode_end(
    kind: RunRowKind,
    content: &Value,
) -> Result<(&str, &str, BlockEnd), StoreError> {
    let (block_id, call_id) = identities(content)?;
    let object = content.as_object().ok_or(StoreError::RequestConflict)?;
    let invalid = StoreError::RequestConflict;
    let outcome = content["outcome"]
        .as_str()
        .ok_or(StoreError::RequestConflict)?;
    let end = match kind {
        RunRowKind::ApprovalEnded
            if object.keys().all(|key| {
                matches!(
                    key.as_str(),
                    "block_id" | "call_id" | "outcome" | "reason" | "review"
                )
            }) =>
        {
            let reason = object
                .get("reason")
                .map(|value| {
                    value
                        .as_str()
                        .map(str::to_string)
                        .ok_or(StoreError::RequestConflict)
                })
                .transpose()?;
            let review = object
                .get("review")
                .map(|value| {
                    value
                        .as_object()
                        .cloned()
                        .ok_or(StoreError::RequestConflict)
                })
                .transpose()?;
            let answer = match (outcome, reason, review) {
                ("approved", reason, review) => ApprovalEnd::Approved { reason, review },
                ("rejected", reason, review) => ApprovalEnd::Rejected { reason, review },
                ("timed_out", None, None) => ApprovalEnd::TimedOut,
                ("cancelled", None, None) => ApprovalEnd::Cancelled,
                ("unavailable", Some(reason), None) => ApprovalEnd::Unavailable { reason },
                _ => return Err(invalid),
            };
            BlockEnd::Approval(answer)
        }
        RunRowKind::WaitEnded
            if object.keys().all(|key| {
                matches!(key.as_str(), "block_id" | "call_id" | "outcome" | "result")
            }) =>
        {
            let answer = match (outcome, content.get("result")) {
                ("timed_out", None) => WaitEnd::TimedOut,
                ("cancelled", None) => WaitEnd::Cancelled,
                ("resolved", Some(result)) => {
                    let result = result
                        .as_object()
                        .filter(|result| result.len() == 1)
                        .ok_or(StoreError::RequestConflict)?;
                    let result = match (result.get("content"), result.get("awaiting")) {
                        (Some(Value::String(content)), None) => WaitResult::External {
                            content: content.clone(),
                        },
                        (None, Some(Value::String(awaiting))) if awaiting == "inbox" => {
                            WaitResult::Inbox
                        }
                        _ => return Err(invalid),
                    };
                    WaitEnd::Resolved(result)
                }
                _ => return Err(invalid),
            };
            BlockEnd::Wait(answer)
        }
        _ => return Err(invalid),
    };
    Ok((block_id, call_id, end))
}

fn identities(content: &Value) -> Result<(&str, &str), StoreError> {
    let block_id = content["block_id"]
        .as_str()
        .filter(|id| valid_block_id(id))
        .ok_or(StoreError::RequestConflict)?;
    let call_id = content["call_id"]
        .as_str()
        .filter(|id| valid_identifier(id))
        .ok_or(StoreError::RequestConflict)?;
    Ok((block_id, call_id))
}

pub(super) fn valid_deadline(deadline: f64) -> bool {
    deadline.is_finite() && deadline >= 0.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_facts_round_trip_the_frozen_action_and_distinguish_wait_results() {
        let start = BlockStart::Approval {
            action: serde_json::from_value(json!({
                "name": "Read", "title": "read approved path", "arguments": {"path": "safe"},
                "resolved_file": {"device_id": "right-device", "resolved_path": "/safe"},
                "device_directories": {"right-device": {"workspace": "/"}},
            }))
            .unwrap(),
            reason: Map::from_iter([("verdict".into(), json!("ask"))]),
            reviewer: ApprovalReviewer::User,
            deadline: 42.25,
        };
        let block = start.id("run-one", "call-one");
        let row = start.row(&block, "call-one").unwrap();
        assert_eq!(row.source_key, format!("block-start:{block}"));
        assert_eq!(
            decode_start(row.kind, &Value::Object(row.content)).unwrap(),
            (block.as_str(), "call-one", start)
        );
        for end in [
            BlockEnd::Approval(ApprovalEnd::Rejected {
                reason: Some("中文".into()),
                review: None,
            }),
            BlockEnd::Wait(WaitEnd::Resolved(WaitResult::External {
                content: "".into(),
            })),
            BlockEnd::Wait(WaitEnd::Resolved(WaitResult::Inbox)),
            BlockEnd::Wait(WaitEnd::TimedOut),
        ] {
            let row = end.row(&block, "call-one");
            assert_eq!(row.source_key, block);
            assert_eq!(
                decode_end(row.kind, &Value::Object(row.content)).unwrap(),
                (block.as_str(), "call-one", end)
            );
        }
        assert!(
            decode_end(
                RunRowKind::WaitEnded,
                &json!({"block_id":"b-one", "call_id":"call-one", "outcome":"approved"})
            )
            .is_err()
        );
        assert!(decode_end(RunRowKind::WaitEnded, &json!({"block_id":"b-one", "call_id":"call-one", "outcome":"resolved", "result":{"awaiting":"inbox", "content":"private"}})).is_err());
    }

    /// TL-10 / A-08. The sentence a product declares for the timeout travels inside
    /// `block` on the start row and comes back whole on decode, so a wait closed by
    /// patrol on another node reports the same body. A sentence with no deadline
    /// behind it is refused here as well as at the protocol: the row is the last
    /// place that could persist a field that can never take effect.
    // @proves A-08 TL-10
    #[test]
    fn an_external_wait_row_carries_the_declared_timeout_sentence_and_refuses_one_without_a_deadline() {
        let sentence = "用户在 10 分钟内没有回答，已超时结束。";
        let block = ExternalWaitBlock {
            kind: "question".into(),
            payload: Map::from_iter([("question".into(), json!("Pick one"))]),
            timeout_result: Some(sentence.into()),
        };
        let start = BlockStart::Wait(WaitStart::External { block: block.clone(), deadline: Some(42.25) });
        let id = start.id("run-one", "call-one");
        let row = start.row(&id, "call-one").unwrap();
        // The sentence sits on the row's block, not as a column of its own.
        assert_eq!(row.content["block"]["timeout_result"], sentence);
        assert_eq!(row.content["deadline"], 42.25);
        assert_eq!(
            decode_start(row.kind, &Value::Object(row.content)).unwrap(),
            (id.as_str(), "call-one", start)
        );
        // No sentence declared: nothing is written for it, and the row still decodes.
        let plain = BlockStart::Wait(WaitStart::External {
            block: ExternalWaitBlock { timeout_result: None, ..block.clone() },
            deadline: Some(42.25),
        });
        let plain_row = plain.row(&id, "call-one").unwrap();
        assert!(plain_row.content["block"].get("timeout_result").is_none());
        assert_eq!(decode_start(plain_row.kind, &Value::Object(plain_row.content)).unwrap().2, plain);
        // A sentence with no deadline, a blank one, or one over the bound: refused.
        for bad in [
            BlockStart::Wait(WaitStart::External { block: block.clone(), deadline: None }),
            BlockStart::Wait(WaitStart::External {
                block: ExternalWaitBlock { timeout_result: Some("  ".into()), ..block.clone() },
                deadline: Some(42.25),
            }),
            BlockStart::Wait(WaitStart::External {
                block: ExternalWaitBlock {
                    timeout_result: Some("长".repeat(TIMEOUT_RESULT_MAX_CHARS + 1)),
                    ..block.clone()
                },
                deadline: Some(42.25),
            }),
        ] {
            assert!(matches!(bad.row(&id, "call-one"), Err(StoreError::RequestConflict)));
        }
        // Exactly at the bound is accepted.
        let at_bound = "长".repeat(TIMEOUT_RESULT_MAX_CHARS);
        // The bound counts characters, not encoded bytes: this sentence is
        // three times the bound in bytes and is still one line for the model.
        assert_eq!(at_bound.len(), 3 * TIMEOUT_RESULT_MAX_CHARS);
        BlockStart::Wait(WaitStart::External {
            block: ExternalWaitBlock { timeout_result: Some(at_bound), ..block },
            deadline: Some(42.25),
        })
        .row(&id, "call-one")
        .unwrap();
    }

    /// TL-10. The bound is one number shared by the protocol adapter that reads
    /// the block and the Store that persists it, so a sentence the first admits
    /// is never refused by the second. It is a count of Unicode characters:
    /// 1024 three-byte characters pass, 1025 of any width are refused, and the
    /// refusals are exactly one character past the bound on either side of it.
    // @proves TL-10
    #[test]
    fn the_timeout_sentence_bound_is_counted_in_characters_by_one_shared_number() {
        let id = |sentence: String| {
            let start = BlockStart::Wait(WaitStart::External {
                block: ExternalWaitBlock {
                    kind: "question".into(),
                    payload: Map::new(),
                    timeout_result: Some(sentence),
                },
                deadline: Some(42.25),
            });
            start.row("b-bound", "call-bound").map(|row| row.content["block"]["timeout_result"].clone())
        };
        assert_eq!(TIMEOUT_RESULT_MAX_CHARS, 1024, "the bound is the one the protocol adapter applies");
        // At the bound, in one-, two-, three- and four-byte characters: accepted.
        for character in ["a", "é", "长", "𠀀"] {
            let sentence = character.repeat(TIMEOUT_RESULT_MAX_CHARS);
            assert!(sentence.len() > TIMEOUT_RESULT_MAX_CHARS || character == "a");
            assert_eq!(id(sentence.clone()).unwrap(), json!(sentence), "{character} is measured in characters");
        }
        // One past the bound, in the same widths: refused.
        for character in ["a", "é", "长", "𠀀"] {
            assert!(
                matches!(id(character.repeat(TIMEOUT_RESULT_MAX_CHARS + 1)), Err(StoreError::RequestConflict)),
                "{character}: one character past the bound is refused"
            );
        }
    }

    fn approval_start() -> BlockStart {
        BlockStart::Approval {
            action: serde_json::from_value(json!({
                "name": "Read", "title": "read approved path", "arguments": {"path": "/safe"},
                "resolved_file": {"device_id": "right-device", "resolved_path": "/safe"},
                "device_directories": {"right-device": {"workspace": "/"}},
            }))
            .unwrap(),
            reason: Map::from_iter([("verdict".into(), json!("ask"))]),
            reviewer: ApprovalReviewer::User,
            deadline: 42.25,
        }
    }

    /// CF-30. An approval start row carries its `action` and nothing public
    /// beside it: the contract has no `public_output` journal mirror. A row that
    /// still brings one names a field the contract does not have and is refused
    /// outright — there is no mirror to validate, so there is no validation
    /// path either. The public copy is made once, from the original `action`,
    /// by the projection under the step's own replacer (see
    /// `observe::projection` tests for the masked approval card).
    #[test]
    fn an_approval_start_row_carries_no_public_mirror() {
        let start = approval_start();
        let block = start.id("run-one", "call-one");
        // The row as the Store writes it: the action triple and no mirror.
        let row = start.row(&block, "call-one").unwrap();
        assert!(
            row.content.get("public_output").is_none(),
            "no journal mirror is written"
        );
        assert_eq!(
            decode_start(row.kind, &Value::Object(row.content))
                .unwrap()
                .2,
            start
        );

        // Whatever a caller puts under that key — an object naming the action's
        // own fields, an unknown version, a wrong type, a scalar, a null — is
        // the same unknown field and is refused the same way.
        for bad in [
            json!({"v": 1, "title": "read [redacted] path", "arguments": {"path": "/[redacted]"}}),
            json!({"v": 2, "title": "x"}),
            json!({"v": 1, "id": "call-one"}),
            json!({"v": 1, "content": "text"}),
            json!("v1"),
            json!(null),
        ] {
            let mut row = start.row(&block, "call-one").unwrap();
            row.content.insert("public_output".into(), bad.clone());
            assert!(
                matches!(
                    decode_start(row.kind, &Value::Object(row.content)),
                    Err(StoreError::RequestConflict)
                ),
                "a row with no such contract field must be refused: {bad}"
            );
        }
        // A wait block is the same: it has no action to mirror and no such field.
        let wait = BlockStart::Wait(WaitStart::Inbox { deadline: 10.0 });
        let wait_block = wait.id("run-one", "call-one");
        let mut row = wait.row(&wait_block, "call-one").unwrap();
        row.content.insert("public_output".into(), json!({"v": 1}));
        assert!(matches!(
            decode_start(row.kind, &Value::Object(row.content)),
            Err(StoreError::RequestConflict)
        ));
        // The refusal is about the unknown field, not the action: the same
        // action without it still decodes.
        let again = start.row(&block, "call-one").unwrap();
        assert_eq!(
            decode_start(again.kind, &Value::Object(again.content))
                .unwrap()
                .2,
            start
        );
    }
}
