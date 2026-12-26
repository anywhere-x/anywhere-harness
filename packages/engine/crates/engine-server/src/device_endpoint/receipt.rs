//! Validate the identity paired to an endpoint response, and the certainty of a write.

use serde::Deserialize;
use serde_json::{Map, Value};

use super::{Failure, Path, Route, wire};

use crate::device_contract::{OPERATIONS, PROTOCOL_VERSION};

/// Both remote transports use the closed capability objects from the device contract.
pub(crate) fn capability_keys_match(facts: &Map<String, Value>) -> bool {
    static CONTRACT: std::sync::LazyLock<Value> = std::sync::LazyLock::new(|| {
        serde_json::from_str(OPERATIONS).expect("the embedded Device operations contract is valid JSON")
    });
    let only_declared = |name: &str, fields: &Map<String, Value>| {
        CONTRACT["$defs"][name]["properties"].as_object()
            .is_some_and(|declared| fields.keys().all(|key| declared.contains_key(key)))
    };
    only_declared("facts", facts)
        && facts.get("sandbox_features").is_none_or(|features| {
            features.as_object().is_some_and(|fields| only_declared("sandbox_features", fields))
        })
}

pub(super) struct ExpectedReply {
    path: Path,
    device_id: String,
    runtime_instance_id: String,
    operation: Option<String>,
    request_id: Option<String>,
}

impl ExpectedReply {
    pub(super) fn new(frame: &wire::Request, route: &Route) -> Self {
        let text = |key| {
            frame
                .body
                .as_ref()
                .and_then(|body| body.get(key))
                .and_then(Value::as_str)
                .map(str::to_owned)
        };
        Self {
            path: frame.path,
            device_id: route.device_id.clone(),
            runtime_instance_id: route.runtime_instance_id.clone(),
            operation: text("operation"),
            request_id: text("request_id"),
        }
    }

    pub(super) fn validate(&self, body: &Map<String, Value>) -> Result<(), Failure> {
        let text = |key| body.get(key).and_then(Value::as_str);
        let write = self.operation.as_deref() == Some("file.write");
        let invalid = || {
            Failure::unknown(if write {
                "RESULT_UNKNOWN"
            } else {
                "DEVICE_PROTOCOL_VIOLATION"
            })
        };
        let paired = || {
            text("device_id") == Some(self.device_id.as_str())
                && text("runtime_instance_id") == Some(self.runtime_instance_id.as_str())
        };
        match self.path {
            Path::Identity => {
                // The identity is three fields: the protocol version and the two ids (DV-26). An
                // answer that also carries a digest of the contract is not the shape this expects.
                if !paired() || body.len() != 3 || body.contains_key("contract_digest") {
                    return Err(invalid());
                }
                self.validate_contract(body)?;
            }
            Path::Operation => {
                if !paired()
                    || self.operation.is_none()
                    || self.request_id.is_none()
                    || text("operation") != self.operation.as_deref()
                    || text("request_id") != self.request_id.as_deref()
                    || !text("request_fingerprint").is_some_and(digest)
                {
                    return Err(invalid());
                }
                let declares_outcome = write || matches!(
                    self.operation.as_deref(), Some("exec" | "terminal.open")
                );
                if declares_outcome && !consistent_outcome(body) {
                    return Err(invalid());
                }
                if self.operation.as_deref() == Some("capabilities")
                    && text("state") == Some("completed")
                {
                    let facts = body
                        .get("result")
                        .and_then(Value::as_object)
                        .ok_or_else(invalid)?;
                    if facts.get("device_id").and_then(Value::as_str)
                        != Some(self.device_id.as_str())
                        || facts.get("runtime_instance_id").and_then(Value::as_str)
                            != Some(self.runtime_instance_id.as_str())
                    {
                        return Err(invalid());
                    }
                    self.validate_contract(facts)?;
                    if !capability_keys_match(facts) {
                        return Err(invalid());
                    }
                }
            }
            Path::Next
                if body.len() == 2
                    && body.get("events").is_some_and(Value::is_array)
                    && body.get("done").is_some_and(Value::is_boolean) =>
            {
                ()
            }
            Path::Close
                if body.len() == 1 && body.get("ok").and_then(Value::as_bool) == Some(true) =>
            {
                ()
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }

    /// Pairing is decided by the protocol version alone (DV-26): the answer must state the
    /// version this Engine speaks, and name no digest of the contract.
    fn validate_contract(&self, value: &Map<String, Value>) -> Result<(), Failure> {
        if value.get("protocol_version").and_then(Value::as_u64) != Some(u64::from(PROTOCOL_VERSION))
            || value.contains_key("contract_digest")
        {
            return Err(Failure::unknown("DEVICE_PROTOCOL_INCOMPATIBLE"));
        }
        Ok(())
    }
}

fn consistent_outcome(body: &Map<String, Value>) -> bool {
    let certainty = match body.get("result_certainty") {
        None => "unknown",
        Some(value) => match value.as_str() {
            Some(value) => value,
            None => return false,
        },
    };
    let error = match body.get("error") {
        None => None,
        Some(error) => {
            let Some(error) = error.as_object().filter(|fields| fields.len() == 2) else {
                return false;
            };
            let Some(code) = error
                .get("code")
                .and_then(Value::as_str)
                .filter(|code| wire::error_code(code))
            else {
                return false;
            };
            if error
                .get("detail")
                .and_then(Value::as_str)
                .is_none_or(|detail| detail.chars().count() > 2048)
            {
                return false;
            }
            Some(code)
        }
    };
    if certainty == "not_executed" && error == Some("RESULT_UNKNOWN") {
        return false;
    }
    let result = body.get("result");
    match body.get("state").and_then(Value::as_str) {
        Some("completed") => {
            certainty == "known" && error.is_none() && result.is_some_and(Value::is_object)
        }
        Some("rejected") => {
            (certainty == "not_executed" || !body.contains_key("result_certainty"))
                && error.is_some()
                && result.is_none()
        }
        Some("failed") => {
            matches!(certainty, "not_executed" | "unknown") && error.is_some() && result.is_none()
        }
        Some("unknown") => certainty == "unknown" && error.is_some() && result.is_none(),
        Some("accepted" | "running" | "cancelled") => certainty == "unknown" && result.is_none(),
        _ => false,
    }
}

fn digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::device_endpoint::{Certainty, DispatchStage};

    fn expected(operation: Option<&str>) -> ExpectedReply {
        ExpectedReply {
            path: if operation.is_some() {
                Path::Operation
            } else {
                Path::Identity
            },
            device_id: "device".into(),
            runtime_instance_id: "runtime".into(),
            operation: operation.map(str::to_owned),
            request_id: operation.map(|_| "request".into()),
        }
    }

    /// The identity answer as a well-formed peer sends it: the protocol version and the two ids.
    fn identity_reply() -> serde_json::Value {
        json!({"device_id":"device","runtime_instance_id":"runtime","protocol_version":PROTOCOL_VERSION})
    }

    // Pairing is decided by the protocol version alone (DV-26): that is what the identity answer is
    // checked against, and a digest of the contract is neither required nor accepted.
    #[test]
    fn discovery_is_paired_by_the_protocol_version_alone() {
        let expected = expected(None);
        expected.validate(identity_reply().as_object().unwrap()).unwrap();

        // Another version is refused, whichever side of this one it lies on.
        let newer = PROTOCOL_VERSION + 1;
        let refused = |reply: &serde_json::Value| {
            expected.validate(reply.as_object().unwrap()).unwrap_err().code
        };
        for version in std::iter::once(u64::from(newer))
            .chain(PROTOCOL_VERSION.checked_sub(1).filter(|version| *version > 0).map(u64::from))
        {
            let mut reply = identity_reply();
            reply["protocol_version"] = json!(version);
            assert_eq!(refused(&reply), "DEVICE_PROTOCOL_INCOMPATIBLE", "protocol {version}");
        }

        // A missing version is not an answer this can pair with.
        let mut reply = identity_reply();
        reply.as_object_mut().unwrap().remove("protocol_version");
        assert_eq!(refused(&reply), "DEVICE_PROTOCOL_VIOLATION");

        // A digest of the contract is a second authority for a decision the version already makes:
        // an answer that carries one is not the shape this expects, whichever value it holds.
        for digest in ["f".repeat(64), String::new()] {
            let mut reply = identity_reply();
            reply["contract_digest"] = json!(digest);
            assert_eq!(refused(&reply), "DEVICE_PROTOCOL_VIOLATION", "digest {digest:?}");
        }
    }

    #[test]
    fn capability_receipts_refuse_keys_outside_the_current_contract() {
        let expected = expected(Some("capabilities"));
        let mut reply = json!({
            "device_id": "device", "runtime_instance_id": "runtime", "request_id": "request",
            "operation": "capabilities", "request_fingerprint": "a".repeat(64), "state": "completed",
            "result": {
                "device_id": "device", "runtime_instance_id": "runtime",
                "protocol_version": PROTOCOL_VERSION,
                "sandbox_features": { "read_deny": false, "write_deny": false,
                    "multiple_write_roots": true, "enforcement": "partial" }
            }
        });
        expected.validate(reply.as_object().unwrap()).unwrap();
        for (object, key) in [
            ("/result", "credential_directories"),
            ("/result/sandbox_features", "credential_read_deny"),
            ("/result/sandbox_features", "credential_write_deny"),
        ] {
            reply.pointer_mut(object).unwrap()[key] = json!(false);
            let err = expected.validate(reply.as_object().unwrap()).unwrap_err();
            assert_eq!(err.code, "DEVICE_PROTOCOL_VIOLATION", "{key}");
            reply.pointer_mut(object).unwrap().as_object_mut().unwrap().remove(key);
        }
    }

    #[test]
    fn contradictory_write_receipts_leave_publication_unknown() {
        let expected = expected(Some("file.write"));
        let mut reply = json!({"device_id":"device","runtime_instance_id":"runtime","request_id":"request","operation":"file.write","request_fingerprint":"a".repeat(64)}).as_object().unwrap().clone();
        for outcome in [
            json!({"state":"completed","result":{},"result_certainty":"unknown"}),
            json!({"state":"completed","result":{},"result_certainty":"known","error":{"code":"FILE_CONFLICT","detail":"conflict"}}),
            json!({"state":"failed","result":{},"result_certainty":"not_executed","error":{"code":"FILE_CONFLICT","detail":"conflict"}}),
            json!({"state":"rejected","result_certainty":"not_executed","error":{"code":"RESULT_UNKNOWN","detail":"unconfirmed"}}),
        ] {
            let mut contradictory = reply.clone();
            contradictory.extend(outcome.as_object().unwrap().clone());
            let error = expected.validate(&contradictory).unwrap_err();
            assert_eq!(error.code, "RESULT_UNKNOWN");
            assert_eq!(error.dispatch_stage, DispatchStage::Sent);
            assert_eq!(error.result_certainty, Certainty::Unknown);
        }
        reply.extend(json!({"state":"failed","result_certainty":"not_executed","error":{"code":"FILE_CONFLICT","detail":"conflict"}}).as_object().unwrap().clone());
        expected.validate(&reply).unwrap();
    }

    // @scenario command-receipt-certainty@d87656115e0ecd4d
    #[test]
    fn contradictory_command_receipts_leave_execution_unknown() {
        for operation in ["exec", "terminal.open"] {
            let expected = expected(Some(operation));
            let mut reply = json!({
                "device_id": "device", "runtime_instance_id": "runtime", "request_id": "request",
                "operation": operation, "request_fingerprint": "a".repeat(64),
                "state": "rejected", "error": {"code": "PERMISSION_DENIED", "detail": "Denied"}
            });
            expected.validate(reply.as_object().unwrap()).unwrap();
            reply["result_certainty"] = json!("not_executed");
            expected.validate(reply.as_object().unwrap()).unwrap();
            reply["result_certainty"] = json!("known");
            let error = expected.validate(reply.as_object().unwrap()).unwrap_err();
            assert_eq!(error.code, "DEVICE_PROTOCOL_VIOLATION", "{operation}");
            assert_eq!(error.dispatch_stage, DispatchStage::Sent);
            assert_eq!(error.result_certainty, Certainty::Unknown);
        }
    }
}
