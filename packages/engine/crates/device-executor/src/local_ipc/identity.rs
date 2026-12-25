//! The request-side parse of `fingerprint_auth_identity`.
//!
//! The HTTP request *produces* this shape from its own validated auth context;
//! it never reads it back off the wire, so the shared `crate::fingerprint`
//! module only serializes it. The private Local frame is the other direction:
//! the producer copies the projection into the request, and the Device reads it
//! here, decoding into owned `String`s and then presenting the shared
//! [`AuthIdentity`] projection.
//!
//! Why owned rather than borrowed: the frame is UTF-8 JSON, so `"\u0070rod"` and
//! `"prod"` are the same identifier. `serde` only lends a `&str` when the string
//! has no escapes at all — for an escaped string it reports `invalid type:
//! string "prod", expected a borrowed string` — so a borrowed field would turn a
//! legal frame into `INVALID_ARGUMENT` purely because of how the producer spelled
//! it. [`RawIdentity`] therefore holds `String`s, and [`OwnedIdentity::view`]
//! hands the shared projection a borrow of those owned values. The fingerprint
//! still goes through the one shared struct and the one shared function.
//!
//! A violation is an invalid frame, not a rejected operation. There is no
//! per-request authorization to report: the peer is the process that started
//! this Device, and current authorization is rechecked by the producer on every
//! operation (DV-28). A wrong identity here only means the frame does not have
//! the agreed shape.

use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

use crate::fingerprint::AuthIdentity;
use crate::local_ipc::valid_id;

/// The five keys of `fingerprint_auth_identity`, with presence distinguished
/// from `null`.
///
/// `Option<Option<T>>` under [`present`] means: absent → `None`, `null` →
/// `Some(None)`, a string → `Some(Some(_))`. The contract requires all five
/// keys, so an absent key is as invalid as a wrongly typed one.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawIdentity {
    kind: Option<String>,
    #[serde(default, deserialize_with = "present")]
    product_id: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    session_id: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    agent_id: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    authorization_context_id: Option<Option<String>>,
}

fn present<'de, D, T>(de: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(de).map(Some)
}

/// A validated identity whose strings are owned. It is a holder, not a second
/// identity type: [`OwnedIdentity::view`] is the only way to read it, and that
/// view is the shared `AuthIdentity`.
///
/// The private channel locates an original execution by this identity: the
/// foreground record is keyed by the projection of the `exec` frame, and
/// `exec.log` / `exec.yield` must present the same projection to reach it.
pub(super) struct OwnedIdentity {
    kind: &'static str,
    product_id: Option<String>,
    session_id: Option<String>,
    agent_id: Option<String>,
    authorization_context_id: Option<String>,
}

// The five-key projection is consumed by the Local command binding, which is a
// POSIX slice of this crate; a Windows build keeps the type for wire agreement.
#[cfg_attr(not(any(target_os = "macos", target_os = "linux")), allow(dead_code))]
impl OwnedIdentity {
    /// The shared five-key projection, borrowing from this holder.
    pub(super) fn view(&self) -> AuthIdentity<'_> {
        AuthIdentity {
            kind: self.kind,
            product_id: self.product_id.as_deref(),
            session_id: self.session_id.as_deref(),
            agent_id: self.agent_id.as_deref(),
            authorization_context_id: self.authorization_context_id.as_deref(),
        }
    }

    /// The foreground subject a live execution is registered under.
    ///
    /// It is a stable function of the five-key projection — the same string on
    /// every frame that carries the same identity, and a different string for
    /// any other context. It is **not** a credential and carries no version
    /// facts: the projection is the whole input, so a rotation that leaves the
    /// five keys unchanged keeps the subject and the fingerprint.
    pub(super) fn subject(&self) -> String {
        // Serializing the shared projection cannot fail: every member is a
        // `&'static str` or an `Option<&str>`.
        serde_json::to_string(&self.view()).unwrap_or_default()
    }

    /// The DV-29 fingerprint of this original Local stdio request.
    ///
    /// The params are decoded with the HTTP binding's own strict rules first
    /// (unique names, finite numbers, safe-integer normalization) so the two
    /// transports canonicalize the same original bytes. The clock keys stay
    /// `null` on this channel; `Projection::local` is the one shared entry.
    ///
    /// `Err` means the original params are not a strict JSON object the shared
    /// canonicalizer accepts: such a frame can never be located again, so the
    /// caller must refuse it rather than serve it without a fingerprint.
    pub(super) fn fingerprint(
        &self,
        protocol_version: u32,
        runtime_instance_id: &str,
        request_id: &str,
        operation: &str,
        params: &RawValue,
    ) -> Result<String, InvalidParams> {
        let params = crate::fingerprint::strict_params(params).map_err(|_| InvalidParams)?;
        crate::fingerprint::Projection::local(
            protocol_version,
            Some(runtime_instance_id),
            request_id,
            operation,
            &params,
            self.view(),
        )
        .digest()
        .map_err(|_| InvalidParams)
    }
}

/// The original params cannot be projected: they are not a strict JSON object
/// the shared canonicalizer accepts. A frame holding them is refused, because a
/// request that cannot be projected can never be located again either.
#[cfg_attr(not(any(target_os = "macos", target_os = "linux")), allow(dead_code))]
pub(super) struct InvalidParams;

impl RawIdentity {
    /// The conditional the contract's `allOf` declares, plus the `id` bound on
    /// every non-null value.
    fn into_identity(self) -> Result<OwnedIdentity, InvalidIdentity> {
        let (Some(product_id), Some(session_id), Some(agent_id), Some(context_id)) = (
            self.product_id,
            self.session_id,
            self.agent_id,
            self.authorization_context_id,
        ) else {
            return Err(InvalidIdentity);
        };
        let kind = self.kind.ok_or(InvalidIdentity)?;
        for value in [&product_id, &session_id, &agent_id, &context_id]
            .into_iter()
            .flatten()
        {
            if !valid_id(value) {
                return Err(InvalidIdentity);
            }
        }
        match kind.as_str() {
            // `agent_session`: the three session facts are ids and the context
            // id is null.
            "agent_session" => {
                if context_id.is_some() {
                    return Err(InvalidIdentity);
                }
                let (Some(product_id), Some(session_id), Some(agent_id)) =
                    (product_id, session_id, agent_id)
                else {
                    return Err(InvalidIdentity);
                };
                Ok(OwnedIdentity {
                    kind: "agent_session",
                    product_id: Some(product_id),
                    session_id: Some(session_id),
                    agent_id: Some(agent_id),
                    authorization_context_id: None,
                })
            }
            // `direct_device`: the session and agent facts are null, the
            // context id is an id, and the product may be null.
            "direct_device" => {
                if session_id.is_some() || agent_id.is_some() {
                    return Err(InvalidIdentity);
                }
                let context_id = context_id.ok_or(InvalidIdentity)?;
                Ok(OwnedIdentity {
                    kind: "direct_device",
                    product_id,
                    session_id: None,
                    agent_id: None,
                    authorization_context_id: Some(context_id),
                })
            }
            _ => Err(InvalidIdentity),
        }
    }
}

#[derive(Debug)]
pub(super) struct InvalidIdentity;

impl std::fmt::Display for InvalidIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid fingerprint_auth_identity")
    }
}

impl std::error::Error for InvalidIdentity {}

/// Read one `auth_identity` member into the owning holder. Any shape the
/// contract does not declare is a deserialization error, which `parse_request`
/// turns into `InvalidFrame`.
impl<'de> Deserialize<'de> for OwnedIdentity {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        RawIdentity::deserialize(de)?
            .into_identity()
            .map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn parse(text: &str) -> Result<OwnedIdentity, serde_json::Error> {
        serde_json::from_str(text)
    }

    fn projection(identity: &OwnedIdentity) -> Value {
        serde_json::to_value(identity.view()).unwrap()
    }

    /// Both declared kinds parse, and the parsed value projects back to the
    /// very five keys the HTTP request copies.
    #[test]
    fn both_declared_kinds_round_trip_as_five_keys() {
        for (wire, expected) in [
            (
                json!({"kind": "agent_session", "product_id": "p", "session_id": "s",
                       "agent_id": "a", "authorization_context_id": null}),
                json!({"kind": "agent_session", "product_id": "p", "session_id": "s",
                       "agent_id": "a", "authorization_context_id": null}),
            ),
            (
                json!({"kind": "direct_device", "product_id": null, "session_id": null,
                       "agent_id": null, "authorization_context_id": "ctx"}),
                json!({"kind": "direct_device", "product_id": null, "session_id": null,
                       "agent_id": null, "authorization_context_id": "ctx"}),
            ),
        ] {
            let identity = parse(&wire.to_string()).unwrap_or_else(|error| panic!("{wire}: {error}"));
            let value = projection(&identity);
            assert_eq!(value, expected);
            assert_eq!(value.as_object().unwrap().len(), 5);
        }
    }

    /// A JSON-escaped identifier is the same identifier. `"\u0070rod"` decodes
    /// to `prod`, and the projection reports `prod`, not the escape text.
    #[test]
    fn escaped_identifiers_decode_to_their_value() {
        let identity = parse(
            r#"{"kind":"agent_s\u0065ssion","product_id":"\u0070rod","session_id":"s\u0065ss","agent_id":"ma\u0069n","authorization_context_id":null}"#,
        )
        .expect("an escaped identifier is legal JSON for the same id");
        assert_eq!(
            projection(&identity),
            json!({"kind": "agent_session", "product_id": "prod", "session_id": "sess",
                   "agent_id": "main", "authorization_context_id": null})
        );
    }

    /// Every shape the contract's `allOf` forbids, plus an absent key, a sixth
    /// key and an unknown kind. Each is a deserialization error, which
    /// `parse_request` reports as an invalid frame.
    #[test]
    fn undeclared_shapes_are_refused() {
        for wire in [
            json!({"kind": "agent_session", "product_id": "p", "session_id": "s",
                   "agent_id": "a", "authorization_context_id": "ctx"}),
            json!({"kind": "agent_session", "product_id": null, "session_id": "s",
                   "agent_id": "a", "authorization_context_id": null}),
            json!({"kind": "direct_device", "product_id": null, "session_id": "s",
                   "agent_id": null, "authorization_context_id": "ctx"}),
            json!({"kind": "direct_device", "product_id": null, "session_id": null,
                   "agent_id": null, "authorization_context_id": null}),
            json!({"kind": "user", "product_id": "p", "session_id": "s",
                   "agent_id": "a", "authorization_context_id": null}),
            json!({"kind": "agent_session", "product_id": "p", "session_id": "s",
                   "agent_id": "a", "authorization_context_id": null,
                   "product_auth_version": 3}),
            json!({"kind": "agent_session", "product_id": "p", "session_id": "s", "agent_id": "a"}),
            json!({"kind": "agent_session", "product_id": "", "session_id": "s",
                   "agent_id": "a", "authorization_context_id": null}),
            json!("agent_session"),
        ] {
            assert!(parse(&wire.to_string()).is_err(), "{wire} was accepted");
        }
        // An escaped *unknown* kind is still unknown: escapes do not widen the
        // shape gate, they only change the spelling of a value.
        assert!(
            parse(
                r#"{"kind":"\u0075ser","product_id":"p","session_id":"s","agent_id":"a","authorization_context_id":null}"#
            )
            .is_err()
        );
    }
}