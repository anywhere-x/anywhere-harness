//! The one request fingerprint both Device bindings compute.
//!
//! DV-29 defines the fingerprint as `lowercase_hex(SHA256(UTF8(RFC8785 JCS(projection))))`
//! over the transport projection: the request identity the caller sent, its original
//! validated params, the admission clock sample and the auth identity. The
//! network binding includes the v11 device ID; the private pipe does not. Both
//! call [`Projection::digest`]; neither keeps a copy of the algorithm.
//!
//! This module holds no binding state: it is compiled on every host, so the
//! Local binding can reach it where the HTTP listener is not built.

use serde::Serialize;
use serde_json::{Map, Value, value::RawValue};
use sha2::{Digest, Sha256};

/// The five stable identity keys of `fingerprint_auth_identity`.
///
/// Absent fields become `null` here and only here; product auth/key versions
/// and device credentials never enter the projection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct AuthIdentity<'a> {
    pub(crate) kind: &'static str,
    pub(crate) product_id: Option<&'a str>,
    pub(crate) session_id: Option<&'a str>,
    pub(crate) agent_id: Option<&'a str>,
    pub(crate) authorization_context_id: Option<&'a str>,
}

impl<'a> AuthIdentity<'a> {
    pub(crate) fn agent_session(
        product_id: &'a str,
        session_id: &'a str,
        agent_id: &'a str,
    ) -> Self {
        Self {
            kind: "agent_session",
            product_id: Some(product_id),
            session_id: Some(session_id),
            agent_id: Some(agent_id),
            authorization_context_id: None,
        }
    }

    pub(crate) fn direct_device(
        authorization_context_id: &'a str,
        product_id: Option<&'a str>,
    ) -> Self {
        Self {
            kind: "direct_device",
            product_id,
            session_id: None,
            agent_id: None,
            authorization_context_id: Some(authorization_context_id),
        }
    }
}

/// The DV-29 projection for each binding, in declaration order. RFC 8785
/// canonicalization sorts them by UTF-16 code units, so this order only reads
/// the definition; it is not the byte order on the wire.
#[derive(Serialize)]
pub(crate) struct Projection<'a> {
    pub(crate) protocol_version: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) device_id: Option<&'a str>,
    pub(crate) runtime_instance_id: Option<&'a str>,
    pub(crate) request_id: &'a str,
    pub(crate) operation: &'a str,
    pub(crate) params: &'a Map<String, Value>,
    pub(crate) admission_clock_id: Option<&'a str>,
    pub(crate) admission_sample_id: Option<&'a str>,
    pub(crate) admission_deadline_at: Option<&'a str>,
    pub(crate) auth_identity: AuthIdentity<'a>,
}

impl<'a> Projection<'a> {
    /// Project one original Local stdio request.
    ///
    /// The private binding has no admission-clock producer: DV-31 samples are
    /// HTTP-only. The three clock keys keep their place and serialize as
    /// `null`. Only the network adapter has a device identifier.
    #[cfg_attr(not(any(target_os = "macos", target_os = "linux")), allow(dead_code))]
    pub(crate) fn local(
        protocol_version: u32,
        runtime_instance_id: Option<&'a str>,
        request_id: &'a str,
        operation: &'a str,
        params: &'a Map<String, Value>,
        auth_identity: AuthIdentity<'a>,
    ) -> Self {
        Self {
            protocol_version,
            device_id: None,
            runtime_instance_id,
            request_id,
            operation,
            params,
            admission_clock_id: None,
            admission_sample_id: None,
            admission_deadline_at: None,
            auth_identity,
        }
    }

    /// `lowercase_hex(SHA256(UTF8(RFC8785 JCS(projection))))`.
    pub(crate) fn digest(&self) -> Result<String, serde_json::Error> {
        let bytes = serde_json_canonicalizer::to_vec(self)?;
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }
}

/// Decode the original private `params` with the same number and unique-key
/// rules as the HTTP request body before taking its JCS fingerprint.
#[cfg_attr(not(any(target_os = "macos", target_os = "linux")), allow(dead_code))]
pub(crate) fn strict_params(raw: &RawValue) -> Result<Map<String, Value>, serde_json::Error> {
    match crate::strict_json::decode(raw, crate::strict_json::Numbers::Device)? {
        Value::Object(map) => Ok(map),
        _ => Err(<serde_json::Error as serde::de::Error>::custom(
            "params must be a JSON object",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const FIELDS: [&str; 9] = [
        "protocol_version",
        "runtime_instance_id",
        "request_id",
        "operation",
        "params",
        "admission_clock_id",
        "admission_sample_id",
        "admission_deadline_at",
        "auth_identity",
    ];

    fn params() -> Map<String, Value> {
        json!({
            "root": "/w", "command": "echo hi", "cwd": "/w",
            "timeout_ms": 1000, "max_output_bytes": 64,
            "background_on_budget": false,
            "policy": {"sandbox": "none", "sandbox_paths": []}
        })
        .as_object()
        .cloned()
        .unwrap()
    }

    /// @proves DV-29
    #[test]
    fn private_projection_is_exactly_the_nine_declared_keys() {
        let params = params();
        let projection = Projection::local(
            11,
            Some("rt-a"),
            "req-1",
            "exec",
            &params,
            AuthIdentity::agent_session("prod", "sess", "main"),
        );
        let value = serde_json::to_value(&projection).unwrap();
        // `serde_json`'s default map orders keys, so compare the key set: the
        // projection carries these nine names and no others.
        let mut keys: Vec<&str> = value
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        let mut expected = FIELDS;
        keys.sort_unstable();
        expected.sort_unstable();
        assert_eq!(keys, expected);
        assert_eq!(
            value["auth_identity"],
            json!({"kind": "agent_session", "product_id": "prod", "session_id": "sess",
                   "agent_id": "main", "authorization_context_id": null})
        );
        assert_eq!(value["auth_identity"].as_object().unwrap().len(), 5);
    }

    /// A private binding request carries no admission clock, so the three
    /// clock keys are present and `null` rather than absent or invented.
    ///
    /// @proves DV-29
    #[test]
    fn private_projection_keeps_the_clock_keys_null() {
        let params = params();
        let projection = Projection::local(
            11,
            Some("rt-b"),
            "req-2",
            "exec",
            &params,
            AuthIdentity::direct_device("ctx-b", None),
        );
        let value = serde_json::to_value(&projection).unwrap();
        for key in [
            "admission_clock_id",
            "admission_sample_id",
            "admission_deadline_at",
        ] {
            assert!(
                value.as_object().unwrap().contains_key(key),
                "{key} is missing"
            );
            assert_eq!(value[key], Value::Null, "{key} is not null");
        }
        assert_eq!(
            value["auth_identity"],
            json!({"kind": "direct_device", "product_id": null, "session_id": null,
                   "agent_id": null, "authorization_context_id": "ctx-b"})
        );
        // Independent fixed vector for the nine-key private projection.
        assert_eq!(
            projection.digest().unwrap(),
            "2263b74ca7b55e1e4699ae91e3ca5213841868a8d6fae26252669398500779ef"
        );
    }

    /// The public HTTP projection still includes device identity and clock.
    ///
    /// @proves DV-29
    #[test]
    fn http_projection_pins_its_established_digest() {
        let params = params();
        let projection = Projection {
            protocol_version: 11,
            device_id: Some("dev-a"),
            runtime_instance_id: Some("rt-a"),
            request_id: "req-1",
            operation: "exec",
            params: &params,
            admission_clock_id: Some("clock-a"),
            admission_sample_id: Some("sample-a"),
            admission_deadline_at: Some("2026-05-01T00:00:00Z"),
            auth_identity: AuthIdentity::agent_session("prod", "sess", "main"),
        };
        assert_eq!(
            projection.digest().unwrap(),
            "7e572d20fa5e05356899848ccdae42a64d1dc61d40de81769e360f30a22fa913"
        );
        let canonical = serde_json_canonicalizer::to_vec(&projection).unwrap();
        assert!(std::str::from_utf8(&canonical).unwrap().contains(
            "\"admission_clock_id\":\"clock-a\",\"admission_deadline_at\":\"2026-05-01T00:00:00Z\",\"admission_sample_id\":\"sample-a\""
        ));
    }

    /// Params stay the exact original wire values: no realpath or default is
    /// injected, so a different command is a different fingerprint.
    ///
    /// @proves DV-29
    #[test]
    fn params_are_projected_verbatim() {
        let original = params();
        let mut changed = original.clone();
        changed.insert("command".into(), json!("echo hi "));
        let digest = |params: &Map<String, Value>| {
            Projection::local(
                11,
                Some("rt-b"),
                "req-2",
                "exec",
                params,
                AuthIdentity::direct_device("ctx-b", None),
            )
            .digest()
            .unwrap()
        };
        assert_ne!(digest(&original), digest(&changed));
        assert_eq!(digest(&original), digest(&original.clone()));
    }
}
