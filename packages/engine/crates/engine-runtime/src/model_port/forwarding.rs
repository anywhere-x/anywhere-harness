use super::{EffectiveModel, FailureReason, ModelFailure, ModelScope};
use crate::model_http::ResponsesConfig;
use reqwest::header::HeaderValue;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use std::net::IpAddr;
use std::sync::Arc;

const SCOPE_DOMAIN: &[u8] = b"AnywhereHarness/CF-25/scope/v1\0";
const SOURCE_DOMAIN: &[u8] = b"AnywhereHarness/CF-25/source/v1\0";
const MAX_HEADERS: usize = 64;
const MAX_HEADER_BYTES: usize = 8192;
type Headers = Vec<(String, String)>;
type Rules = BTreeMap<String, String>;

/// Trusted AEAD boundary. Authenticate the supplied digest as associated data.
/// `seal_forwarding` returns the engine's `$secret` envelope; neither operation
/// may log the plaintext, scope digest, or envelope contents.
pub trait ForwardingEnvelope: Send + Sync {
    fn has_master_keyring(&self) -> bool;
    fn seal_forwarding(
        &self,
        scope_binding: &[u8; 32],
        plain: &[u8],
    ) -> Result<Value, ForwardingEnvelopeError>;
    fn open_forwarding(
        &self,
        scope_binding: &[u8; 32],
        envelope: &Value,
    ) -> Result<Vec<u8>, ForwardingEnvelopeError>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForwardingEnvelopeError;

/// Only the sealed record is eligible for the private journal (CF-25, PV-07).
pub struct ForwardingRecord {
    source: String,
    run_id: String,
    data: Value,
}

impl fmt::Debug for ForwardingRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ForwardingRecord").finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForwardingRecordError;

impl fmt::Display for ForwardingRecordError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid committed model forwarding record")
    }
}

impl std::error::Error for ForwardingRecordError {}

impl ForwardingRecord {
    /// Move the ciphertext into one `model.call` or retry. Keep it on the private read side.
    pub fn into_value(self) -> Value {
        Value::Object(serde_json::Map::from_iter([
            ("source".into(), Value::String(self.source)),
            ("run_id".into(), Value::String(self.run_id)),
            ("data".into(), self.data),
        ]))
    }

    fn parse(value: Value) -> Result<Self, ForwardingRecordError> {
        let Value::Object(mut fields) = value else {
            return Err(ForwardingRecordError);
        };
        if fields.len() != 3 {
            return Err(ForwardingRecordError);
        }
        let source = take_string(fields.remove("source"))
            .filter(|source| valid_digest(source))
            .ok_or(ForwardingRecordError)?;
        let run_id = take_string(fields.remove("run_id"))
            .filter(|run| !run.trim().is_empty())
            .ok_or(ForwardingRecordError)?;
        let data = fields
            .remove("data")
            .filter(is_envelope)
            .ok_or(ForwardingRecordError)?;
        Ok(Self {
            source,
            run_id,
            data,
        })
    }
}

/// Opaque state for an advancing Run. Keep it only after the matching commit succeeds.
pub struct ForwardingState(State);

enum State {
    Active(ActiveForwarding),
    Committed(ForwardingRecord),
}

impl ForwardingState {
    /// Move the `transport` from the last committed model fact into the recovery seed.
    /// The model policy authenticates scope and validates the values before any HTTP call.
    pub fn from_committed(record: Value) -> Result<Self, ForwardingRecordError> {
        ForwardingRecord::parse(record).map(|record| Self(State::Committed(record)))
    }
}

impl fmt::Debug for ForwardingState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ForwardingState").finish_non_exhaustive()
    }
}

#[derive(Clone, Default)]
pub(super) enum ForwardingMode {
    #[default]
    Disabled,
    Mock(Arc<()>),
    Durable {
        permit: Arc<()>,
        envelope: Arc<dyn ForwardingEnvelope>,
    },
}

impl ForwardingMode {
    pub(super) fn check(&self, scope: &ModelScope, endpoint: &str) -> Result<(), ModelFailure> {
        let invalid = match self {
            Self::Disabled => Some(FailureReason::ForwardingNeedsSealing),
            Self::Durable { envelope, .. } if !envelope.has_master_keyring() => {
                Some(FailureReason::ForwardingNeedsSealing)
            }
            _ if !scope.complete() => Some(FailureReason::InvalidForwardingScope),
            Self::Mock(_) if !mock_loopback(endpoint) => {
                Some(FailureReason::MockForwardingRequiresLoopback)
            }
            _ => None,
        };
        invalid.map_or(Ok(()), |reason| Err(ModelFailure::preparation(reason)))
    }

    fn permit(&self) -> Option<&Arc<()>> {
        match self {
            Self::Disabled => None,
            Self::Mock(permit) | Self::Durable { permit, .. } => Some(permit),
        }
    }
}

#[derive(PartialEq, Eq)]
pub(super) struct Binding {
    // Journal `source` and AEAD associated data use this credential-free digest.
    scope: [u8; 32],
    // Only the authenticated ciphertext carries the digest of the effective
    // endpoint and opened credentials. Re-sealing the same credentials is stable.
    effective: [u8; 32],
}

impl Binding {
    #[cfg(test)]
    pub(super) fn test_pair() -> Self {
        Self { scope: [7; 32], effective: [8; 32] }
    }

    pub(super) fn new(
        scope: &ModelScope,
        model: &EffectiveModel,
        config: &ResponsesConfig,
    ) -> Result<Self, ModelFailure> {
        let mut digest = Sha256::new();
        digest.update(SCOPE_DOMAIN);
        for field in [
            scope.product_id.as_str(),
            &scope.session_id,
            &scope.agent_id,
            &scope.run_id,
            &scope.purpose,
            model.identity().provider.as_str(),
            &config.model,
        ] {
            hash_field(&mut digest, field.as_bytes());
        }
        digest.update((model.rules.len() as u64).to_be_bytes());
        for (source, target) in model.rules.iter() {
            hash_field(&mut digest, source.as_bytes());
            hash_field(&mut digest, target.as_bytes());
        }
        let scope = digest.finalize().into();

        let endpoint = model.identity().provider.endpoint(&config.base_url)?;
        let mut digest = Sha256::new();
        digest.update(SOURCE_DOMAIN);
        digest.update(scope);
        hash_field(&mut digest, endpoint.as_str().as_bytes());
        hash_field(
            &mut digest,
            config.api_key.as_deref().unwrap_or_default().as_bytes(),
        );
        digest.update((config.extra_headers.len() as u64).to_be_bytes());
        for (name, value) in &config.extra_headers {
            hash_field(&mut digest, name.as_bytes());
            hash_field(&mut digest, value.as_bytes());
        }
        Ok(Self {
            scope,
            effective: digest.finalize().into(),
        })
    }
}

pub(super) struct ActiveForwarding {
    permit: Arc<()>,
    binding: Binding,
    headers: Headers,
}

impl ActiveForwarding {
    pub(super) fn start(
        mode: &ForwardingMode,
        scope: &ModelScope,
        binding: Binding,
        rules: &Rules,
        previous: Option<&ForwardingState>,
    ) -> Result<Self, ModelFailure> {
        let permit = mode
            .permit()
            .ok_or_else(|| ModelFailure::preparation(FailureReason::ForwardingNeedsSealing))?;
        let headers = match previous.map(|previous| &previous.0) {
            Some(State::Active(active))
                if Arc::ptr_eq(permit, &active.permit) && active.binding == binding =>
            {
                active.headers.clone()
            }
            Some(State::Committed(record))
                if let ForwardingMode::Durable { envelope, .. } = mode
                    && record.run_id == scope.run_id
                    && record.source == hex(&binding.scope) =>
            {
                open_record(envelope.as_ref(), &binding, &record.data, rules)
                    .map_err(|_| ModelFailure::preparation(FailureReason::ForwardingOpen))?
            }
            _ => Vec::new(),
        };
        Ok(Self {
            permit: permit.clone(),
            binding,
            headers,
        })
    }

    pub(super) fn rebind(&mut self, binding: Binding) {
        if self.binding != binding {
            self.binding = binding;
            self.headers.clear();
        }
    }

    pub(super) fn outbound(&self) -> &[(String, String)] {
        &self.headers
    }

    pub(super) fn into_state(self) -> ForwardingState {
        ForwardingState(State::Active(self))
    }

    /// Receipts identify source names and borrow their newly installed values when sealed.
    pub(super) fn receive(&mut self, rules: &Rules, received: Headers) -> Vec<(String, usize)> {
        received
            .into_iter()
            .filter_map(|(source, value)| {
                let target = rules.get(&source)?;
                let index = self
                    .headers
                    .iter()
                    .position(|(name, _)| name == target)
                    .unwrap_or(self.headers.len());
                if let Some((_, old)) = self.headers.get_mut(index) {
                    *old = value;
                } else {
                    self.headers.push((target.clone(), value));
                }
                Some((source, index))
            })
            .collect()
    }

    pub(super) fn seal(
        &self,
        mode: &ForwardingMode,
        run_id: &str,
        received: Option<&[(String, usize)]>,
    ) -> Result<Option<ForwardingRecord>, ModelFailure> {
        let ForwardingMode::Durable { envelope, .. } = mode else {
            return Ok(None);
        };
        let seal_failed = |_| ModelFailure::preparation(FailureReason::ForwardingSeal);
        let effective = hex(&self.binding.effective);
        let values: BTreeMap<_, _> = self
            .headers
            .iter()
            .map(|(target, value)| (target.as_str(), value.as_str()))
            .collect();
        let received = received.map(|indices| {
            indices
                .iter()
                .map(|(source, index)| (source.as_str(), self.headers[*index].1.as_str()))
                .collect::<Vec<_>>()
        });
        // Serialize borrowed slices directly. Only the ciphertext crosses this module's boundary.
        let mut plain = b"{\"binding\":".to_vec();
        serde_json::to_writer(&mut plain, &effective).map_err(seal_failed)?;
        plain.extend_from_slice(b",\"values\":");
        serde_json::to_writer(&mut plain, &values).map_err(seal_failed)?;
        plain.extend_from_slice(b",\"received\":");
        serde_json::to_writer(&mut plain, &received).map_err(seal_failed)?;
        plain.push(b'}');
        let result = envelope.seal_forwarding(&self.binding.scope, &plain);
        plain.fill(0);
        let data = result.map_err(|_| ModelFailure::preparation(FailureReason::ForwardingSeal))?;
        if !is_envelope(&data) {
            return Err(ModelFailure::preparation(FailureReason::ForwardingSeal));
        }
        Ok(Some(ForwardingRecord {
            source: hex(&self.binding.scope),
            run_id: run_id.into(),
            data,
        }))
    }
}

fn open_record(
    codec: &dyn ForwardingEnvelope,
    binding: &Binding,
    envelope: &Value,
    rules: &Rules,
) -> Result<Headers, ForwardingEnvelopeError> {
    let mut plain = codec.open_forwarding(&binding.scope, envelope)?;
    let parsed = serde_json::from_slice::<Value>(&plain);
    plain.fill(0);
    let Value::Object(mut fields) = parsed.map_err(|_| ForwardingEnvelopeError)? else {
        return Err(ForwardingEnvelopeError);
    };
    let bound_to = take_string(fields.remove("binding"))
        .filter(|source| valid_digest(source))
        .ok_or(ForwardingEnvelopeError)?;
    if bound_to != hex(&binding.effective) {
        return Ok(Vec::new());
    }
    if fields.len() != 2
        || !fields
            .remove("received")
            .is_some_and(|value| value.is_null() || value.is_array())
    {
        return Err(ForwardingEnvelopeError);
    }
    let Some(Value::Object(values)) = fields.remove("values") else {
        return Err(ForwardingEnvelopeError);
    };
    if values.len() > MAX_HEADERS {
        return Err(ForwardingEnvelopeError);
    }
    values
        .into_iter()
        .map(|(target, value)| {
            let value = take_string(Some(value))
                .filter(|value| valid_value(value))
                .ok_or(ForwardingEnvelopeError)?;
            if !rules.values().any(|declared| declared == &target) {
                return Err(ForwardingEnvelopeError);
            }
            Ok((target, value))
        })
        .collect()
}

fn take_string(value: Option<Value>) -> Option<String> {
    match value {
        Some(Value::String(value)) => Some(value),
        _ => None,
    }
}

fn is_envelope(value: &Value) -> bool {
    value
        .as_object()
        .filter(|fields| fields.len() == 1)
        .and_then(|fields| fields.get("$secret"))
        .and_then(Value::as_object)
        .is_some_and(|fields| {
            fields.len() == 3
                && ["kid", "nonce", "ct"].iter().all(|key| {
                    fields
                        .get(*key)
                        .and_then(Value::as_str)
                        .is_some_and(|value| !value.is_empty())
                })
        })
}

fn valid_value(value: &str) -> bool {
    !value.trim().is_empty()
        && value.len() <= MAX_HEADER_BYTES
        && !value.chars().any(char::is_control)
        && HeaderValue::from_str(value).is_ok()
}

fn hash_field(digest: &mut Sha256, field: &[u8]) {
    digest.update((field.len() as u64).to_be_bytes());
    digest.update(field);
}

fn hex(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    bytes
        .iter()
        .flat_map(|byte| {
            [
                HEX[usize::from(byte >> 4)] as char,
                HEX[usize::from(byte & 15)] as char,
            ]
        })
        .collect()
}

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn mock_loopback(endpoint: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(endpoint) else {
        return false;
    };
    matches!(url.scheme(), "http" | "https")
        && url.host_str().is_some_and(|host| {
            host.trim_matches(['[', ']'])
                .parse::<IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
        })
}
