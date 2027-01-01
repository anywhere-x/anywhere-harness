//! Configuration secret boundary (CF-17) and the authenticated storage primitive for CF-25.

mod keyring;
pub(crate) mod model_mask;
pub(crate) mod redaction;
mod transport;
mod tree;

use std::{fmt, sync::Arc};

use anywhere_engine_runtime::model_port::{
    ForwardingEnvelope, ForwardingEnvelopeError, ModelSecretOpener, SecretOpenError,
};
use anywhere_engine_store::store::{SecretEquivalence, StoreError};
use rsa::{RsaPrivateKey, traits::PublicKeyParts};
use serde_json::Value;
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

use keyring::Domain;
pub(crate) use keyring::MasterKeyring;

const ENC: &str = "$enc";
const SECRET: &str = "$secret";
const MAX_SECRET_BYTES: usize = 256 * 1024;
const NONCE_BYTES: usize = 12;
const TAG_BYTES: usize = 16;
const CONFIG_FIELD: &str = "config";
const NO_KEYRING: &str = "deployment has no master keyring to seal or open the envelope";
const INVALID_TRANSPORT: &str = "invalid or unauthenticated transport envelope";
const INVALID_STORED_VALUE: &str = "sealed config value must be a UTF-8 string";

const fn encoded_len(bytes: usize) -> usize {
    (bytes * 4).div_ceil(3)
}

/// Safe diagnostics contain contract fields and fixed reasons only, even for
/// arbitrary product-defined config keys or attacker-supplied key versions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ConfigSecretError {
    field: &'static str,
    reason: &'static str,
}

impl ConfigSecretError {
    const fn new(field: &'static str, reason: &'static str) -> Self {
        Self { field, reason }
    }

    // Test-only accessors: the Display text is the only production consumer of
    // the two parts; the fixtures assert on them separately.
    #[cfg(test)]
    pub(crate) const fn field(self) -> &'static str {
        self.field
    }

    #[cfg(test)]
    pub(crate) const fn reason(self) -> &'static str {
        self.reason
    }
}

impl fmt::Display for ConfigSecretError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.field, self.reason)
    }
}

impl std::error::Error for ConfigSecretError {}

/// The transport RSA key is shared with key discovery; the master keyring is
/// independent and may retain inactive versions for historical reads.
pub(crate) struct SecretCodec {
    transport: Arc<RsaPrivateKey>,
    keyring: Option<MasterKeyring>,
}

impl SecretCodec {
    pub(crate) fn new(
        transport: Arc<RsaPrivateKey>,
        keyring: Option<MasterKeyring>,
    ) -> Result<Self, ConfigSecretError> {
        if !(2048..=8192).contains(&transport.n().bits()) || transport.validate().is_err() {
            return Err(ConfigSecretError::new(
                "server.transport_key",
                "invalid transport private key",
            ));
        }
        Ok(Self { transport, keyring })
    }

    /// Consume authenticated product wire config before persistence. A caller
    /// cannot supply engine-side envelopes or get any declared secret back as plaintext.
    pub(crate) fn receive_config(&self, config: &Value) -> Result<Value, ConfigSecretError> {
        tree::walk(self, tree::Source::Wire, config, None, &mut Vec::new(), 0)
    }

    /// The caller must choose an authorized, same-agent Store reference. For a
    /// retry use the original request config, even if a newer config is effective.
    /// Both inputs stay sealed and the comparison never creates a persistent digest.
    /// Test-only for now: no production path re-submits a stored config yet
    /// (`Source::Received` exists for this walk alone).
    #[cfg(test)]
    pub(crate) fn reuse_sealed_values(
        &self,
        config: &Value,
        trusted_reference: &Value,
    ) -> Result<Value, ConfigSecretError> {
        tree::walk(
            self,
            tree::Source::Received,
            config,
            Some(trusted_reference),
            &mut Vec::new(),
            0,
        )
    }

    /// Use only for the short-lived outbound call. The caller owns the returned
    /// allocation and must not log or serialize it to durable state.
    pub(crate) fn open_string(&self, envelope: &Value) -> Result<String, ConfigSecretError> {
        let mut value = self.open_scoped_string(CONFIG_FIELD, envelope)?;
        Ok(std::mem::take(&mut *value))
    }

    pub(crate) fn has_endpoint_keyring(&self) -> bool {
        self.keyring.is_some()
    }

    pub(crate) fn seal_endpoint_credential(&self, bearer: &str) -> Result<Value, ConfigSecretError> {
        const FIELD: &str = "device_endpoint.rpc_credential";
        self.ring(FIELD)?
            .seal_string(bearer)
            .map_err(|reason| ConfigSecretError::new(FIELD, reason))
    }

    pub(crate) fn open_endpoint_credential(
        &self,
        envelope: &Value,
    ) -> Result<Zeroizing<String>, ConfigSecretError> {
        self.open_scoped_string("device_endpoint.rpc_credential", envelope)
    }

    fn ring(&self, field: &'static str) -> Result<&MasterKeyring, ConfigSecretError> {
        self.keyring
            .as_ref()
            .ok_or(ConfigSecretError::new(field, NO_KEYRING))
    }

    fn open_scoped_string(
        &self,
        field: &'static str,
        envelope: &Value,
    ) -> Result<Zeroizing<String>, ConfigSecretError> {
        let raw = self
            .ring(field)?
            .open(Domain::Config, envelope)
            .map_err(|reason| ConfigSecretError::new(field, reason))?;
        let text = Zeroizing::new(
            serde_json::from_slice::<String>(&raw)
                .map_err(|_| ConfigSecretError::new(field, INVALID_STORED_VALUE))?,
        );
        if text.len() > MAX_SECRET_BYTES {
            return Err(ConfigSecretError::new(field, INVALID_STORED_VALUE));
        }
        Ok(text)
    }
}

impl SecretEquivalence for SecretCodec {
    fn same_secret(&self, baseline: &Value, candidate: &Value) -> Result<bool, StoreError> {
        if baseline == candidate {
            return Ok(true);
        }
        let baseline = self.open_scoped_string(CONFIG_FIELD, baseline)
            .map_err(|_| StoreError::InconsistentState)?;
        let candidate = self.open_scoped_string(CONFIG_FIELD, candidate)
            .map_err(|_| StoreError::InconsistentState)?;
        Ok(bool::from(baseline.as_bytes().ct_eq(candidate.as_bytes())))
    }
}

impl ModelSecretOpener for SecretCodec {
    fn open(&self, _field_path: &str, envelope: &Value) -> Result<String, SecretOpenError> {
        self.open_string(envelope).map_err(|_| SecretOpenError)
    }
}

impl ForwardingEnvelope for SecretCodec {
    fn has_master_keyring(&self) -> bool {
        self.keyring.is_some()
    }

    fn seal_forwarding(
        &self,
        scope_binding: &[u8; 32],
        plain: &[u8],
    ) -> Result<Value, ForwardingEnvelopeError> {
        self.keyring
            .as_ref()
            .ok_or(ForwardingEnvelopeError)?
            .seal_bytes(scope_binding, plain)
            .map_err(|_| ForwardingEnvelopeError)
    }

    fn open_forwarding(
        &self,
        scope_binding: &[u8; 32],
        envelope: &Value,
    ) -> Result<Vec<u8>, ForwardingEnvelopeError> {
        let mut plain = self
            .keyring
            .as_ref()
            .ok_or(ForwardingEnvelopeError)?
            .open(Domain::Forwarding(scope_binding), envelope)
            .map_err(|_| ForwardingEnvelopeError)?;
        // Transfer the allocation to the Runtime's short-lived decoder.
        Ok(std::mem::take(&mut *plain))
    }
}

#[cfg(test)]
mod tests;
