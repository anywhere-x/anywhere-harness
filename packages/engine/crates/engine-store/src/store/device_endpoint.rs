//! DB-03 and DE-02..06. Durable reverse Device binding and active route only.

use std::future::Future;

use serde_json::Value;

use super::StoreError;

pub const CONNECTION_TTL_SECONDS: u32 = 10;
pub const CLEANUP_BATCH: u32 = 128;

/// The shared `$secret` storage envelope for one 256-bit routing bearer.
/// Shape checks do not open the ciphertext. The Engine keyring authenticates
/// it separately before use.
#[derive(Clone)]
pub struct SealedRoutingCredential(Value);

impl SealedRoutingCredential {
    pub fn as_value(&self) -> &Value {
        &self.0
    }

    pub fn into_value(self) -> Value {
        self.0
    }
}

impl TryFrom<Value> for SealedRoutingCredential {
    type Error = StoreError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        let invalid = StoreError::InconsistentState;
        let fields = value
            .as_object()
            .filter(|fields| fields.len() == 1)
            .and_then(|fields| fields.get("$secret"))
            .and_then(Value::as_object)
            .filter(|fields| fields.len() == 3)
            .ok_or(invalid)?;
        let field = |key| fields.get(key).and_then(Value::as_str).unwrap_or_default();
        let kid = field("kid");
        let nonce = field("nonce");
        let ct = field("ct");
        let base64_url = |v: &str| {
            v.bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        };
        // Ciphertext is the JSON string (43 base64url characters plus quotes)
        // and the 16-byte AEAD tag. 61 bytes leave four unused bits in base64url.
        if kid.trim().is_empty()
            || kid.len() > 64
            || !kid.bytes().all(|byte| matches!(byte, b' '..=b'~'))
            || nonce.len() != 16
            || !base64_url(nonce)
            || ct.len() != 82
            || !base64_url(ct)
            || !ct.ends_with(['A', 'Q', 'g', 'w'])
        {
            return Err(StoreError::InconsistentState);
        }
        Ok(Self(value))
    }
}

#[derive(Clone)]
pub struct EndpointRoute {
    pub endpoint: String,
    pub connection_id: String,
    pub product_id: Option<String>,
    pub device_id: String,
    pub runtime_instance_id: String,
    pub owner_node_id: String,
    pub rpc_url: String,
    /// Shared-keyring `$secret` envelope. Contains no request or result data.
    pub rpc_credential: SealedRoutingCredential,
    pub product_auth_version: Option<i64>,
    pub product_key_version: Option<i64>,
}

/// An independent host authenticates its own binding, never a product.
/// Only the digest of its random reconnect credential may reach SQL.
pub struct IndependentAdmission {
    pub proposed_endpoint: String,
    pub existing_endpoint: Option<String>,
    pub reconnect_digest: [u8; 32],
    pub connection_id: String,
    pub device_id: String,
    pub runtime_instance_id: String,
    pub owner_node_id: String,
    pub rpc_url: String,
    pub rpc_credential: SealedRoutingCredential,
}

impl IndependentAdmission {
    pub(crate) fn digest(&self) -> String {
        use std::fmt::Write;
        let mut hex = String::with_capacity(64);
        for byte in self.reconnect_digest { write!(&mut hex, "{byte:02x}").unwrap(); }
        hex
    }

    pub(crate) fn route(self, endpoint: String) -> EndpointRoute {
        EndpointRoute {
            endpoint, connection_id: self.connection_id, device_id: self.device_id,
            runtime_instance_id: self.runtime_instance_id, owner_node_id: self.owner_node_id,
            rpc_url: self.rpc_url, rpc_credential: self.rpc_credential,
            product_id: None, product_auth_version: None, product_key_version: None,
        }
    }
}

pub struct EndpointAdmission {
    /// Random locator proposed for an absent binding. Never grants authority.
    pub proposed_endpoint: String,
    /// A prior locator supplied in hello. It must already bind the exact product/device pair.
    pub existing_endpoint: Option<String>,
    pub connection_id: String,
    pub product_id: String,
    pub device_id: String,
    pub runtime_instance_id: String,
    pub owner_node_id: String,
    pub rpc_url: String,
    pub rpc_credential: SealedRoutingCredential,
    pub product_auth_version: i64,
    pub product_key_version: i64,
    /// Original authenticated JWT expiry, checked against DB time at admission only.
    pub jwt_expires_at: f64,
}

#[derive(Debug)]
pub enum EndpointError {
    BindingRejected,
    AuthorizationRejected,
    Store(StoreError),
}

impl From<StoreError> for EndpointError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

/// Registration inspection is scoped to the registering host. Dispatch instead
/// verifies the authenticated caller without equating it with that host.
#[derive(Clone, Copy)]
pub enum EndpointAccess {
    Registration,
    Dispatch { auth_version: i64, key_version: i64 },
}

impl EndpointAccess {
    pub(crate) fn versions(self) -> (Option<i64>, Option<i64>) {
        match self {
            Self::Registration => (None, None),
            Self::Dispatch { auth_version, key_version } => (Some(auth_version), Some(key_version)),
        }
    }
}

pub trait DeviceEndpointStore: Send + Sync {
    /// In one transaction, check the current enabled product and both original
    /// versions plus JWT expiry. Get/create or verify the binding, then replace
    /// its current generation. DB time supplies both connection timestamps.
    fn endpoint_admit(
        &self,
        admission: EndpointAdmission,
    ) -> impl Future<Output = Result<EndpointRoute, EndpointError>> + Send;

    fn endpoint_admit_independent(
        &self,
        admission: IndependentAdmission,
    ) -> impl Future<Output = Result<EndpointRoute, EndpointError>> + Send;

    /// Read an unexpired route joined to its exact product and live versions.
    /// A committed replacement or revocation must be visible to the next read.
    fn endpoint_current(
        &self,
        endpoint: &str,
        product_id: &str,
    ) -> impl Future<Output = Result<Option<EndpointRoute>, StoreError>> + Send {
        self.endpoint_lookup(endpoint, product_id, EndpointAccess::Registration)
    }

    /// Verify the current connection and the reader in one database snapshot.
    /// The returned product always describes the connection, never the reader.
    fn endpoint_lookup(
        &self,
        endpoint: &str,
        product_id: &str,
        access: EndpointAccess,
    ) -> impl Future<Output = Result<Option<EndpointRoute>, StoreError>> + Send;

    /// Renew only the exact current, unexpired generation with live versions.
    /// Original JWT expiry does not end an already authenticated connection.
    fn endpoint_renew(
        &self,
        endpoint: &str,
        connection_id: &str,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;

    /// Delete only the matching generation and keep the stable binding.
    fn endpoint_release(
        &self,
        endpoint: &str,
        connection_id: &str,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Delete at most CLEANUP_BATCH expired connections, fencing by generation
    /// and rechecking DB time at deletion. Never delete a binding.
    fn endpoint_cleanup(&self) -> impl Future<Output = Result<u64, StoreError>> + Send;
}
