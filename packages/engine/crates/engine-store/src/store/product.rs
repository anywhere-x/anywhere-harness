//! Persistent product signing facts. Private keys never enter this port.

use std::{fmt::Write, future::Future};

use super::{ProductSource, StoreError};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProductStatus {
    Enabled,
    Disabled,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ProductRecord {
    pub id: String,
    pub name: String,
    pub public_key_pem: String,
    pub status: ProductStatus,
    pub product_auth_version: i64,
    pub product_key_version: i64,
    pub product_revision: i64,
}

/// One consistent observation of the product and the storage clock used for JWT checks.
#[derive(Clone, Debug, PartialEq)]
pub struct ProductAuthSnapshot {
    pub product: ProductRecord,
    pub now: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RotateExpected {
    pub auth_version: i64,
    pub key_version: i64,
    pub revision: i64,
}

/// Durable, non-secret record of the single committed rotation for this request ID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RotationReceipt {
    pub key_version: i64,
    pub revision: i64,
    pub receipt_id: String,
    /// UTC timestamp recorded by the database at the mutation.
    pub rotated_at: String,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RotateOutcome {
    Executed {
        key_version: i64,
        revision: i64,
        receipt: RotationReceipt,
    },
    Replay {
        receipt: RotationReceipt,
    },
    Conflict,
}

impl RotationReceipt {
    pub(crate) fn new(
        key_version: i64,
        revision: i64,
        rotated_at: String,
    ) -> Result<Self, StoreError> {
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(StoreError::backend)?;
        let mut receipt_id = String::with_capacity(32);
        for byte in nonce {
            write!(receipt_id, "{byte:02x}").expect("writing to a string is infallible");
        }
        Ok(Self {
            key_version,
            revision,
            receipt_id,
            rotated_at,
        })
    }

    pub(crate) fn executed(self) -> RotateOutcome {
        RotateOutcome::Executed {
            key_version: self.key_version,
            revision: self.revision,
            receipt: self,
        }
    }
}

pub trait ProductStore: Send + Sync {
    fn product_auth_snapshot(
        &self,
        product_id: &str,
    ) -> impl Future<Output = Result<Option<ProductAuthSnapshot>, StoreError>> + Send;

    fn product_get(
        &self,
        product_id: &str,
    ) -> impl Future<Output = Result<Option<ProductRecord>, StoreError>> + Send {
        async {
            Ok(self
                .product_auth_snapshot(product_id)
                .await?
                .map(|snapshot| snapshot.product))
        }
    }

    /// Create only. Callers with an automatically allocated ID must never rotate an existing record.
    fn product_put(
        &self,
        product_id: &str,
        name: &str,
        public_key_pem: &str,
    ) -> impl Future<Output = Result<ProductRecord, StoreError>> + Send;

    /// Used only by the explicitly enabled local registration entry. An existing ID changes
    /// its signing key and revision in one commit, retaining the auth generation and status.
    fn product_register_local(
        &self,
        product_id: &str,
        name: &str,
        public_key_pem: &str,
    ) -> impl Future<Output = Result<ProductRecord, StoreError>> + Send;

    /// Rotate one enabled product and durably record the receipt in the same transaction.
    /// Under the product write lock, recheck the verified principal against the current row
    /// and storage clock. A current principal can replay a receipt only by presenting the
    /// same expected versions the executed request declared; the same request number with a
    /// different declaration is a conflict (AM-03: same number, different content). A new
    /// write also requires the declared key version to match the principal.
    /// Only `Executed` authorizes delivery of the private key held by the caller.
    fn product_rotate_cas(
        &self,
        principal: ProductSource<'_>,
        expected: RotateExpected,
        request_id: &str,
        public_key_pem: &str,
    ) -> impl Future<Output = Result<RotateOutcome, StoreError>> + Send;
}

pub(crate) fn validate_rotation(
    product_id: &str,
    request_id: &str,
    public_key_pem: &str,
) -> Result<(), StoreError> {
    if !super::valid_identifier(product_id)
        || product_id.chars().count() > 190
        || !(1..=128).contains(&request_id.len())
        || !request_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.:@-".contains(&byte))
        || !single_public_key_pem(public_key_pem)
    {
        return Err(StoreError::InvalidIdentity);
    }
    Ok(())
}

// The entry cryptographically validates RSA keys. This guard also prevents a private-key
// PEM or a concatenation of PEMs from being written accidentally through the Store port.
pub(crate) fn single_public_key_pem(pem: &str) -> bool {
    let mut lines = pem.trim().lines();
    let end = match lines.next() {
        Some("-----BEGIN PUBLIC KEY-----") => "-----END PUBLIC KEY-----",
        Some("-----BEGIN RSA PUBLIC KEY-----") => "-----END RSA PUBLIC KEY-----",
        _ => return false,
    };
    if lines.next_back() != Some(end) {
        return false;
    }
    let mut lines = lines.peekable();
    lines.peek().is_some()
        && lines.all(|line| {
            !line.is_empty()
                && line
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/' | b'='))
        })
}
