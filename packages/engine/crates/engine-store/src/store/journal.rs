use std::{collections::BTreeMap, fmt::Write};

use serde_json::{Map, Value, value::RawValue};
use sha2::{Digest, Sha256};

use super::{
    StoreError,
    admission::{CreationBackground, VerifiedProduct},
};

pub(crate) const JOURNAL_FORMAT_VERSION: i64 = 3;
/// Format version of an `input.received` row that carries a `config_patch`.
///
/// Versions 1–3 record the configuration change under `config` as the
/// `{__delta__, changed, removed}` encoding (or a complete object). A
/// recursive `config_patch` (the request shape itself) is a different
/// encoding and travels only from version 4 on. The version alone decides
/// how a row is parsed: a version-1–3 row with `config_patch`, or a
/// version-4 row with `config`, is refused as damage. Rows of both versions
/// coexist in one journal — every row but a patch row is stamped with
/// `JOURNAL_FORMAT_VERSION`, and only a patch row with this value.
pub(crate) const PATCH_JOURNAL_FORMAT_VERSION: i64 = 4;
/// The highest format version this build can read. Every row must be within
/// `1..=READABLE_JOURNAL_FORMAT_VERSION` or the whole read is refused as an
/// unsupported (future) format.
pub const READABLE_JOURNAL_FORMAT_VERSION: i64 = PATCH_JOURNAL_FORMAT_VERSION;

/// A fresh session identity for one real next-generation creation.
///
/// The ID is random rather than derived: a creation request may legitimately
/// create a second session after its first one is permanently deleted, and the
/// deleted ID must stay fenced by its purge marker (AR-05). The request number
/// is matched through each session's own creation fact, never by re-deriving
/// an ID. Collision with an existing ID is practically impossible (128 bits)
/// and surfaces as a backend error from the primary key, never as a merge.
pub(crate) fn fresh_session_id() -> Result<String, StoreError> {
    let mut identity = [0u8; 16];
    getrandom::fill(&mut identity).map_err(StoreError::backend)?;
    let mut value = String::with_capacity(2 + 32);
    value.push_str("s-");
    for byte in identity {
        write!(value, "{byte:02x}").expect("formatting into a string is infallible");
    }
    Ok(value)
}

pub(crate) struct CreationFact {
    pub(crate) content: String,
    pub(crate) digest: String,
    background: CreationBackground,
}

impl CreationFact {
    pub(crate) fn new(
        product: &VerifiedProduct,
        metadata: Option<&Map<String, Value>>,
        background: CreationBackground,
    ) -> Self {
        // Serialize the same normalized message bytes to the journal and context rows.
        #[derive(serde::Serialize)]
        struct Record<'a> {
            #[serde(skip_serializing_if = "Option::is_none")]
            messages: Option<&'a [Box<RawValue>]>,
            #[serde(skip_serializing_if = "Option::is_none")]
            metadata: Option<Value>,
            product_id: &'a str,
            source_principal: Value,
        }

        let messages = background.messages();
        let record = Record {
            messages: (!messages.is_empty()).then_some(messages),
            metadata: metadata.map(|metadata| {
                let mut value = Value::Object(metadata.clone());
                value.sort_all_objects();
                value
            }),
            product_id: &product.id,
            source_principal: product.provenance(),
        };
        let content = serde_json::to_string(&record).expect("creation facts contain only JSON");
        let digest = content_digest(&content);
        Self {
            content,
            digest,
            background,
        }
    }

    pub(crate) fn messages(&self) -> &[Box<RawValue>] {
        self.background.messages()
    }

    /// Equality of creation requests, independent of product key rotation.
    pub(crate) fn request_digest(&self, agent_id: &str, metadata: Option<&str>) -> [u8; 32] {
        let request = match &self.background.inheritance {
            Some(declaration) => serde_json::to_vec(&("inherit_context", agent_id, declaration)),
            None => serde_json::to_vec(&(agent_id, metadata, self.messages())),
        }
            .expect("validated creation request contains JSON");
        Sha256::digest(request).into()
    }

    pub(crate) fn verify_request_digest(
        &self,
        agent_id: &str,
        metadata: Option<&str>,
        stored: Option<&[u8]>,
    ) -> Result<(), StoreError> {
        let stored: &[u8; 32] = stored
            .and_then(|digest| digest.try_into().ok())
            .ok_or(StoreError::InconsistentState)?;
        if self.request_digest(agent_id, metadata) != *stored {
            return Err(StoreError::RequestConflict);
        }
        Ok(())
    }
}

pub(crate) fn checked_fields<'a>(
    content: &'a str,
    digest: &str,
    version: i64,
) -> Result<BTreeMap<String, &'a RawValue>, StoreError> {
    if !(1..=READABLE_JOURNAL_FORMAT_VERSION).contains(&version) {
        return Err(StoreError::UnsupportedJournalFormat);
    }
    if digest != content_digest(content) {
        return Err(StoreError::InconsistentState);
    }
    serde_json::from_str(content).map_err(|_| StoreError::InconsistentState)
}

pub(crate) fn canonical_object(object: &Map<String, Value>) -> String {
    let mut value = Value::Object(object.clone());
    value.sort_all_objects();
    value.to_string()
}

pub(crate) fn content_digest(content: &str) -> String {
    digest_prefix(&Sha256::digest(content.as_bytes()))
}

pub(crate) fn creation_identity_digest(content: &str) -> [u8; 32] {
    Sha256::digest(content.as_bytes()).into()
}

fn digest_prefix(digest: &[u8]) -> String {
    let mut value = String::with_capacity(16);
    for byte in &digest[..8] {
        write!(value, "{byte:02x}").expect("formatting into a string is infallible");
    }
    value
}
