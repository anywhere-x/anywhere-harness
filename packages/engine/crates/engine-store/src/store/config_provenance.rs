//! Point validation of the durable product source for an effective configuration.

use std::{future::Future, num::NonZeroU64};

use serde::Deserialize;

use super::{LeaseToken, StoreError, valid_identifier};

#[derive(Clone, Copy)]
pub struct ConfigProvenanceScope<'a> {
    pub session_id: &'a str,
    pub agent_id: &'a str,
    pub product_id: &'a str,
    pub config_seq: NonZeroU64,
}

/// Internal dispatch scope derived from the claimed child Run.
#[derive(Clone, Copy)]
pub struct ChildDispatchScope<'a> {
    pub session_id: &'a str,
    pub agent_id: &'a str,
    pub product_id: &'a str,
    pub config_seq: NonZeroU64,
    pub run_id: &'a str,
}

/// Internal scope of a running agent whose historical approval was validated.
#[derive(Clone, Copy)]
pub struct ApprovalDispatchScope<'a> {
    pub session_id: &'a str,
    pub agent_id: &'a str,
    pub product_id: &'a str,
    pub run_id: &'a str,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConfigProvenance {
    pub product_id: String,
    pub product_auth_version: i64,
    pub product_key_version: i64,
}

/// Shared, bounded identity for a single preparation or dispatch check.
/// The token and Run are optional only for checks that do not require them.
#[cfg_attr(test, derive(serde::Deserialize))]
#[derive(serde::Serialize)]
pub(crate) struct ProvenanceCheck {
    pub(crate) product_id: String,
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) config_seq: NonZeroU64,
    pub(crate) run_id: Option<String>,
    pub(crate) token: Option<String>,
}

impl ProvenanceCheck {
    pub(crate) fn bounded(
        scope: ConfigProvenanceScope<'_>,
        run_id: Option<&str>,
        token: Option<&LeaseToken>,
    ) -> Option<Self> {
        let token = token.map(|t| t.0.as_str());
        if [scope.product_id, scope.session_id, scope.agent_id]
            .into_iter()
            .chain(run_id)
            .chain(token)
            .any(|id| id.len() > super::read_batch::MAX_IDENTIFIER_BYTES || id.contains('\0'))
        {
            return None;
        }
        Some(Self {
            product_id: scope.product_id.into(),
            session_id: scope.session_id.into(),
            agent_id: scope.agent_id.into(),
            config_seq: scope.config_seq,
            run_id: run_id.map(str::to_owned),
            token: token.map(str::to_owned),
        })
    }

    pub(crate) fn session(&self) -> Option<&str> {
        Some(&self.session_id)
    }

    pub(crate) fn verify(
        product: &str,
        source: Option<String>,
        auth: Option<i64>,
        key: Option<i64>,
    ) -> Option<ConfigProvenance> {
        ConfigProvenance::verify(product, &source?, auth?, key?)
    }
}

pub trait ConfigProvenanceStore: Send + Sync {
    /// Read only this main Agent's active configuration source. The source and
    /// the enabled product's current revisions must belong to one Store snapshot.
    fn config_provenance(
        &self,
        scope: ConfigProvenanceScope<'_>,
    ) -> impl Future<Output = Result<Option<ConfigProvenance>, StoreError>> + Send;

    /// Read the same provenance and verify the unexpired dispatch credential
    /// in the same database snapshot. The caller uses the original Run token.
    fn dispatch_config_provenance(
        &self,
        scope: ConfigProvenanceScope<'_>,
        token: &LeaseToken,
    ) -> impl Future<Output = Result<Option<ConfigProvenance>, StoreError>> + Send;

    /// Read the committed source for preparation inside a claimed child Run.
    fn child_config_provenance(
        &self,
        scope: ChildDispatchScope<'_>,
    ) -> impl Future<Output = Result<Option<ConfigProvenance>, StoreError>> + Send;

    /// Verify the child Run's own committed source and lease in one read.
    fn dispatch_child_config_provenance(
        &self,
        scope: ChildDispatchScope<'_>,
        token: &LeaseToken,
    ) -> impl Future<Output = Result<Option<ConfigProvenance>, StoreError>> + Send;

    /// Recheck the approved historical source against the current product and
    /// the dispatching Run's lease. The historical action has already been verified.
    fn approval_dispatch_current(
        &self,
        scope: ApprovalDispatchScope<'_>,
        source: &ConfigProvenance,
        token: &LeaseToken,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;
}

impl ApprovalDispatchScope<'_> {
    pub(crate) fn accepts(self, source: &ConfigProvenance) -> bool {
        [self.session_id, self.agent_id, self.product_id, self.run_id]
            .into_iter()
            .all(valid_identifier)
            && self.product_id == source.product_id
            && source.product_auth_version > 0
            && source.product_key_version > 0
    }
}

impl ChildDispatchScope<'_> {
    pub(crate) fn sequence(self) -> Option<i64> {
        if !valid_identifier(self.run_id) {
            return None;
        }
        ConfigProvenanceScope {
            session_id: self.session_id,
            agent_id: self.agent_id,
            product_id: self.product_id,
            config_seq: self.config_seq,
        }
        .sequence()
    }
}

impl ConfigProvenanceScope<'_> {
    pub(crate) fn sequence(self) -> Option<i64> {
        [self.session_id, self.agent_id, self.product_id]
            .into_iter()
            .all(valid_identifier)
            .then(|| i64::try_from(self.config_seq.get()).ok())
            .flatten()
    }
}

impl ConfigProvenance {
    pub(crate) fn verify(
        requested_product: &str,
        persisted: &str,
        current_auth: i64,
        current_key: i64,
    ) -> Option<Self> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Stored {
            product_id: String,
            product_auth_version: String,
            product_key_version: String,
        }
        let stored: Stored = serde_json::from_str(persisted).ok()?;
        if stored.product_id != requested_product || current_auth <= 0 || current_key <= 0 {
            return None;
        }
        let accepted_auth = stored.product_auth_version.parse::<i64>().ok()?;
        let accepted_key = stored.product_key_version.parse::<i64>().ok()?;
        if accepted_auth != current_auth
            || accepted_key != current_key
            || stored.product_auth_version != accepted_auth.to_string()
            || stored.product_key_version != accepted_key.to_string()
        {
            return None;
        }
        Some(Self {
            product_id: stored.product_id,
            product_auth_version: accepted_auth,
            product_key_version: accepted_key,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::ConfigProvenance;

    #[test]
    fn accepts_only_the_persisted_source_in_the_current_product_generation() {
        const SOURCE: &str =
            r#"{"product_id":"test-product","product_auth_version":"7","product_key_version":"3"}"#;
        let receipt = ConfigProvenance::verify("test-product", SOURCE, 7, 3).unwrap();
        assert_eq!(receipt.product_auth_version, 7);
        assert_eq!(receipt.product_key_version, 3);
        assert!(ConfigProvenance::verify("test-product", SOURCE, 8, 3).is_none());
        assert!(ConfigProvenance::verify("test-product", SOURCE, 7, 4).is_none());
        assert!(ConfigProvenance::verify("different-product", SOURCE, 7, 3).is_none());
        assert!(
            ConfigProvenance::verify("test-product", &SOURCE.replace("\"7\"", "\"07\""), 7, 3)
                .is_none()
        );
    }
}
