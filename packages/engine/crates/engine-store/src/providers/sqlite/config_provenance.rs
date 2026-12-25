use rusqlite::{OptionalExtension, params};

use crate::store::{ConfigProvenance, ConfigProvenanceScope, ConfigProvenanceStore, LeaseToken, StoreError};

use super::{SqliteProvider, database::comparison_now};

impl ConfigProvenanceStore for SqliteProvider {
    async fn config_provenance(
        &self,
        scope: ConfigProvenanceScope<'_>,
    ) -> Result<Option<ConfigProvenance>, StoreError> {
        self.read_config_provenance(scope, None).await
    }

    async fn dispatch_config_provenance(
        &self,
        scope: ConfigProvenanceScope<'_>,
        token: &LeaseToken,
    ) -> Result<Option<ConfigProvenance>, StoreError> {
        self.read_config_provenance(scope, Some(token)).await
    }

    async fn child_config_provenance(
        &self,
        scope: crate::store::ChildDispatchScope<'_>,
    ) -> Result<Option<ConfigProvenance>, StoreError> {
        self.read_child_config_provenance(scope, None).await
    }

    async fn dispatch_child_config_provenance(
        &self,
        scope: crate::store::ChildDispatchScope<'_>,
        token: &LeaseToken,
    ) -> Result<Option<ConfigProvenance>, StoreError> {
        self.read_child_config_provenance(scope, Some(token)).await
    }

    async fn approval_dispatch_current(
        &self,
        scope: crate::store::ApprovalDispatchScope<'_>,
        source: &ConfigProvenance,
        token: &LeaseToken,
    ) -> Result<bool, StoreError> {
        if !scope.accepts(source) {
            return Ok(false);
        }
        let reservation = self.leases.reserve()?;
        let session = scope.session_id.to_owned();
        let agent = scope.agent_id.to_owned();
        let product = scope.product_id.to_owned();
        let run = scope.run_id.to_owned();
        let (auth, key) = (source.product_auth_version, source.product_key_version);
        let token = token.clone();
        self.leases.run(reservation, move |store| {
            Ok(store.connection()?.query_row(
                concat!("SELECT EXISTS (
                   SELECT 1 FROM view_agent a
                   JOIN products p ON p.id = a.product_id AND p.status = 'enabled'
                   JOIN lease l ON l.session_id = a.session_id AND l.agent_id = a.agent_id
                               AND l.product_id = a.product_id
                   WHERE a.session_id = ?1 AND a.agent_id = ?2 AND a.product_id = ?3
                     AND a.run_id = ?4 AND a.status = 'running' AND a.creation_state = 'created'
                     AND p.product_auth_version = ?5 AND p.product_key_version = ?6
                     AND l.token = ?7 AND l.expires_at > ", comparison_now!(), "
                     AND (a.parent_agent_id IS NULL OR EXISTS (
                         SELECT 1 FROM view_agent parent WHERE parent.session_id = a.session_id
                           AND parent.agent_id = a.parent_agent_id AND parent.product_id = a.product_id
                           AND parent.parent_agent_id IS NULL AND parent.creation_state = 'created'))
                 )"),
                params![session, agent, product, run, auth, key, token.0],
                |row| row.get(0),
            )?)
        }).await
    }
}

impl SqliteProvider {
    async fn read_child_config_provenance(
        &self,
        scope: crate::store::ChildDispatchScope<'_>,
        token: Option<&LeaseToken>,
    ) -> Result<Option<ConfigProvenance>, StoreError> {
        let Some(sequence) = scope.sequence() else {
            return Ok(None);
        };
        let reservation = self.leases.reserve()?;
        let session = scope.session_id.to_owned();
        let agent = scope.agent_id.to_owned();
        let product = scope.product_id.to_owned();
        let run = scope.run_id.to_owned();
        let token = token.cloned();
        self.leases.run(reservation, move |store| {
            let row = store.connection()?.query_row(
                concat!("SELECT a.source_principal, p.product_auth_version, p.product_key_version
                 FROM view_agent a
                 JOIN view_agent parent ON parent.session_id = a.session_id
                   AND parent.agent_id = a.parent_agent_id AND parent.product_id = a.product_id
                   AND parent.parent_agent_id IS NULL AND parent.creation_state = 'created'
                 JOIN products p ON p.id = a.product_id AND p.status = 'enabled'
                 WHERE a.session_id = ?1 AND a.agent_id = ?2 AND a.product_id = ?3
                   AND a.config_seq = ?4 AND a.run_id = ?5 AND a.status = 'running'
                   AND a.creation_state = 'created' AND a.config IS NOT NULL AND a.config <> '{}'
                   AND a.source_principal IS NOT NULL
                   AND (?6 IS NULL OR EXISTS (
                       SELECT 1 FROM lease l WHERE l.session_id = a.session_id AND l.agent_id = a.agent_id
                         AND l.product_id = a.product_id AND l.token = ?6
                         AND l.expires_at > ", comparison_now!(), "))"),
                params![session, agent, product, sequence, run, token.as_ref().map(|token| &token.0)],
                |row| Ok((row.get::<_, String>(0)?, row.get(1)?, row.get(2)?)),
            ).optional()?;
            Ok(row.and_then(|(source, auth, key)| ConfigProvenance::verify(&product, &source, auth, key)))
        }).await
    }

    async fn read_config_provenance(
        &self,
        scope: ConfigProvenanceScope<'_>,
        token: Option<&LeaseToken>,
    ) -> Result<Option<ConfigProvenance>, StoreError> {
        if scope.sequence().is_none() {
            return Ok(None);
        }
        let reservation = self.leases.reserve()?;
        let session_id = scope.session_id.to_owned();
        let agent_id = scope.agent_id.to_owned();
        let product_id = scope.product_id.to_owned();
        let config_seq = scope.config_seq;
        let token = token.cloned();
        self.leases.run(reservation, move |store| {
            config_provenance_at(store.connection()?, ConfigProvenanceScope {
                session_id: &session_id, agent_id: &agent_id, product_id: &product_id, config_seq,
            }, token.as_ref())
        }).await
    }
}

pub(super) fn config_provenance_at(
    conn: &rusqlite::Connection,
    scope: ConfigProvenanceScope<'_>,
    token: Option<&LeaseToken>,
) -> Result<Option<ConfigProvenance>, StoreError> {
    let Some(sequence) = scope.sequence() else {
        return Ok(None);
    };
    let row = conn.query_row(
        concat!("SELECT a.source_principal, p.product_auth_version, p.product_key_version
         FROM view_agent a JOIN products p ON p.id = a.product_id
         WHERE a.session_id = ?1 AND a.agent_id = ?2 AND a.product_id = ?3
           AND a.config_seq = ?4 AND a.parent_agent_id IS NULL
           AND a.creation_state = 'created' AND p.status = 'enabled'
           AND a.source_principal IS NOT NULL
           AND (?5 IS NULL OR EXISTS (
                SELECT 1 FROM lease l WHERE l.session_id = a.session_id
                AND l.agent_id = a.agent_id AND l.product_id = a.product_id AND l.token = ?5
                AND l.expires_at > ", comparison_now!(), "
           ))"),
        params![scope.session_id, scope.agent_id, scope.product_id, sequence, token.map(|t| &t.0)],
        |row| Ok((row.get::<_, String>(0)?, row.get(1)?, row.get(2)?)),
    ).optional()?;
    Ok(row.and_then(|(source, auth, key)| ConfigProvenance::verify(scope.product_id, &source, auth, key)))
}
