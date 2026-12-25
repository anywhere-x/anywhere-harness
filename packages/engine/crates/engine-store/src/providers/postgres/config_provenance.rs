use sqlx_core::query_as::query_as;
use sqlx_postgres::PgConnection;

use crate::store::{config_provenance::ProvenanceCheck, read_batch::{ReadPolicy, ReadQueue}};
use crate::store::{ConfigProvenance, ConfigProvenanceScope, ConfigProvenanceStore, LeaseToken, StoreError};

use super::{PostgresProvider, database::comparison_now};

impl ConfigProvenanceStore for PostgresProvider {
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
        let session = scope.session_id.to_owned();
        let agent = scope.agent_id.to_owned();
        let product = scope.product_id.to_owned();
        let run = scope.run_id.to_owned();
        let (auth, key) = (source.product_auth_version, source.product_key_version);
        let token = token.clone();
        self.read(move |conn| Box::pin(async move {
            sqlx_core::query_scalar::query_scalar(concat!(
                "SELECT EXISTS (
                   SELECT 1 FROM view_agent a
                   JOIN products p ON p.id = a.product_id AND p.status = 'enabled'
                   JOIN lease l ON l.session_id = a.session_id AND l.agent_id = a.agent_id
                               AND l.product_id = a.product_id
                   WHERE a.session_id = $1 AND a.agent_id = $2 AND a.product_id = $3
                     AND a.run_id = $4 AND a.status = 'running' AND a.creation_state = 'created'
                     AND p.product_auth_version = $5 AND p.product_key_version = $6
                     AND l.token = $7
                     AND l.expires_at > ", comparison_now!(), "
                     AND (a.parent_agent_id IS NULL OR EXISTS (
                         SELECT 1 FROM view_agent parent WHERE parent.session_id = a.session_id
                           AND parent.agent_id = a.parent_agent_id AND parent.product_id = a.product_id
                           AND parent.parent_agent_id IS NULL AND parent.creation_state = 'created'))
                 )"
            ))
            .bind(session).bind(agent).bind(product).bind(run).bind(auth).bind(key).bind(&token.0)
            .fetch_one(conn).await.map_err(StoreError::backend)
        })).await
    }
}

impl PostgresProvider {
    async fn batched_provenance(&self, check: ProvenanceCheck) -> Result<Option<ConfigProvenance>, StoreError> {
        let provider = self.clone();
        self.bounded_read(self.provenance_reads.read(check, ReadPolicy::execution(ProvenanceCheck::session), move |checks| async move {
            provider.read(move |conn| Box::pin(read_batch(conn, checks))).await
        })).await
    }

    async fn read_child_config_provenance(
        &self,
        scope: crate::store::ChildDispatchScope<'_>,
        token: Option<&LeaseToken>,
    ) -> Result<Option<ConfigProvenance>, StoreError> {
        let Some(sequence) = scope.sequence() else {
            return Ok(None);
        };
        if let Some(check) = ProvenanceCheck::bounded(
            ConfigProvenanceScope {
                product_id: scope.product_id, session_id: scope.session_id,
                agent_id: scope.agent_id, config_seq: scope.config_seq,
            }, Some(scope.run_id), token,
        ) {
            return self.batched_provenance(check).await;
        }
        let session = scope.session_id.to_owned();
        let agent = scope.agent_id.to_owned();
        let product = scope.product_id.to_owned();
        let run = scope.run_id.to_owned();
        let token = token.cloned();
        self.read(move |conn| Box::pin(async move {
            let row: Option<(String, i64, i64)> = query_as(concat!(
                "SELECT a.source_principal, p.product_auth_version, p.product_key_version
                 FROM view_agent a
                 JOIN view_agent parent ON parent.session_id = a.session_id
                   AND parent.agent_id = a.parent_agent_id AND parent.product_id = a.product_id
                   AND parent.parent_agent_id IS NULL AND parent.creation_state = 'created'
                 JOIN products p ON p.id = a.product_id AND p.status = 'enabled'
                 WHERE a.session_id = $1 AND a.agent_id = $2 AND a.product_id = $3
                   AND a.config_seq = $4 AND a.run_id = $5 AND a.status = 'running'
                   AND a.creation_state = 'created' AND a.config IS NOT NULL AND a.config <> '{}'
                   AND a.source_principal IS NOT NULL
                   AND ($6::text IS NULL OR EXISTS (
                       SELECT 1 FROM lease l WHERE l.session_id = a.session_id AND l.agent_id = a.agent_id
                         AND l.product_id = a.product_id AND l.token = $6
                         AND l.expires_at > ", comparison_now!(), "))"
            ))
            .bind(session).bind(agent).bind(&product).bind(sequence).bind(run)
            .bind(token.as_ref().map(|token| &token.0))
            .fetch_optional(conn).await.map_err(StoreError::backend)?;
            Ok(row.and_then(|(source, auth, key)| ConfigProvenance::verify(&product, &source, auth, key)))
        })).await
    }

    async fn read_config_provenance(
        &self,
        scope: ConfigProvenanceScope<'_>,
        token: Option<&LeaseToken>,
    ) -> Result<Option<ConfigProvenance>, StoreError> {
        if scope.sequence().is_none() {
            return Ok(None);
        }
        if let Some(check) = ProvenanceCheck::bounded(scope, None, token) {
            return self.batched_provenance(check).await;
        }
        let session_id = scope.session_id.to_owned();
        let agent_id = scope.agent_id.to_owned();
        let product_id = scope.product_id.to_owned();
        let config_seq = scope.config_seq;
        let token = token.cloned();
        self.read(move |conn| Box::pin(async move {
            config_provenance_at(conn, ConfigProvenanceScope {
                session_id: &session_id, agent_id: &agent_id, product_id: &product_id, config_seq,
            }, token.as_ref()).await
        })).await
    }
}

pub(super) async fn config_provenance_at(
    conn: &mut PgConnection,
    scope: ConfigProvenanceScope<'_>,
    token: Option<&LeaseToken>,
) -> Result<Option<ConfigProvenance>, StoreError> {
    read_main(conn, scope, token.map(|token| token.0.as_str())).await
}

async fn read_main(
    conn: &mut PgConnection,
    scope: ConfigProvenanceScope<'_>,
    token: Option<&str>,
) -> Result<Option<ConfigProvenance>, StoreError> {
    let Some(sequence) = scope.sequence() else {
        return Ok(None);
    };
    let row: Option<(String, i64, i64)> = query_as(concat!(
        "SELECT a.source_principal, p.product_auth_version, p.product_key_version
         FROM view_agent a JOIN products p ON p.id = a.product_id
         WHERE a.session_id = $1 AND a.agent_id = $2 AND a.product_id = $3
           AND a.config_seq = $4 AND a.parent_agent_id IS NULL
           AND a.creation_state = 'created' AND p.status = 'enabled'
           AND a.source_principal IS NOT NULL
           AND ($5::text IS NULL OR EXISTS (
                SELECT 1 FROM lease l WHERE l.session_id = a.session_id
                AND l.agent_id = a.agent_id AND l.product_id = a.product_id AND l.token = $5
                AND l.expires_at > ", comparison_now!(), "
           ))"
    ))
    .bind(scope.session_id)
    .bind(scope.agent_id)
    .bind(scope.product_id)
    .bind(sequence)
    .bind(token)
    .fetch_optional(conn)
    .await
    .map_err(StoreError::backend)?;
    Ok(row.and_then(|(source, auth, key)| ConfigProvenance::verify(scope.product_id, &source, auth, key)))
}

pub(super) type ProvenanceReads = ReadQueue<ProvenanceCheck, Option<ConfigProvenance>>;

// Every member still checks the exact configuration source, product versions,
// child Run and (for dispatch) unexpired lease in one database snapshot. Keep a
// row for each rejected check; never reuse any answer for the next send gate.
async fn read_batch(
    conn: &mut PgConnection,
    checks: Vec<ProvenanceCheck>,
) -> Result<Vec<Option<ConfigProvenance>>, StoreError> {
    // Retain queue admission and cancellation, but a lone main-agent
    // check needs neither a JSON recordset nor a child/parent join.
    if let [check] = checks.as_slice() && check.run_id.is_none() {
        let source = read_main(conn, ConfigProvenanceScope {
            product_id: &check.product_id, session_id: &check.session_id,
            agent_id: &check.agent_id, config_seq: check.config_seq,
        }, check.token.as_deref()).await?;
        return Ok(vec![source]);
    }
    // The composite key already identifies at most one row. Keep the lookup
    // correlated so the estimated size of jsonb_to_recordset cannot turn a
    // small dispatch batch into a scan of unrelated sessions.
    type Row = (i64, Option<String>, Option<i64>, Option<i64>);
    let rows: Vec<Row> = query_as(concat!(
        "SELECT r.ordinal, a.source_principal, p.product_auth_version, p.product_key_version
         FROM ROWS FROM (jsonb_to_recordset($1::jsonb) AS (
             product_id text, session_id text, agent_id text, config_seq bigint, run_id text, token text
         )) WITH ORDINALITY AS r(product, session, agent, config_seq, run_id, token, ordinal)
         LEFT JOIN products p ON p.id = r.product AND p.status = 'enabled'
         LEFT JOIN LATERAL (
           SELECT a.source_principal FROM view_agent a
           WHERE a.product_id = p.id AND a.session_id = r.session AND a.agent_id = r.agent
           AND a.config_seq = r.config_seq AND a.creation_state = 'created'
           AND a.source_principal IS NOT NULL
           AND ((r.run_id IS NULL AND a.parent_agent_id IS NULL) OR (
               r.run_id IS NOT NULL AND a.run_id = r.run_id AND a.status = 'running'
               AND a.config IS NOT NULL AND a.config <> '{}' AND EXISTS (
                   SELECT 1 FROM view_agent parent WHERE parent.session_id = a.session_id
                     AND parent.agent_id = a.parent_agent_id AND parent.product_id = a.product_id
                     AND parent.parent_agent_id IS NULL AND parent.creation_state = 'created')))
           AND (r.token IS NULL OR EXISTS (
               SELECT 1 FROM lease l WHERE l.session_id = a.session_id AND l.agent_id = a.agent_id
                 AND l.product_id = a.product_id AND l.token = r.token AND l.expires_at > ", comparison_now!(), "))
           LIMIT 1
         ) AS a ON true
         ORDER BY r.ordinal"
    ))
    .bind(serde_json::to_value(&checks).map_err(StoreError::backend)?)
    .fetch_all(conn)
    .await
    .map_err(StoreError::backend)?;
    if rows.len() != checks.len() {
        return Err(StoreError::InconsistentState);
    }
    rows.into_iter().enumerate().map(|(i, (ordinal, source, auth, key))| {
        if ordinal != i as i64 + 1 {
            return Err(StoreError::InconsistentState);
        }
        Ok(ProvenanceCheck::verify(&checks[i].product_id, source, auth, key))
    }).collect()
}
