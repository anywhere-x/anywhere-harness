pub(super) use crate::store::config_provenance::ProvenanceCheck;

use sqlx_core::query_as::query_as;
use sqlx_mysql::MySqlConnection;

use crate::store::{ChildDispatchScope, ConfigProvenance, ConfigProvenanceScope, ConfigProvenanceStore, LeaseToken, StoreError};

use super::database::{
    Checkout, MysqlProvider, backend, comparison_now,
    read_batch::BatchRead,
};

impl ConfigProvenanceStore for MysqlProvider {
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
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let current: bool = sqlx_core::query_scalar::query_scalar(concat!(
                "SELECT EXISTS (
                   SELECT 1 FROM view_agent a
                   JOIN products p ON p.id = a.product_id AND p.status = 'enabled'
                   JOIN lease l ON l.product_id = a.product_id
                               AND l.session_id = a.session_id AND l.agent_id = a.agent_id
                   WHERE a.session_id = ? AND a.agent_id = ? AND a.product_id = ?
                     AND a.run_id = ? AND a.status = 'running' AND a.creation_state = 'created'
                     AND p.product_auth_version = ? AND p.product_key_version = ?
                     AND l.token = ? AND l.expires_at > ", comparison_now!(), "
                     AND (a.parent_agent_id IS NULL OR EXISTS (
                         SELECT 1 FROM view_agent parent WHERE parent.session_id = a.session_id
                           AND parent.agent_id = a.parent_agent_id AND parent.product_id = a.product_id
                           AND parent.parent_agent_id IS NULL AND parent.creation_state = 'created'))
                 )",
            ))
            .bind(scope.session_id).bind(scope.agent_id).bind(scope.product_id).bind(scope.run_id)
            .bind(source.product_auth_version).bind(source.product_key_version).bind(&token.0)
            .fetch_one(&mut *conn).await.map_err(backend)?;
            conn.finish_autocommit_read().await?;
            Ok(current)
        }).await
    }
}

impl MysqlProvider {
    async fn read_child_config_provenance(
        &self,
        scope: ChildDispatchScope<'_>,
        token: Option<&LeaseToken>,
    ) -> Result<Option<ConfigProvenance>, StoreError> {
        if scope.sequence().is_none() {
            return Ok(None);
        }
        let agent = ConfigProvenanceScope {
            product_id: scope.product_id,
            session_id: scope.session_id,
            agent_id: scope.agent_id,
            config_seq: scope.config_seq,
        };
        self.read_provenance(agent, Some(scope.run_id), token).await
    }

    async fn read_config_provenance(
        &self,
        scope: ConfigProvenanceScope<'_>,
        token: Option<&LeaseToken>,
    ) -> Result<Option<ConfigProvenance>, StoreError> {
        if scope.sequence().is_none() {
            return Ok(None);
        }
        self.read_provenance(scope, None, token).await
    }

    async fn read_provenance(
        &self,
        scope: ConfigProvenanceScope<'_>,
        run_id: Option<&str>,
        token: Option<&LeaseToken>,
    ) -> Result<Option<ConfigProvenance>, StoreError> {
        self.bounded(async {
            let Some(check) = ProvenanceCheck::bounded(scope, run_id, token) else {
                return read_point(self.checkout().await?, scope, run_id, token).await;
            };
            self.provenance_batcher.read(self, check).await
        }).await
    }
}

impl BatchRead for ProvenanceCheck {
    type Output = Option<ConfigProvenance>;
    const SQL: &'static str = BATCH_SQL;

    fn execution_session(&self) -> Option<&str> { self.session() }

    async fn read_one(self, conn: Checkout) -> Result<Self::Output, StoreError> {
        let scope = ConfigProvenanceScope {
            product_id: &self.product_id,
            session_id: &self.session_id,
            agent_id: &self.agent_id,
            config_seq: self.config_seq,
        };
        let token = self.token.map(LeaseToken);
        read_point(conn, scope, self.run_id.as_deref(), token.as_ref()).await
    }

    async fn read_batch(mut conn: Checkout, json: String) -> Result<Vec<Self::Output>, StoreError> {
        type Row = (String, Option<String>, Option<i64>, Option<i64>);
        let rows: Vec<Row> = query_as(BATCH_SQL).bind(json).fetch_all(&mut *conn).await.map_err(backend)?;
        conn.finish_autocommit_read().await?;
        Ok(rows.into_iter().map(|(product, source, auth, key)| {
            ProvenanceCheck::verify(&product, source, auth, key)
        }).collect())
    }
}

// Keep the row for each request even on rejection. The optional Run and
// credential describe that request only, and the clock is sampled by MySQL.
const BATCH_SQL: &str = concat!(
    "SELECT requested.product_id COLLATE utf8mb4_0900_ai_ci, a.source_principal,
            p.product_auth_version, p.product_key_version
     FROM JSON_TABLE(?, '$[*]' COLUMNS (
        ordinal FOR ORDINALITY,
        product_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.product_id' ERROR ON ERROR,
        session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.session_id' ERROR ON ERROR,
        agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.agent_id' ERROR ON ERROR,
        config_seq BIGINT PATH '$.config_seq' ERROR ON ERROR,
        run_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.run_id' ERROR ON ERROR,
        token LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.token' ERROR ON ERROR
     )) AS requested
     LEFT JOIN products p ON p.id = requested.product_id AND p.status = 'enabled'
     LEFT JOIN view_agent a ON a.product_id = p.id
       AND a.session_id = requested.session_id AND a.agent_id = requested.agent_id
       AND a.config_seq = requested.config_seq AND a.creation_state = 'created'
       AND a.source_principal IS NOT NULL
       AND ((requested.run_id IS NULL AND a.parent_agent_id IS NULL)
         OR (requested.run_id IS NOT NULL AND a.run_id = requested.run_id AND a.status = 'running'
           AND a.config IS NOT NULL AND a.config <> '{}'
           AND EXISTS (SELECT 1 FROM view_agent parent WHERE parent.product_id = a.product_id
               AND parent.session_id = a.session_id AND parent.agent_id = a.parent_agent_id
               AND parent.parent_agent_id IS NULL AND parent.creation_state = 'created')))
       AND (requested.token IS NULL OR EXISTS (
           SELECT 1 FROM lease l WHERE l.product_id = a.product_id
             AND l.session_id = a.session_id AND l.agent_id = a.agent_id
             AND l.token = requested.token AND l.expires_at > ", comparison_now!(), "))
     ORDER BY requested.ordinal"
);

async fn read_point(
    mut conn: Checkout,
    scope: ConfigProvenanceScope<'_>,
    run_id: Option<&str>,
    token: Option<&LeaseToken>,
) -> Result<Option<ConfigProvenance>, StoreError> {
    let source = if let Some(run_id) = run_id {
        let Some(sequence) = scope.sequence() else {
            return Ok(None);
        };
        let token = token.map(|token| &token.0);
        let row: Option<(String, i64, i64)> = query_as(concat!(
            "SELECT a.source_principal, p.product_auth_version, p.product_key_version
             FROM view_agent a
             JOIN view_agent parent ON parent.session_id = a.session_id
               AND parent.agent_id = a.parent_agent_id AND parent.product_id = a.product_id
               AND parent.parent_agent_id IS NULL AND parent.creation_state = 'created'
             JOIN products p ON p.id = a.product_id AND p.status = 'enabled'
             WHERE a.session_id = ? AND a.agent_id = ? AND a.product_id = ?
               AND a.config_seq = ? AND a.run_id = ? AND a.status = 'running'
               AND a.creation_state = 'created' AND a.config IS NOT NULL AND a.config <> '{}'
               AND a.source_principal IS NOT NULL
               AND (? IS NULL OR EXISTS (
                   SELECT 1 FROM lease l WHERE l.product_id = a.product_id
                     AND l.session_id = a.session_id AND l.agent_id = a.agent_id
                     AND l.token = ? AND l.expires_at > ", comparison_now!(), "))"
        ))
        .bind(scope.session_id).bind(scope.agent_id).bind(scope.product_id)
        .bind(sequence).bind(run_id).bind(token).bind(token)
        .fetch_optional(&mut *conn).await.map_err(backend)?;
        row.and_then(|(source, auth, key)| ConfigProvenance::verify(scope.product_id, &source, auth, key))
    } else {
        config_provenance_at(&mut conn, scope, token).await?
    };
    conn.finish_autocommit_read().await?;
    Ok(source)
}

pub(super) async fn config_provenance_at(
    conn: &mut MySqlConnection,
    scope: ConfigProvenanceScope<'_>,
    token: Option<&LeaseToken>,
) -> Result<Option<ConfigProvenance>, StoreError> {
    let Some(sequence) = scope.sequence() else {
        return Ok(None);
    };
    let token = token.map(|t| &t.0);
    let row: Option<(String, i64, i64)> = query_as(concat!(
        "SELECT a.source_principal, p.product_auth_version, p.product_key_version
         FROM view_agent a JOIN products p ON p.id = a.product_id
         WHERE a.session_id = ? AND a.agent_id = ? AND a.product_id = ?
           AND a.config_seq = ? AND a.parent_agent_id IS NULL
           AND a.creation_state = 'created' AND p.status = 'enabled'
           AND a.source_principal IS NOT NULL
           AND (? IS NULL OR EXISTS (
                SELECT 1 FROM lease l WHERE l.product_id = a.product_id AND l.session_id = a.session_id
                AND l.agent_id = a.agent_id AND l.token = ? AND l.expires_at > ",
        comparison_now!(), "))"
    ))
    .bind(scope.session_id)
    .bind(scope.agent_id)
    .bind(scope.product_id)
    .bind(sequence)
    .bind(token)
    .bind(token)
    .fetch_optional(conn)
    .await
    .map_err(backend)?;
    Ok(row.and_then(|(source, auth, key)| ConfigProvenance::verify(scope.product_id, &source, auth, key)))
}
