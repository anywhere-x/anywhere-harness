use sqlx_core::query_as::query_as;

use super::{MysqlProvider, ObserveTarget, Principal, StoreError, backend};
use crate::providers::mysql::database::{
    Checkout,
    read_batch::BatchRead,
};

use crate::store::observe::{ObserveAuthorization, WatermarkCheck, WatermarkRow};
use crate::store::read_batch::ReadPolicy;
type BatchRow = (bool, Option<i64>, Option<i64>);

impl BatchRead for WatermarkCheck {
    type Output = WatermarkRow;
    const SQL: &'static str = BATCH_SQL;

    fn read_policy() -> ReadPolicy<Self> {
        ReadPolicy::watermark()
    }

    async fn read_one(self, conn: Checkout) -> Result<WatermarkRow, StoreError> {
        let Self { product, session, agent, auth_version, key_version } = self;
        read_point(
            conn,
            Principal {
                product: &product,
                auth_version,
                key_version,
                expiry: None,
            },
            ObserveTarget {
                session_id: &session,
                agent_id: &agent,
            },
        )
        .await
    }

    async fn read_batch(conn: Checkout, json: String) -> Result<Vec<WatermarkRow>, StoreError> {
        Ok(read_batch(conn, json)
            .await?
            .into_iter()
            .map(|(authorized, revision, reset)| authorized.then_some((revision, reset)))
            .collect())
    }
}

pub(super) async fn read(
    provider: &MysqlProvider,
    auth: ObserveAuthorization<'_>,
    target: ObserveTarget<'_>,
) -> Result<WatermarkRow, StoreError> {
    if let Some(check) = WatermarkCheck::for_batch(auth, target) {
        return provider.watermark_batcher.read(provider, check).await;
    }
    let principal = Principal::new(auth)?;
    read_point(provider.checkout().await?, principal, target).await
}

async fn read_point(
    mut conn: Checkout,
    principal: Principal<'_>,
    target: ObserveTarget<'_>,
) -> Result<WatermarkRow, StoreError> {
    let row = query_as(include_str!("../observation_watermark.sql"))
        .bind(target.session_id)
        .bind(target.agent_id)
        .bind(target.session_id)
        .bind(principal.product)
        .bind(principal.auth_version)
        .bind(principal.key_version)
        .bind(principal.expiry)
        .bind(principal.expiry)
        .fetch_optional(&mut *conn)
        .await
        .map_err(backend)?;
    conn.finish_autocommit_read().await?;
    Ok(row)
}

// Same gates as the point query, with one row per input ordinal, even on
// denial. Binary collation matches the indexed product, session and agent keys.
const BATCH_SQL: &str = "SELECT product.id IS NOT NULL, target.rev, target.timeline_reset_rev
    FROM JSON_TABLE(?, '$[*]' COLUMNS (
        ordinal FOR ORDINALITY,
        product_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.product' ERROR ON ERROR,
        session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.session' ERROR ON ERROR,
        agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.agent' ERROR ON ERROR,
        auth_version BIGINT PATH '$.auth_version' ERROR ON ERROR,
        key_version BIGINT PATH '$.key_version' ERROR ON ERROR
    )) AS requested
    LEFT JOIN products AS product ON product.id = requested.product_id AND product.status = 'enabled'
        AND product.product_auth_version = requested.auth_version
        AND product.product_key_version = requested.key_version
    LEFT JOIN view_agent AS main ON main.main_session_id = requested.session_id
        AND main.creation_state = 'created' AND main.product_id = product.id
    LEFT JOIN view_agent AS target ON target.session_id = main.main_session_id
        AND target.agent_id = requested.agent_id AND target.creation_state = 'created'
        AND target.product_id = product.id
        AND (target.agent_id = main.agent_id OR target.parent_agent_id = main.agent_id)
        AND NOT EXISTS (SELECT 1 FROM archive_block
            WHERE session_id = main.main_session_id AND product_id = product.id)
    ORDER BY requested.ordinal";

async fn read_batch(
    mut conn: Checkout,
    json: String,
) -> Result<Vec<BatchRow>, StoreError> {
    let rows = query_as(BATCH_SQL)
        .bind(json)
        .fetch_all(&mut *conn)
        .await
        .map_err(backend)?;
    conn.finish_autocommit_read().await?;
    Ok(rows)
}
