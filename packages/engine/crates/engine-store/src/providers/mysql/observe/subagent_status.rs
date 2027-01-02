use std::collections::BTreeSet;

use sqlx_core::{query::query, query_as::query_as, row::Row};
use sqlx_mysql::MySqlConnection;

use crate::providers::directory_sql::{DirectoryDialect, agent_fields};
use crate::store::{
    ConfigProvenanceScope, StoreError, subagent_directory::DirectoryAgent,
    subagent_status::{self, StatusAccess, StatusError, StatusRead, SubagentStatusStore,
        sql::{Bind, Card, CardRow, Cards, SqlDialect, Fact, Query, Snapshot}},
};

use super::{MysqlProvider, backend, begin_read_snapshot, super::config_provenance::config_provenance_at};

impl SubagentStatusStore for MysqlProvider {
    async fn subagent_status(
        &self, caller: ConfigProvenanceScope<'_>, child: &str, access: StatusAccess,
    ) -> Result<StatusRead, StatusError> {
        access.validate(caller, child)?;
        self.bounded(async {
            let mut db = begin_read_snapshot(self).await?;
            if config_provenance_at(&mut db, caller, access.lease()).await?.is_none() {
                return Err(StoreError::Forbidden);
            }
            let sql = SqlDialect::Mysql.child(agent_fields(DirectoryDialect::Mysql), matches!(access, StatusAccess::Dispatch { .. }));
            let row = query(&sql).bind(caller.session_id).bind(child).bind(caller.product_id).bind(caller.agent_id)
                .fetch_optional(&mut *db).await.map_err(backend)?.ok_or(StoreError::AgentNotFound)?;
            let result = if let StatusAccess::Dispatch { query, .. } = access {
                let get = |i| row.try_get::<Option<String>, _>(i).map_err(backend);
                let text = |i| row.try_get::<String, _>(i).map_err(backend);
                let agent = DirectoryAgent::decode((
                    text(0)?, get(1)?, get(2)?, text(3)?, text(4)?, get(5)?,
                    get(6)?, get(7)?, get(8)?, get(9)?, get(10)?, row.try_get(11).map_err(backend)?,
                    get(12)?,
                ))?;
                let rev = row.try_get(13).map_err(backend)?;
                let reset = row.try_get(14).map_err(backend)?;
                let mut reader = Reader { db: &mut db, product: caller.product_id, session: caller.session_id, child };
                subagent_status::read(&mut reader, agent, rev, reset, query).await
            } else {
                Ok(StatusRead::Checked)
            };
            db.commit().await?;
            Ok(result)
        }).await?
    }
}

struct Reader<'a> { db: &'a mut MySqlConnection, product: &'a str, session: &'a str, child: &'a str }

impl Reader<'_> {
    async fn query<T>(&mut self, query: Query) -> Result<Vec<T>, StoreError>
    where T: for<'r> sqlx_core::from_row::FromRow<'r, sqlx_mysql::MySqlRow> + Send + Unpin {
        let mut statement = query_as(&query.sql);
        for arg in query.args {
            statement = match arg {
                Bind::Text(text) => statement.bind(text),
                Bind::Integer(number) => statement.bind(number),
            };
        }
        statement.fetch_all(&mut *self.db).await.map_err(backend)
    }
}

impl Snapshot for Reader<'_> {
    async fn cards(&mut self, cards: Cards<'_>) -> Result<Vec<Card>, StoreError> {
        self.query::<CardRow>(Query::cards(SqlDialect::Mysql, self.product, self.session, self.child, cards))
            .await?.into_iter().map(Card::try_from).collect()
    }
    async fn facts(&mut self, seqs: BTreeSet<i64>) -> Result<Vec<Fact>, StoreError> {
        self.query(Query::facts(SqlDialect::Mysql, self.product, self.session, self.child, seqs)).await
    }
    async fn argument_fact(&mut self, card: &Card, call: &str, approval_before: Option<i64>) -> Result<Option<Fact>, StoreError> {
        Ok(self.query(Query::argument_fact(SqlDialect::Mysql, self.product, self.session, self.child, card, call, approval_before)).await?.pop())
    }
}
