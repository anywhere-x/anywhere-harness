use std::collections::BTreeSet;

use sqlx_core::{query::query, query_as::query_as, row::Row};
use sqlx_postgres::PgConnection;

use crate::providers::directory_sql::{DirectoryDialect, agent_fields};
use crate::store::{
    ConfigProvenanceScope, StoreError, subagent_directory::DirectoryAgent,
    subagent_status::{self, StatusAccess, StatusError, StatusRead, SubagentStatusStore,
        sql::{Bind, Card, CardRow, Cards, SqlDialect, Fact, Query, Snapshot}},
};

use super::{PostgresProvider, super::config_provenance::config_provenance_at};

impl SubagentStatusStore for PostgresProvider {
    async fn subagent_status(
        &self, caller: ConfigProvenanceScope<'_>, child: &str, access: StatusAccess,
    ) -> Result<StatusRead, StatusError> {
        access.validate(caller, child)?;
        let (session, parent, product, child) = (
            caller.session_id.to_owned(), caller.agent_id.to_owned(),
            caller.product_id.to_owned(), child.to_owned(),
        );
        let config_seq = caller.config_seq;
        self.read_snapshot(move |db| Box::pin(async move {
            let caller = ConfigProvenanceScope {
                session_id: &session, agent_id: &parent, product_id: &product, config_seq,
            };
            if config_provenance_at(db, caller, access.lease()).await?.is_none() {
                return Err(StoreError::Forbidden);
            }
            let sql = SqlDialect::Postgres.child(agent_fields(DirectoryDialect::Postgres), matches!(access, StatusAccess::Dispatch { .. }));
            let row = query(&sql).bind(&session).bind(&child).bind(&product).bind(&parent)
                .fetch_optional(&mut *db).await.map_err(StoreError::backend)?
                .ok_or(StoreError::AgentNotFound)?;
            if let StatusAccess::Dispatch { query, .. } = access {
                use super::subagent_directory::agent_row;
                let get = |i| row.try_get::<Option<String>, _>(i).map_err(StoreError::backend);
                let text = |i| row.try_get::<String, _>(i).map_err(StoreError::backend);
                let agent = DirectoryAgent::decode(agent_row((
                    text(0)?, get(1)?, get(2)?, text(3)?, text(4)?, get(5)?,
                    row.try_get(6).map_err(StoreError::backend)?, row.try_get(7).map_err(StoreError::backend)?,
                    get(8)?, get(9)?, get(10)?, row.try_get(11).map_err(StoreError::backend)?,
                    get(12)?,
                ))?)?;
                let rev = row.try_get(13).map_err(StoreError::backend)?;
                let reset = row.try_get(14).map_err(StoreError::backend)?;
                let mut reader = Reader { db, product: &product, session: &session, child: &child };
                Ok(subagent_status::read(&mut reader, agent, rev, reset, query).await)
            } else {
                Ok(Ok(StatusRead::Checked))
            }
        })).await?
    }
}

struct Reader<'a> { db: &'a mut PgConnection, product: &'a str, session: &'a str, child: &'a str }

impl Reader<'_> {
    async fn query<T>(&mut self, query: Query) -> Result<Vec<T>, StoreError>
    where T: for<'r> sqlx_core::from_row::FromRow<'r, sqlx_postgres::PgRow> + Send + Unpin {
        let mut statement = query_as(&query.sql);
        for arg in query.args {
            statement = match arg {
                Bind::Text(text) => statement.bind(text),
                Bind::Integer(number) => statement.bind(number),
            };
        }
        statement.fetch_all(&mut *self.db).await.map_err(StoreError::backend)
    }
}

impl Snapshot for Reader<'_> {
    async fn cards(&mut self, cards: Cards<'_>) -> Result<Vec<Card>, StoreError> {
        self.query::<CardRow>(Query::cards(SqlDialect::Postgres, self.product, self.session, self.child, cards))
            .await?.into_iter().map(Card::try_from).collect()
    }
    async fn facts(&mut self, seqs: BTreeSet<i64>) -> Result<Vec<Fact>, StoreError> {
        self.query(Query::facts(SqlDialect::Postgres, self.product, self.session, self.child, seqs)).await
    }
    async fn argument_fact(&mut self, card: &Card, call: &str, approval_before: Option<i64>) -> Result<Option<Fact>, StoreError> {
        Ok(self.query(Query::argument_fact(SqlDialect::Postgres, self.product, self.session, self.child, card, call, approval_before)).await?.pop())
    }
}
