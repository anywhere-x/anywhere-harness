use std::{collections::BTreeSet, future::ready};

use rusqlite::{OptionalExtension, Row, Transaction, params, params_from_iter, types::Value};

use crate::providers::directory_sql::{DirectoryDialect, agent_fields};
use crate::store::{
    ConfigProvenanceScope, StoreError, subagent_directory::DirectoryAgent,
    subagent_status::{self, StatusAccess, StatusError, StatusRead, SubagentStatusStore,
        sql::{Bind, Card, CardRow, Cards, SqlDialect, Fact, Query, Snapshot}},
};

use super::{SqliteProvider, super::config_provenance::config_provenance_at};

impl SubagentStatusStore for SqliteProvider {
    async fn subagent_status(
        &self, caller: ConfigProvenanceScope<'_>, child: &str, access: StatusAccess,
    ) -> Result<StatusRead, StatusError> {
        access.validate(caller, child)?;
        let (session, parent, product, child) = (
            caller.session_id.to_owned(), caller.agent_id.to_owned(),
            caller.product_id.to_owned(), child.to_owned(),
        );
        let config_seq = caller.config_seq;
        let reservation = self.observations.reserve()?;
        self.observations.run(reservation, move |store| {
            let tx = store.connection()?.unchecked_transaction()?;
            let caller = ConfigProvenanceScope {
                session_id: &session, agent_id: &parent, product_id: &product, config_seq,
            };
            if config_provenance_at(&tx, caller, access.lease())?.is_none() {
                return Err(StoreError::Forbidden);
            }
            let scope = params![session, child, product, parent];
            let result = if let StatusAccess::Dispatch { query, .. } = access {
                let state = tx.prepare_cached(&SqlDialect::Sqlite.child(agent_fields(DirectoryDialect::Sqlite), true))?.query_row(scope, |row| {
                    Ok(((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?,
                         row.get(6)?, row.get(7)?, row.get(8)?, row.get(9)?, row.get(10)?, row.get(11)?, row.get(12)?),
                        row.get(13)?, row.get(14)?))
                }).optional()?.ok_or(StoreError::AgentNotFound)?;
                let mut snapshot = Reader { tx: &tx, product: &product, session: &session, child: &child };
                subagent_status::read_sync(subagent_status::read(
                    &mut snapshot, DirectoryAgent::decode(state.0)?, state.1, state.2, query,
                ))
            } else {
                tx.prepare_cached(&SqlDialect::Sqlite.child(agent_fields(DirectoryDialect::Sqlite), false))?.query_row(scope, |_| Ok(()))
                    .optional()?.ok_or(StoreError::AgentNotFound)?;
                Ok(StatusRead::Checked)
            };
            tx.commit()?;
            Ok(result)
        }).await?
    }
}

struct Reader<'a> {
    tx: &'a Transaction<'a>,
    product: &'a str,
    session: &'a str,
    child: &'a str,
}

impl Reader<'_> {
    fn query<T>(&self, query: Query, row: impl FnMut(&Row<'_>) -> rusqlite::Result<T>) -> Result<Vec<T>, StoreError> {
        let values = query.args.into_iter().map(|value| match value {
            Bind::Text(text) => Value::Text(text),
            Bind::Integer(number) => Value::Integer(number),
        });
        Ok(self.tx.prepare_cached(&query.sql)?.query_map(params_from_iter(values), row)?
            .collect::<rusqlite::Result<_>>()?)
    }
}

impl Snapshot for Reader<'_> {
    fn cards(&mut self, cards: Cards<'_>) -> impl Future<Output = Result<Vec<Card>, StoreError>> + Send {
        let query = Query::cards(SqlDialect::Sqlite, self.product, self.session, self.child, cards);
        ready(self.query(query, |r| -> rusqlite::Result<CardRow> {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?, r.get(7)?, r.get(8)?))
        }).and_then(|rows| rows.into_iter().map(Card::try_from).collect()))
    }

    fn facts(&mut self, seqs: BTreeSet<i64>) -> impl Future<Output = Result<Vec<Fact>, StoreError>> + Send {
        ready(self.query(Query::facts(SqlDialect::Sqlite, self.product, self.session, self.child, seqs), fact))
    }

    fn argument_fact(&mut self, card: &Card, call: &str, approval_before: Option<i64>) -> impl Future<Output = Result<Option<Fact>, StoreError>> + Send {
        ready(self.query(Query::argument_fact(SqlDialect::Sqlite, self.product, self.session, self.child, card, call, approval_before), fact)
            .map(|mut rows| rows.pop()))
    }

}

fn fact(row: &Row<'_>) -> rusqlite::Result<Fact> {
    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?, row.get(7)?, row.get(8)?))
}
