//! L-11 storage operations for the trusted, exclusively guarded SQLite startup boundary.

use std::{num::NonZeroU16, path::Path};

use rusqlite::params;
use tokio::task::spawn_blocking;

use crate::store::{StoreError, valid_identifier};

use super::{SqliteStore, executor::BlockingConnection};

const PAGE_LIMIT: usize = 100;

#[derive(Clone)]
pub struct LeaseCursor {
    product_id: String,
    session_id: String,
    agent_id: String,
}

pub struct LeasePage {
    holder: String,
    rows: Vec<OldLease>,
}

struct OldLease {
    key: LeaseCursor,
    holder: String,
    token: String,
}

impl LeasePage {
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// The primary key to resume after, if this page could have a successor.
    pub fn next_cursor(&self) -> Option<LeaseCursor> {
        if self.rows.len() == PAGE_LIMIT {
            self.rows.last().map(|row| row.key.clone())
        } else {
            None
        }
    }
}

/// A separate bounded SQLite connection. Callers must hold the deployment and node locks
/// for this path before constructing it and until the last operation has returned.
/// Ordinary Store construction and its standard lease operations never enter this path.
pub struct SqliteLeaseRecovery {
    connection: BlockingConnection,
    holder: String,
}

impl SqliteLeaseRecovery {
    pub async fn open(path: &Path, holder: &str) -> Result<Self, StoreError> {
        if !valid_identifier(holder) {
            return Err(StoreError::InvalidIdentity);
        }
        let path = path.to_owned();
        let store = spawn_blocking(move || SqliteStore::open(&path))
            .await
            .map_err(StoreError::backend)??;
        Ok(Self {
            connection: BlockingConnection::new(store, NonZeroU16::MIN),
            holder: holder.to_owned(),
        })
    }

    pub async fn old_page(&self, after: Option<LeaseCursor>) -> Result<LeasePage, StoreError> {
        let reservation = self.connection.reserve()?;
        let holder = self.holder.clone();
        self.connection
            .run(reservation, move |store| {
                let mut statement = store.connection()?.prepare_cached(
                    "SELECT product_id, session_id, agent_id, holder, token FROM lease
                     WHERE (product_id, session_id, agent_id) > (?1, ?2, ?3) AND holder <> ?4
                     ORDER BY product_id, session_id, agent_id LIMIT ?5",
                )?;
                let lower = after.unwrap_or_else(|| LeaseCursor {
                    product_id: String::new(),
                    session_id: String::new(),
                    agent_id: String::new(),
                });
                let rows = statement
                    .query_map(
                        params![lower.product_id, lower.session_id, lower.agent_id, holder, PAGE_LIMIT as i64],
                        |row| {
                            Ok(OldLease {
                                key: LeaseCursor {
                                    product_id: row.get(0)?,
                                    session_id: row.get(1)?,
                                    agent_id: row.get(2)?,
                                },
                                holder: row.get(3)?,
                                token: row.get(4)?,
                            })
                        },
                    )?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(LeasePage { holder, rows })
            })
            .await
    }

    /// Replace only the exact read credentials. Replacement grants no time to execute.
    pub async fn revoke_page(&self, page: LeasePage) -> Result<usize, StoreError> {
        if page.holder != self.holder {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.connection.reserve()?;
        self.connection
            .run(reservation, move |store| {
                store.write(|transaction| {
                    let mut update = transaction.prepare_cached(
                        "UPDATE lease SET token = hex(randomblob(16)), holder = ?1,
                                          expires_at = unixepoch('subsec')
                         WHERE product_id = ?2 AND session_id = ?3 AND agent_id = ?4
                           AND holder = ?5 AND token = ?6
                           AND holder <> ?1",
                    )?;
                    let mut revoked = 0;
                    for old in page.rows {
                        revoked += update.execute(params![
                            page.holder,
                            old.key.product_id,
                            old.key.session_id,
                            old.key.agent_id,
                            old.holder,
                            old.token,
                        ])?;
                    }
                    Ok(revoked)
                })
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use crate::store::{LeaseStatus, LeaseStore, LeaseToken};

    use super::{super::SqliteProvider, *};

    // @scenario node-lock-identity@90b5121d1edffddf
    #[tokio::test]
    async fn revocation_is_paged_and_fences_only_the_exact_old_credentials() {
        let cwd = tempfile::tempdir().unwrap();
        let path = cwd.path().join("engine.db");
        let mut database = SqliteStore::open(&path).unwrap();
        database.connection().unwrap().execute_batch(
            "WITH RECURSIVE ids(id) AS (VALUES(0) UNION ALL SELECT id + 1 FROM ids WHERE id < 202)
             INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
                 SELECT 'fixture', printf('s-%03d', id), 'm', 'old-token', 'old', unixepoch('subsec') + 3600 FROM ids;
             INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
                 VALUES ('fixture', 's-active', 'm', 'active-token', 'current', unixepoch('subsec') + 3600);
             INSERT INTO view_agent (product_id, session_id, agent_id, creation_state, status,
                                     folded_through, rev, agent_rev, inbox_rev)
                 VALUES ('fixture', 's-002', 'm', 'created', 'idle', 1, 1, 1, 0);",
        ).unwrap();
        let ordinary = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        let obsolete = LeaseToken("old-token".into());
        assert!(matches!(
            ordinary
                .lease_status("s-002", "m", &obsolete)
                .await
                .unwrap(),
            LeaseStatus::Held { .. }
        ));
        let recovery = SqliteLeaseRecovery::open(&path, "current").await.unwrap();
        let first = recovery.old_page(None).await.unwrap();
        assert_eq!(first.rows.len(), 100);
        let cursor = first.next_cursor().unwrap();

        // A concurrent writer replaced two read rows. The holder even stays the same on one row.
        database
            .connection()
            .unwrap()
            .execute_batch(
                "UPDATE lease SET token = 'different-token' WHERE session_id = 's-000';
             UPDATE lease SET token = 'new-token', holder = 'current' WHERE session_id = 's-001';",
            )
            .unwrap();
        assert_eq!(recovery.revoke_page(first).await.unwrap(), 98);
        let second = recovery.old_page(Some(cursor)).await.unwrap();
        assert_eq!(second.rows.len(), 100);
        let cursor = second.next_cursor().unwrap();
        assert_eq!(recovery.revoke_page(second).await.unwrap(), 100);
        let last = recovery.old_page(Some(cursor)).await.unwrap();
        assert_eq!(last.rows.len(), 3);
        assert!(last.next_cursor().is_none());
        assert_eq!(recovery.revoke_page(last).await.unwrap(), 3);

        let count: i64 = database
            .connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM lease WHERE holder = 'current' AND token != 'old-token'
              AND expires_at <= unixepoch('subsec')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 201);
        for (session, token) in [
            ("s-000", "different-token"),
            ("s-001", "new-token"),
            ("s-active", "active-token"),
        ] {
            assert!(matches!(
                database
                    .lease_status(session, "m", &LeaseToken(token.into()))
                    .unwrap(),
                LeaseStatus::Held { .. }
            ));
        }
        assert_eq!(
            database.renew_lease("s-002", "m", &obsolete).unwrap(),
            LeaseStatus::Lost
        );
        assert!(!database.release_lease("s-002", "m", &obsolete).unwrap());
        assert!(matches!(
            database.write(|tx| SqliteStore::require_lease(tx, "s-002", "m", &obsolete)),
            Err(StoreError::LeaseDenied)
        ));
        assert!(
            database
                .acquire_lease("s-002", "m", "current")
                .unwrap()
                .is_some()
        );
    }
}
