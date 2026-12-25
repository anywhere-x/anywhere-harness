//! One logical database per round. Engine nodes write deployment-scoped keys
//! there. Drop deletes that database's keys so the next round can require it
//! to be empty. This fixture never flushes the whole server.

use std::{env, time::Duration};

use serde_json::{Value, json};

const BUDGET: Duration = Duration::from_secs(15);

pub(super) struct Redis {
    port: u16,
    database: i64,
    password: String,
    client: redis::Client,
    owned: bool,
}

impl Redis {
    /// `db_offset` selects this round's logical database. It must start empty.
    /// Drop reclaims it after the round owns it.
    pub(super) async fn empty(db_offset: i64) -> Self {
        let raw = env::var("ANYWHERE_TEST_REDIS_URL")
            .expect("set ANYWHERE_TEST_REDIS_URL to a dedicated test server");
        let mut info: redis::ConnectionInfo = raw
            .parse()
            .unwrap_or_else(|_| panic!("invalid ANYWHERE_TEST_REDIS_URL"));
        let redis::ConnectionAddr::Tcp(host, port) = &info.addr else {
            panic!("Redis fixture requires loopback TCP");
        };
        assert!(host == "127.0.0.1" && *port > 0);
        assert!(info.redis.db > 0, "choose a dedicated nonzero Redis DB");
        assert!(
            info.redis
                .username
                .as_deref()
                .is_none_or(|name| name == "default")
        );
        info.redis.db = info
            .redis
            .db
            .checked_add(db_offset)
            .expect("adjacent Redis DB");
        let mut fixture = Self {
            port: *port,
            database: info.redis.db,
            password: info
                .redis
                .password
                .clone()
                .filter(|password| !password.is_empty())
                .expect("Redis fixture password"),
            client: redis::Client::open(info)
                .unwrap_or_else(|_| panic!("create Redis fixture client")),
            owned: false,
        };
        assert_eq!(
            fixture.key_count().await,
            0,
            "fixture Redis logical DB is already in use"
        );
        fixture.owned = true;
        fixture
    }

    /// `components.message_bus` for a cluster `deployment.json`.
    pub(super) fn config(&self) -> Value {
        json!({ "type": "redis", "config": {
            "host": "127.0.0.1", "port": self.port, "db": self.database,
            "password": "${CLUSTER_FIXTURE_REDIS_PASSWORD}",
        }})
    }

    pub(super) fn password(&self) -> &str {
        &self.password
    }

    /// Leave one key behind, the way an engine round does when it is not reclaimed.
    pub(super) async fn leave_key(&self) {
        tokio::time::timeout(BUDGET, async {
            let mut connection = self.client.get_multiplexed_async_connection().await?;
            redis::cmd("SET")
                .arg("fixture-isolation-marker")
                .arg("1")
                .query_async::<()>(&mut connection)
                .await
        })
        .await
        .expect("Redis fixture timed out")
        .unwrap_or_else(|_| panic!("leave a key in the fixture Redis logical DB"));
    }

    /// Confirm the nodes really use the configured Redis logical DB.
    pub(super) async fn key_count(&self) -> u64 {
        tokio::time::timeout(BUDGET, async {
            let mut connection = self.client.get_multiplexed_async_connection().await?;
            redis::cmd("DBSIZE")
                .query_async::<u64>(&mut connection)
                .await
        })
        .await
        .expect("Redis fixture timed out")
        .unwrap_or_else(|_| panic!("connect to authenticated fixture Redis DB"))
    }
}

impl Drop for Redis {
    fn drop(&mut self) {
        if !self.owned {
            return;
        }
        let reclaimed = (|| {
            let mut connection = self
                .client
                .get_connection_with_timeout(Duration::from_secs(2))?;
            redis::cmd("FLUSHDB").query::<String>(&mut connection)
        })();
        if reclaimed.is_err() && !std::thread::panicking() {
            panic!("redis fixture did not reclaim its logical database");
        }
    }
}
