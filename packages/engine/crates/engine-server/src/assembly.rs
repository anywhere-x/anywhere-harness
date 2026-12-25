//! Select the Store and MessageBus for one process. Only SQLite needs a local deployment guard.

use std::{future::Future, num::NonZeroU16, pin::Pin, sync::Arc, time::Duration};

use anywhere_engine_store::providers::{
    mysql::MysqlProvider,
    postgres::PostgresProvider,
    sqlite::{SqliteProvider, health::SqliteProbes},
};
use redis::{ConnectionAddr, ConnectionInfo, RedisConnectionInfo};
use tokio::{sync::watch, task::spawn_blocking};

use crate::{
    Node,
    admin::{AdminConfig, AdminRouter, AdminService},
    config::{BusSettings, DeploymentMode, StoreSettings},
    message_bus::SharedMessageBus,
    process_log::ProcessLog,
    realtime::LocalObservation,
    recovery::{LocalRecovery, RecoveryBarrier, RecoveryError},
    redis_observation::RedisObservation,
    serve_node,
    storage::StorageLocation,
};

const STORE_BUDGET: Duration = Duration::from_secs(5);
const SQLITE_PATROL_OPENINGS: usize = 32;

// A synchronized burst can require one outstanding Store operation per Run.
// Scale the bounded waiting room, not the three connections or patrol fan-out.
fn sqlite_queue_capacity(max_active_runs: usize) -> NonZeroU16 {
    let capacity = max_active_runs.max(2 * SQLITE_PATROL_OPENINGS);
    u16::try_from(capacity).ok().and_then(NonZeroU16::new).expect("validated SQLite queue capacity")
}

pub(crate) async fn run(
    mode: DeploymentMode,
    store: StoreSettings,
    bus: BusSettings,
    mut node: Node,
    local_guard: &mut Option<Arc<LocalRecovery>>,
) -> Result<(), String> {
    let admin_config = node.admin.take().map(AdminConfig::prepare).transpose()?;
    // CF-30: one builder for every Store, from the deployment's own codec. A card
    // is masked with the configuration in force for the step that produced it.
    let masks = || crate::secrets::model_mask::factory(node.secrets.clone());

    match (mode, store, bus) {
        (DeploymentMode::Single, StoreSettings::Sqlite { path }, BusSettings::InProcess) => {
            let node_id = Arc::clone(&node.id);
            let (path, authority) = spawn_blocking(move || {
                let storage = Arc::new(StorageLocation::prepare(&path)?);
                let path = storage.path.clone();
                let authority = Arc::new(LocalRecovery::acquire(storage, node_id)?);
                Ok::<_, String>((path, authority))
            })
            .await
            .map_err(|_| "cannot prepare SQLite storage")??;
            // A blocking task can still own the database after its async caller exits.
            *local_guard = Some(Arc::clone(&authority));
            let store = SqliteProvider::open(&path, sqlite_queue_capacity(node.max_active_runs))
                .await
                // StoreError's Display is safe for startup logs. Never expand its source chain.
                .map_err(|error| format!("cannot initialize SQLite store: {error}"))?
                .with_output_mask_factory(masks());
            let probes = Box::new(LocalProbes {
                provider: store.clone(),
                probes: SqliteProbes::new(path),
            });
            let bus = Arc::new(LocalObservation::new());
            // AM-01: the administrator is read or created before recovery work starts.
            let admin = match admin_config {
                Some(settings) => Some(AdminRouter::Sqlite(
                    AdminService::bootstrap(store.clone(), settings).await?,
                )),
                None => None,
            };
            serve_node(node, store, bus, probes, StartupAuthority::Single(authority), admin,
                SQLITE_PATROL_OPENINGS).await
        }
        (
            DeploymentMode::Cluster,
            StoreSettings::Postgres { dsn, schema, min_pool_size, max_pool_size, statement_cache_size },
            bus @ BusSettings::Redis { .. },
        ) => {
            let store = PostgresProvider::connect_deployment(&dsn, &schema, max_pool_size, statement_cache_size)
                .await
                .map_err(|_| "cannot connect to PostgreSQL store")?;
            store.warm_pool(min_pool_size).await.map_err(|_| "cannot prepare PostgreSQL connections")?;
            store.initialize_schema().await.map_err(|_| "cannot initialize PostgreSQL schema")?;
            let store = store.with_output_mask_factory(masks());
            let bus = redis_bus(bus, &store.message_bus_namespace())?;
            let admin = match admin_config {
                Some(config) => Some(AdminRouter::Postgres(
                    AdminService::bootstrap(store.clone(), config).await?,
                )),
                None => None,
            };
            let probes = Box::new(store.clone());
            let result = serve_node(node, store.clone(), bus, probes, StartupAuthority::ExpiryOnly, admin,
                max_pool_size.get() as usize).await;
            let closed = store.close().await.map_err(|_| "PostgreSQL connections did not drain".to_owned());
            result.and(closed)
        }
        (
            DeploymentMode::Cluster,
            StoreSettings::Mysql { dsn, min_pool_size, max_pool_size, statement_cache_size },
            bus @ BusSettings::Redis { .. },
        ) => {
            let store = MysqlProvider::connect_dsn_with_pool(&dsn, min_pool_size, max_pool_size, STORE_BUDGET, statement_cache_size)
                .await
                .map_err(|_| "cannot connect to MySQL store")?;
            store.initialize_schema().await.map_err(|_| "cannot initialize MySQL schema")?;
            let store = store.with_output_mask_factory(masks());
            let bus = redis_bus(bus, &store.message_bus_namespace())?;
            let admin = match admin_config {
                Some(config) => Some(AdminRouter::Mysql(
                    AdminService::bootstrap(store.clone(), config).await?,
                )),
                None => None,
            };
            let probes = Box::new(store.clone());
            serve_node(node, store, bus, probes, StartupAuthority::ExpiryOnly, admin,
                max_pool_size.get() as usize).await
        }
        _ => Err("deployment mode and Store or MessageBus implementations do not match".into()),
    }
}

fn redis_bus(settings: BusSettings, namespace: &str) -> Result<SharedMessageBus, &'static str> {
    let BusSettings::Redis { host, port, db, password } = settings else {
        return Err("cluster requires the Redis message bus");
    };
    let client = redis::Client::open(ConnectionInfo {
        addr: ConnectionAddr::Tcp(host, port),
        redis: RedisConnectionInfo { db, password, ..RedisConnectionInfo::default() },
    })
    .map_err(|_| "cannot configure Redis message bus")?;
    let bus = RedisObservation::new(client, namespace)
        .map_err(|_| "cannot initialize Redis message bus")?;
    Ok(Arc::new(bus))
}

pub(crate) enum StartupAuthority {
    Single(Arc<LocalRecovery>),
    ExpiryOnly,
}

type RecoveryTask = tokio::task::JoinHandle<Result<(), RecoveryError>>;

impl StartupAuthority {
    pub(crate) fn mode_guard(&self) -> Option<bool> {
        match self {
            Self::Single(_) => Some(true),
            Self::ExpiryOnly => None,
        }
    }

    pub(crate) fn install(
        self,
        stopping: watch::Receiver<bool>,
        stop: watch::Sender<bool>,
        log: Arc<ProcessLog>,
    ) -> (RecoveryBarrier, Option<RecoveryTask>) {
        match self {
            Self::Single(authority) => {
                let (barrier, task) = authority.spawn(stopping, stop, log);
                (barrier, Some(task))
            }
            Self::ExpiryOnly => (RecoveryBarrier::expired_only(), None),
        }
    }
}

pub(crate) type ProbeFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub(crate) trait StoreProbes: Send + Sync {
    fn kind(&self) -> &'static str;
    fn check(&self, readiness: bool) -> ProbeFuture<'_, bool>;
    fn wait_idle(&self) -> ProbeFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }
}

struct LocalProbes {
    provider: SqliteProvider,
    probes: SqliteProbes,
}

impl StoreProbes for LocalProbes {
    fn kind(&self) -> &'static str {
        "sqlite"
    }

    fn check(&self, readiness: bool) -> ProbeFuture<'_, bool> {
        if readiness {
            Box::pin(self.probes.readiness())
        } else {
            Box::pin(self.probes.health(&self.provider))
        }
    }

    fn wait_idle(&self) -> ProbeFuture<'_, ()> {
        Box::pin(self.probes.wait_idle())
    }
}

impl StoreProbes for PostgresProvider {
    fn kind(&self) -> &'static str {
        "postgres"
    }

    fn check(&self, _: bool) -> ProbeFuture<'_, bool> {
        Box::pin(self.probe())
    }
}

impl StoreProbes for MysqlProvider {
    fn kind(&self) -> &'static str {
        "mysql"
    }

    fn check(&self, _: bool) -> ProbeFuture<'_, bool> {
        Box::pin(self.probe())
    }
}

#[cfg(test)]
#[test]
fn local_store_admits_an_identity_read_per_run_and_bounds_the_burst() {
    use anywhere_engine_store::store::{ProductStore, StoreError};
    use futures_util::FutureExt;
    use tokio::sync::oneshot;

    // Keep the only blocking thread occupied so every authentication read
    // must reserve its position before any read can finish.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let runs = crate::config::MAX_ACTIVE_RUNS_LIMIT;
        let store = SqliteProvider::open(&dir.path().join("engine.db"), sqlite_queue_capacity(runs))
            .await
            .unwrap();
        let (release, held) = oneshot::channel::<()>();
        let blocker = spawn_blocking(move || {
            let _ = held.blocking_recv();
        });
        let mut reads = Vec::new();
        for i in 0..runs {
            let mut read = Box::pin(store.product_auth_snapshot("fixture"));
            assert!(read.as_mut().now_or_never().is_none(), "read {i} was rejected");
            reads.push(read);
        }
        assert!(matches!(
            store.product_auth_snapshot("fixture").now_or_never(),
            Some(Err(StoreError::AtCapacity))
        ));
        release.send(()).unwrap();
        blocker.await.unwrap();
        for read in reads {
            assert!(read.await.unwrap().is_none());
        }
        assert!(store.product_auth_snapshot("fixture").await.unwrap().is_none());
    });
}
