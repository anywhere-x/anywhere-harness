//! Offline commands deliberately do not bind HTTP, start workers or connect to Redis.
use crate::{
    cli::Cli,
    config::{Config, StoreSettings},
    storage::StorageLocation,
};
use anywhere_engine_store::providers::{
    migration::VERSION, mysql::MysqlProvider, postgres::PostgresProvider, sqlite,
};
use std::{ffi::OsString, path::PathBuf, time::Duration};

pub(crate) fn run(args: Vec<OsString>) -> Result<(), String> {
    let usage = "usage: anywhere-engine db status|upgrade [--config FILE | --sqlite FILE]";
    let upgrade = match args.first().and_then(|v| v.to_str()) {
        Some("status") => false,
        Some("upgrade") => true,
        _ => return Err(usage.into()),
    };
    let store = match &args[1..] {
        [flag, file] if flag == "--sqlite" && !file.is_empty() => StoreSettings::Sqlite {
            path: PathBuf::from(file),
        },
        [flag, file] if flag == "--config" && !file.is_empty() => {
            Config::load(&Cli {
                config: Some(file.into()),
                ..Cli::default()
            })?
            .store
        }
        [] => Config::load(&Cli::default())?.store,
        _ => return Err(usage.into()),
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| "cannot initialize database command")?;
    let current = match store {
        StoreSettings::Sqlite { path } => {
            if path.as_os_str() == ":memory:" { return Err(usage.into()); }
            let guard = StorageLocation::prepare(&path)?;
            sqlite::offline_database(&guard.path, upgrade)
        }
        StoreSettings::Postgres { dsn, schema, max_pool_size, statement_cache_size, .. } => runtime.block_on(async {
            let store = PostgresProvider::connect_deployment(&dsn, &schema, max_pool_size, statement_cache_size).await?;
            store.offline_database(upgrade).await
        }),
        StoreSettings::Mysql { dsn, max_pool_size, statement_cache_size, .. } => runtime.block_on(async {
            let store = MysqlProvider::connect_dsn_with_pool(&dsn, 0, max_pool_size, Duration::from_secs(300), statement_cache_size).await?;
            store.offline_database(upgrade).await
        }),
    }.map_err(|_| "database check or upgrade failed; keep the service stopped and verify schema, version and backup")?;
    println!(
        "{}",
        serde_json::json!({"current":current,"target":VERSION})
    );
    Ok(())
}
