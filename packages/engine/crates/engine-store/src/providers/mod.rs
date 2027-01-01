//! Storage adapters selected at composition.

mod directory_sql;
pub mod migration;
pub mod mysql;
pub mod postgres;
pub mod sqlite;

/// CF-13 `components.store.config.statement_cache_size`: prepared statements kept per
/// PostgreSQL or MySQL connection.
pub const DEFAULT_STATEMENT_CACHE_SIZE: usize = 256;
