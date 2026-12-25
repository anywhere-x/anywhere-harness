//! Engine facts and storage providers.
//!
//! Application code uses the domain ports in `store`. Composition selects a
//! concrete adapter from `providers`.

pub mod bench_sql;
#[cfg(feature = "exact-fault-hooks")]
pub mod exact_fault;
pub mod providers;
pub mod store;

pub mod resource_locator;
