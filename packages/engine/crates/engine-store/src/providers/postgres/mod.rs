//! PostgreSQL transactions for the asynchronous Store ports.

mod admission;
mod admin;
mod archive;
mod background_process;
mod blocking;
mod commit;
mod compaction;
mod compaction_state;
mod config_provenance;
mod database;
mod delivery;
mod delivery_facts;
mod delivery_intake;
#[cfg(all(test, feature = "database-contract-tests"))]
mod delivery_tests;
/// The intake projection's two write shapes, for the contract test that holds
/// them row for row equal. Compiled only with `database-contract-tests`.
#[cfg(feature = "database-contract-tests")]
pub mod contract;
mod device_endpoint;
mod internal_inbox;
mod lease;
mod notify;
mod observe;
mod input_result;
mod parent_revision;
mod product;
mod rewind_fork;
mod run;
mod run_observation;
mod tool_state;
mod stop;
mod wake;
mod withdraw;

pub use database::PostgresProvider;
