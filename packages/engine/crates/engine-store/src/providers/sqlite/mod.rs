//! SQLite transactions and blocking I/O isolation for the async Store ports.

mod admission;
mod archive;
mod background_process;
mod blocking;
mod commit;
mod compaction;
mod config_provenance;
mod database;
mod delivery;
mod delivery_facts;
mod delivery_intake;
#[cfg(test)]
mod delivery_tests;
mod device_endpoint;
mod executor;
pub mod health;
mod internal_inbox;
mod admin;
mod lease;
mod notify;
mod observe;
mod input_result;
mod parent_revision;
mod product;
pub mod recovery;
mod replay;
mod rewind_fork;
mod run;
mod session_sequence;
mod run_observation;
mod tool_state;
mod stop;
#[cfg(test)]
mod tests;
mod wake;
mod withdraw;

use std::{io, num::NonZeroU16, path::Path};

use tokio::task::spawn_blocking;

use crate::store::{
    LeaseGrant, LeaseStatus, LeaseStore, LeaseToken, PendingStop, StoreError,
};

pub use database::{SqliteStore, offline_database};
use executor::BlockingConnection;

impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        Self::backend(error)
    }
}

impl From<io::Error> for StoreError {
    fn from(error: io::Error) -> Self {
        Self::backend(error)
    }
}

/// Local storage with separate bounded queues for admissions, leases, and observation.
#[derive(Clone)]
pub struct SqliteProvider {
    admissions: BlockingConnection,
    leases: BlockingConnection,
    observations: BlockingConnection,
    watermark_reads: std::sync::Arc<crate::store::read_batch::ReadQueue<
        crate::store::observe::WatermarkCheck, crate::store::observe::WatermarkRow,
    >>,
    /// CF-30: the mask builder and its bounded memo, shared by every clone.
    pub(super) masks: crate::store::step_mask::MaskState,
}

impl SqliteProvider {
    pub async fn open(
        path: &Path,
        max_in_flight_per_queue: NonZeroU16,
    ) -> Result<Self, StoreError> {
        let path = path.to_owned();
        spawn_blocking(move || {
            // One mask state for the provider and all of its connections: a
            // factory wired later is seen by every one of them.
            let masks = crate::store::step_mask::MaskState::new();
            let admissions = SqliteStore::open_with_masks(&path, masks.clone())?;
            let leases = SqliteStore::open_with_masks(&path, masks.clone())?;
            let observations = SqliteStore::open_with_masks(&path, masks.clone())?;
            observations.connection()?.pragma_update(None, "query_only", true)?;
            Ok(Self {
                admissions: BlockingConnection::new(admissions, max_in_flight_per_queue),
                leases: BlockingConnection::new(leases, max_in_flight_per_queue),
                observations: BlockingConnection::new(observations, max_in_flight_per_queue),
                watermark_reads: std::sync::Arc::new(crate::store::read_batch::ReadQueue::for_observers(1)),
                masks,
            })
        })
        .await
        .map_err(StoreError::backend)?
    }

    /// CF-30. Wire the deployment's model-output mask builder. Every clone of
    /// this provider shares it, and every public card it projects from now on is
    /// masked with the configuration in force for the step that produced it.
    /// Without a builder no card is masked: the deployment declares nothing.
    pub fn with_output_mask_factory(
        &self,
        factory: crate::store::step_mask::OutputMaskFactory,
    ) -> Self {
        self.masks.install(factory);
        self.clone()
    }

    /// Set the comparison clock on this isolated provider's test connections.
    #[cfg(feature = "database-contract-tests")]
    pub async fn set_test_clock_offset(&self, seconds: f64) -> Result<(), StoreError> {
        for queue in [&self.admissions, &self.leases, &self.observations] {
            let reservation = queue.reserve()?;
            queue.run(reservation, move |store| store.set_test_clock_offset(seconds)).await?;
        }
        Ok(())
    }
}


impl LeaseStore for SqliteProvider {
    async fn acquire_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        holder: &str,
    ) -> Result<Option<LeaseGrant>, StoreError> {
        let reservation = self.leases.reserve()?;
        self.leases
            .acquire_lease(
                reservation,
                session_id.to_owned(),
                agent_id.to_owned(),
                holder.to_owned(),
            )
            .await
    }

    async fn renew_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<LeaseStatus, StoreError> {
        let reservation = self.leases.reserve()?;
        let (session_id, agent_id, token) =
            (session_id.to_owned(), agent_id.to_owned(), token.clone());
        self.leases
            .run(reservation, move |store| {
                store.renew_lease(&session_id, &agent_id, &token)
            })
            .await
    }

    async fn lease_status(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<LeaseStatus, StoreError> {
        let reservation = self.leases.reserve()?;
        let (session_id, agent_id, token) =
            (session_id.to_owned(), agent_id.to_owned(), token.clone());
        self.leases
            .run(reservation, move |store| {
                store.lease_status(&session_id, &agent_id, &token)
            })
            .await
    }

    async fn has_pending_stop(&self, hint: PendingStop<'_>) -> Result<bool, StoreError> {
        let reservation = self.leases.reserve()?;
        let (product_id, session_id, agent_id, run_id, delivery_id) = (
            hint.product_id.to_owned(),
            hint.session_id.to_owned(),
            hint.agent_id.to_owned(),
            hint.run_id.to_owned(),
            hint.delivery_id.to_owned(),
        );
        self.leases.run(reservation, move |store| {
            store.has_pending_stop(PendingStop {
                product_id: &product_id,
                session_id: &session_id,
                agent_id: &agent_id,
                run_id: &run_id,
                delivery_id: &delivery_id,
            })
        }).await
    }

    async fn release_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<bool, StoreError> {
        let reservation = self.leases.reserve()?;
        let (session_id, agent_id, token) =
            (session_id.to_owned(), agent_id.to_owned(), token.clone());
        self.leases
            .run(reservation, move |store| {
                store.release_lease(&session_id, &agent_id, &token)
            })
            .await
    }
}
