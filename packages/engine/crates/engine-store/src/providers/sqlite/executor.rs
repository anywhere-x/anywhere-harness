use std::{num::NonZeroU16, sync::Arc, time::Duration};

use tokio::{
    sync::{Mutex, OwnedMutexGuard, OwnedSemaphorePermit, Semaphore, oneshot},
    task::spawn_blocking,
    time::timeout,
};

use crate::store::{LeaseClaim, LeaseGrant, StoreError};

use super::SqliteStore;

#[derive(Clone)]
pub(super) struct BlockingConnection {
    pub(super) store: Arc<Mutex<SqliteStore>>,
    slots: Arc<Semaphore>,
}

impl BlockingConnection {
    pub(super) fn new(store: SqliteStore, max_in_flight: NonZeroU16) -> Self {
        Self {
            store: Arc::new(Mutex::new(store)),
            slots: Arc::new(Semaphore::new(usize::from(max_in_flight.get()))),
        }
    }

    pub(super) fn reserve(&self) -> Result<OwnedSemaphorePermit, StoreError> {
        self.slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| StoreError::AtCapacity)
    }

    async fn connection(&self) -> Result<OwnedMutexGuard<SqliteStore>, StoreError> {
        timeout(Duration::from_secs(2), self.store.clone().lock_owned())
            .await
            .map_err(|_| StoreError::AtCapacity)
    }

    pub(super) async fn run<T, F>(
        &self,
        reservation: OwnedSemaphorePermit,
        operation: F,
    ) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&mut SqliteStore) -> Result<T, StoreError> + Send + 'static,
    {
        let mut store = self.connection().await?;
        spawn_blocking(move || {
            let _reservation = reservation;
            operation(&mut store)
        })
        .await
        .map_err(StoreError::backend)?
    }

    pub(super) async fn acquire_lease(
        &self,
        reservation: OwnedSemaphorePermit,
        session_id: String,
        agent_id: String,
        holder: String,
    ) -> Result<Option<LeaseGrant>, StoreError> {
        self.lease(reservation, session_id, agent_id, holder, |store, session, agent, holder| {
            store.acquire_lease(session, agent, holder).map(LeaseClaim::from)
        })
        .await
        .and_then(lease_grant)
    }

    /// The product-checked claim. Same channel and same abandoned-credential
    /// release as `acquire_lease`; the product travels with the closure so the
    /// comparison happens on the blocking thread inside the one transaction.
    pub(super) async fn claim_lease(
        &self,
        reservation: OwnedSemaphorePermit,
        product_id: String,
        session_id: String,
        agent_id: String,
        holder: String,
    ) -> Result<LeaseClaim, StoreError> {
        self.lease(reservation, session_id, agent_id, holder, move |store, session, agent, holder| {
            store.claim_lease(&product_id, session, agent, holder)
        })
        .await
    }

    async fn lease(
        &self,
        reservation: OwnedSemaphorePermit,
        session_id: String,
        agent_id: String,
        holder: String,
        claim: impl FnOnce(&mut SqliteStore, &str, &str, &str) -> Result<LeaseClaim, StoreError> + Send + 'static,
    ) -> Result<LeaseClaim, StoreError> {
        let mut store = self.connection().await?;
        let (offer, reply) = oneshot::channel();
        spawn_blocking(move || {
            let result = claim(&mut store, &session_id, &agent_id, &holder);
            let Some(token) = result
                .as_ref()
                .ok()
                .and_then(LeaseClaim::granted)
                .map(|grant| grant.token.clone())
            else {
                drop((reservation, store));
                let _ = offer.send((result, None));
                return;
            };
            let (return_resources, abandoned) = oneshot::channel();
            let handoff = LeaseHandoff(Some(((reservation, store), return_resources)));
            // A failed send drops the offer and returns the guards to this worker too.
            drop(offer.send((result, Some(handoff))));
            if let Ok((reservation, mut store)) = abandoned.blocking_recv() {
                if store.release_lease(&session_id, &agent_id, &token).is_err() {
                    eprintln!(
                        "[engine-store] abandoned SQLite lease could not be released and is left to expire"
                    );
                }
                drop((reservation, store));
            }
        });
        let (result, handoff) = reply.await.map_err(StoreError::backend)?;
        if let Some(handoff) = handoff {
            handoff.accept();
        }
        result
    }
}

type LeaseResources = (OwnedSemaphorePermit, OwnedMutexGuard<SqliteStore>);

/// An unclaimed offer returns both guards to the worker for credential cleanup.
struct LeaseHandoff(Option<(LeaseResources, oneshot::Sender<LeaseResources>)>);

impl LeaseHandoff {
    fn accept(mut self) {
        // Release the guards synchronously before returning the credential, then
        // close the return channel so the worker can exit without any more SQL.
        drop(self.0.take());
    }
}

impl Drop for LeaseHandoff {
    fn drop(&mut self) {
        if let Some((resources, return_resources)) = self.0.take() {
            let _ = return_resources.send(resources);
        }
    }
}

fn lease_grant(claim: LeaseClaim) -> Result<Option<LeaseGrant>, StoreError> {
    Ok(match claim {
        LeaseClaim::Granted(grant) => Some(grant),
        // `acquire_lease` has no product to check against, so a mismatch cannot
        // arise here; the mapping keeps the two entry points on one enum.
        LeaseClaim::Busy | LeaseClaim::ProductMismatch => None,
    })
}
