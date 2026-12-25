//! Production adapter for the reverse Device broker. The entry uses the same
//! product JWT verification and master keyring as the rest of the Engine.

#[cfg(all(test, feature = "database-contract-tests"))]
mod tests;

use std::{net::SocketAddr, sync::Arc, time::Duration};

use anywhere_engine_store::store::{
    ProductSource, ProductStore,
    device_endpoint::{
        DeviceEndpointStore, IndependentAdmission, EndpointAccess, EndpointAdmission, EndpointError, EndpointRoute,
        SealedRoutingCredential,
    },
};
use hyper::{
    HeaderMap,
    header::{AUTHORIZATION, HeaderValue},
};
use serde_json::Value;
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{MissedTickBehavior, interval, timeout},
};
use zeroize::Zeroizing;

use crate::{
    config::DeploymentMode,
    device_endpoint::{
        Admission, AdmissionError, Authority, Broker, Failure, ProductGeneration, Route, RpcOrigin,
        VerifiedProduct,
    },
    identity::{IdentityError, authenticate_product},
    secrets::SecretCodec,
};

const CLEANUP_INTERVAL: Duration = Duration::from_secs(2);

pub(crate) type EngineBroker<S> = Arc<Broker<EngineAuthority<S>>>;

pub(crate) struct EngineAuthority<S> {
    store: S,
    secrets: Arc<SecretCodec>,
}

pub(crate) fn start<S: DeviceEndpointStore + ProductStore + 'static>(
    store: S,
    secrets: Arc<SecretCodec>,
    mode: DeploymentMode,
    node_id: String,
    bound: SocketAddr,
    declared_origin: Option<&str>,
    shutdown: watch::Receiver<bool>,
) -> Result<Option<EngineBroker<S>>, Failure> {
    if !secrets.has_endpoint_keyring() {
        return Ok(None);
    }
    let origin = match (declared_origin, mode) {
        (Some(origin), _) => RpcOrigin::declared(origin)?,
        (None, DeploymentMode::Single) => RpcOrigin::single_listener(bound)?,
        (None, DeploymentMode::Cluster) => return Ok(None),
    };
    let authority = EngineAuthority { store, secrets };
    Broker::new(authority, node_id, origin, shutdown).map(Some)
}

/// Start once per configured broker. Cleanup owns its own DB budget and thus
/// cannot prolong any connection's revalidation interval.
pub(crate) fn start_cleanup<S: DeviceEndpointStore + 'static>(
    store: S,
    mut shutdown: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticks = interval(CLEANUP_INTERVAL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                _ = crate::shutdown::wait(&mut shutdown) => break,
                _ = ticks.tick() => {
                    tokio::select! {
                        biased;
                        _ = crate::shutdown::wait(&mut shutdown) => break,
                        _ = timeout(CLEANUP_INTERVAL, store.endpoint_cleanup()) => {}
                    }
                }
            }
        }
    })
}

pub(crate) fn generation(source: ProductSource<'_>) -> ProductGeneration {
    ProductGeneration {
        id: source.product_id.to_owned(),
        auth_version: source.product_auth_version,
        key_version: source.product_key_version,
    }
}

impl<S: DeviceEndpointStore + ProductStore + 'static> Authority for EngineAuthority<S> {
    fn has_keyring(&self) -> bool {
        self.secrets.has_endpoint_keyring()
    }

    fn seal_route(&self, bearer: &str) -> Result<Value, AdmissionError> {
        self.secrets
            .seal_endpoint_credential(bearer)
            .map_err(|_| AdmissionError::Unavailable)
    }

    fn open_route(&self, envelope: &Value) -> Result<Zeroizing<String>, AdmissionError> {
        self.secrets
            .open_endpoint_credential(envelope)
            .map_err(|_| AdmissionError::Unavailable)
    }

    async fn authenticate(&self, token: &str) -> Result<VerifiedProduct, AdmissionError> {
        if !token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
        {
            return Err(AdmissionError::Rejected);
        }
        let value = Zeroizing::new(format!("Bearer {token}"));
        let mut header =
            HeaderValue::from_str(value.as_str()).map_err(|_| AdmissionError::Rejected)?;
        header.set_sensitive(true);
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, header);
        let principal = authenticate_product(&self.store, &headers)
            .await
            .map_err(|error| match error {
                IdentityError::MissingCredentials
                | IdentityError::InvalidCredentials
                | IdentityError::RevokedCredentials => AdmissionError::Rejected,
                _ => AdmissionError::Unavailable,
            })?;
        let source = principal.product_source();
        let expires_at = source.expires_at;
        Ok(VerifiedProduct {
            generation: generation(source),
            expires_at,
        })
    }

    async fn admit(&self, request: Admission) -> Result<Route, AdmissionError> {
        use crate::device_endpoint::Registration;
        let rpc_credential = SealedRoutingCredential::try_from(request.sealed_credential)
            .map_err(|_| AdmissionError::Unavailable)?;
        let admitted = match request.registration {
            Registration::Product(host) => self.store.endpoint_admit(EndpointAdmission {
                proposed_endpoint: request.proposed_endpoint,
                existing_endpoint: request.existing_endpoint,
                connection_id: request.connection_id,
                product_id: host.generation.id,
                device_id: request.device_id,
                runtime_instance_id: request.runtime_instance_id,
                owner_node_id: request.owner_node_id,
                rpc_url: request.rpc_origin.as_str().to_owned(),
                rpc_credential,
                product_auth_version: host.generation.auth_version,
                product_key_version: host.generation.key_version,
                jwt_expires_at: host.expires_at,
            }).await,
            Registration::Independent(reconnect_digest) => self.store.endpoint_admit_independent(IndependentAdmission {
                proposed_endpoint: request.proposed_endpoint,
                existing_endpoint: request.existing_endpoint,
                connection_id: request.connection_id,
                device_id: request.device_id,
                runtime_instance_id: request.runtime_instance_id,
                owner_node_id: request.owner_node_id,
                rpc_url: request.rpc_origin.as_str().to_owned(),
                rpc_credential,
                reconnect_digest,
            }).await,
        }.map_err(|error| match error {
            EndpointError::BindingRejected | EndpointError::AuthorizationRejected => AdmissionError::Rejected,
            EndpointError::Store(_) => AdmissionError::Unavailable,
        })?;
        to_route(admitted)
    }

    async fn current(
        &self,
        endpoint: &str,
        caller: &ProductGeneration,
    ) -> Result<Option<Route>, AdmissionError> {
        self.store
            .endpoint_lookup(endpoint, &caller.id, EndpointAccess::Dispatch {
                auth_version: caller.auth_version,
                key_version: caller.key_version,
            })
            .await
            .map_err(|_| AdmissionError::Unavailable)?
            .map(to_route)
            .transpose()
    }

    async fn renew(&self, route: &Route) -> Result<bool, AdmissionError> {
        self.store
            .endpoint_renew(&route.endpoint, &route.connection_id)
            .await
            .map_err(|_| AdmissionError::Unavailable)
    }

    async fn release(&self, endpoint: &str, connection_id: &str) {
        let _ = self.store.endpoint_release(endpoint, connection_id).await;
    }
}

impl<S: DeviceEndpointStore + ProductStore + 'static> crate::device_tools::ReverseDeviceClient
    for Broker<EngineAuthority<S>>
{
    fn matches_generation<'a>(
        &'a self,
        product: &'a ProductGeneration,
        endpoint: &'a str,
        generation: &'a crate::device_endpoint::Generation,
    ) -> anywhere_engine_core::PortFuture<'a, bool> {
        Box::pin(Broker::matches_generation(self, product, endpoint, generation))
    }

    fn call<'a>(
        &'a self,
        product: &'a ProductGeneration,
        endpoint: &'a str,
        path: crate::device_endpoint::Path,
        body: Option<serde_json::Map<String, Value>>,
        pinned: Option<&'a crate::device_endpoint::Generation>,
        deadline: Option<crate::device_endpoint::SendDeadline<'a>>,
        gate: Option<crate::device_endpoint::SendGate<'a>>,
    ) -> anywhere_engine_core::PortFuture<'a, Result<crate::device_endpoint::Reply, Failure>> {
        Box::pin(Broker::call(
            self, product, endpoint, path, body, pinned, deadline, gate,
        ))
    }
}

fn to_route(row: EndpointRoute) -> Result<Route, AdmissionError> {
    Ok(Route {
        endpoint: row.endpoint,
        connection_id: row.connection_id,
        device_id: row.device_id,
        runtime_instance_id: row.runtime_instance_id,
        owner_node_id: row.owner_node_id,
        rpc_origin: RpcOrigin::declared(&row.rpc_url).map_err(|_| AdmissionError::Unavailable)?,
        sealed_credential: row.rpc_credential.into_value(),
        product: match (row.product_id, row.product_auth_version, row.product_key_version) {
            (Some(id), Some(auth_version), Some(key_version)) => Some(ProductGeneration { id, auth_version, key_version }),
            (None, None, None) => None,
            _ => return Err(AdmissionError::Unavailable),
        },
    })
}
