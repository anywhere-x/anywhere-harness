//! CF-16/17 and DI-03. Discover a transport key, register locally, and authenticate products.

mod error;
mod jwt;
pub(crate) mod keys;
mod rotate;
#[cfg(test)]
mod tests;

use std::{net::SocketAddr, sync::Arc, time::Duration};

use anywhere_engine_store::store::{ProductSource, ProductStore};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header,
};
use rsa::{
    RsaPrivateKey, RsaPublicKey,
    pkcs8::{EncodePrivateKey, LineEnding},
};
use serde::{Deserialize, Serialize};
use tokio::{sync::Semaphore, task::spawn_blocking, time::timeout};

use crate::device_tools::{LocalDevices, LocalRuntime};

pub(crate) use error::IdentityError;
pub(crate) use jwt::authenticate_product;

/// An external business principal constructed only after signature, lifetime, status and version checks.
pub(crate) struct AuthPrincipal {
    product_id: String,
    product_auth_version: i64,
    product_key_version: i64,
    // Preserve the original issuance time. Store admissions only need expiry.
    _issued_at: f64,
    expires_at: f64,
}

impl AuthPrincipal {
    /// SQLite admissions compare this original authorization against live facts in their transaction.
    pub(crate) fn product_source(&self) -> ProductSource<'_> {
        ProductSource {
            product_id: &self.product_id,
            product_auth_version: self.product_auth_version,
            product_key_version: self.product_key_version,
            expires_at: self.expires_at,
        }
    }
}

const ENGINE_API_VERSION: &str = "1";
const MAX_REGISTRATION_BYTES: usize = 32 * 1024;
const REGISTRATION_READ_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_PARALLEL_REGISTRATION_KEYS: usize = 2;

type ResponseBody = Full<Bytes>;

pub(crate) struct Identity {
    transport: keys::TransportDiscovery,
    transport_private_key: Arc<RsaPrivateKey>,
    registration_requested: bool,
    registration_keys: Arc<Semaphore>,
    rotation_keys: Arc<Semaphore>,
}

impl Identity {
    /// Construct before the service announces readiness. The address comes from the bound listener.
    pub(crate) fn new(
        transport_private_key_pem: Option<&str>,
        registration_requested: bool,
        listener_addr: SocketAddr,
    ) -> Result<Self, IdentityError> {
        if registration_requested && !listener_addr.ip().is_loopback() {
            return Err(IdentityError::NonLoopbackListener);
        }
        let transport_private_key =
            Arc::new(keys::transport_private_key(transport_private_key_pem)?);
        Ok(Self {
            transport: keys::TransportDiscovery::new(&transport_private_key)?,
            transport_private_key,
            registration_requested,
            registration_keys: Arc::new(Semaphore::new(MAX_PARALLEL_REGISTRATION_KEYS)),
            rotation_keys: Arc::new(Semaphore::new(rotate::MAX_PARALLEL_ROTATION_KEYS)),
        })
    }

    /// Share the same effective key with the trusted configuration ingress.
    pub(crate) fn transport_private_key(&self) -> Arc<RsaPrivateKey> {
        Arc::clone(&self.transport_private_key)
    }

    pub(crate) async fn handle(
        &self,
        store: &impl ProductStore,
        peer: SocketAddr,
        request: Request<Incoming>,
        local_allowed: bool,
        local_runtime: Option<&LocalRuntime>,
    ) -> Response<ResponseBody> {
        let result = match (request.method(), request.uri().path()) {
            (&Method::GET, "/v1/transport-key") => {
                Ok(json_response(StatusCode::OK, &self.transport))
            }
            (&Method::GET, "/v1/product-identity") => {
                self.product_identity(store, request.headers(), local_allowed, local_runtime).await
            }
            (&Method::POST, "/v1/products") => self.register_product(store, peer, request).await,
            (&Method::POST, "/v1/products/rotate-key") => {
                self.rotate_product_key(store, request).await
            }
            _ => Err(IdentityError::NotFound),
        };
        result.unwrap_or_else(IdentityError::into_response)
    }

    async fn product_identity(
        &self,
        store: &impl ProductStore,
        headers: &hyper::HeaderMap,
        local_allowed: bool,
        local_runtime: Option<&LocalRuntime>,
    ) -> Result<Response<ResponseBody>, IdentityError> {
        let (product, probe_nonce) = jwt::read_product_identity(store, headers).await?;
        let local_devices = LocalDevices::observe(local_allowed, local_runtime);
        Ok(json_response(
            StatusCode::OK,
            &IdentityResponse {
                product_id: &product.id,
                product_auth_version: product.product_auth_version.to_string(),
                product_key_version: product.product_key_version.to_string(),
                product_revision: product.product_revision.to_string(),
                engine_api_version: ENGINE_API_VERSION,
                supported_transports: ["http"],
                features: ["product_identity"],
                local_devices,
                probe_nonce,
            },
        ))
    }

    /// `POST /v1/products/rotate-key` (CF-16). Authenticated by the product's own current
    /// business JWT: an old key after rotation is indistinguishable from any other incorrect
    /// signature, so the key is never delivered twice. A retry of an intent that already
    /// committed is answered with its durable receipt instead of a second key.
    async fn rotate_product_key(
        &self,
        store: &impl ProductStore,
        request: Request<Incoming>,
    ) -> Result<Response<ResponseBody>, IdentityError> {
        let principal = jwt::authenticate_product(store, request.headers()).await?;
        rotate::rotate_key(&self.rotation_keys, store, principal.product_source(), request).await
    }

    async fn register_product(
        &self,
        store: &impl ProductStore,
        peer: SocketAddr,
        request: Request<Incoming>,
    ) -> Result<Response<ResponseBody>, IdentityError> {
        self.check_registration_peer(peer)?;
        if !is_json_request(request.headers()) {
            return Err(IdentityError::InvalidRegistration);
        }
        let data = timeout(
            REGISTRATION_READ_TIMEOUT,
            Limited::new(request.into_body(), MAX_REGISTRATION_BYTES).collect(),
        )
        .await
        .map_err(|_| IdentityError::InvalidRegistration)?
        .map_err(|_| IdentityError::InvalidRegistration)?
        .to_bytes();
        if data.trim_ascii_start().first() != Some(&b'{') {
            return Err(IdentityError::InvalidRegistration);
        }
        let registration: RegisterProduct =
            serde_json::from_slice(&data).map_err(|_| IdentityError::InvalidRegistration)?;
        let name = registration.name.trim();
        if !(1..=200).contains(&name.chars().count()) {
            return Err(IdentityError::InvalidRegistration);
        }
        let product_id = match registration.product_id.as_deref() {
            Some(id) if valid_registration_id(id) => id.to_owned(),
            Some(_) => return Err(IdentityError::InvalidRegistration),
            None => keys::generate_product_id()?,
        };

        let slot = self
            .registration_keys
            .clone()
            .try_acquire_owned()
            .map_err(|_| IdentityError::KeyGenerationUnavailable)?;
        let key = spawn_blocking(move || {
            // Keep the capacity reserved if the HTTP request is canceled while RSA is running.
            let _slot = slot;
            keys::generate_rsa()
        })
        .await
        .map_err(|_| IdentityError::KeyGenerationUnavailable)??;
        let public_key_pem = keys::public_pem(&RsaPublicKey::from(&key))?;
        let private_key_pem = key
            .to_pkcs8_pem(LineEnding::LF)
            .map_err(|_| IdentityError::KeyGenerationUnavailable)?;
        let product = if registration.product_id.is_some() {
            store
                .product_register_local(&product_id, name, &public_key_pem)
                .await
        } else {
            store.product_put(&product_id, name, &public_key_pem).await
        }
        .map_err(IdentityError::registration_storage)?;
        Ok(json_response(
            StatusCode::OK,
            &RegistrationResponse {
                product_id: &product.id,
                name: &product.name,
                private_key_pem: private_key_pem.as_str(),
                transport_public_key_pem: &self.transport.public_key_pem,
            },
        ))
    }

    fn check_registration_peer(&self, peer: SocketAddr) -> Result<(), IdentityError> {
        if !self.registration_requested {
            return Err(IdentityError::NotFound);
        }
        if !peer.ip().is_loopback() {
            return Err(IdentityError::NonLoopbackPeer);
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct IdentityResponse<'a> {
    product_id: &'a str,
    product_auth_version: String,
    product_key_version: String,
    product_revision: String,
    engine_api_version: &'static str,
    supported_transports: [&'static str; 1],
    features: [&'static str; 1],
    local_devices: LocalDevices,
    #[serde(skip_serializing_if = "Option::is_none")]
    probe_nonce: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RegisterProduct {
    name: String,
    product_id: Option<String>,
}

#[derive(Serialize)]
struct RegistrationResponse<'a> {
    product_id: &'a str,
    name: &'a str,
    private_key_pem: &'a str,
    transport_public_key_pem: &'a str,
}

fn is_json_request(headers: &hyper::HeaderMap) -> bool {
    // Registration is a local mutation. Reject browser-simple content types as well as ambiguous headers.
    let mut values = headers.get_all(header::CONTENT_TYPE).iter();
    let Some(value) = values.next().and_then(|value| value.to_str().ok()) else {
        return false;
    };
    let media_type = value
        .split_once(';')
        .map_or(value, |(media_type, _)| media_type);
    values.next().is_none() && media_type.trim().eq_ignore_ascii_case("application/json")
}

fn valid_registration_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.:@-".contains(&byte))
}

fn json_response(status: StatusCode, payload: &impl Serialize) -> Response<ResponseBody> {
    let data = serde_json::to_vec(payload).expect("identity responses are JSON");
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Full::new(Bytes::from(data)))
        .expect("identity response uses static HTTP headers")
}
