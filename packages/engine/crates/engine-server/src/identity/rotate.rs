//! `POST /v1/products/rotate-key` (CF-16). A product rotates its own signing key with its
//! current business JWT. Only the key version and the record revision advance; the auth
//! generation, the status and every accepted source stay as they are.
//!
//! The first successful response is the only key delivery. A retry of the same intent is
//! answered with its durable, non-secret receipt: it never receives a second private key and
//! never advances the key version again.

use std::{sync::Arc, time::Duration};

use anywhere_engine_store::store::{ProductSource, ProductStore, RotateExpected, RotateOutcome, RotationReceipt};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Method, Request, Response, StatusCode, body::Bytes, header};
use rsa::{
    RsaPrivateKey, RsaPublicKey,
    pkcs8::{EncodePrivateKey, LineEnding},
};
use serde::Deserialize;
use serde_json::json;
use tokio::{sync::Semaphore, task::spawn_blocking, time::timeout};

use super::{IdentityError, keys, json_response};

const MAX_ROTATION_BYTES: usize = 4096;
const ROTATION_READ_TIMEOUT: Duration = Duration::from_secs(5);
/// Rotations are rare and RSA-2048 generation is CPU-bound, so they keep their own small
/// budget instead of growing an unbounded blocking pool under a burst.
pub(super) const MAX_PARALLEL_ROTATION_KEYS: usize = 2;

/// The explicit compare-and-set inputs the OpenAPI operation requires.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RotateKey {
    /// A stable intent identifier. The Store keys the durable rotation receipt on it, so a
    /// retry of the same intent is answered with that receipt and never rotates again.
    pub(super) request_id: String,
    pub(super) expected_product_auth_version: String,
    pub(super) expected_product_key_version: String,
    pub(super) expected_product_revision: String,
}

/// What a rotation request came to, decided by the Store's compare-and-set.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Rotation {
    /// The declared versions were exactly current and no receipt existed for this intent:
    /// the key was rotated and the new private key is delivered with this first response.
    First(RotationReceipt),
    /// This intent already committed. Its original receipt is returned and nothing is
    /// rotated; the candidate private key generated for this attempt is discarded.
    Replayed(RotationReceipt),
    /// The declared versions are not current and no receipt exists for this intent, so the
    /// caller reasoned about a different record than the one that exists. Nothing is rotated.
    Refused,
}

/// The single place a rotation is decided and committed.
///
/// The Store compares the declared key version and record revision against the product in
/// the same transaction that writes the key and its receipt, so a concurrent writer cannot
/// leave the product past the single step this request was allowed to take. A receipt for the
/// same intent is answered before the comparison: a retry that lost its first response gets
/// the receipt, not a second rotation and not a conflict.
pub(super) async fn commit_rotation(
    store: &impl ProductStore,
    principal: ProductSource<'_>,
    expected: RotateExpected,
    request_id: &str,
    public_key_pem: &str,
) -> Result<Rotation, IdentityError> {
    Ok(match store
        .product_rotate_cas(principal, expected, request_id, public_key_pem)
        .await
        .map_err(IdentityError::registration_storage)?
    {
        RotateOutcome::Executed { receipt, .. } => Rotation::First(receipt),
        RotateOutcome::Replay { receipt } => Rotation::Replayed(receipt),
        RotateOutcome::Conflict => Rotation::Refused,
    })
}

/// The public receipt of a rotation, the same shape for a first delivery and for a replay:
/// exactly `admin.schema.json#/$defs/receipt`, which is closed (`additionalProperties:
/// false`). `delivery` is that contract's constant for the operation — the key is delivered
/// on the first successful response only, which is what a replay restates by carrying no key.
/// The Store's own receipt identity and timestamp stay inside the engine.
fn receipt_json(request_id: &str, product_id: &str, auth_version: &str, receipt: &RotationReceipt) -> serde_json::Value {
    json!({
        "request_id": request_id,
        "action": "rotate-key",
        "product_id": product_id,
        "result_code": "OK",
        "product_auth_version": auth_version,
        "product_key_version": receipt.key_version.to_string(),
        "product_revision": receipt.revision.to_string(),
        "delivery": "first_response_only",
    })
}

pub(super) fn is_json_request(headers: &hyper::HeaderMap) -> bool {
    let mut values = headers.get_all(header::CONTENT_TYPE).iter();
    let Some(value) = values.next().and_then(|value| value.to_str().ok()) else {
        return false;
    };
    let media_type = value
        .split_once(';')
        .map_or(value, |(media_type, _)| media_type);
    values.next().is_none() && media_type.trim().eq_ignore_ascii_case("application/json")
}

/// A canonical positive decimal, as the JWT `Version` and the OpenAPI `version` schema demand.
fn canonical_version(value: &str) -> Option<i64> {
    if let [b'1'..=b'9', rest @ ..] = value.as_bytes()
        && rest.iter().all(u8::is_ascii_digit)
        && let Ok(version) = value.parse()
    {
        return Some(version);
    }
    None
}

pub(super) async fn rotate_key(
    slots: &Arc<Semaphore>,
    store: &impl ProductStore,
    principal: ProductSource<'_>,
    request: Request<hyper::body::Incoming>,
) -> Result<Response<Full<Bytes>>, IdentityError> {
    // Unlike anonymous local registration this entry is authenticated by the product's own
    // JWT, so it is not tied to a loopback listener or transport peer (CF-16, OpenAPI rules).
    if request.method() != Method::POST || !is_json_request(request.headers()) {
        return Err(IdentityError::InvalidRotation);
    }
    let data = timeout(
        ROTATION_READ_TIMEOUT,
        Limited::new(request.into_body(), MAX_ROTATION_BYTES).collect(),
    )
    .await
    .map_err(|_| IdentityError::InvalidRotation)?
    .map_err(|_| IdentityError::InvalidRotation)?
    .to_bytes();
    if data.trim_ascii_start().first() != Some(&b'{') {
        return Err(IdentityError::InvalidRotation);
    }
    let rotation: RotateKey =
        serde_json::from_slice(&data).map_err(|_| IdentityError::InvalidRotation)?;
    let request_id = rotation.request_id.trim();
    if !(1..=128).contains(&request_id.len())
        || !request_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.:@-".contains(&byte))
    {
        return Err(IdentityError::InvalidRotation);
    }
    let auth = canonical_version(&rotation.expected_product_auth_version);
    let key = canonical_version(&rotation.expected_product_key_version);
    let revision = canonical_version(&rotation.expected_product_revision);
    let (auth, key, revision) = match (auth, key, revision) {
        (Some(auth), Some(key), Some(revision)) => (auth, key, revision),
        _ => return Err(IdentityError::InvalidRotation),
    };

    // The auth generation does not move in a rotation (CF-16) and the signed credential
    // already states the product's current one, so a request that names another generation
    // reasoned about a different record and is refused here, before any key is generated.
    // (A retry of the same intent carries the same generation, so this never blocks a replay.)
    if auth != principal.product_auth_version {
        return Err(IdentityError::RotationConflict);
    }
    // The key version and revision are the compare-and-set inputs, not something to check
    // here: the Store compares them with the product in the transaction that rotates, and
    // answers a retry of an already committed intent with its receipt before it looks at them.
    let expected = RotateExpected { auth_version: auth, key_version: key, revision };

    let slot = slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| IdentityError::KeyGenerationUnavailable)?;
    let (private_key_pem, public_key_pem) = spawn_blocking(move || {
        // Keep the capacity reserved if the HTTP request is canceled while RSA is running.
        let _slot = slot;
        let key: RsaPrivateKey = keys::generate_rsa()?;
        let public = keys::public_pem(&RsaPublicKey::from(&key))?;
        let private = key
            .to_pkcs8_pem(LineEnding::LF)
            .map_err(|_| IdentityError::KeyGenerationUnavailable)?;
        Ok::<_, IdentityError>((private.to_string(), public))
    })
    .await
    .map_err(|_| IdentityError::KeyGenerationUnavailable)??;

    let rotation = commit_rotation(
        store, principal, expected, request_id, &public_key_pem,
    ).await?;
    // The auth generation is fixed by the signed credential and never moves in a rotation
    // (CF-16), so the receipt states it from there for a first delivery and a replay alike.
    let auth_version = principal.product_auth_version.to_string();
    let receipt = |record: &RotationReceipt| {
        receipt_json(request_id, principal.product_id, &auth_version, record)
    };
    match rotation {
        // The first successful response is the only key delivery.
        Rotation::First(record) => Ok(json_response(
            StatusCode::OK,
            &json!({"receipt": receipt(&record), "private_key_pem": private_key_pem}),
        )),
        // A replay carries the non-secret receipt of the committed rotation and no key.
        Rotation::Replayed(record) => Ok(json_response(StatusCode::OK, &json!({"receipt": receipt(&record)}))),
        Rotation::Refused => Err(IdentityError::RotationConflict),
    }
}
