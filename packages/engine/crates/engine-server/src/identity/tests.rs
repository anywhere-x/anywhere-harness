use std::{num::NonZeroU16, sync::Arc, time::SystemTime};

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground, NewSession, ProductStatus, ProductStore,
        SessionAdmission, StoreError,
    },
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use hyper::{HeaderMap, header};
use rsa::{
    Pkcs1v15Sign, RsaPrivateKey, RsaPublicKey,
    pkcs8::{EncodePrivateKey, LineEnding},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{Identity, IdentityError, authenticate_product, jwt, keys};

const PRODUCT: &str = "local-test";

/// One synthetic signing key for the single fixture product `PRODUCT` across
/// this file's positive-path tests. Tests that prove a *wrong* signer is
/// rejected generate their own distinct key instead of reusing this one.
fn fixture_key() -> &'static RsaPrivateKey {
    static KEY: std::sync::OnceLock<RsaPrivateKey> = std::sync::OnceLock::new();
    KEY.get_or_init(|| keys::generate_rsa().expect("synthetic fixture key"))
}

#[tokio::test]
async fn rotation_rejects_verified_old_jwt_after_an_intervening_rotation() {
    use anywhere_engine_store::store::RotateExpected;
    use super::rotate::{Rotation, commit_rotation};

    let temp = tempfile::tempdir().unwrap();
    let store = SqliteProvider::open(&temp.path().join("rotation.db"), NonZeroU16::new(4).unwrap())
        .await.unwrap();
    let key = fixture_key();
    let original = keys::public_pem(&RsaPublicKey::from(key)).unwrap();
    store.product_put(PRODUCT, "Rotation fixture", &original).await.unwrap();
    let issued = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs() - 1;
    let headers = proof(key, &json!({
        "iss": PRODUCT, "aud": "anywhere-engine", "iat": issued, "exp": issued + 60,
        "product_auth_version": "1", "product_key_version": "1",
    }));
    let old = authenticate_product(&store, &headers).await.unwrap();
    let winner = authenticate_product(&store, &headers).await.unwrap();
    let initial = RotateExpected { auth_version: 1, key_version: 1, revision: 1 };
    let replacement = keys::public_pem(&RsaPublicKey::from(keys::generate_rsa().unwrap())).unwrap();
    assert!(matches!(commit_rotation(&store, winner.product_source(), initial, "winner", &replacement)
        .await.unwrap(), Rotation::First(_)));
    let latest = RotateExpected { auth_version: 1, key_version: 2, revision: 2 };
    assert_eq!(commit_rotation(&store, old.product_source(), latest, "late", &original)
        .await.unwrap(), Rotation::Refused);
    let persisted = store.product_get(PRODUCT).await.unwrap().unwrap();
    assert_eq!((persisted.product_key_version, persisted.product_revision), (2, 2));
    assert_eq!(persisted.public_key_pem, replacement);
}

// @scenario deployment-identity-probe@44dde282816afb5b
#[tokio::test]
async fn only_a_current_business_jwt_is_eligible_for_store_admission() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap())
        .await
        .unwrap();
    let key = fixture_key();
    let pem = keys::public_pem(&RsaPublicKey::from(key)).unwrap();
    store
        .product_put(PRODUCT, "Local product", &pem)
        .await
        .unwrap();

    let issued = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs() - 1;
    let expires = issued + 60;
    let business_claims = json!({
        "iss": PRODUCT, "aud": ["unrelated", "anywhere-engine"],
        "iat": issued, "exp": expires,
        "product_auth_version": "1", "product_key_version": "1",
    });
    let business = proof(key, &business_claims);
    let principal = authenticate_product(&store, &business).await.unwrap();
    let admission = |request_id| NewSession {
        product: principal.product_source(),
        request_id,
        main_agent_id: "m",
        metadata: None,
    };
    assert!(matches!(
        store
            .create_session_current(admission("initial"), CreationBackground::default())
            .await
            .unwrap(),
        SessionAdmission::Created(_)
    ));

    let probe = proof(
        key,
        &json!({
            "iss": PRODUCT, "purpose": "product_identity_probe", "aud": "anywhere-engine:identity-probe",
            "nonce": URL_SAFE_NO_PAD.encode([0x64_u8; 24]), "iat": issued, "exp": expires,
        }),
    );
    assert!(jwt::read_product_identity(&store, &probe).await.is_ok());
    assert!(matches!(
        authenticate_product(&store, &probe).await,
        Err(IdentityError::InvalidCredentials)
    ));

    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute(
        "UPDATE products SET status = 'disabled', product_revision = 2 WHERE id = ?1",
        [PRODUCT],
    )
    .unwrap();
    assert!(matches!(
        authenticate_product(&store, &business).await,
        Err(IdentityError::RevokedCredentials)
    ));
    assert!(matches!(
        jwt::read_product_identity(&store, &probe).await,
        Err(IdentityError::RevokedCredentials)
    ));
    assert!(matches!(
        store
            .create_session_current(admission("after-disable"), CreationBackground::default())
            .await,
        Err(StoreError::UnverifiedProduct)
    ));
    let rotated = store
        .product_register_local(PRODUCT, "Discard replacement name", &pem)
        .await
        .unwrap();
    assert_eq!(rotated.status, ProductStatus::Disabled);
    assert_eq!(
        (
            rotated.product_auth_version,
            rotated.product_key_version,
            rotated.product_revision
        ),
        (1, 2, 3)
    );
    assert_eq!(rotated.name, "Local product");

    sql.execute(
        "UPDATE products SET product_revision = ?2 WHERE id = ?1",
        (PRODUCT, i64::MAX),
    )
    .unwrap();
    assert!(matches!(
        store
            .product_register_local(PRODUCT, "cannot rotate", &pem)
            .await,
        Err(StoreError::RequestConflict)
    ));
    let product = store.product_get(PRODUCT).await.unwrap().unwrap();
    assert_eq!(
        (product.product_key_version, product.product_revision),
        (2, i64::MAX)
    );
    assert!(matches!(
        store.product_put(PRODUCT, "create only", &pem).await,
        Err(StoreError::RequestConflict)
    ));
    let private_pem = key.to_pkcs8_pem(LineEnding::LF).unwrap();
    assert!(matches!(
        store
            .product_put("private-fixture", "private input", &private_pem)
            .await,
        Err(StoreError::InvalidIdentity)
    ));
}

// @scenario deployment-identity-probe@44dde282816afb5b
#[tokio::test]
async fn product_identity_probe_reads_public_facts_and_rejects_broken_probes() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap())
        .await
        .unwrap();
    let key = fixture_key();
    let pem = keys::public_pem(&RsaPublicKey::from(key)).unwrap();
    store
        .product_put(PRODUCT, "Local product", &pem)
        .await
        .unwrap();
    let issued = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs() - 1;
    let expires = issued + 30;
    let valid = json!({
        "iss": PRODUCT, "purpose": "product_identity_probe",
        "aud": "anywhere-engine:identity-probe",
        "nonce": URL_SAFE_NO_PAD.encode([0x11_u8; 24]),
        "iat": issued, "exp": expires,
    });
    assert!(jwt::read_product_identity(&store, &proof(key, &valid)).await.is_ok());

    let broken = |field: &str, value: Value| {
        let mut claims = valid.clone();
        claims[field] = value;
        claims
    };
    for (label, claims) in [
        ("wrong purpose", broken("purpose", json!("business_jwt"))),
        (
            "wrong audience",
            broken("aud", json!("anywhere-engine:identity-probe-x")),
        ),
        ("short nonce", broken("nonce", json!("abc"))),
        (
            "undecodable nonce",
            broken("nonce", json!("not base64 url safe !!")),
        ),
        ("missing purpose", {
            let mut claims = valid.clone();
            claims.as_object_mut().unwrap().remove("purpose");
            claims
        }),
    ] {
        assert!(
            jwt::read_product_identity(&store, &proof(key, &claims)).await.is_err(),
            "{label} must not pass the probe shape"
        );
    }
    // Lifetime: a probe lives at most 60 seconds.
    let long = broken("exp", json!(issued + 120));
    assert!(jwt::read_product_identity(&store, &proof(key, &long)).await.is_err());
    // Wrong signature reads as any other invalid credential.
    let other = keys::generate_rsa().unwrap();
    assert!(
        jwt::read_product_identity(&store, &proof(&other, &valid))
            .await
            .is_err()
    );
    // A probe never produces a business AuthPrincipal.
    let header = proof(key, &valid);
    assert!(matches!(
        super::authenticate_product(&store, &header).await,
        Err(IdentityError::InvalidCredentials)
    ));
    // A disabled product stops answering probes; the probe reads current facts only.
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute(
        "UPDATE products SET status = 'disabled' WHERE id = ?1",
        [PRODUCT],
    )
    .unwrap();
    assert!(matches!(
        jwt::read_product_identity(&store, &proof(key, &valid)).await,
        Err(IdentityError::RevokedCredentials)
    ));
}

#[test]
// @scenario engine-identity-startup@3b2fc0af91e37e10
fn startup_uses_one_effective_key_and_rejects_unsafe_registration_addresses() {
    let local = "127.0.0.1:1".parse().unwrap();
    // This address is a simulated peer only. The test never opens or binds a non-loopback socket.
    let remote = "192.0.2.1:1".parse().unwrap();
    assert!(matches!(
        Identity::new(None, true, remote),
        Err(IdentityError::NonLoopbackListener)
    ));
    assert!(matches!(
        Identity::new(Some("invalid synthetic key"), false, local),
        Err(IdentityError::InvalidTransportKey)
    ));
    let identity = Identity::new(None, true, local).unwrap();
    let private = identity.transport_private_key();
    assert!(Arc::ptr_eq(&private, &identity.transport_private_key()));
    let public = keys::public_pem(&RsaPublicKey::from(private.as_ref())).unwrap();
    assert_eq!(identity.transport.public_key_pem, public);
    assert!(identity.check_registration_peer(local).is_ok());
    assert_eq!(
        identity.check_registration_peer(remote),
        Err(IdentityError::NonLoopbackPeer)
    );
}

// @scenario product-jwt-clock-tolerance@3eb1a0d154469f5d
// @proves DI-03
#[tokio::test]
async fn jwt_issuer_clock_skew_within_tolerance_is_accepted() {
    let temp = tempfile::tempdir().unwrap();
    let store = SqliteProvider::open(&temp.path().join("skew.db"), NonZeroU16::new(4).unwrap())
        .await.unwrap();
    let key = fixture_key();
    let original = keys::public_pem(&RsaPublicKey::from(key)).unwrap();
    store.product_put(PRODUCT, "Skew fixture", &original).await.unwrap();

    let issue = |offset: i64| {
        let issued = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs() as i64 + offset;
        proof(key, &json!({
            "iss": PRODUCT, "aud": "anywhere-engine", "iat": issued, "exp": issued + 120,
            "product_auth_version": "1", "product_key_version": "1",
        }))
    };
    // A signer up to 60s ahead of the storage clock stays valid.
    for offset in [2, 30, 59] {
        let principal = authenticate_product(&store, &issue(offset)).await;
        assert!(principal.is_ok(), "iat +{offset}s must pass the tolerance");
    }
    // Beyond the tolerance, and expired tokens, are still rejected.
    for offset in [61, 120] {
        let rejected = authenticate_product(&store, &issue(offset)).await;
        assert!(matches!(rejected, Err(IdentityError::InvalidCredentials)), "iat +{offset}s must fail");
    }
    let issued = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs() - 300;
    let expired = proof(key, &json!({
        "iss": PRODUCT, "aud": "anywhere-engine", "iat": issued, "exp": issued + 60,
        "product_auth_version": "1", "product_key_version": "1",
    }));
    assert!(matches!(
        authenticate_product(&store, &expired).await,
        Err(IdentityError::InvalidCredentials)
    ));
}

// A11-MINOR-2: a misconfigured transport key, identity storage that will not
// answer and key generation that failed are the Engine's own faults. They used
// to answer `DEVICE_UNAVAILABLE`, whose contract (errors.md) is reserved for
// image materialisation and a Device operation that cannot connect, and whose
// SDK recovery is `check_device` — a product would have been sent to inspect a
// Device that was never involved. Pinned on `public_error` directly: none of
// the three can be provoked deterministically over HTTP from the process
// harness (a corrupt key refuses startup; storage and RSA failures need a
// fault no fixture injects), which is why `service_surface` lists
// `ENGINE_UNAVAILABLE` on its remainder.
#[test]
fn identity_engine_faults_answer_engine_unavailable_not_device_unavailable() {
    for error in [
        IdentityError::InvalidTransportKey,
        IdentityError::StorageUnavailable,
        IdentityError::KeyGenerationUnavailable,
    ] {
        let (status, code, detail) = error.public_error();
        assert_eq!(status, hyper::StatusCode::SERVICE_UNAVAILABLE, "{error:?}");
        assert_eq!(code, "ENGINE_UNAVAILABLE", "{error:?}");
        // The detail keeps naming the Engine's own part; it never mentions a Device.
        assert!(!detail.contains("Device"), "{error:?}: {detail}");
    }
    // The registration peer checks are not engine faults and keep their codes.
    assert_eq!(IdentityError::NonLoopbackPeer.public_error().1, "FORBIDDEN");
    assert_eq!(IdentityError::InvalidCredentials.public_error().1, "UNAUTHORIZED");
}

fn proof(key: &RsaPrivateKey, claims: &Value) -> HeaderMap {
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let body = URL_SAFE_NO_PAD.encode(claims.to_string());
    let input = format!("{header}.{body}");
    let signature = key
        .sign(
            Pkcs1v15Sign::new::<Sha256>(),
            &Sha256::digest(input.as_bytes()),
        )
        .unwrap();
    let signature = URL_SAFE_NO_PAD.encode(signature);
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        format!("Bearer {input}.{signature}").parse().unwrap(),
    );
    headers
}
