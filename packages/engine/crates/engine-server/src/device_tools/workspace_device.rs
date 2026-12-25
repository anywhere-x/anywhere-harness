//! Workspace reminders consume Device facts from verified discoveries. They never
//! perform a discovery themselves, since doing so bypasses tool preparation.

use std::{collections::HashMap, sync::Mutex, time::{Duration, Instant}};

use ring::{hmac, rand::{SecureRandom, SystemRandom}};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::device_endpoint::{Generation, ProductGeneration};

use super::{
    OpenCredential, WorkspaceDeviceInfo,
    config::{DeviceConfig, HttpConfig, WsConfig},
    reverse::ReverseDeviceClient,
};

const MAX_OBSERVATIONS: usize = 256;
// HTTP has no live route registry. Treat a verified response as a recent
// observation for rendering only; an actual operation still checks identity.
const MAX_OBSERVATION_AGE: Duration = Duration::from_secs(300);
const ROUTE_READ_BUDGET: Duration = Duration::from_millis(200);

type Fingerprint = [u8; 32];

pub(super) enum ObservationTarget<'a> {
    Http(&'a HttpConfig),
    Ws(&'a WsConfig),
}

impl<'a> ObservationTarget<'a> {
    pub(super) fn from_config(config: &'a DeviceConfig) -> Option<Self> {
        match config {
            DeviceConfig::Http(config) => Some(Self::Http(config)),
            DeviceConfig::Ws(config) => Some(Self::Ws(config)),
            DeviceConfig::Local { .. } => None,
        }
    }

    /// The candidate key: product id and transport only. It answers "could
    /// this product have observed anything on this route?" without opening a
    /// credential, so a cold cache refuses before any secret is touched. It is
    /// never sufficient to return facts: the exact key below is required.
    fn route_key(&self, product_id: &str) -> Fingerprint {
        let transport = match self {
            Self::Http(config) => json!(["http", config.base_url, config.tls_ca_pem]),
            Self::Ws(config) => json!(["ws", config.endpoint]),
        };
        Sha256::digest(json!([product_id, transport]).to_string()).into()
    }

    fn credential(&self) -> &Value {
        match self {
            Self::Http(config) => &config.token,
            Self::Ws(config) => &config.token,
        }
    }

    fn expects(&self, observed: &str) -> bool {
        let expected = match self {
            Self::Http(config) => &config.device_id,
            Self::Ws(config) => &config.device_id,
        };
        expected.as_deref().is_none_or(|id| id == observed)
    }
}

struct Observed {
    at: Instant,
    device_id: String,
    generation: Option<Generation>,
    info: WorkspaceDeviceInfo,
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct ObservationKey {
    route: Fingerprint,
    auth_version: i64,
    key_version: i64,
    credential: Fingerprint,
}

impl ObservationKey {
    /// The exact key of one observation: the route plus the product's auth
    /// and key versions. A rotated or revoked product is a different key and
    /// therefore never reads the previous generation's facts.
    fn exact(route: Fingerprint, product: &ProductGeneration, credential: Fingerprint) -> Self {
        Self { route, auth_version: product.auth_version, key_version: product.key_version, credential }
    }

    /// A candidate: same route, any authority, any credential. Used only to
    /// refuse a cold cache early.
    fn candidate(&self, route: Fingerprint) -> bool {
        self.route == route
    }
}

pub(super) struct Observations {
    key: hmac::Key,
    entries: Mutex<HashMap<ObservationKey, Observed>>,
}

impl Observations {
    pub(super) fn new() -> Result<Self, &'static str> {
        let mut secret = zeroize::Zeroizing::new([0u8; 32]);
        SystemRandom::new().fill(&mut *secret).map_err(|_| "cannot initialize Device facts cache")?;
        Ok(Self {
            key: hmac::Key::new(hmac::HMAC_SHA256, &*secret),
            entries: Mutex::default(),
        })
    }

    fn credential_key(&self, token: &str) -> Fingerprint {
        let mut key = [0; 32];
        key.copy_from_slice(hmac::sign(&self.key, token.as_bytes()).as_ref());
        key
    }

    pub(super) fn record(
        &self,
        target: ObservationTarget<'_>,
        product: ProductGeneration,
        token: &str,
        device_id: &str,
        generation: Option<Generation>,
        info: WorkspaceDeviceInfo,
    ) {
        let key = ObservationKey::exact(target.route_key(&product.id), &product, self.credential_key(token));
        let mut entries = self.entries.lock().expect("Device observation cache");
        if entries.len() >= MAX_OBSERVATIONS && !entries.contains_key(&key) {
            if let Some(oldest) = entries.iter().min_by_key(|(_, observed)| observed.at).map(|(key, _)| *key) {
                entries.remove(&oldest);
            }
        }
        entries.insert(key, Observed {
            at: Instant::now(),
            device_id: device_id.to_owned(),
            generation,
            info,
        });
    }

    /// Whether at least one observation exists on this route for this
    /// product, whatever its authority or credential. Synchronous and
    /// credential-free: the only decision it supports is skipping a lookup
    /// that could not succeed.
    pub(super) fn has_candidate(&self, target: ObservationTarget<'_>, product_id: &str) -> bool {
        let route = target.route_key(product_id);
        self.entries.lock().expect("Device observation cache").keys().any(|key| key.candidate(route))
    }

    pub(super) async fn read(
        &self,
        target: ObservationTarget<'_>,
        product: ProductGeneration,
        credentials: &dyn OpenCredential,
        reverse: Option<&dyn ReverseDeviceClient>,
    ) -> Option<WorkspaceDeviceInfo> {
        let route = target.route_key(&product.id);
        // Fast refusal only: when no observation of this product exists on
        // this route, there is nothing to read and no credential is opened.
        // A hit here proves nothing about authority; the exact key decides.
        {
            let entries = self.entries.lock().expect("Device observation cache");
            if !entries.keys().any(|key| key.candidate(route)) {
                return None;
            }
        }
        // The in-memory part of the read; a routed (WS) Device then checks
        // its live generation below.
        let (info, generation) = self.read_observed(&target, &product, credentials, &route)?;
        if let ObservationTarget::Ws(config) = target {
            let current = tokio::time::timeout(
                ROUTE_READ_BUDGET,
                reverse?.matches_generation(&product, &config.endpoint, &generation?),
            ).await.ok()?;
            if !current {
                return None;
            }
        }
        Some(info)
    }

    /// The same in-memory read, for an HTTP Device: nothing to await. A
    /// candidate that is missing, expired, bound to another Device id or
    /// keyed to another generation answers `None`.
    pub(super) fn read_http(
        &self,
        config: &HttpConfig,
        product: &ProductGeneration,
        credentials: &dyn OpenCredential,
    ) -> Option<WorkspaceDeviceInfo> {
        let target = ObservationTarget::Http(config);
        let route = target.route_key(&product.id);
        // The same fast refusal as the asynchronous read: no observation of
        // this product on this route opens no credential.
        {
            let entries = self.entries.lock().expect("Device observation cache");
            if !entries.keys().any(|key| key.candidate(route)) {
                return None;
            }
        }
        self.read_observed(&target, product, credentials, &route).map(|(info, _)| info)
    }

    /// The cached observation under the exact key. Shared by the asynchronous
    /// and the synchronous read, so neither can be more permissive.
    fn read_observed(
        &self,
        target: &ObservationTarget<'_>,
        product: &ProductGeneration,
        credentials: &dyn OpenCredential,
        route: &Fingerprint,
    ) -> Option<(WorkspaceDeviceInfo, Option<Generation>)> {
        // Equality comparison only. Two envelopes of the same credential can
        // differ, so compare the in-memory fingerprint of the temporary value.
        let credential = {
            let token = credentials.open(target.credential())?;
            self.credential_key(&token)
        };
        // The exact key includes the product's auth and key versions, so a
        // rotated or revoked product never reads a prior generation's facts.
        let entries = self.entries.lock().expect("Device observation cache");
        let observation = entries.get(&ObservationKey::exact(*route, product, credential))?;
        if observation.at.elapsed() > MAX_OBSERVATION_AGE || !target.expects(&observation.device_id) {
            return None;
        }
        Some((observation.info.clone(), observation.generation.clone()))
    }
}

pub(super) fn info(facts: &Value) -> WorkspaceDeviceInfo {
    let field = |name: &str| facts[name].as_str().unwrap_or_default().to_owned();
    WorkspaceDeviceInfo { os: field("os"), shell: field("shell"), shell_syntax: field("shell_syntax") }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zeroize::Zeroizing;

    struct FixedCredential(&'static str);

    impl OpenCredential for FixedCredential {
        fn open(&self, _: &Value) -> Option<Zeroizing<String>> {
            Some(Zeroizing::new(self.0.to_owned()))
        }
    }

    struct NeverCredential;

    impl OpenCredential for NeverCredential {
        fn open(&self, _: &Value) -> Option<Zeroizing<String>> {
            panic!("a refused read must not open the credential")
        }
    }

    fn product(auth: i64, key: i64) -> ProductGeneration {
        ProductGeneration { id: "product-a".into(), auth_version: auth, key_version: key }
    }

    /// A target on the route named by `base`. Every call yields a fresh value
    /// over a leaked config, so the same route can be recorded and read
    /// without moving one target twice (the type is not `Copy`).
    fn target(base: &str) -> ObservationTarget<'static> {
        let config: &'static HttpConfig = Box::leak(Box::new(HttpConfig {
            id: "device-a".into(),
            root: "/root".into(),
            base_url: base.into(),
            token: Value::Null,
            device_id: None,
            tls_ca_pem: None,
        }));
        ObservationTarget::Http(config)
    }

    fn facts(os: &str) -> WorkspaceDeviceInfo {
        WorkspaceDeviceInfo { os: os.into(), shell: "/bin/sh".into(), shell_syntax: "posix".into() }
    }

    /// Record one authenticated observation of the route for `product` under `token`.
    fn observe(cache: &Observations, base: &str, product: ProductGeneration, token: &str, os: &str) {
        cache.record(target(base), product, token, "device-a", None, facts(os));
    }

    #[tokio::test]
    async fn a_cold_route_refuses_without_opening_the_credential() {
        let cache = Observations::new().unwrap();
        assert!(!cache.has_candidate(target("http://cold.example"), "product-a"), "nothing was ever observed on this route");
        // The read must give up on the candidate check alone: this credential
        // panics if opened, proving no secret is touched on a cold route.
        let seen = cache.read(target("http://cold.example"), product(1, 1), &NeverCredential, None).await;
        assert!(seen.is_none());
    }

    #[tokio::test]
    async fn a_rotated_or_revoked_product_never_reads_the_previous_generation() {
        let cache = Observations::new().unwrap();
        let base = "http://rotate.example";
        observe(&cache, base, product(1, 1), "token-a", "linux");
        assert!(cache.has_candidate(target(base), "product-a"), "the route is not cold any more");
        let credential = FixedCredential("token-a");
        // Same product, same route, same credential: only the authority moved.
        let rotated_key = cache.read(target(base), product(1, 2), &credential, None).await;
        assert!(rotated_key.is_none(), "a key rotation is a different authority and reads nothing");
        let rotated_auth = cache.read(target(base), product(2, 1), &credential, None).await;
        assert!(rotated_auth.is_none(), "an auth rotation is a different authority and reads nothing");
        // The unchanged generation still reads, so the refusal is not a blanket one.
        let same = cache.read(target(base), product(1, 1), &credential, None).await;
        assert_eq!(same.map(|info| info.os).as_deref(), Some("linux"));
    }

    #[tokio::test]
    async fn a_different_credential_on_the_same_route_reads_nothing() {
        let cache = Observations::new().unwrap();
        let base = "http://credential.example";
        observe(&cache, base, product(1, 1), "token-a", "linux");
        let other = FixedCredential("token-b");
        let seen = cache.read(target(base), product(1, 1), &other, None).await;
        assert!(seen.is_none(), "another credential on the same route is a different key");
    }

    #[tokio::test]
    async fn a_route_recovers_once_a_new_generation_is_observed() {
        let cache = Observations::new().unwrap();
        let base = "http://recover.example";
        observe(&cache, base, product(1, 1), "token-a", "linux");
        let credential = FixedCredential("token-a");
        assert!(cache.read(target(base), product(1, 2), &credential, None).await.is_none());
        // A real tool of the new generation contacts the Device again: the new
        // observation restores the reminder for that generation only.
        observe(&cache, base, product(1, 2), "token-a", "darwin");
        let recovered = cache.read(target(base), product(1, 2), &credential, None).await;
        assert_eq!(recovered.map(|info| info.os).as_deref(), Some("darwin"));
        // The old generation keeps its own facts: it was never revoked, and it
        // is a different key rather than a replaced one.
        let previous = cache.read(target(base), product(1, 1), &credential, None).await;
        assert_eq!(previous.map(|info| info.os).as_deref(), Some("linux"));
    }
}
