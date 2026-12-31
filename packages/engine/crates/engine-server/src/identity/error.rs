use std::fmt;

use anywhere_engine_store::store::StoreError;
use hyper::{Response, StatusCode};
use serde::Serialize;

use super::{ResponseBody, json_response};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IdentityError {
    NotFound,
    NonLoopbackListener,
    NonLoopbackPeer,
    InvalidRegistration,
    RegistrationConflict,
    InvalidTransportKey,
    StorageUnavailable,
    KeyGenerationUnavailable,
    MissingCredentials,
    InvalidCredentials,
    RevokedCredentials,
    /// `POST /v1/products/rotate-key`: the request body or its explicit versions are malformed.
    InvalidRotation,
    /// `POST /v1/products/rotate-key`: the declared versions no longer match the product.
    RotationConflict,
}

impl IdentityError {
    pub(crate) fn public_error(self) -> (StatusCode, &'static str, &'static str) {
        use IdentityError::*;
        match self {
            NotFound => (StatusCode::NOT_FOUND, "NOT_FOUND", "Route not found"),
            NonLoopbackListener => (
                StatusCode::FORBIDDEN,
                "FORBIDDEN",
                "Local product registration requires a loopback listener",
            ),
            NonLoopbackPeer => (
                StatusCode::FORBIDDEN,
                "FORBIDDEN",
                "Local product registration requires a loopback transport peer",
            ),
            InvalidRegistration => (
                StatusCode::BAD_REQUEST,
                "INVALID_ARGUMENT",
                "Invalid product registration body",
            ),
            RegistrationConflict => (
                StatusCode::BAD_REQUEST,
                "REQUEST_CONFLICT",
                "Product key registration conflict",
            ),
            // These three are the Engine's own faults — a misconfigured
            // transport key, identity storage that will not answer, key
            // generation that failed — not a Device that cannot be reached
            // (errors.md reserves `DEVICE_UNAVAILABLE` for image
            // materialisation and a Device operation that cannot connect).
            // A product deciding by `code` must be told to check the Engine,
            // not its Device (A11-MINOR-2; the same repair `observe` already
            // received). The status stays 503.
            InvalidTransportKey => (
                StatusCode::SERVICE_UNAVAILABLE,
                "ENGINE_UNAVAILABLE",
                "server.transport_key must be a valid RSA private key of at least 2048 bits",
            ),
            StorageUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "ENGINE_UNAVAILABLE",
                "Product identity storage unavailable",
            ),
            KeyGenerationUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "ENGINE_UNAVAILABLE",
                "Product identity key generation unavailable",
            ),
            MissingCredentials => (
                StatusCode::UNAUTHORIZED,
                "UNAUTHORIZED",
                "Missing product credentials",
            ),
            InvalidCredentials => (
                StatusCode::UNAUTHORIZED,
                "UNAUTHORIZED",
                "Invalid product credentials",
            ),
            RevokedCredentials => (
                StatusCode::UNAUTHORIZED,
                "UNAUTHORIZED",
                "Product credentials are no longer authorized",
            ),
            // The product-facing rotation entry reuses the admin mutation vocabulary named by
            // its OpenAPI operation, so one client handles both entries alike.
            InvalidRotation => (
                StatusCode::BAD_REQUEST,
                "ADMIN_INVALID_ARGUMENT",
                "Invalid product key rotation request",
            ),
            RotationConflict => (
                StatusCode::CONFLICT,
                "ADMIN_REQUEST_CONFLICT",
                "Product key rotation conflict",
            ),
        }
    }

    pub(crate) fn into_response(self) -> Response<ResponseBody> {
        #[derive(Serialize)]
        struct Body {
            error: &'static str,
            detail: &'static str,
        }
        let (status, error, detail) = self.public_error();
        json_response(status, &Body { error, detail })
    }

    /// Every code `public_error` can answer for an identity route, one line per
    /// variant above. `route_error_codes_match_the_openapi_operations` (below)
    /// holds each identity route's OpenAPI `errors` against the codes a
    /// request to it can pass through, so a code changed in `public_error`
    /// cannot land without this list and the contract following it.
    #[cfg(test)]
    pub(crate) const ALL_CODES: [&'static str; 8] = [
        "NOT_FOUND",
        "FORBIDDEN",
        "INVALID_ARGUMENT",
        "REQUEST_CONFLICT",
        "ENGINE_UNAVAILABLE",
        "UNAUTHORIZED",
        "ADMIN_INVALID_ARGUMENT",
        "ADMIN_REQUEST_CONFLICT",
    ];

    pub(super) fn registration_storage(error: StoreError) -> Self {
        match error {
            StoreError::InvalidIdentity => Self::InvalidRegistration,
            StoreError::RequestConflict => Self::RegistrationConflict,
            _ => Self::StorageUnavailable,
        }
    }
}

impl fmt::Display for IdentityError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.public_error().2)
    }
}

impl std::error::Error for IdentityError {}

/// The route-to-code comparison behind the OpenAPI `errors` arrays.
///
/// `semantic/checks/openapi.mjs` deliberately does not compare Rust emissions
/// (parsing Rust literals is brittle), so before this test a code change that
/// only "added one code to the route" left several routes declaring fewer
/// codes than their handler emits (A13/A14). This is the engine-side guard.
///
/// Identity routes are bound from one exhaustive table: `routes_reaching` names,
/// for **every** `IdentityError` variant (a missing variant does not compile),
/// the routes a request can reach it on. Each route's code set is derived from
/// that table through the real `public_error()` — never spelled out as codes —
/// so a mapping changed in `public_error` changes the set here and fails this
/// test until the OpenAPI `errors` array follows. The declared `errors` must
/// equal the derived set in both directions. The table is written from each
/// handler's control flow (`identity::handle`, `register_product`,
/// `rotate_product_key`, `jwt::authenticate_product`, `rotate::rotate_key`);
/// a variant wrongly attributed to a route fails the equality, while a route
/// the table forgets to list under a variant is the one residual this cannot
/// see — the bound is the table, and the table is reviewed line by line.
///
/// Session routes name the `SessionError` variants they reach and render them
/// through the real `into_response()` the same way; `SessionError::ALL_CODES`
/// is itself pinned to `into_response` in `sessions::session_error_codes`.
///
/// Product process entries (`/v1/sessions/processes/*`) are bound the same
/// way over `session_processes::Error`: `routes_reaching` names, for every
/// variant, the entries a request can reach it on, and the Engine-owned codes
/// are derived through the real `into_response()`. A Device producer's answer
/// travels through the one `Device` variant and keeps its own code, so those
/// are held ⊆ the declared list (a projection, the same as the Device entries
/// below) and never the reverse.
///
/// Product history reads (`observe::handle`: `/sessions/search`,
/// `/sessions/status/read`, `/sessions/hooks/diagnostics/read`,
/// `/sessions/timeline/read`, `/sessions/subagents/read`,
/// `/sessions/inputs/read`, `/v1/sessions/context`,
/// `/v1/sessions/context-entries`) are bound the same way over
/// `ObserveError`: `observe::route_codes::routes_reaching` names, for every
/// variant — and for every `StoreError` class `observe::error` tells apart
/// inside `Store` — the reads a request can reach it on, and the codes are
/// derived through the real `error()`.
///
/// Device entries (`/v1/devices/*`) are not compared for equality: they
/// forward the Device producer's open code set (05-sdk/errors.md), so their
/// declared list is a projection, not a bound. Their engine-owned codes are
/// pinned over HTTP by `tests/service_surface.rs`.
#[cfg(test)]
mod route_codes {
    use super::IdentityError;
    use crate::observe::route_codes as observe_paths;
    use crate::session_processes::{Error as ProcessEntryError, route_codes as process_paths};
    use crate::sessions::SessionError;
    use anywhere_engine_store::store::StoreError;
    use http_body_util::BodyExt as _;
    use serde_json::Value;
    use std::collections::BTreeSet;

    const OPENAPI: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../../semantic/specs/05-sdk/contracts/openapi.json"
    ));

    const IDENTITY: &str = "/v1/product-identity";
    const REGISTER: &str = "/v1/products";
    const ROTATE: &str = "/v1/products/rotate-key";
    const TRANSPORT: &str = "/v1/transport-key";

    /// The routes a request can reach this variant on. Exhaustive over the
    /// enum: a new variant is a compile error here.
    ///
    /// Authentication (`jwt::authenticate_product`, reached by the identity
    /// probe read and by rotate-key): a missing, malformed or revoked
    /// credential, or a Store fault on the auth snapshot.
    /// Registration (`register_product`, anonymous): closed registration,
    /// a non-loopback peer, a malformed body or id, an idempotency clash, and
    /// key generation or storage failure.
    /// Rotation (`rotate::rotate_key`): a malformed request, a generation or
    /// CAS mismatch, a saturated rotation slot and RSA/storage failure.
    /// The transport key handler raises no `IdentityError` at all (it answers
    /// the discovery document or nothing); the one code its route can return is
    /// the drain refusal, which `http::routes` renders before the handler and
    /// which is therefore declared beside the table, not attributed to a variant.
    /// Startup-only faults (`NonLoopbackListener`, `InvalidTransportKey`) are
    /// raised by `Identity::new` before any request and reached by no route.
    const fn routes_reaching(error: IdentityError) -> &'static [&'static str] {
        match error {
            IdentityError::NotFound => &[REGISTER],
            IdentityError::NonLoopbackListener => &[],
            IdentityError::NonLoopbackPeer => &[REGISTER],
            IdentityError::InvalidRegistration => &[REGISTER],
            IdentityError::RegistrationConflict => &[REGISTER],
            IdentityError::InvalidTransportKey => &[],
            IdentityError::StorageUnavailable => &[IDENTITY, REGISTER, ROTATE],
            IdentityError::KeyGenerationUnavailable => &[REGISTER, ROTATE],
            IdentityError::MissingCredentials => &[IDENTITY, ROTATE],
            IdentityError::InvalidCredentials => &[IDENTITY, ROTATE],
            IdentityError::RevokedCredentials => &[IDENTITY, ROTATE],
            IdentityError::InvalidRotation => &[ROTATE],
            IdentityError::RotationConflict => &[ROTATE],
        }
    }

    /// Every variant, once; `routes_reaching` is exhaustive so this is too.
    const ALL_VARIANTS: [IdentityError; 13] = [
        IdentityError::NotFound,
        IdentityError::NonLoopbackListener,
        IdentityError::NonLoopbackPeer,
        IdentityError::InvalidRegistration,
        IdentityError::RegistrationConflict,
        IdentityError::InvalidTransportKey,
        IdentityError::StorageUnavailable,
        IdentityError::KeyGenerationUnavailable,
        IdentityError::MissingCredentials,
        IdentityError::InvalidCredentials,
        IdentityError::RevokedCredentials,
        IdentityError::InvalidRotation,
        IdentityError::RotationConflict,
    ];

    /// The identity codes a request to `path` can end in, derived from
    /// `routes_reaching` and rendered by the real `public_error`.
    fn identity_codes(path: &'static str) -> Vec<String> {
        let mut codes: Vec<String> = ALL_VARIANTS
            .iter()
            .filter(|error| routes_reaching(**error).contains(&path))
            .map(|error| error.public_error().1.to_owned())
            .collect();
        codes.sort();
        codes.dedup();
        codes
    }

    /// Codes of session errors as `into_response` renders them today. The
    /// Store fallback arm is reached through `AtCapacity`; the payload-carrying
    /// `StoreError` variants share that one arm with it.
    async fn session_codes(variants: Vec<SessionError>) -> Vec<String> {
        let mut codes = Vec::new();
        for error in variants {
            let response = error.into_response();
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            codes.push(body["error"].as_str().unwrap().to_owned());
        }
        codes.sort();
        codes.dedup();
        codes
    }

    fn declared(contract: &Value, path: &str) -> Vec<String> {
        let mut codes: Vec<String> = contract["paths"][path]["get"]["errors"]
            .as_array()
            .or_else(|| contract["paths"][path]["post"]["errors"].as_array())
            .unwrap_or_else(|| panic!("openapi.json declares no errors for {path}"))
            .iter()
            .map(|code| code.as_str().unwrap().to_owned())
            .collect();
        codes.sort();
        codes
    }

    fn assert_route(contract: &Value, path: &'static str, mut emitted: Vec<String>) {
        let declared = declared(contract, path);
        emitted.sort();
        emitted.dedup();
        let missing: Vec<&String> = emitted.iter().filter(|code| !declared.contains(code)).collect();
        let stale: Vec<&String> = declared.iter().filter(|code| !emitted.contains(code)).collect();
        assert!(
            missing.is_empty() && stale.is_empty(),
            "{path}: openapi errors {declared:?} != codes the handler emits {emitted:?}; \
             openapi is missing {missing:?} and declares codes never emitted {stale:?}"
        );
    }

    // `ALL_CODES` is the Rust side of the catalogue comparison and must be
    // exactly what `public_error` answers across the whole enum: no code
    // rendered is absent from it, no entry is dead, no duplicate.
    #[test]
    fn all_codes_is_exactly_what_public_error_emits() {
        let mut emitted = std::collections::BTreeSet::new();
        for error in ALL_VARIANTS {
            let code = error.public_error().1;
            assert!(IdentityError::ALL_CODES.contains(&code), "{code} is rendered but missing from ALL_CODES");
            emitted.insert(code);
        }
        for code in IdentityError::ALL_CODES {
            assert!(emitted.contains(code), "{code} is listed in ALL_CODES but no variant renders it");
        }
        assert_eq!(emitted.len(), IdentityError::ALL_CODES.len(), "ALL_CODES has a duplicate");
    }

    // Every authenticated identity route is reached by at least one variant, and
    // the two startup-only faults reach none: the table cannot silently drop a
    // route from every variant, nor attribute a startup fault to one. The
    // transport key route is the one exception by design: no variant reaches it,
    // and its single code is the route-layer refusal declared below.
    #[test]
    fn the_variant_table_covers_every_route_and_hides_no_startup_fault() {
        for path in [IDENTITY, REGISTER, ROTATE] {
            assert!(
                ALL_VARIANTS.iter().any(|error| routes_reaching(*error).contains(&path)),
                "{path} is reached by no variant; the table forgot it"
            );
        }
        assert!(
            identity_codes(TRANSPORT).is_empty(),
            "the transport key handler raises no IdentityError; its drain refusal is declared by the route"
        );
        for startup in [IdentityError::NonLoopbackListener, IdentityError::InvalidTransportKey] {
            assert!(routes_reaching(startup).is_empty(), "{startup:?} is raised before any request");
        }
    }

    #[tokio::test]
    async fn route_error_codes_match_the_openapi_operations() {
        let contract: Value = serde_json::from_str(OPENAPI).expect("openapi.json parses");

        // ---- Identity routes: the whole surface is `IdentityError` (via
        // `identity::handle` -> `unwrap_or_else(IdentityError::into_response)`).
        assert_route(&contract, "/v1/product-identity", identity_codes(IDENTITY));
        assert_route(&contract, "/v1/products", identity_codes(REGISTER));
        assert_route(&contract, "/v1/products/rotate-key", identity_codes(ROTATE));
        // GET /v1/transport-key: the handler raises no `IdentityError`; the one
        // code is the drain refusal `http::routes` answers for every identity
        // route without authentication (N-12, N-15). Pinned as a literal on
        // purpose — it is the route's own, not a variant's.
        assert_route(&contract, "/v1/transport-key", vec!["ENGINE_UNAVAILABLE".to_owned()]);

        // ---- Session routes (`sessions::handle`): product authentication
        // (the identity variants a request to them can reach), then
        // `SessionError` for what the body and the Store decide.

        // POST /v1/sessions/processes/abandon: a malformed list INVALID_ARGUMENT,
        // an uncurrent product UNAUTHORIZED, a session this product does not own
        // AGENT_NOT_FOUND, an archived session SESSION_ARCHIVED, a Store fault
        // ENGINE_UNAVAILABLE.
        let mut abandon = session_codes(vec![
            SessionError::InvalidInput(""),
            SessionError::Store(StoreError::InvalidIdentity),
            SessionError::Store(StoreError::UnverifiedProduct),
            SessionError::Store(StoreError::AgentNotFound),
            SessionError::Store(StoreError::SessionArchived),
            SessionError::Unavailable,
        ])
        .await;
        abandon.extend(identity_codes(IDENTITY));
        assert_route(&contract, "/v1/sessions/processes/abandon", abandon);

        // POST /v1/sessions/subagents/stop: a malformed target INVALID_ARGUMENT,
        // an uncurrent product UNAUTHORIZED, a non-owning product FORBIDDEN, an
        // unknown child AGENT_NOT_FOUND, the main agent NOT_A_SUBAGENT, an
        // archived session SESSION_ARCHIVED, an absent insert or Store fault
        // ENGINE_UNAVAILABLE. `SessionNotFound` is built only by
        // `stop_current_run` (`/sessions/stop`), never here.
        let mut stop = session_codes(vec![
            SessionError::InvalidInput(""),
            SessionError::Store(StoreError::InvalidIdentity),
            SessionError::Store(StoreError::UnverifiedProduct),
            SessionError::Store(StoreError::Forbidden),
            SessionError::Store(StoreError::AgentNotFound),
            SessionError::Store(StoreError::TargetIsMainAgent),
            SessionError::Store(StoreError::SessionArchived),
            SessionError::Unavailable,
        ])
        .await;
        stop.extend(identity_codes(IDENTITY));
        assert_route(&contract, "/v1/sessions/subagents/stop", stop);

        // ---- Product history reads (`observe::handle`): product
        // authentication, then `ObserveError` for what the body and the Store
        // decide. One equality per read, derived from the exhaustive table.
        for path in observe_paths::OBSERVE_PATHS {
            assert_route(&contract, path, observe_codes(path).await);
        }

        // ---- Product process entries (`session_processes::Operation::handle`).
        process_routes(&contract).await;
    }

    // The observe table cannot hide a route from every failure: each history
    // read is reached by at least one stand-in.
    #[test]
    fn the_observe_table_names_every_history_read() {
        for path in observe_paths::OBSERVE_PATHS {
            assert!(
                observe_paths::all_variants()
                    .iter()
                    .any(|error| observe_paths::routes_reaching(error).contains(&path)),
                "{path} is reached by no ObserveError; the table forgot it"
            );
        }
    }

    /// One constructible stand-in per Engine-owned process-entry variant. The
    /// payload-carrying `Store`/`Observe` arms stand once per code their
    /// fallthrough renders: a Store refusal keeps one of the five codes the
    /// process entries already answer (see `store_code`; not a code-for-code
    /// match with `SessionError::into_response`), everything else is the
    /// Engine's unavailability.
    fn process_variants() -> Vec<ProcessEntryError> {
        use anywhere_engine_store::store::observe::ObserveError as O;
        vec![
            ProcessEntryError::Draining,
            ProcessEntryError::AuthTimeout,
            ProcessEntryError::StoreTimeout,
            ProcessEntryError::InvalidArgument,
            ProcessEntryError::AgentNotFound,
            ProcessEntryError::Unauthorized,
            ProcessEntryError::AuthorizationRevoked,
            ProcessEntryError::ProcessNotFound,
            ProcessEntryError::ProcessLogUnavailable,
            ProcessEntryError::DeviceNotFound,
            ProcessEntryError::ResultUnknown,
            ProcessEntryError::UnexpectedResult,
            ProcessEntryError::Store(StoreError::UnverifiedProduct),
            ProcessEntryError::Store(StoreError::AgentNotFound),
            ProcessEntryError::Store(StoreError::Forbidden),
            ProcessEntryError::Store(StoreError::SessionArchived),
            ProcessEntryError::Store(StoreError::InvalidIdentity),
            ProcessEntryError::Store(StoreError::AtCapacity),
            ProcessEntryError::Observe(O::InvalidArgument),
            ProcessEntryError::Observe(O::Store(StoreError::UnverifiedProduct)),
            ProcessEntryError::Observe(O::Store(StoreError::AgentNotFound)),
            ProcessEntryError::Observe(O::Store(StoreError::InvalidIdentity)),
            ProcessEntryError::Observe(O::Store(StoreError::AtCapacity)),
            ProcessEntryError::Observe(O::RunNotFound),
        ]
    }

    /// The Device producer's codes the process entries can forward through
    /// `Error::Device`, split by whether `x-errors.catalog` names the code
    /// (the split is read from the contract, so it cannot drift from it). The
    /// catalogued ones are a projection a route may declare; the open ones are
    /// the same open set the `/v1/devices/*` entries forward and are never
    /// listed in a route's `errors` (the catalog is closed).
    fn device_variants(contract: &Value) -> (Vec<&'static str>, Vec<&'static str>) {
        let catalogued: Vec<&str> = contract["x-errors"]["catalog"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["code"].as_str().unwrap())
            .collect();
        const DEVICE: [&str; 20] = [
            "DEVICE_UNAVAILABLE",
            "DEVICE_UNREACHABLE",
            "DEVICE_NOT_FOUND",
            "DEVICE_UNSUPPORTED",
            "DEVICE_TLS_VERIFICATION_FAILED",
            "RESULT_UNKNOWN",
            "RESOURCE_EXHAUSTED",
            "PROCESS_NOT_FOUND",
            "PROCESS_LOG_UNAVAILABLE",
            "INVALID_ARGUMENT",
            "REQUEST_CONFLICT",
            "PERMISSION_DENIED",
            "AUTHORIZATION_REVOKED",
            "DEVICE_PROTOCOL_VIOLATION",
            "DEVICE_PROTOCOL_INCOMPATIBLE",
            "REQUEST_EXPIRED",
            "ADMISSION_TIME_UNCERTAIN",
            "ADMISSION_CLOCK_UNVERIFIABLE",
            "CREDENTIAL_INVALID",
            "CREDENTIAL_ROTATED",
        ];
        let (catalogued, open): (Vec<&'static str>, Vec<&'static str>) = DEVICE
            .into_iter()
            .partition(|code| catalogued.contains(code));
        (catalogued, open)
    }


    async fn process_code(error: ProcessEntryError) -> String {
        let response = error.into_response();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        body["error"].as_str().unwrap().to_owned()
    }

    /// The Engine-owned codes a request to `path` can end in: the variants
    /// `routes_reaching` attributes to it, rendered by the real
    /// `into_response`, plus product authentication (shared by every entry).
    async fn process_codes(path: &'static str) -> Vec<String> {
        let mut codes = BTreeSet::new();
        for error in process_variants() {
            if process_paths::routes_reaching(&error).contains(&path) {
                codes.insert(process_code(error).await);
            }
        }
        codes.extend(identity_codes(IDENTITY));
        codes.into_iter().collect()
    }

    /// The codes a request to a product history read can end in: the failures
    /// `observe::route_codes::routes_reaching` attributes to it, rendered by the
    /// real `observe::error`, plus product authentication (`authenticate_product`
    /// in `observe::handle`, the same variants the identity probe reaches).
    async fn observe_codes(path: &'static str) -> Vec<String> {
        let mut codes = BTreeSet::new();
        for error in observe_paths::all_variants() {
            if observe_paths::routes_reaching(&error).contains(&path) {
                codes.insert(observe_paths::render_code(error).await);
            }
        }
        codes.extend(identity_codes(IDENTITY));
        codes.into_iter().collect()
    }

    /// The codes a request to `path` can end in through the `Device` variant,
    /// rendered by the real `into_response` from each stand-in code. A
    /// projection of the Device's open set, never a bound on it.
    async fn device_codes(path: &'static str, standins: &[&'static str]) -> Vec<String> {
        use crate::device_tools::ProcessError;
        let mut codes = BTreeSet::new();
        for code in standins {
            let error = ProcessEntryError::Device(ProcessError::new(code));
            if process_paths::routes_reaching(&error).contains(&path) {
                codes.insert(process_code(error).await);
            }
        }
        codes.into_iter().collect()
    }


    async fn process_routes(contract: &Value) {
        let (catalogued, open) = device_variants(contract);

        // POST /v1/sessions/processes/directory: authentication, a malformed
        // body or cursor, the session's owner refused (AGENT_NOT_FOUND /
        // UNAUTHORIZED) and an Engine or storage fault ENGINE_UNAVAILABLE.
        // The per-record status refresh drops every error it raises, so no
        // Device code and no PROCESS_NOT_FOUND reaches this entry over HTTP.
        assert_route(contract, process_paths::DIRECTORY, process_codes(process_paths::DIRECTORY).await);
        assert!(
            device_codes(process_paths::DIRECTORY, &catalogued).await.is_empty(),
            "/directory must not forward a Device code over HTTP: the status refresh drops it",
        );

        // POST /v1/sessions/processes/directory/updates: authentication, a
        // malformed cursor and the Position read itself — an unknown session
        // makes the Store answer AgentNotFound, which renders AGENT_NOT_FOUND
        // before the stream opens (the `session_unavailable` close reason is
        // its in-stream twin).
        assert_route(contract, process_paths::UPDATES, process_codes(process_paths::UPDATES).await);
        assert!(device_codes(process_paths::UPDATES, &catalogued).await.is_empty());

        // POST /v1/sessions/processes/log: authentication, a malformed
        // selection or offset, no source for the selection, a registration
        // with no path and no fallback, the owner refused and an Engine or
        // storage fault. DEVICE_NOT_FOUND, DEVICE_UNREACHABLE and the Device's
        // own answers are delivered in SSE frames after `open`, never as the
        // HTTP status.
        assert_route(contract, process_paths::LOG, process_codes(process_paths::LOG).await);
        assert!(device_codes(process_paths::LOG, &catalogued).await.is_empty());

        // POST /v1/sessions/processes/stop — the one entry that forwards a
        // Device code over HTTP. Three bounds, not one equality:
        //   1. Every Engine-owned code it can answer is declared.
        //   2. Every code declared beyond the Engine set is a catalogued
        //      Device code (the Engine never names an open code of its own).
        //   3. Every Device code the stop path actually forwards is declared.
        // The Device list is a projection, the same as the `/v1/devices/*`
        // entries: a producer may answer a code no stand-in here names, and
        // that is not a failure of the contract.
        let engine = process_codes(process_paths::STOP).await;
        let declared = declared(contract, process_paths::STOP);
        let undeclared: Vec<&String> = engine.iter().filter(|code| !declared.contains(code)).collect();
        assert!(
            undeclared.is_empty(),
            "{}: the Engine's own codes are not declared: {undeclared:?}",
            process_paths::STOP,
        );
        let beyond: Vec<&String> = declared.iter().filter(|code| !engine.contains(code)).collect();
        for code in &beyond {
            assert!(
                catalogued.contains(&code.as_str()),
                "{}: {code} is declared but is neither an Engine code nor a catalogued Device code",
                process_paths::STOP,
            );
            assert!(
                !open.contains(&code.as_str()),
                "{}: {code} is an open Device code and must not be declared in a route's errors",
                process_paths::STOP,
            );
        }
        let stop_path: Vec<&'static str> = vec![
            "DEVICE_UNAVAILABLE",
            "DEVICE_UNREACHABLE",
            "DEVICE_NOT_FOUND",
            "RESULT_UNKNOWN",
            "RESOURCE_EXHAUSTED",
            "DEVICE_UNSUPPORTED",
            "PROCESS_NOT_FOUND",
            "INVALID_ARGUMENT",
        ];
        let forwarded = device_codes(process_paths::STOP, &stop_path).await;
        let unlisted: Vec<&String> = forwarded.iter().filter(|code| !declared.contains(code)).collect();
        assert!(
            unlisted.is_empty(),
            "{}: the Device codes the stop path forwards are not declared: {unlisted:?}",
            process_paths::STOP,
        );
        let contract_codes: Vec<&str> = contract["x-errors"]["catalog"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["code"].as_str().unwrap())
            .collect();
        for code in &open {
            assert!(
                !contract_codes.contains(code),
                "{code} is an open Device code and must not be listed in x-errors.catalog",
            );
        }
    }

}
