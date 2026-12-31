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
