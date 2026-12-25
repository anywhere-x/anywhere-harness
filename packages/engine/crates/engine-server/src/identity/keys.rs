use std::fmt::Write;

use rand::{RngCore, rngs::OsRng};
use rsa::{
    Pkcs1v15Sign, RsaPrivateKey, RsaPublicKey,
    pkcs1::{DecodeRsaPrivateKey, DecodeRsaPublicKey},
    pkcs8::{DecodePrivateKey, DecodePublicKey, EncodePublicKey, LineEnding},
    traits::PublicKeyParts,
};
use serde::Serialize;
use sha2::{Digest, Sha256};

use super::{ENGINE_API_VERSION, IdentityError};

const RSA_BITS: usize = 2048;

#[derive(Serialize)]
pub(super) struct TransportDiscovery {
    pub(super) public_key_pem: String,
    algorithm: &'static str,
    transport_key_revision: String,
    engine_api_version: &'static str,
}

impl TransportDiscovery {
    pub(super) fn new(private_key: &RsaPrivateKey) -> Result<Self, IdentityError> {
        let public_key = RsaPublicKey::from(private_key);
        let public_key_pem = public_pem(&public_key)?;
        let der = public_key
            .to_public_key_der()
            .map_err(|_| IdentityError::InvalidTransportKey)?;
        let transport_key_revision =
            format!("sha256-spki-der:{:x}", Sha256::digest(der.as_bytes()));
        Ok(Self {
            public_key_pem,
            algorithm: "rsa-oaep-sha256+aes-256-gcm",
            transport_key_revision,
            engine_api_version: ENGINE_API_VERSION,
        })
    }
}

pub(crate) fn transport_private_key(pem: Option<&str>) -> Result<RsaPrivateKey, IdentityError> {
    let Some(pem) = pem else {
        return generate_rsa();
    };
    let key = RsaPrivateKey::from_pkcs8_pem(pem.trim())
        .or_else(|_| RsaPrivateKey::from_pkcs1_pem(pem.trim()))
        .map_err(|_| IdentityError::InvalidTransportKey)?;
    if key.n().bits() < RSA_BITS || key.validate().is_err() {
        return Err(IdentityError::InvalidTransportKey);
    }
    Ok(key)
}

pub(crate) fn generate_rsa() -> Result<RsaPrivateKey, IdentityError> {
    RsaPrivateKey::new(&mut OsRng, RSA_BITS).map_err(|_| IdentityError::KeyGenerationUnavailable)
}

pub(crate) fn public_pem(public: &RsaPublicKey) -> Result<String, IdentityError> {
    public
        .to_public_key_pem(LineEnding::LF)
        .map_err(|_| IdentityError::KeyGenerationUnavailable)
}

pub(crate) fn generate_product_id() -> Result<String, IdentityError> {
    let mut bytes = [0_u8; 16];
    OsRng
        .try_fill_bytes(&mut bytes)
        .map_err(|_| IdentityError::KeyGenerationUnavailable)?;
    let mut id = String::from("prod-");
    for byte in bytes {
        write!(id, "{byte:02x}").expect("formatting into String cannot fail");
    }
    Ok(id)
}

pub(super) fn verify_rs256(
    pem: &str,
    signed: &[u8],
    signature: &[u8],
) -> Result<(), IdentityError> {
    // Only the current Store key is eligible. JWT-controlled keys or key references are ignored.
    let public = RsaPublicKey::from_public_key_pem(pem.trim())
        .or_else(|_| RsaPublicKey::from_pkcs1_pem(pem.trim()))
        .map_err(|_| IdentityError::InvalidCredentials)?;
    if public.n().bits() < RSA_BITS || signature.len() != public.size() {
        return Err(IdentityError::InvalidCredentials);
    }
    public
        .verify(
            Pkcs1v15Sign::new::<Sha256>(),
            &Sha256::digest(signed),
            signature,
        )
        .map_err(|_| IdentityError::InvalidCredentials)
}
