//! Shared transport identity for the engine children of one test process.

use std::{ffi::OsStr, sync::LazyLock};

use rand::rngs::OsRng;
use rsa::{RsaPrivateKey, pkcs8::{EncodePrivateKey, LineEnding}};
use serde::{Serialize, Serializer};

pub(crate) struct FixtureTransportKey;

pub(crate) const TRANSPORT_KEY_PEM: FixtureTransportKey = FixtureTransportKey;

impl FixtureTransportKey {
    fn pem(&self) -> &'static str {
        static PEM: LazyLock<String> = LazyLock::new(|| {
            RsaPrivateKey::new(&mut OsRng, 2048)
                .expect("generate fixture transport identity")
                .to_pkcs8_pem(LineEnding::LF)
                .expect("encode fixture transport identity")
                .to_string()
        });
        PEM.as_str()
    }
}

impl AsRef<OsStr> for FixtureTransportKey {
    fn as_ref(&self) -> &OsStr {
        OsStr::new(self.pem())
    }
}

impl Serialize for FixtureTransportKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.pem())
    }
}
