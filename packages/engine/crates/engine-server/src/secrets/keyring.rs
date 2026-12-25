use std::collections::BTreeMap;

use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use ring::{
    aead::{self, Aad, LessSafeKey, Nonce, UnboundKey},
    rand::{SecureRandom, SystemRandom},
};
use serde_json::{Value, json};
use zeroize::Zeroizing;

use super::{ConfigSecretError, MAX_SECRET_BYTES, NONCE_BYTES, SECRET, TAG_BYTES, encoded_len};

const AES_BYTES: usize = 32;
const MAX_KID_BYTES: usize = 64;
// An incoming UTF-8 string can expand up to sixfold when JSON-escaped.
const MAX_CONFIG_JSON_BYTES: usize = MAX_SECRET_BYTES * 6 + 2;
// CF-25 may serialize 64 effective headers and 64 receipt entries together.
// Leave room for HTTP header names (64 KiB each) and JSON-escaped values (8 KiB each).
const MAX_FORWARDING_BYTES: usize = 12 * 1024 * 1024;
const FORWARDING_AAD_V1: &[u8] = b"AH-CF25\x01\0";
const INVALID_RING: ConfigSecretError =
    ConfigSecretError::new("server.master_keys", "invalid deployment master keyring");
const INVALID_SEALED: &str = "invalid or unauthenticated sealed envelope";
const SEAL_FAILED: &str = "could not seal secret";
const UNKNOWN_KEY: &str = "unknown master key version";

pub(crate) struct MasterKeyring {
    keys: BTreeMap<String, Zeroizing<[u8; AES_BYTES + 1]>>,
    active: String,
}

#[derive(Clone, Copy)]
pub(super) enum Domain<'a> {
    Config,
    Forwarding(&'a [u8; 32]),
}

impl Domain<'_> {
    fn max_plaintext(self) -> usize {
        match self {
            Self::Config => MAX_CONFIG_JSON_BYTES,
            Self::Forwarding(_) => MAX_FORWARDING_BYTES,
        }
    }

    fn aad(self, kid: &str) -> Vec<u8> {
        match self {
            // The configuration envelope is byte-compatible with anywhere 3cf781d2.
            Self::Config => kid.as_bytes().to_vec(),
            Self::Forwarding(binding) => [
                FORWARDING_AAD_V1,
                &[kid.len() as u8],
                kid.as_bytes(),
                binding,
            ]
            .concat(),
        }
    }
}

impl MasterKeyring {
    pub(crate) fn from_base64<'a>(
        keys: impl IntoIterator<Item = (&'a str, &'a str)>,
        active: &str,
    ) -> Result<Self, ConfigSecretError> {
        let mut decoded = BTreeMap::new();
        for (kid, encoded) in keys {
            if !valid_kid(kid)
                || decoded.contains_key(kid)
                || encoded.len() != AES_BYTES.div_ceil(3) * 4
            {
                return Err(INVALID_RING);
            }
            // The decoder's length estimate includes the trailing padded byte.
            let mut key = Zeroizing::new([0; AES_BYTES + 1]);
            let len = STANDARD
                .decode_slice(encoded, &mut key[..])
                .map_err(|_| INVALID_RING)?;
            if len != AES_BYTES {
                return Err(INVALID_RING);
            }
            decoded.insert(kid.to_owned(), key);
        }
        if !decoded.contains_key(active) {
            return Err(INVALID_RING);
        }
        Ok(Self {
            keys: decoded,
            active: active.to_owned(),
        })
    }

    pub(super) fn seal_string(&self, plaintext: &str) -> Result<Value, &'static str> {
        if plaintext.len() > MAX_SECRET_BYTES {
            return Err(SEAL_FAILED);
        }
        let mut buf = Zeroizing::new(Vec::with_capacity(json_string_len(plaintext) + TAG_BYTES));
        serde_json::to_writer(&mut *buf, plaintext).map_err(|_| SEAL_FAILED)?;
        self.seal(Domain::Config, buf)
    }

    pub(super) fn seal_bytes(
        &self,
        scope: &[u8; 32],
        plaintext: &[u8],
    ) -> Result<Value, &'static str> {
        if plaintext.len() > MAX_FORWARDING_BYTES {
            return Err(SEAL_FAILED);
        }
        let mut buf = Zeroizing::new(Vec::with_capacity(plaintext.len() + TAG_BYTES));
        buf.extend_from_slice(plaintext);
        self.seal(Domain::Forwarding(scope), buf)
    }

    fn seal(
        &self,
        domain: Domain<'_>,
        mut plaintext: Zeroizing<Vec<u8>>,
    ) -> Result<Value, &'static str> {
        let kid = &self.active;
        let key = self.aes(kid)?;
        let mut nonce = [0; NONCE_BYTES];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| SEAL_FAILED)?;
        key.seal_in_place_append_tag(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(domain.aad(kid)),
            &mut *plaintext,
        )
        .map_err(|_| SEAL_FAILED)?;
        Ok(json!({ (SECRET): {
            "kid": kid,
            "nonce": URL_SAFE_NO_PAD.encode(nonce),
            "ct": URL_SAFE_NO_PAD.encode(&*plaintext),
        }}))
    }

    pub(super) fn open(
        &self,
        domain: Domain<'_>,
        envelope: &Value,
    ) -> Result<Zeroizing<Vec<u8>>, &'static str> {
        let inner = envelope
            .as_object()
            .filter(|object| object.len() == 1)
            .and_then(|object| object.get(SECRET))
            .and_then(Value::as_object)
            .filter(|object| object.len() == 3)
            .ok_or(INVALID_SEALED)?;
        let kid = inner
            .get("kid")
            .and_then(Value::as_str)
            .filter(|kid| valid_kid(kid))
            .ok_or(INVALID_SEALED)?;
        let nonce = inner
            .get("nonce")
            .and_then(Value::as_str)
            .ok_or(INVALID_SEALED)?;
        let ciphertext = inner
            .get("ct")
            .and_then(Value::as_str)
            .ok_or(INVALID_SEALED)?;
        let max_len = domain.max_plaintext() + TAG_BYTES;
        if nonce.len() != encoded_len(NONCE_BYTES)
            || !(encoded_len(TAG_BYTES)..=encoded_len(max_len)).contains(&ciphertext.len())
        {
            return Err(INVALID_SEALED);
        }
        let mut nonce_bytes = [0; NONCE_BYTES];
        URL_SAFE_NO_PAD
            .decode_slice(nonce, &mut nonce_bytes)
            .map_err(|_| INVALID_SEALED)?;
        let nonce = Nonce::assume_unique_for_key(nonce_bytes);
        let mut raw = Zeroizing::new(
            URL_SAFE_NO_PAD
                .decode(ciphertext)
                .map_err(|_| INVALID_SEALED)?,
        );
        let plaintext_len = self
            .aes(kid)?
            .open_in_place(nonce, Aad::from(domain.aad(kid)), &mut raw)
            .map_err(|_| INVALID_SEALED)?
            .len();
        raw.truncate(plaintext_len);
        Ok(raw)
    }

    fn aes(&self, kid: &str) -> Result<LessSafeKey, &'static str> {
        let raw = self.keys.get(kid).ok_or(UNKNOWN_KEY)?;
        UnboundKey::new(&aead::AES_256_GCM, &raw[..AES_BYTES])
            .map(LessSafeKey::new)
            .map_err(|_| INVALID_SEALED)
    }
}

fn valid_kid(kid: &str) -> bool {
    kid.len() <= MAX_KID_BYTES
        && !kid.trim().is_empty()
        && kid.bytes().all(|byte| (b' '..=b'~').contains(&byte))
}

fn json_string_len(value: &str) -> usize {
    2 + value
        .bytes()
        .map(|byte| match byte {
            b'"' | b'\\' | b'\x08' | b'\t' | b'\n' | b'\x0c' | b'\r' => 2,
            0..=31 => 6,
            _ => 1,
        })
        .sum::<usize>()
}
