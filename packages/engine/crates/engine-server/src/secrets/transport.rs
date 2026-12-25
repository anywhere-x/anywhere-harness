use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rand::rngs::OsRng;
use ring::aead::{self, Aad, LessSafeKey, Nonce, UnboundKey};
use rsa::{Oaep, RsaPrivateKey, traits::PublicKeyParts};
use sha2::Sha256;
use zeroize::Zeroizing;

use super::{MAX_SECRET_BYTES, NONCE_BYTES, TAG_BYTES, encoded_len};

const MAGIC: &[u8; 4] = b"AH2\0";

/// SDK sealValue emits base64url(AH2 || RSA-OAEP key || nonce || ciphertext || tag).
/// All malformed and unauthentic wire inputs use the same error at the boundary.
pub(super) fn open(key: &RsaPrivateKey, encoded: &str) -> Result<Zeroizing<Vec<u8>>, ()> {
    let nonce_start = MAGIC.len() + key.size();
    let ciphertext_start = nonce_start + NONCE_BYTES;
    let min_len = ciphertext_start + TAG_BYTES;
    let max_len = min_len + MAX_SECRET_BYTES;
    if !(encoded_len(min_len)..=encoded_len(max_len)).contains(&encoded.len()) {
        return Err(());
    }
    let mut raw = Zeroizing::new(URL_SAFE_NO_PAD.decode(encoded).map_err(|_| ())?);
    if !(min_len..=max_len).contains(&raw.len()) || !raw.starts_with(MAGIC) {
        return Err(());
    }
    let nonce =
        Nonce::try_assume_unique_for_key(&raw[nonce_start..ciphertext_start]).map_err(|_| ())?;
    let data_key = Zeroizing::new(
        key.decrypt_blinded(
            &mut OsRng,
            Oaep::new::<Sha256>(),
            &raw[MAGIC.len()..nonce_start],
        )
        .map_err(|_| ())?,
    );
    let aes = LessSafeKey::new(UnboundKey::new(&aead::AES_256_GCM, &data_key).map_err(|_| ())?);
    drop(data_key);
    let plaintext_len = aes
        .open_within(nonce, Aad::from(MAGIC), &mut raw, ciphertext_start..)
        .map_err(|_| ())?
        .len();
    raw.truncate(plaintext_len);
    Ok(raw)
}
