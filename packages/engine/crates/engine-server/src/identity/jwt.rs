use anywhere_engine_store::store::{ProductRecord, ProductStatus, ProductStore};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use hyper::{HeaderMap, header};
use serde::{Deserialize, Deserializer};

use super::{AuthPrincipal, IdentityError, keys};

const MAX_TOKEN_BYTES: usize = 32_768;
const BUSINESS_AUDIENCE: &str = "anywhere-engine";
const PROBE_AUDIENCE: &str = "anywhere-engine:identity-probe";
const PROBE_PURPOSE: &str = "product_identity_probe";

pub(crate) async fn authenticate_product(
    store: &impl ProductStore,
    headers: &HeaderMap,
) -> Result<AuthPrincipal, IdentityError> {
    let jwt = Jwt::parse(headers)?;
    let Claims::Business(claims) = &jwt.claims else {
        return Err(IdentityError::InvalidCredentials);
    };
    let product = jwt.validate(store).await?;
    Ok(AuthPrincipal {
        product_id: product.id,
        product_auth_version: product.product_auth_version,
        product_key_version: product.product_key_version,
        _issued_at: claims.iat,
        expires_at: claims.exp,
    })
}

pub(super) async fn read_product_identity(
    store: &impl ProductStore,
    headers: &HeaderMap,
) -> Result<(ProductRecord, Option<String>), IdentityError> {
    let jwt = Jwt::parse(headers)?;
    let product = jwt.validate(store).await?;
    let nonce = match jwt.claims {
        Claims::Business(_) => None,
        Claims::Probe(claims) => Some(claims.nonce),
    };
    Ok((product, nonce))
}

struct Jwt<'a> {
    signed: &'a str,
    signature: Vec<u8>,
    claims: Claims,
}

impl<'a> Jwt<'a> {
    fn parse(headers: &'a HeaderMap) -> Result<Self, IdentityError> {
        let token = bearer(headers)?;
        let invalid = IdentityError::InvalidCredentials;
        let (signed, signature) = token.rsplit_once('.').ok_or(invalid)?;
        let (header, claims) = signed.split_once('.').ok_or(invalid)?;
        let header: JwtHeader = parse_object(&decode_object(header)?)?;
        if header.alg != "RS256" {
            return Err(invalid);
        }
        let payload = decode_object(claims)?;
        let claims = Claims::parse(&payload)?;
        claims.validate_shape()?;
        let signature = URL_SAFE_NO_PAD.decode(signature).map_err(|_| invalid)?;
        if signature.is_empty() {
            return Err(invalid);
        }
        Ok(Self {
            signed,
            signature,
            claims,
        })
    }

    async fn validate(&self, store: &impl ProductStore) -> Result<ProductRecord, IdentityError> {
        let invalid = IdentityError::InvalidCredentials;
        let snapshot = store
            .product_auth_snapshot(self.claims.issuer())
            .await
            .map_err(|_| IdentityError::StorageUnavailable)?
            .ok_or(invalid)?;
        if !snapshot.now.is_finite() {
            return Err(IdentityError::StorageUnavailable);
        }
        let (issued, expires, not_before) = self.claims.timestamps();
        // DI-03: issuers sign on their own clock. A small skew between the
        // signing host and the storage clock must not reject an otherwise
        // valid token, so iat/nbf get a fixed tolerance. exp stays strict.
        let tolerance = 60.0;
        if issued > snapshot.now + tolerance
            || expires <= snapshot.now
            || not_before.is_some_and(|time| time > snapshot.now + tolerance)
        {
            return Err(invalid);
        }
        let product = snapshot.product;
        keys::verify_rs256(
            &product.public_key_pem,
            self.signed.as_bytes(),
            &self.signature,
        )?;
        // Only a request with a genuine signature can learn its current authorization was revoked.
        // An old key after rotation is indistinguishable from any other incorrect signature.
        if product.status != ProductStatus::Enabled || !self.claims.version_matches(&product) {
            return Err(IdentityError::RevokedCredentials);
        }
        Ok(product)
    }
}

fn bearer(headers: &HeaderMap) -> Result<&str, IdentityError> {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let value = values.next().ok_or(IdentityError::MissingCredentials)?;
    let invalid = IdentityError::InvalidCredentials;
    if values.next().is_some() {
        return Err(invalid);
    }
    let value = value.to_str().map_err(|_| invalid)?;
    let token = value.strip_prefix("Bearer ").ok_or(invalid)?.trim();
    if token.is_empty() || token.len() > MAX_TOKEN_BYTES {
        return Err(invalid);
    }
    Ok(token)
}

fn decode_object(part: &str) -> Result<Vec<u8>, IdentityError> {
    let invalid = IdentityError::InvalidCredentials;
    let bytes = URL_SAFE_NO_PAD.decode(part).map_err(|_| invalid)?;
    // Derived struct deserialization also accepts a positional array. JWT components are objects.
    if bytes.trim_ascii_start().first() != Some(&b'{') {
        return Err(invalid);
    }
    Ok(bytes)
}

fn parse_object<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, IdentityError> {
    serde_json::from_slice(bytes).map_err(|_| IdentityError::InvalidCredentials)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JwtHeader {
    alg: String,
    #[serde(rename = "typ")]
    _typ: Option<String>,
    #[serde(rename = "kid")]
    _kid: Option<String>,
}

enum Claims {
    Business(BusinessClaims),
    Probe(ProbeClaims),
}

impl Claims {
    fn parse(bytes: &[u8]) -> Result<Self, IdentityError> {
        #[derive(Deserialize)]
        struct Purpose {
            #[serde(default)]
            purpose: Option<serde::de::IgnoredAny>,
        }

        // Parse into the concrete schema directly so signed fractional timestamps work
        // with serde_json's arbitrary_precision feature enabled by the Store.
        let purpose: Purpose = parse_object(bytes)?;
        if purpose.purpose.is_some() {
            parse_object(bytes).map(Self::Probe)
        } else {
            parse_object(bytes).map(Self::Business)
        }
    }

    fn issuer(&self) -> &str {
        match self {
            Self::Business(claims) => &claims.iss,
            Self::Probe(claims) => &claims.iss,
        }
    }

    fn validate_shape(&self) -> Result<(), IdentityError> {
        let (iat, exp, nbf) = self.timestamps();
        let (max_lifetime, claims_valid) = match self {
            Self::Business(claims) => (300.0, claims.aud.is_business()),
            Self::Probe(claims) => (
                60.0,
                claims.purpose == PROBE_PURPOSE
                    && claims.aud == PROBE_AUDIENCE
                    && (22..=86).contains(&claims.nonce.len())
                    && URL_SAFE_NO_PAD
                        .decode(&claims.nonce)
                        .is_ok_and(|bytes| (16..=64).contains(&bytes.len())),
            ),
        };
        if !claims_valid
            || self.issuer().is_empty()
            || !iat.is_finite()
            || !exp.is_finite()
            || nbf.is_some_and(|nbf| !nbf.is_finite())
            || iat >= exp
            || exp - iat > max_lifetime
        {
            return Err(IdentityError::InvalidCredentials);
        }
        Ok(())
    }

    fn timestamps(&self) -> (f64, f64, Option<f64>) {
        match self {
            Self::Business(claims) => (claims.iat, claims.exp, claims.nbf),
            Self::Probe(claims) => (claims.iat, claims.exp, None),
        }
    }

    fn version_matches(&self, product: &ProductRecord) -> bool {
        match self {
            Self::Business(claims) => {
                claims.product_auth_version.0 == product.product_auth_version
                    && claims.product_key_version.0 == product.product_key_version
            }
            Self::Probe(_) => true,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BusinessClaims {
    iss: String,
    aud: Audience,
    product_auth_version: Version,
    product_key_version: Version,
    iat: f64,
    exp: f64,
    #[serde(default, deserialize_with = "number_if_present")]
    nbf: Option<f64>,
}

struct Version(i64);

impl<'de> Deserialize<'de> for Version {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        if let [b'1'..=b'9', rest @ ..] = text.as_bytes()
            && rest.iter().all(u8::is_ascii_digit)
            && let Ok(version) = text.parse()
        {
            return Ok(Self(version));
        }
        Err(serde::de::Error::custom(
            "expected a canonical positive i64 version",
        ))
    }
}

fn number_if_present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<f64>, D::Error> {
    f64::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Audience {
    One(String),
    Many(Vec<String>),
}

impl Audience {
    fn is_business(&self) -> bool {
        match self {
            Self::One(audience) => audience == BUSINESS_AUDIENCE,
            Self::Many(audiences) => audiences
                .iter()
                .any(|audience| audience == BUSINESS_AUDIENCE),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProbeClaims {
    iss: String,
    purpose: String,
    aud: String,
    nonce: String,
    iat: f64,
    exp: f64,
}
