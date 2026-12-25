//! CF-30 at the Store boundary: the one builder every model-output replacer is
//! made from, and the factory the three providers call.
//!
//! The Store owns *which* configuration produced a card and hands that step's
//! resolved Runtime configuration to the factory. This module owns *what* to
//! replace: the CF-29 declared sealed values plus the optional
//! `model_output_redaction` literal terms. The live writer, the tool-call
//! cards and the factory all call [`redactor`], so a live delta, a committed
//! card and a history page replace exactly the same forms.
//!
//! The factory is a pure function: no cache, no shared state. A step that emits
//! many cards therefore rebuilds its replacer per projection; the owner that
//! has an authoritative version (the Runtime's `source_seq`, or a Store
//! projection already holding one) is the place to cache, never a hash here.

use std::sync::Arc;

use anywhere_engine_store::store::{OutputMaskFactory, observe::OutputMask};
use serde_json::{Map, Value};
use zeroize::Zeroizing;

use crate::secrets::{SecretCodec, redaction::OutputRedactor};

/// The declared-term field of a runtime configuration (CF-30).
pub(crate) const MODEL_OUTPUT_FIELD: &str = "model_output_redaction";

/// The model-output redactor of one configuration: every declared sealed value
/// plus the non-empty literal terms of `model_output_redaction`.
///
/// `can_open` says whether this deployment holds a master keyring. A deployment
/// without one cannot hold openable declared values (CF-17 refuses them before
/// they are stored), so an envelope found there is foreign data: it never masks
/// a whole answer, and the declared terms still apply. A deployment that *can*
/// open secrets keeps the fail-closed rule: a declared envelope it cannot open
/// masks every non-empty text (CF-29).
pub(crate) fn redactor(
    config: &Map<String, Value>,
    open: &dyn Fn(&Value) -> Option<Zeroizing<String>>,
    can_open: bool,
) -> OutputRedactor {
    let mut redactor = OutputRedactor::from_config_with_terms(config, open, MODEL_OUTPUT_FIELD);
    if !can_open {
        redactor.clear_blocked();
    }
    redactor
}

/// The deployment's step-replacer factory, in the shape the three providers
/// accept. `None` means the step declares nothing and the Store keeps the
/// original text.
pub(crate) fn factory(secrets: Arc<SecretCodec>) -> OutputMaskFactory {
    OutputMaskFactory::new(move |config: &Map<String, Value>| {
        mask(&redactor(
            config,
            &|value| secrets.open_string(value).ok().map(Zeroizing::new),
            secrets.has_endpoint_keyring(),
        ))
    })
}

/// A redactor as the Store's `OutputMask`, or `None` when it declares nothing.
fn mask(redactor: &OutputRedactor) -> Option<OutputMask> {
    if redactor.is_empty() {
        return None;
    }
    let redactor = redactor.clone();
    Some(OutputMask::new(move |text| redactor.text(text)))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rsa::{RsaPrivateKey, rand_core::OsRng};
    use serde_json::json;

    use super::*;

    fn codec(keyring: bool) -> Arc<SecretCodec> {
        let keys = keyring.then(|| {
            crate::secrets::MasterKeyring::from_base64([("k1", base64_key().as_str())], "k1").unwrap()
        });
        Arc::new(SecretCodec::new(Arc::new(RsaPrivateKey::new(&mut OsRng, 2048).unwrap()), keys).unwrap())
    }

    fn base64_key() -> String {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode([0x11u8; 32])
    }

    /// The path the Store takes: one deployment codec, one step configuration.
    fn store_mask(secrets: &SecretCodec, config: Value) -> Option<String> {
        let config = config.as_object().unwrap().clone();
        mask(&redactor(
            &config,
            &|value| secrets.open_string(value).ok().map(Zeroizing::new),
            secrets.has_endpoint_keyring(),
        ))
        .map(|mask| mask.text("答案含合成词与普通字"))
    }

    /// The production path: the factory the three providers are wired with.
    fn via_factory(secrets: Arc<SecretCodec>, config: Value) -> Option<String> {
        let config = config.as_object().unwrap().clone();
        factory(secrets).for_shape(&config).map(|mask| mask.text("答案含合成词与普通字"))
    }

    // @proves CF-30
    #[test]
    fn the_wired_factory_and_the_direct_builder_agree() {
        let secrets = codec(true);
        let sealed = secrets.seal_endpoint_credential("合成封存值").unwrap();
        for config in [
            json!({"model_output_redaction": ["合成词"]}),
            json!({"models": [{"id": "m", "api_key": sealed.clone()}]}),
            json!({}),
        ] {
            assert_eq!(
                via_factory(Arc::clone(&secrets), config.clone()),
                store_mask(&secrets, config),
                "the factory must be the same builder as the direct path"
            );
        }
    }

    // @proves CF-30
    #[test]
    fn a_term_list_masks_and_an_undeclared_step_is_the_fast_path() {
        let secrets = codec(false);
        assert_eq!(
            store_mask(&secrets, json!({"model_output_redaction": ["合成词"]})),
            Some("答案含[redacted]与普通字".to_owned())
        );
        assert_eq!(store_mask(&secrets, json!({})), None);
        // An empty or null list declares nothing.
        assert_eq!(store_mask(&secrets, json!({"model_output_redaction": []})), None);
        assert_eq!(store_mask(&secrets, json!({"model_output_redaction": ["", null]})), None);
    }

    // @proves CF-30 CF-29
    #[test]
    fn a_declared_sealed_value_is_opened_and_reaches_the_same_builder_as_the_live_path() {
        let secrets = codec(true);
        let sealed = secrets.seal_endpoint_credential("合成封存值").unwrap();
        let config = json!({"models": [{"id": "m", "api_key": sealed}]});
        assert_eq!(
            store_mask(&secrets, config.clone()),
            Some("答案含合成词与普通字".to_owned())
        );

        // The live path builds through the same function and replaces the same forms.
        let live = redactor(
            config.as_object().unwrap(),
            &|value| secrets.open_string(value).ok().map(Zeroizing::new),
            secrets.has_endpoint_keyring(),
        );
        assert_eq!(live.text("答案含合成封存值与普通字"), "答案含[redacted]与普通字");
        assert!(!live.is_empty());
    }

    // @proves CF-30
    #[test]
    fn an_unopenable_envelope_fails_closed_but_a_foreign_one_does_not_hide_a_declared_term() {
        let foreign = json!({"models": [{"id": "m", "api_key": {"$secret": {"kid": "x", "nonce": "AAAAAAAAAAAAAAAA", "ct": "opaque"}}}]});
        // A deployment that can open secrets: the stored envelope is a declaration
        // it cannot open, so no output is proven safe.
        assert_eq!(store_mask(&codec(true), foreign.clone()), Some("[redacted]".to_owned()));
        // A deployment without a keyring: CF-17 refused such a value at the write
        // boundary, so it is foreign data and does not mask a whole answer.
        assert_eq!(store_mask(&codec(false), foreign), None);
        // The declared terms of the same configuration still apply: a foreign
        // envelope never blocks them.
        assert_eq!(
            store_mask(
                &codec(false),
                json!({
                    "models": [{"id": "m", "api_key": {"$secret": {"kid": "x", "nonce": "AAAAAAAAAAAAAAAA", "ct": "opaque"}}}],
                    "model_output_redaction": ["合成词"],
                }),
            ),
            Some("答案含[redacted]与普通字".to_owned())
        );
    }
}