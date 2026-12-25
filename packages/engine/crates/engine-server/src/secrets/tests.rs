// @scenario config-secrets@7e4315cd85c9d997
use std::{
    path::Path,
    process::{Command, Stdio},
    sync::OnceLock,
};

use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use rand::rngs::OsRng;
use rsa::{
    RsaPublicKey,
    pkcs8::{EncodePublicKey, LineEnding},
};
use serde_json::{Value, json};

use super::*;

// Only synthetic strings. The transport private key is generated in memory and
// Node receives the public key and these inputs through a pipe.
const ORIGINAL: &str = "synthetic-配置-secret-🦉\n\"\\\u{0001}";
const HEADER: &str = "synthetic-header-only";
const CHANGED: &str = "synthetic-changed-only";
const NESTED_ENC: &str = r#"{"more":[{"$enc":"synthetic-nested"}]}"#;
const NESTED_SECRET: &str = r#"[{"more":{"\u0024\u0073ecret":{}}}]"#;
const ORDINARY_JSON: &str = r#"{"more":"$enc", "sample":"\"$secret\":{}"}"#;
const NUL: &str = "synthetic-env\0value";

fn transport_key() -> &'static Arc<RsaPrivateKey> {
    static KEY: OnceLock<Arc<RsaPrivateKey>> = OnceLock::new();
    KEY.get_or_init(|| {
        Arc::new(RsaPrivateKey::new(&mut OsRng, 2048).expect("generate synthetic RSA key"))
    })
}

fn sdk_fixture() -> &'static Value {
    static VALUES: OnceLock<Value> = OnceLock::new();
    VALUES.get_or_init(|| {
        let public_key = RsaPublicKey::from(transport_key().as_ref())
            .to_public_key_pem(LineEnding::LF)
            .unwrap();
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/secrets/sdk-seal.mjs");
        let mut node = Command::new("node")
            .args([
                "--disable-warning=ExperimentalWarning",
                "--experimental-transform-types",
            ])
            .arg(fixture)
            .env_remove("NODE_OPTIONS")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start Node SDK fixture");
        let values = [
            ORIGINAL,
            ORIGINAL,
            HEADER,
            CHANGED,
            "",
            NESTED_ENC,
            NESTED_SECRET,
            ORDINARY_JSON,
            NUL,
        ];
        serde_json::to_writer(
            node.stdin.take().unwrap(),
            &json!({ "publicKey": public_key, "values": values }),
        )
        .expect("send only synthetic test input and a public key");
        let output = node.wait_with_output().expect("read Node SDK fixture");
        assert!(
            output.status.success(),
            "SDK fixture failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).expect("fixture only returns encrypted data")
    })
}

fn wire(index: usize) -> &'static Value {
    &sdk_fixture()["wire"][index]
}

fn codec(active: &str, keep_old: bool) -> SecretCodec {
    let old = STANDARD.encode([0x31; 32]);
    let next = STANDARD.encode([0x32; 32]);
    let mut keys = vec![("next", next.as_str())];
    if keep_old {
        keys.push(("old", old.as_str()));
    }
    SecretCodec::new(
        transport_key().clone(),
        Some(MasterKeyring::from_base64(keys, active).unwrap()),
    )
    .unwrap()
}

fn config(secret: &Value) -> Value {
    json!({ "model": { "api_key": secret } })
}

// @proves CF-07 CF-17
#[test]
fn flat_hook_headers_require_encryption_for_named_credentials() {
    let codec = codec("next", true);
    let modes = [
        ("sync", "step_boundary"),
        ("async", "session_idle"),
    ];
    for (mode, event) in modes {
        for name in ["aUtHoRiZaTiOn", "cOoKiE", "PROXY-Authorization"] {
            let config = json!({
                "hooks": [{"id": "fixture", "mode": mode, "event": event,
                    "url": "https://example.invalid/hook",
                    "headers": {(name): HEADER}}]
            });
            let error = codec.receive_config(&config).unwrap_err();
            assert_eq!(error.field(), "hooks[].headers");
            assert!(!error.to_string().contains(HEADER));
        }
    }

    let header_values = json!({
        "Authorization": wire(2),
        "COOKIE": wire(2),
        "proxy-authorization": wire(2),
        "X-Custom-Credential": wire(3),
        "X-Custom-Label": "fixture",
    });
    let config = json!({"hooks": [{
        "id": "fixture", "mode": "async", "event": "session_idle",
        "url": "https://example.invalid/hook", "headers": header_values,
    }]});
    let sealed = codec.receive_config(&config).unwrap();
    let headers = &sealed["hooks"][0]["headers"];
    for name in ["Authorization", "COOKIE", "proxy-authorization"] {
        assert_eq!(headers[name][SECRET]["kid"], "next");
        assert_eq!(codec.open_string(&headers[name]).unwrap(), HEADER);
    }
    assert_eq!(codec.open_string(&headers["X-Custom-Credential"]).unwrap(), CHANGED);
    assert_eq!(headers["X-Custom-Label"], "fixture");
    let persisted = sealed.to_string();
    for secret in [HEADER, CHANGED, ENC] {
        assert!(!persisted.contains(secret));
    }
}

// @proves CF-07 CF-17
#[test]
fn sdk_ciphertext_reaches_all_declared_consumers_through_model_secret_opener() {
    let codec = codec("next", true);
    let incoming = json!({
        "model": {"api_key": wire(0), "extra_headers": {"x-model-opaque": wire(2)}},
        "models": [{"id": "catalog-fixture", "api_key": wire(0)}],
        "subagents": [{"model": {"api_key": wire(0)}}],
        "permission": {"reviewer": {"model": {"api_key": wire(0)}}},
        "devices": {"list": [{"token": wire(0), "exec": {"env": {"ALLOW_EMPTY": wire(4)}}}]},
        "hooks": [{"event": "session_idle", "mode": "async", "headers": {"Authorization": wire(0)}}],
        "custom": [{"note": wire(7)}],
        "mcps": [{"env": {"PRODUCT_API_KEY": "ordinary-config"}}],
    });
    let sealed = codec.receive_config(&incoming).unwrap();
    let snapshot = sealed.to_string();
    assert!(!snapshot.contains(ENC));
    assert!(!snapshot.contains("synthetic-"));
    assert!(!snapshot.contains("🦉"));
    assert_eq!(
        sealed["mcps"][0]["env"]["PRODUCT_API_KEY"],
        "ordinary-config"
    );
    assert_eq!(sealed["model"]["api_key"][SECRET]["kid"], "next");
    let opener: &dyn ModelSecretOpener = &codec;
    for value in [
        &sealed["model"]["api_key"],
        &sealed["models"][0]["api_key"],
        &sealed["subagents"][0]["model"]["api_key"],
        &sealed["permission"]["reviewer"]["model"]["api_key"],
        &sealed["devices"]["list"][0]["token"],
        &sealed["hooks"][0]["headers"]["Authorization"],
    ] {
        assert!(
            opener
                .open("config", value)
                .is_ok_and(|value| value == ORIGINAL)
        );
    }
    assert!(
        opener
            .open(
                "model.extra_headers.x-model-opaque",
                &sealed["model"]["extra_headers"]["x-model-opaque"]
            )
            .is_ok_and(|value| value == HEADER)
    );
    assert!(
        codec
            .open_string(&sealed["custom"][0]["note"])
            .is_ok_and(|value| value == ORDINARY_JSON)
    );
    assert!(
        codec
            .open_string(&sealed["devices"]["list"][0]["exec"]["env"]["ALLOW_EMPTY"])
            .is_ok_and(|value| value.is_empty())
    );
}

// @proves CF-17
#[test]
// @scenario config-no-keyring@cd254760b9f13a47
// @scenario config-invalid@bafe888cb1674e68
// This test covers step 5 of the story — the intake half: a `$enc` variable with no
// master keyring, a NUL in an encrypted value, a reserved envelope name. The injection
// itself (steps 1–4) is proved by `device_tools::tests::exec_env`.
// @scenario device-exec-environment@ac3c8e8ab680522e
fn intake_rejects_closed_plaintext_reserves_envelopes_and_fails_closed_without_ring() {
    let codec = codec("next", true);
    for (incoming, path) in [
        (config(&json!(ORIGINAL)), "model.api_key"),
        (
            json!({"subagents": [{"model": {"api_key": null}}]}),
            "subagents[].model.api_key",
        ),
        (
            json!({"permission": {"reviewer": {"model": {"api_key": false}}}}),
            "permission.reviewer.model.api_key",
        ),
        (
            json!({"devices": {"list": [{"token": []}]}}),
            "devices.list[].token",
        ),
        (
            json!({"hooks": [{"event": "session_idle", "mode": "async", "headers": {"Authorization": ORIGINAL}}]}),
            "hooks[].headers",
        ),
        (
            json!({"devices": {"list": [{"exec": {"env": {"$enc": "invalid"}}}]}}),
            "devices.list[].exec.env",
        ),
    ] {
        let error = codec.receive_config(&incoming).unwrap_err();
        assert_eq!(error.field(), path);
        assert!(!error.to_string().contains("synthetic-"));
    }
    let malicious = "synthetic-attacker-defined-config-name";
    for envelope in [
        json!({"$enc": 42}),
        json!({"$enc": ORIGINAL, "second": 0}),
        json!({"$enc": ORIGINAL, "$secret": {}}),
        json!({"$secret": ORIGINAL}),
        sdk_fixture()["historical"].clone(),
    ] {
        let error = codec
            .receive_config(&json!({(malicious): envelope}))
            .unwrap_err();
        assert_eq!(error.field(), "config");
        assert!(!format!("{error:?} {error}").contains("synthetic-"));
    }
    assert!(
        codec
            .receive_config(&config(wire(4)))
            .unwrap_err()
            .reason()
            .contains("non-empty")
    );
    for envelope in [wire(5), wire(6)] {
        let error = codec
            .receive_config(&json!({ "custom": envelope }))
            .unwrap_err();
        assert!(error.reason().contains("nested"));
        assert!(!error.to_string().contains("synthetic-"));
    }
    let invalid_environment =
        json!({"devices": {"list": [{"exec": {"env": {"CUSTOM": wire(8)}}}]}});
    assert!(
        codec
            .receive_config(&invalid_environment)
            .unwrap_err()
            .reason()
            .contains("NUL")
    );
    let no_ring = SecretCodec::new(transport_key().clone(), None).unwrap();
    for incoming in [config(wire(0)), json!({"optional": wire(0)})] {
        let error = no_ring.receive_config(&incoming).unwrap_err();
        assert!(error.reason().contains("no master keyring"));
        assert!(!error.reason().contains(SECRET));
    }
    let no_secrets =
        json!({ "model": { "name": "fixture-model" }, "custom": { "model.api_key": "ordinary" }});
    assert_eq!(no_ring.receive_config(&no_secrets).unwrap(), no_secrets);
}

// @proves CF-17
#[test]
fn rejects_corrupt_ah2_headers_authentication_and_resource_limits() {
    let codec = codec("next", true);
    let raw = URL_SAFE_NO_PAD
        .decode(wire(0)[ENC].as_str().unwrap())
        .unwrap();
    let mut wrong_version = raw.clone();
    wrong_version[2] = b'9';
    let mut invalid_wrapped_key = raw.clone();
    invalid_wrapped_key[4] ^= 1;
    let mut invalid_auth_tag = raw.clone();
    *invalid_auth_tag.last_mut().unwrap() ^= 1;
    let truncated = &raw[..4 + transport_key().size() + NONCE_BYTES + TAG_BYTES - 1];
    let mut oversized = raw.clone();
    oversized.resize(raw.len() + MAX_SECRET_BYTES, 0);
    for invalid in [
        wrong_version.as_slice(),
        &invalid_wrapped_key,
        &invalid_auth_tag,
        truncated,
        &oversized,
    ] {
        let result =
            codec.receive_config(&config(&json!({ (ENC): URL_SAFE_NO_PAD.encode(invalid) })));
        assert_eq!(result.unwrap_err().reason(), INVALID_TRANSPORT);
    }
    for invalid in sdk_fixture()["invalid"].as_array().unwrap() {
        assert_eq!(
            codec.receive_config(&config(invalid)).unwrap_err().reason(),
            INVALID_TRANSPORT
        );
    }
    let mut nested = Value::Null;
    for _ in 0..130 {
        nested = Value::Array(vec![nested]);
    }
    assert!(
        codec
            .receive_config(&nested)
            .unwrap_err()
            .reason()
            .contains("depth")
    );
}

// @proves CF-07 CF-17
#[test]
fn authenticated_rotation_and_reposts_reuse_only_matching_trusted_envelopes() {
    let original_codec = codec("old", true);
    let rotated = codec("next", true);
    assert_ne!(wire(0), wire(1));
    let saved = original_codec.receive_config(&config(wire(0))).unwrap();
    let new = rotated.receive_config(&config(wire(1))).unwrap();
    assert_ne!(new, saved);
    assert_eq!(saved["model"]["api_key"][SECRET]["kid"], "old");
    assert_eq!(new["model"]["api_key"][SECRET]["kid"], "next");
    assert_eq!(rotated.reuse_sealed_values(&new, &saved).unwrap(), saved);
    let historical = config(&sdk_fixture()["historical"]);
    assert_eq!(
        rotated.reuse_sealed_values(&new, &historical).unwrap(),
        historical
    );
    assert!(
        rotated
            .open_string(&historical["model"]["api_key"])
            .is_ok_and(|value| value == ORIGINAL)
    );
    let different = rotated.receive_config(&config(wire(3))).unwrap();
    assert_eq!(
        rotated.reuse_sealed_values(&different, &saved).unwrap(),
        different
    );

    let mut corrupt = saved.clone();
    corrupt["model"]["api_key"][SECRET]["nonce"] = json!("AAAAAAAAAAAAAAAA");
    assert_eq!(rotated.reuse_sealed_values(&new, &corrupt).unwrap(), new);
    assert!(rotated.reuse_sealed_values(&corrupt, &corrupt).is_err());
    let without_history = codec("next", false);
    assert_eq!(
        without_history.reuse_sealed_values(&new, &saved).unwrap(),
        new
    );
    assert!(
        without_history
            .open_string(&saved["model"]["api_key"])
            .unwrap_err()
            .reason()
            .contains("unknown master key version")
    );
}

// @proves CF-25
#[test]
fn forwarding_ciphertext_authenticates_scope_and_domain_and_survives_rotation() {
    let original_codec = codec("old", true);
    let rotated = codec("next", true);
    let scope = [0x13; 32];
    let wrong_scope = [0x14; 32];
    let forwarding = b"synthetic-forwarded-state";
    let writer: &dyn ForwardingEnvelope = &original_codec;
    let reader: &dyn ForwardingEnvelope = &rotated;
    let sealed = writer.seal_forwarding(&scope, forwarding).unwrap();
    assert!(!sealed.to_string().contains("synthetic-"));
    assert!(
        reader
            .open_forwarding(&scope, &sealed)
            .is_ok_and(|value| value.as_slice() == forwarding)
    );
    assert_eq!(
        reader.open_forwarding(&wrong_scope, &sealed),
        Err(ForwardingEnvelopeError)
    );
    assert!(rotated.open_string(&sealed).is_err());
    assert_eq!(
        reader.open_forwarding(&scope, &sdk_fixture()["historical"]),
        Err(ForwardingEnvelopeError)
    );
    let no_ring = SecretCodec::new(transport_key().clone(), None).unwrap();
    assert!(!no_ring.has_master_keyring());
    assert!(no_ring.seal_forwarding(&scope, forwarding).is_err());
    assert!(no_ring.open_forwarding(&scope, &sealed).is_err());
}

// @scenario config-secret-delta@dcb89822f5e2ed69
#[tokio::test]
async fn sdk_secrets_keep_the_first_pending_input_and_preserve_effective_values() {
    use std::num::NonZeroU16;

    use anywhere_engine_store::{
        providers::sqlite::SqliteProvider,
        store::{
            CreateSessionWithBackground, CreationBackground, LeaseStore, MessageAdmission,
            NewSession, PendingMessagePreflight, PreparedUserMessage, ProductSource, ProductStore, RunIntakeStore,
            RunWriteGuard, ScheduledAdmissionStore, SessionAdmission,
        },
    };
    use rusqlite::{Connection, OpenFlags};

    let original_codec = codec("old", true);
    let rotated = Arc::new(codec("next", true));
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("fixture.sqlite3");
    let store = SqliteProvider::open(&database, NonZeroU16::MIN).await.unwrap();
    let public_key = RsaPublicKey::from(transport_key().as_ref())
        .to_public_key_pem(LineEnding::LF)
        .unwrap();
    let saved_product = store
        .product_put("config-fixture", "Config fixture", &public_key)
        .await
        .unwrap();
    let product = ProductSource {
        product_id: &saved_product.id,
        product_auth_version: saved_product.product_auth_version,
        product_key_version: saved_product.product_key_version,
        expires_at: f64::MAX,
    };
    let SessionAdmission::Created(session_id) = store.create_session_current(NewSession {
        product,
        request_id: "create-fixture",
        main_agent_id: "m",
        metadata: None,
    }, CreationBackground::default()).await.unwrap() else {
        panic!("expected a new synthetic session")
    };

    let declaration = |secret, header| json!({
        "models": [{
            "id": "fixture", "name": "fixture", "provider": "openai-responses",
            "base_url": "https://model.example.test", "api_key": secret,
        }],
        "agent": {"model_policy": {"model_id": "fixture"}},
        "hooks": [{
            "id": "idle", "event": "session_idle", "mode": "async",
            "url": "https://hook.example.test/idle", "headers": {"Authorization": header},
        }],
    });
    let original = original_codec.receive_config(&declaration(wire(0), wire(2))).unwrap();
    let repost = rotated.receive_config(&declaration(wire(1), wire(2))).unwrap();
    let changed = rotated.receive_config(&declaration(wire(3), wire(2))).unwrap();
    let new_header = rotated.receive_config(&declaration(wire(3), wire(3))).unwrap();
    let message = PreparedUserMessage {
        product,
        session_id: &session_id,
        agent_id: "m",
        request_id: "sdk-retry",
        body: "fixture input",
        title: None,
        config: original.as_object().unwrap(),
        metadata: None,
    };
    let (_, admission) = store.submit_pending_message(message).await.unwrap();
    let MessageAdmission::Delivered(receipt) = admission.admission else {
        panic!("expected initial inbox admission")
    };
    let (_, retry) = store.submit_pending_message(PreparedUserMessage {
        config: changed.as_object().unwrap(),
        ..message
    }).await.unwrap();
    assert_eq!(retry.admission, MessageAdmission::AlreadyDelivered(receipt));

    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let inbox_config: String = db.query_row("SELECT config FROM inbox", [], |row| row.get(0)).unwrap();
    assert_eq!(serde_json::from_str::<Value>(&inbox_config).unwrap(), original);
    assert!(!inbox_config.contains("synthetic-"));
    assert!(!inbox_config.contains(ENC));

    let guard = || RunWriteGuard::unrestricted().with_config_secrets(rotated.clone());
    let lease = store.acquire_lease(&session_id, "m", "node").await.unwrap().unwrap();
    let opened = store.open_run_guarded(&session_id, "m", "run-fixture", &lease.token, guard())
        .await.unwrap().unwrap();
    let (_, replay) = store.submit_pending_message(PreparedUserMessage {
        config: repost.as_object().unwrap(),
        ..message
    }).await.unwrap();
    let MessageAdmission::Delivered(new_receipt) = replay.admission else {
        panic!("a read request number must admit a new input")
    };
    assert_ne!(new_receipt.arrival, receipt.arrival);
    let same_input = store.intake_step_guarded(&session_id, "m", &opened.run_id, &lease.token, guard())
        .await.unwrap();
    assert_eq!(same_input.messages.len(), 1);
    assert!(same_input.config.is_none());
    let PendingMessagePreflight::Ready { config: Some(same), .. } = store
        .pending_message_preflight(product, &session_id, message.request_id)
        .await.unwrap()
    else {
        panic!("the read input must leave the committed configuration available")
    };
    assert_eq!(same["models"][0]["api_key"], original["models"][0]["api_key"]);
    assert_eq!(same["hooks"], original["hooks"]);

    store.submit_pending_message(PreparedUserMessage {
        request_id: "sdk-newer",
        config: changed.as_object().unwrap(),
        ..message
    }).await.unwrap();
    let updated = store.intake_step_guarded(&session_id, "m", &opened.run_id, &lease.token, guard())
        .await.unwrap().config.unwrap();
    assert_eq!(updated["models"][0]["api_key"], changed["models"][0]["api_key"]);
    assert_eq!(updated["hooks"], original["hooks"]);

    store.submit_pending_message(PreparedUserMessage {
        request_id: "sdk-new-header",
        config: new_header.as_object().unwrap(),
        ..message
    }).await.unwrap();
    let updated = store.intake_step_guarded(&session_id, "m", &opened.run_id, &lease.token, guard())
        .await.unwrap().config.unwrap();
    assert_eq!(updated["models"][0]["api_key"], changed["models"][0]["api_key"]);
    assert_eq!(updated["hooks"], new_header["hooks"]);

    let mut statement = db
        .prepare("SELECT content FROM journal WHERE type = 'input.received' ORDER BY seq")
        .unwrap();
    let inputs: Vec<String> = statement.query_map([], |row| row.get(0)).unwrap()
        .collect::<Result<_, _>>().unwrap();
    assert_eq!(inputs.len(), 4);
    for input in &inputs {
        assert!(!input.contains(ENC));
        assert!(!input.contains("synthetic-"));
    }
    assert!(inputs[0].contains(SECRET));
    assert!(!inputs[1].contains(SECRET));
    assert!(inputs[2].contains(SECRET));
    let model_change: Value = serde_json::from_str(&inputs[2]).unwrap();
    let header_change: Value = serde_json::from_str(&inputs[3]).unwrap();
    assert!(model_change["config"]["changed"]["models"].is_array());
    assert!(model_change["config"]["changed"].get("hooks").is_none());
    assert!(header_change["config"]["changed"]["hooks"].is_array());
    assert!(header_change["config"]["changed"].get("models").is_none());
}

#[test]
fn rejects_invalid_deployment_keys_without_echoing_key_material() {
    let valid = STANDARD.encode([0x31; 32]);
    let invalid = "synthetic-value-must-not-enter-error";
    for (keys, active) in [
        (vec![], "old"),
        (
            vec![("old", valid.as_str()), ("old", valid.as_str())],
            "old",
        ),
        (vec![("old", invalid)], "old"),
        (vec![(invalid, valid.as_str())], "absent"),
    ] {
        let error = MasterKeyring::from_base64(keys, active)
            .err()
            .expect("reject invalid deployment keyring");
        assert_eq!(error.field(), "server.master_keys");
        assert!(!format!("{error:?} {error}").contains(invalid));
    }
}
