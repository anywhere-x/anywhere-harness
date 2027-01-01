//! Exercises the bound Local Device through authenticated Engine and model HTTP entries.
#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;
#[path = "engine_fixture_support/device_binary.rs"]
mod fixture_device_binary;

use std::{
    fs,
    path::Path,
    process::Stdio,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use reqwest::{Client, StatusCode};
use rsa::{
    RsaPrivateKey,
    pkcs1v15::SigningKey,
    pkcs8::DecodePrivateKey,
    signature::{SignatureEncoding, Signer},
};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, Command},
    time::timeout,
};

const BUDGET: Duration = Duration::from_secs(30);
const PRODUCT: &str = "fixture-local-device";

struct Engine {
    child: Child,
    base_url: String,
    http: Client,
}

impl Engine {
    fn spawn(directory: &Path, local_allowed: bool, local_runtime: Option<Value>) -> Child {
        let config = directory.join("fixture-engine.json");
        let mut server = json!({
            "deployment_mode":"single", "host":"127.0.0.1", "port":0,
            "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM,
            "local_devices":if local_allowed {"allow"} else {"deny"},
        });
        if let Some(settings) = local_runtime {
            server["local_runtime"] = settings;
        }
        fs::write(
            &config,
            json!({
                "server":server,
                "components":{"store":{"type":"sqlite","config":{"path":"fixture.db"}},
                    "message_bus":{"type":"in_process"}},
                "auth":{"allow_product_registration":true},
            })
            .to_string(),
        )
        .unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"));
        command.env_clear();
        #[cfg(target_os = "windows")]
        {
            command.env("SystemRoot", std::env::var_os("SystemRoot").unwrap());
            // Preserve the installed shell search root that the embedded
            // Device uses. Keep all writable profile locations in the fixture.
            if let Some(program_files) = std::env::var_os("ProgramFiles") {
                command.env("ProgramFiles", program_files);
            }
            command.env("TEMP", directory).env("TMP", directory).env("USERPROFILE", directory);
        }
        command.current_dir(directory)
            .arg("--config")
            .arg(config)
            .arg("--parent-control")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("start the fixture Engine")
    }

    async fn start(directory: &Path, local_allowed: bool, local_runtime: Option<Value>) -> Self {
        let mut child = Self::spawn(directory, local_allowed, local_runtime);
        let mut line = String::new();
        let stdout = child.stdout.take().unwrap();
        let count = timeout(BUDGET, BufReader::new(stdout).read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        if count == 0 {
            let mut stderr = String::new();
            timeout(
                BUDGET,
                child.stderr.take().unwrap().read_to_string(&mut stderr),
            )
            .await
            .unwrap()
            .unwrap();
            panic!("fixture Engine exited before announcing readiness: {stderr}");
        }
        let base_url = line
            .trim_end()
            .strip_prefix("Engine started: ")
            .unwrap()
            .to_owned();
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            // The listener's header timer also closes an idle keep-alive.
            // Model turns can outlast it, so each fixture request uses a new connection.
            .pool_max_idle_per_host(0)
            .timeout(BUDGET)
            .build()
            .unwrap();
        Self {
            child,
            base_url,
            http,
        }
    }

    async fn register(&self) -> String {
        let (token, _) = self.register_keyed().await;
        token
    }

    /// Registers and also returns the product signing key, so tests can mint
    /// product_identity_probe JWTs against the same product record.
    async fn register_keyed(&self) -> (String, SigningKey<Sha256>) {
        let registration = self
            .post(
                "/v1/products",
                None,
                json!({"name":"Isolated fixture", "product_id":PRODUCT}),
            )
            .await;
        assert_eq!(registration["product_id"], PRODUCT);
        let key = RsaPrivateKey::from_pkcs8_pem(registration["private_key_pem"].as_str().unwrap())
            .unwrap();
        let key = SigningKey::<Sha256>::new(key);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let head = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
        let body = URL_SAFE_NO_PAD.encode(
            json!({"iss":PRODUCT,"aud":"anywhere-engine","iat":now,
            "exp":now+120,"product_auth_version":"1","product_key_version":"1"})
            .to_string(),
        );
        let payload = format!("{head}.{body}");
        let token = format!(
            "{payload}.{}",
            URL_SAFE_NO_PAD.encode(key.sign(payload.as_bytes()).to_bytes())
        );
        (token, key)
    }

    /// Signs a six-field product_identity_probe JWT with the registered product key.
    fn probe_jwt(key: &SigningKey<Sha256>, nonce: &str) -> String {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let head = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
        let body = URL_SAFE_NO_PAD.encode(
            json!({"iss":PRODUCT,"purpose":"product_identity_probe",
            "aud":"anywhere-engine:identity-probe","nonce":nonce,
            "iat":now,"exp":now+30})
            .to_string(),
        );
        let payload = format!("{head}.{body}");
        format!(
            "{payload}.{}",
            URL_SAFE_NO_PAD.encode(key.sign(payload.as_bytes()).to_bytes())
        )
    }

    async fn post(&self, path: &str, token: Option<&str>, body: Value) -> Value {
        let mut request = self
            .http
            .post(format!("{}{path}", self.base_url))
            .json(&body);
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let response = request.send().await.unwrap();
        let status = response.status();
        let reply: Value = response.json().await.unwrap();
        assert_eq!(status, StatusCode::OK, "{path}: {:?}", reply["error"]);
        reply
    }

    async fn identity(&self, token: &str) -> Value {
        let url = format!("{}/v1/product-identity", self.base_url);
        let anonymous = self.http.get(&url).send().await.unwrap();
        assert_eq!(anonymous.status(), StatusCode::UNAUTHORIZED);
        let response = self.get_identity(token).await;
        response["local_devices"].clone()
    }

    async fn get_identity(&self, token: &str) -> Value {
        let url = format!("{}/v1/product-identity", self.base_url);
        let response = self.http.get(url).bearer_auth(token).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response: Value = response.json().await.unwrap();
        assert_eq!(response["product_id"], PRODUCT);
        response
    }

    async fn stop(mut self) {
        self.child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(b"shutdown\n")
            .await
            .unwrap();
        assert!(
            timeout(BUDGET, self.child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }
}

// Windows-only scenarios use their own source file so the harness can attribute
// evidence to tests that all execute on the same host.
#[cfg(windows)]
#[path = "local_runtime/windows_sandbox.rs"]
mod windows_sandbox;

#[tokio::test]
// @scenario config-no-keyring@0b0d74215458eb1d
// @scenario product-registration-auth-boundaries@a055e9b80a8186ef
// @scenario engine-identity-startup@3b2fc0af91e37e10
// @scenario engine-local-runtime@f4384a2c6fe13323
async fn identity_distinguishes_denied_and_allowed_unbound_local_devices() {
    for allowed in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let engine = Engine::start(directory.path(), allowed, None).await;
        let (token, key) = engine.register_keyed().await;
        assert_eq!(
            engine.identity(&token).await,
            json!({"allowed":allowed,"runtime_bound":false,"available":false})
        );
        // A product_identity_probe JWT reads the same public product facts and
        // echoes its nonce; the response carries the current auth/key/revision
        // and never a deployment identity (DI-03/DI-04).
        let nonce = URL_SAFE_NO_PAD.encode([0x5a_u8; 24]);
        let probe = engine.get_identity(&Engine::probe_jwt(&key, &nonce)).await;
        assert_eq!(probe["product_id"], PRODUCT);
        assert_eq!(probe["probe_nonce"], nonce);
        assert_eq!(probe["product_auth_version"], "1");
        assert_eq!(probe["product_key_version"], "1");
        assert_eq!(probe["product_revision"], "1");
        assert!(probe.get("deployment_id").is_none());
        assert_eq!(
            probe["features"],
            json!(["product_identity"]),
            "the probe surface must not require a deployment identity"
        );
        engine.stop().await;
    }
}

#[tokio::test]
async fn a_malformed_host_scope_fails_before_engine_readiness() {
    let directory = tempfile::tempdir().unwrap();
    let work = fs::canonicalize(directory.path()).unwrap();
    // The device executable is well-formed here: it is the scope this
    // case is about, and the refusal must be the scope's own.
    let settings = json!({"profile_dir":work.join("runtime-profile"),
        "device_executable":fixture_device_binary::device_binary(),"scope":{
        "operations":["file.stat","file.read"],"read_roots":["relative-path"],"write_roots":[work],
        "deny_roots":[],"allow_unsandboxed":true,
    }});
    let mut child = Engine::spawn(directory.path(), true, Some(settings));
    // Keep the parent-control channel open so the configured startup path runs.
    let control = child.stdin.take().unwrap();
    let result = timeout(BUDGET, child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    drop(control);
    assert_eq!(result.status.code(), Some(2));
    assert!(result.stdout.is_empty());
    assert!(String::from_utf8_lossy(&result.stderr).contains("server.local_runtime.scope"));
}

#[cfg(target_os = "macos")]
#[path = "local_runtime/macos.rs"]
mod native;
