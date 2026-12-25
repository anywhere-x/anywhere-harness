// @proves SV-06
// @scenario ai-approval-rejects-human@3683851ee2497223
#![cfg(any(target_os = "macos", target_os = "linux"))]
//! A pending approval whose reviewer is AI rejects the product's human answers
//! at `/sessions/blocks/respond` over the real Engine process, HTTP Device and
//! scripted main and reviewer models.

#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;

use std::{
    convert::Infallible,
    fs::{self, OpenOptions},
    io::Write as _,
    os::unix::fs::OpenOptionsExt,
    path::Path,
    process::Stdio,
    time::{Duration, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD}};
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response, StatusCode, body::{Bytes, Incoming}, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use rand::rngs::OsRng;
use reqwest::Client;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use rsa::{
    Oaep, RsaPrivateKey, RsaPublicKey,
    pkcs1v15::SigningKey,
    pkcs8::{DecodePrivateKey, DecodePublicKey},
    signature::{SignatureEncoding, Signer},
};
use rusqlite::Connection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    process::{Child, Command},
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{sleep, timeout},
};
use zeroize::Zeroizing;

const WAIT: Duration = Duration::from_secs(30);
const PRODUCT: &str = "ai-review-fixture";
const DEVICE_ID: &str = "fixture-file-device";
const CALL: &str = "write-once";
const TARGET: &str = "reviewed.txt";
const APPROVED_CONTENT: &str = "AI review approved Unicode content é中";
const REJECTION_DETAIL: &str = "AI-reviewed approvals do not accept human replies";

struct Engine {
    child: Child,
    origin: String,
    client: Client,
    bearer: Zeroizing<String>,
    transport: RsaPublicKey,
    database: Connection,
}

impl Engine {
    async fn start(directory: &Path) -> Self {
        let config = directory.join("engine.json");
        let database = directory.join("engine.db");
        fs::write(&config, json!({
            "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"deny",
                "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM,
                "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${AI_REVIEW_FIXTURE_MASTER}"}]}},
            "components":{"store":{"type":"sqlite","config":{"path":database}},"message_bus":{"type":"in_process"}},
            "auth":{"allow_product_registration":true},
        }).to_string()).unwrap();
        let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
        let mut child = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"))
            .env_clear()
            .env("AI_REVIEW_FIXTURE_MASTER", master.as_str())
            .current_dir(directory)
            .arg("--config")
            .arg(config)
            .arg("--parent-control")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .expect("start isolated Engine");
        let announcement = line(&mut child).await;
        let origin = announcement.trim_end().strip_prefix("Engine started: ").unwrap().to_owned();
        let client = http_client();
        let registration = client.post(format!("{origin}/v1/products"))
            .json(&json!({"name":"AI review fixture","product_id":PRODUCT}))
            .send().await.unwrap().error_for_status().unwrap().json::<Value>().await.unwrap();
        assert_eq!(registration["product_id"], PRODUCT);
        let private = RsaPrivateKey::from_pkcs8_pem(registration["private_key_pem"].as_str().unwrap()).unwrap();
        let transport = RsaPublicKey::from_public_key_pem(registration["transport_public_key_pem"].as_str().unwrap()).unwrap();
        let bearer = jwt(private);
        let database = Connection::open(database).unwrap();
        database.busy_timeout(Duration::from_secs(1)).unwrap();
        Self { child, origin, client, bearer, transport, database }
    }

    async fn post(&self, path: &str, payload: Value) -> Value {
        let result = self.client.post(format!("{}{path}", self.origin))
            .bearer_auth(self.bearer.as_str()).json(&payload).send().await.unwrap();
        let status = result.status();
        let body: Value = result.json().await.unwrap();
        assert_eq!(status, StatusCode::OK, "fixture Product POST {path}: {:?}", body["error"]);
        body
    }

    async fn new_run(&self, request: &str, config: &Value) -> String {
        let session = self.post("/sessions/create", json!({"request_id":request,"main_agent_id":"m"})).await;
        let session = session["session_id"].as_str().unwrap().to_owned();
        let receipt = self.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"first",
            "input":{"kind":"message","text":"fixture request"},"config":config,
        })).await;
        assert_eq!(receipt, json!({"status":"accepted","request_id":"first"}));
        session
    }

    async fn human_answer(&self, session: &str, block: &str, decision: &str, reason: Option<&str>) -> (StatusCode, Value) {
        let mut payload = json!({
            "session_id": session, "block_id": block,
            "response": {"kind": "approval", "decision": decision},
        });
        if let Some(reason) = reason {
            payload["response"]["reason"] = json!(reason);
        }
        let result = self.client.post(format!("{}/sessions/blocks/respond", self.origin))
            .bearer_auth(self.bearer.as_str()).json(&payload).send().await.unwrap();
        let status = result.status();
        (status, result.json().await.unwrap())
    }

    fn journal(&self, session: &str) -> Vec<Fact> {
        self.database.prepare_cached(
            "SELECT seq, type, content FROM journal WHERE session_id = ?1 AND agent_id = 'm' ORDER BY seq",
        ).unwrap().query_map([session], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?))
        }).unwrap().map(|row| {
            let (seq, kind, raw) = row.unwrap();
            Fact { seq, kind, content: serde_json::from_str(&raw).unwrap(), raw }
        }).collect()
    }

    fn fingerprint(&self, session: &str) -> Vec<(i64, String, String)> {
        self.journal(session).into_iter().map(|row| (row.seq, row.kind, row.raw)).collect()
    }

    async fn wait_parked(&self, session: &str) -> Vec<Fact> {
        timeout(WAIT, async {
            loop {
                let rows = self.journal(session);
                let leased = self.database.query_row(
                    "SELECT EXISTS (SELECT 1 FROM lease WHERE session_id = ?1 AND agent_id = 'm')", [session],
                    |row| row.get::<_, bool>(0),
                ).unwrap();
                if !leased && rows.iter().any(|row| row.kind == "approval.started") {
                    return rows;
                }
                if let Some(ended) = rows.iter().find(|row| row.kind == "approval.ended") {
                    panic!("the AI-reviewed approval settled on its own: {}", ended.content);
                }
                sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap_or_else(|_| panic!("fixture did not park the AI-reviewed approval"))
    }

    async fn wait_for(&self, session: &str, kind: &str) -> Vec<Fact> {
        timeout(WAIT, async {
            loop {
                let rows = self.journal(session);
                if rows.iter().any(|row| row.kind == kind) {
                    return rows;
                }
                sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap_or_else(|_| panic!("fixture did not persist {kind}"))
    }

    async fn stop(mut self) {
        self.child.stdin.take().unwrap().write_all(b"shutdown\n").await.unwrap();
        assert!(timeout(WAIT, self.child.wait()).await.unwrap().unwrap().success());
    }
}

struct Fact {
    seq: i64,
    kind: String,
    content: Value,
    raw: String,
}

fn fact<'a>(rows: &'a [Fact], kind: &str) -> &'a Fact {
    let mut same = rows.iter().filter(|row| row.kind == kind);
    let first = same.next().unwrap_or_else(|| panic!("missing {kind}"));
    assert!(same.next().is_none(), "duplicate {kind}");
    first
}

struct Device {
    child: Child,
    origin: String,
}

impl Device {
    async fn start(root: &Path, credential: &Path) -> Self {
        let executable = Path::new(env!("CARGO_BIN_EXE_anywhere-engine")).with_file_name("anywhere-device");
        let mut child = Command::new(executable)
            .args(["http", "--listen", "127.0.0.1:0", "--device-id", DEVICE_ID, "--credential-sha256-file"])
            .arg(credential)
            .env_clear()
            .current_dir(root)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .expect("build the workspace's real anywhere-device binary before running this contract");
        let listening: Value = serde_json::from_str(&line(&mut child).await).unwrap();
        assert_eq!(listening["type"], "listening");
        let origin = format!("http://{}", listening["address"].as_str().unwrap());
        let identity: Value = http_client().get(format!("{origin}/v1/device/identity")).send().await.unwrap()
            .error_for_status().unwrap().json().await.unwrap();
        assert_eq!(identity["device_id"], DEVICE_ID);
        Self { child, origin }
    }

    async fn stop(mut self) {
        self.child.start_kill().unwrap();
        timeout(WAIT, self.child.wait()).await.unwrap().unwrap();
    }
}

// One scripted openai-responses endpoint. Every request parks on a oneshot
// until the test supplies the Server-Sent Events body for that turn.
struct SseModel {
    origin: String,
    turns: mpsc::Receiver<oneshot::Sender<String>>,
    task: JoinHandle<()>,
}

impl SseModel {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}/v1", listener.local_addr().unwrap());
        let (send, turns) = mpsc::channel(1);
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let send = send.clone();
                let _ = http1::Builder::new().keep_alive(false).serve_connection(
                    TokioIo::new(socket), service_fn(move |request| exchange(request, send.clone())),
                ).await;
            }
        });
        Self { origin, turns, task }
    }

    async fn turn(&mut self) -> oneshot::Sender<String> {
        timeout(WAIT, self.turns.recv()).await.expect("model request").unwrap()
    }

    async fn answer(&mut self, body: &str) {
        self.turn().await.send(body.to_owned()).unwrap();
    }
}

impl Drop for SseModel {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn exchange(request: Request<Incoming>, tx: mpsc::Sender<oneshot::Sender<String>>) -> Result<Response<Full<Bytes>>, Infallible> {
    assert_eq!(request.uri().path(), "/v1/responses");
    let _ = request.into_body().collect().await.unwrap().to_bytes();
    let (reply, wait) = oneshot::channel();
    tx.send(reply).await.unwrap();
    let body = wait.await.unwrap_or_default();
    Ok(Response::builder().status(StatusCode::OK).header("content-type", "text/event-stream")
        .body(Full::new(Bytes::from(body))).unwrap())
}

async fn line(child: &mut Child) -> String {
    let mut value = String::new();
    let count = timeout(WAIT, BufReader::new(child.stdout.take().unwrap()).read_line(&mut value))
        .await.unwrap().unwrap();
    assert!(count != 0, "fixture child exited before publishing its listener");
    value
}

fn jwt(private: RsaPrivateKey) -> Zeroizing<String> {
    let now = UNIX_EPOCH.elapsed().unwrap().as_secs();
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = URL_SAFE_NO_PAD.encode(json!({
        "iss":PRODUCT,"aud":"anywhere-engine","iat":now,"exp":now+300,
        "product_auth_version":"1","product_key_version":"1",
    }).to_string());
    let input = format!("{header}.{claims}");
    let signature = SigningKey::<Sha256>::new(private).sign(input.as_bytes());
    Zeroizing::new(format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes())))
}

fn encrypt(transport: &RsaPublicKey, token: &str) -> Value {
    const MAGIC: &[u8] = b"AH2\0";
    let session_key = Zeroizing::new(rand::random::<[u8; 32]>());
    let nonce = rand::random::<[u8; 12]>();
    let wrapped = transport.encrypt(&mut OsRng, Oaep::new::<Sha256>(), session_key.as_slice()).unwrap();
    let aes = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, session_key.as_slice()).unwrap());
    let mut ciphertext = Zeroizing::new(token.as_bytes().to_vec());
    aes.seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(MAGIC), &mut *ciphertext).unwrap();
    let mut wire = MAGIC.to_vec();
    wire.extend(wrapped);
    wire.extend(nonce);
    wire.extend(ciphertext.iter());
    json!({"$enc":URL_SAFE_NO_PAD.encode(wire)})
}

fn http_client() -> Client {
    Client::builder().no_proxy().pool_max_idle_per_host(0).redirect(reqwest::redirect::Policy::none()).timeout(WAIT).build().unwrap()
}

fn write_call_events() -> String {
    let arguments = json!({"path":TARGET,"content":APPROVED_CONTENT}).to_string();
    let item = json!({"type":"response.output_item.done","output_index":0,"item":{
        "type":"function_call","call_id":CALL,"name":"Write","arguments":arguments}});
    let done = json!({"type":"response.completed","response":{"status":"completed"}});
    format!("event: response.output_item.done\ndata: {item}\n\nevent: response.completed\ndata: {done}\n\n")
}

fn finish_events() -> String {
    let delta = json!({"type":"response.output_text.delta","delta":"Fixture finished"});
    let done = json!({"type":"response.completed","response":{"status":"completed"}});
    format!("event: response.output_text.delta\ndata: {delta}\n\nevent: response.completed\ndata: {done}\n\n")
}

fn verdict_events() -> String {
    let delta = json!({"type":"response.output_text.delta",
        "delta":r#"{"decision":"allow","risk":"low","reason":"The user asked for this fixture write."}"#});
    let done = json!({"type":"response.completed","response":{
        "status":"completed","usage":{"input_tokens":41,"output_tokens":8}}});
    format!("data: {delta}\n\ndata: {done}\n\n")
}

// @proves SV-06
// @scenario ai-approval-rejects-human@3683851ee2497223
#[tokio::test]
// @scenario approval-deny-timeout@39e2ef20c4462573
async fn product_approval_entry_rejects_human_answers_for_ai_reviewed_approvals() {
    let directory = tempfile::tempdir().unwrap();
    let fixture = directory.path().canonicalize().unwrap();
    let root = fixture.join("workspace");
    fs::create_dir(&root).unwrap();
    fs::write(root.join(TARGET), "pending").unwrap();
    let token = Zeroizing::new(URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>()));
    let credential = fixture.join("credential.sha256");
    let mut file = OpenOptions::new().create_new(true).write(true).mode(0o600).open(&credential).unwrap();
    writeln!(file, "{:x}", Sha256::digest(token.as_bytes())).unwrap();
    drop(file);
    let device = Device::start(&root, &credential).await;
    let engine = Engine::start(&fixture).await;
    let sealed = encrypt(&engine.transport, token.as_str());
    let mut reviewer = SseModel::start().await;
    let mut model = SseModel::start().await;
    let config = json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture"},"tools":["Write"]},
        "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
            "base_url":model.origin,"timeout_s":30,"max_retries":0}],
        "devices":{"list":[{"id":"review-device","device_id":DEVICE_ID,"type":"http","root":root,
            "base_url":device.origin,"token":sealed}]},
        "workspaces":{"active":"fixture","list":[{"id":"fixture","device":"review-device","path":root}]},
        "permission":{"presence":"attended","attitude":"ai_review","description":"The fixture AI reviews the write",
            "reviewer":{"model":{"provider":"openai-responses","name":"fixture-reviewer",
                "base_url":reviewer.origin,"timeout_s":60,"max_retries":0},"timeout_s":600},
            "rules":[{"tools":"Write","decision":"ask"}],
            "paths":{"write":{"allow":["{workspace}"]}}},
    });
    let session = engine.new_run("ai-review-rejects-human", &config).await;
    model.answer(&write_call_events()).await;
    let rows = engine.wait_parked(&session).await;
    let started = fact(&rows, "approval.started");
    assert_eq!(started.content["reviewer"], "ai");
    assert!(rows.iter().all(|row| !matches!(row.kind.as_str(), "approval.ended" | "tool.dispatched" | "tool.ended" | "run.ended")));
    let block_id = started.content["block_id"].as_str().unwrap().to_owned();
    // The engine's AI reviewer is genuinely engaged with the pending block.
    let review = reviewer.turn().await;

    // The product's human answers are rejected without writing any journal row.
    let before = engine.fingerprint(&session);
    for (outcome, reason) in [("approved", None), ("rejected", Some("The fixture human refuses.")), ("approved", None)] {
        let (status, body) = engine.human_answer(&session, &block_id, outcome, reason).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{outcome}: {:?}", body);
        assert_eq!(body["error"]["code"], "INVALID_ARGUMENT", "{outcome}: {:?}", body);
        assert_eq!(body["error"]["message"], REJECTION_DETAIL, "{outcome}: {:?}", body);
        assert_eq!(
            engine.fingerprint(&session), before,
            "{outcome}: a rejected human answer must not write journal rows",
        );
    }

    // Only the AI reviewer's verdict ends the block, proving it stayed open above.
    review.send(verdict_events()).unwrap();
    model.answer(&finish_events()).await;
    let ended = engine.wait_for(&session, "run.ended").await;
    let approval = fact(&ended, "approval.ended");
    assert_eq!(approval.content["outcome"], "approved");
    assert_eq!(approval.content["review"]["model"], "fixture-reviewer");
    assert_eq!(fs::read_to_string(root.join(TARGET)).unwrap(), APPROVED_CONTENT);

    engine.stop().await;
    device.stop().await;
}
