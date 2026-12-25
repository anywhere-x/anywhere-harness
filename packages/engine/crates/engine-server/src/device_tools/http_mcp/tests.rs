use std::{
    future::pending,
    num::NonZeroU16,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use anywhere_engine_core::{AssistantMessage, Message, PortFuture, ToolCall, Value as Arg};
use anywhere_engine_runtime::{
    execution::{
        AdvanceOutcome, AdvanceTarget, DispatchFence, ModelExchange, RunModel, advance,
    },
    run_state::{EffectiveConfig, RunIdentity, RunStateError},
};
use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground,
        ApprovalAnswer, ApprovalDispatchScope, BlockResolution, BlockTarget,
        ScheduledAdmissionStore,
        BlockingStore, ConfigProvenance, ConfigProvenanceScope, ConfigProvenanceStore, LeaseStatus,
        LeaseStore, LeaseToken, NewSession, PreparedUserMessage, ProductSource, SessionAdmission,
    },
};
use rusqlite::Connection;
use serde_json::{Map, Value, json};
use zeroize::Zeroizing;

use crate::{
    device_endpoint::{self, Failure, Generation, ProductGeneration, Reply, SendDeadline},
    device_tools::{
        DeviceAuthority, DevicePrincipal, DeviceTools, OpenCredential, ReverseDeviceClient, http,
    },
};

use super::Fault;

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "fixture-product",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const DEVICE: &str = "fixture-device";
const RUNTIME: &str = "fixture-runtime";
const TOKEN: &str = "isolated-fixture-device-token";

struct Credential;
impl OpenCredential for Credential {
    fn open(&self, _: &Value) -> Option<Zeroizing<String>> {
        Some(Zeroizing::new(TOKEN.into()))
    }
}

struct Authority<'a> {
    store: &'a SqliteProvider,
    session: &'a str,
}

impl Authority<'_> {
    fn scope(&self, config: &EffectiveConfig) -> ConfigProvenanceScope<'_> {
        ConfigProvenanceScope {
            session_id: self.session,
            agent_id: "m",
            product_id: PRODUCT.product_id,
            config_seq: config.source_seq,
        }
    }
}

impl DeviceAuthority for Authority<'_> {
    fn authorize<'a>(
        &'a self,
        config: &'a EffectiveConfig,
    ) -> PortFuture<'a, Option<DevicePrincipal>> {
        Box::pin(async move {
            self.store
                .config_provenance(self.scope(config))
                .await
                .unwrap()
                .map(Into::into)
        })
    }

    fn authorize_dispatch<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        token: &'a LeaseToken,
    ) -> PortFuture<'a, Option<DevicePrincipal>> {
        Box::pin(async move {
            self.store
                .dispatch_config_provenance(self.scope(config), token)
                .await
                .unwrap()
                .map(Into::into)
        })
    }

    /// Mirrors the scheduler: an approved action stays authorized while its product is
    /// enabled at the same auth and key versions. The frozen target is compared separately.
    fn authorize_approved<'a>(&'a self, source: &'a ConfigProvenance) -> PortFuture<'a, bool> {
        Box::pin(async move {
            source.product_id == PRODUCT.product_id
                && source.product_auth_version > 0
                && source.product_key_version > 0
        })
    }

    /// Mirrors the scheduler: an approved dispatch stays current under the resuming lease.
    fn authorize_approved_skill_dispatch<'a>(
        &'a self,
        source: &'a ConfigProvenance,
        fence: &'a DispatchFence<'a>,
    ) -> PortFuture<'a, bool> {
        let scope = ApprovalDispatchScope {
            session_id: self.session,
            agent_id: "m",
            product_id: PRODUCT.product_id,
            run_id: fence.run_id(),
        };
        Box::pin(async move {
            self.store
                .approval_dispatch_current(scope, source, fence.lease())
                .await
                .unwrap_or(false)
        })
    }
}

struct NoModel;
impl RunModel for NoModel {
    type Forwarding = ();

    fn call<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectiveConfig,
        _: &'a [Message],
        _: Option<()>,
    ) -> PortFuture<'a, ModelExchange<()>> {
        panic!("a Run whose lease was replaced must stop before the model")
    }
}

#[derive(Clone, Copy, Debug)]
enum Gate {
    AfterCapabilities,
    AfterFirstPage,
    QueuedDuringDispatch,
}

struct Device {
    gate: Gate,
    db: PathBuf,
    store: SqliteProvider,
    session: String,
    seen: Mutex<Vec<String>>,
    replacement: Mutex<Option<LeaseToken>>,
}

impl Device {
    async fn replace_claim(&self) {
        {
            let db = Connection::open(&self.db).unwrap();
            assert_eq!(db.execute("UPDATE lease SET expires_at=0 WHERE session_id=?1 AND agent_id='m' AND holder='original'", [&self.session]).unwrap(), 1);
        }
        let grant = self
            .store
            .acquire_lease(&self.session, "m", "replacement")
            .await
            .unwrap()
            .unwrap();
        assert!(
            self.replacement
                .lock()
                .unwrap()
                .replace(grant.token)
                .is_none()
        );
    }

    fn identity() -> Value {
        let contract: Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../device-protocol/contracts/manifest.json"
        )))
        .unwrap();
        json!({"protocol_version":11,"device_id":DEVICE,"runtime_instance_id":RUNTIME,"contract_digest":contract["contract_digest"]})
    }
}

impl ReverseDeviceClient for Device {
    fn call<'a>(
        &'a self,
        _: &'a ProductGeneration,
        _: &'a str,
        path: device_endpoint::Path,
        body: Option<Map<String, Value>>,
        pinned: Option<&'a Generation>,
        _: Option<SendDeadline<'a>>,
        gate: Option<device_endpoint::SendGate<'a>>,
    ) -> PortFuture<'a, Result<Reply, Failure>> {
        Box::pin(async move {
            let generation = Generation {
                connection_id: "fixture-connection".into(),
                runtime_instance_id: RUNTIME.into(),
            };
            let response = if path == device_endpoint::Path::Identity {
                Self::identity()
            } else {
                assert_eq!(pinned, Some(&generation));
                let wire = Value::Object(body.unwrap());
                let op = wire["operation"].as_str().unwrap();
                let cursor = wire
                    .pointer("/params/message/params/cursor")
                    .and_then(Value::as_str);
                if matches!(self.gate, Gate::QueuedDuringDispatch) {
                    // The engine already admitted this request and it now waits
                    // inside the reverse transport queue when another node
                    // replaces the claim.
                    self.replace_claim().await;
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                // The transport re-verifies the dispatch authority at the send
                // head, immediately before the queued frame would be written.
                if let Some(gate) = gate {
                    gate().await?;
                }
                self.seen
                    .lock()
                    .unwrap()
                    .push(cursor.map_or_else(|| op.to_owned(), |cursor| format!("{op}:{cursor}")));
                let result = match op {
                    "capabilities" => {
                        if matches!(self.gate, Gate::AfterCapabilities) {
                            self.replace_claim().await;
                        }
                        let mut facts = Self::identity();
                        facts.as_object_mut().unwrap().extend(json!({
                            "os":"posix","directories":{},
                            "directory_status":{"home":"missing","tmp":"missing","desktop":"missing","downloads":"missing",
                                "documents":"missing","pictures":"missing","music":"missing","movies":"missing"},
                            "scan_no_follow_symlinks":true,"request_dedupe":false,
                            "admission_clock":{"domain":"device_runtime_monotonic","clock_id":"clock-1","sample_id":"sample-1",
                                "runtime_instance_id":RUNTIME,"probe_request_id":wire["request_id"],"device_sent_at":"2030-01-01T00:00:00.000Z",
                                "sample_expires_at":"2030-01-01T00:05:30.000Z","precision_ms":1,"max_rate_error_ppm":1000,
                                "default_admission_horizon_ms":30000,"max_admission_horizon_ms":300000},
                        }).as_object().unwrap().clone());
                        facts
                    }
                    "mcp.open" => {
                        json!({"transport":"http","instance_id":"fixture-instance","capabilities":{"tools":{}}})
                    }
                    "mcp.send" => {
                        assert_eq!(wire["params"]["message"]["method"], "tools/list");
                        if cursor.is_none() && matches!(self.gate, Gate::AfterFirstPage) {
                            self.replace_claim().await;
                        }
                        let mut page = json!({"tools":[]});
                        if cursor.is_none() {
                            page["nextCursor"] = json!("page-2");
                        }
                        json!({"message":{"jsonrpc":"2.0","id":wire["params"]["message"]["id"],"result":page}})
                    }
                    _ => panic!("unexpected test operation {op}"),
                };
                json!({"device_id":DEVICE,"runtime_instance_id":RUNTIME,"request_id":wire["request_id"],"operation":op,
                    "request_fingerprint":http::fingerprint(&wire).unwrap(),"state":"completed","result_certainty":"known","result":result})
            };
            Ok(Reply {
                body: response.as_object().unwrap().clone(),
                generation,
                owner_clock: None,
            })
        })
    }
}

fn package(declaration: Value) -> Result<super::package::Source, serde_json::Error> {
    serde_json::from_value(declaration)
}

// @proves TL-34
#[test]
fn a_package_declares_its_name_and_optional_version_as_single_path_segments() {
    let omitted = package(json!({"name":"fixture", "device":"src", "path":"/packages/fixture"}))
        .expect("a declaration without a version");
    omitted.validate().expect("an omitted version is valid");
    assert_eq!(omitted.version(), "v-default");
    assert_eq!(omitted.identity(), json!({"name":"fixture", "version":"v-default"}));
    assert_eq!(
        omitted.declared(),
        json!({"name":"fixture", "device":"src", "path":"/packages/fixture", "version":"v-default"})
    );

    let null = package(json!({"name":"fixture", "device":"src", "path":"/packages/fixture", "version":null}))
        .expect("an explicit null version");
    // An omitted and an explicit null version name the same package in
    // approval evidence, so neither spelling makes a frozen approval stale.
    assert_eq!(null.declared(), omitted.declared());

    let source = package(json!({"name":"fixture", "device":"src", "path":"/p", "version":"rev-2"}))
        .expect("a declared version");
    source.validate().expect("a single-segment version is accepted");
    assert_eq!(source.version(), "rev-2");
    assert_eq!(source.identity(), json!({"name":"fixture", "version":"rev-2"}));
    // DV-14, TL-34: the Engine declares the copy's complete relative path
    // under the run Device's data root — `assets` first, then `mcp`, the name
    // and the version in its effective form. The Device validates path safety
    // only and never derives this layout.
    assert_eq!(
        source.relative(),
        "assets/mcp/fixture/rev-2",
        "a declared version is part of the declared path"
    );
    assert_eq!(
        omitted.relative(),
        "assets/mcp/fixture/v-default",
        "an omitted version is the default path segment"
    );
    assert_eq!(
        null.relative(),
        omitted.relative(),
        "an omitted and a null version name the same copy"
    );
}

// @proves TL-34
#[test]
fn a_package_rejects_an_empty_or_non_segment_name_or_version_at_load() {
    let valid = json!({"name":"fixture", "device":"src", "path":"/p", "version":"rev-1"});
    package(valid.clone()).unwrap().validate().expect("the reference declaration is valid");
    for field in ["name", "version"] {
        let mut fields = valid.as_object().unwrap().clone();
        for invalid in ["", ".", "..", "a/b", "a\\b", "a:b", "a\0b"] {
            fields.insert(field.into(), json!(invalid));
            let source = package(Value::Object(fields.clone()))
                .expect("the field is still a string, so the shape deserializes");
            assert_eq!(source.validate().err(), Some(Fault::InvalidConfig), "{field}={invalid:?}");
        }
        fields.insert(field.into(), json!("a".repeat(256)));
        let source = package(Value::Object(fields.clone())).unwrap();
        assert_eq!(source.validate().err(), Some(Fault::InvalidConfig), "{field} longer than one path segment");
    }
    // Only the version may be null; the name is mandatory and both shapes are closed.
    assert!(package(json!({"name":"fixture", "device":"src", "path":"/p", "version":null})).is_ok());
    assert!(package(json!({"name":null, "device":"src", "path":"/p", "version":"v"})).is_err());
    assert!(package(json!({"device":"src", "path":"/p", "version":"v"})).is_err());
    assert!(package(json!({"name":"f", "device":"src", "path":"/p", "namespace":"n"})).is_err());
}

// @proves L-04 L-09 TL-30 TS-05
#[tokio::test]
async fn replaced_claim_cannot_send_fixed_mcp_open_or_next_catalogue_page() {
    for (gate, expected) in [
        (Gate::AfterCapabilities, &["capabilities"][..]),
        (
            Gate::AfterFirstPage,
            &["capabilities", "mcp.open", "mcp.send"][..],
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        let db_path = root.path().join("mcp-claim.db");
        let store = SqliteProvider::open(&db_path, NonZeroU16::MIN)
            .await
            .unwrap();
        let db = Connection::open(&db_path).unwrap();
        db.execute(
            "INSERT INTO products (id,name,public_key_pem,created_at) VALUES
            ('fixture-product','fixture','synthetic-public-key','2030-01-01T00:00:00Z')",
            [],
        )
        .unwrap();
        let SessionAdmission::Created(session) = store
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "fixture-session",
                    main_agent_id: "m",
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("expected owned fixture session")
        };
        let config = json!({
            "model":{"name":"fixture"}, "devices":{"list":[{"id":"connector","type":"ws","root":"/fixture",
                "endpoint":"fixture-endpoint","device_id":DEVICE,"token":{"$secret":{"kid":"fixture","nonce":"fixture","ct":"fixture"}}}]},
            "mcps":[{"name":"fixed","transport":"http","device":"connector","url":"http://127.0.0.1:1/mcp"}],
        });
        store
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &session,
                agent_id: "m",
                request_id: "fixture-message",
                body: "fixture",
                title: None,
                config: &pending_config(config.as_object().unwrap()),
                metadata: None,
            })
            .await
            .unwrap();
        let device = Arc::new(Device {
            gate,
            db: db_path,
            store: store.clone(),
            session: session.clone(),
            seen: Mutex::default(),
            replacement: Mutex::default(),
        });
        let authority = Authority {
            store: &store,
            session: &session,
        };
        let tools = DeviceTools::new().unwrap().with_reverse(device.clone());
        let bound =
            tools.bind_device_run(PRODUCT.product_id, &session, "m", &Credential, &authority);
        bound.agent_role().set(true).unwrap();
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            advance(
                &store,
                AdvanceTarget {
                    product_id: PRODUCT.product_id,
                    session_id: &session,
                    agent_id: "m",
                    proposed_run_id: "original-run",
                    holder: "original",
                },
                &NoModel,
                &bound,
                pending(),
            ),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(
            error.downcast_ref::<RunStateError>(),
            Some(&RunStateError::LeaseLost)
        );
        assert_eq!(*device.seen.lock().unwrap(), expected, "{gate:?}");
        let replacement = device
            .replacement
            .lock()
            .unwrap()
            .take()
            .expect("claim replaced inside Device fixture");
        assert!(matches!(
            store
                .lease_status(&session, "m", &replacement)
                .await
                .unwrap(),
            LeaseStatus::Held { .. }
        ));
        assert_eq!(db.query_row("SELECT count(*) FROM journal WHERE session_id=?1 AND type IN ('tools.resolved','run.ended')",
            [&session], |row| row.get::<_, i64>(0)).unwrap(), 0);
    }
}

// @proves L-06 L-09 DE-05 DE-06
// @scenario lease-takeover@997c7f877f32769d
// @scenario device-response-loss-certainty@7770b14bcc8971cd
#[tokio::test]
async fn a_queued_reverse_dispatch_is_not_sent_after_the_claim_was_replaced() {
    let root = tempfile::tempdir().unwrap();
    let db_path = root.path().join("mcp-claim.db");
    let store = SqliteProvider::open(&db_path, NonZeroU16::MIN)
        .await
        .unwrap();
    let db = Connection::open(&db_path).unwrap();
    db.execute(
        "INSERT INTO products (id,name,public_key_pem,created_at) VALUES
        ('fixture-product','fixture','synthetic-public-key','2030-01-01T00:00:00Z')",
        [],
    )
    .unwrap();
    let SessionAdmission::Created(session) = store
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "fixture-session",
                main_agent_id: "m",
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("expected owned fixture session")
    };
    let config = json!({
        "model":{"name":"fixture"}, "devices":{"list":[{"id":"connector","type":"ws","root":"/fixture",
            "endpoint":"fixture-endpoint","device_id":DEVICE,"token":{"$secret":{"kid":"fixture","nonce":"fixture","ct":"fixture"}}}]},
        "mcps":[{"name":"fixed","transport":"http","device":"connector","url":"http://127.0.0.1:1/mcp"}],
    });
    store
        .submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id: &session,
            agent_id: "m",
            request_id: "fixture-message",
            body: "fixture",
            title: None,
            config: &pending_config(config.as_object().unwrap()),
            metadata: None,
        })
        .await
        .unwrap();
    let device = Arc::new(Device {
        gate: Gate::QueuedDuringDispatch,
        db: db_path,
        store: store.clone(),
        session: session.clone(),
        seen: Mutex::default(),
        replacement: Mutex::default(),
    });
    let authority = Authority {
        store: &store,
        session: &session,
    };
    let tools = DeviceTools::new().unwrap().with_reverse(device.clone());
    let bound = tools.bind_device_run(PRODUCT.product_id, &session, "m", &Credential, &authority);
    bound.agent_role().set(true).unwrap();
    let error = tokio::time::timeout(
        Duration::from_secs(5),
        advance(
            &store,
            AdvanceTarget {
                product_id: PRODUCT.product_id,
                session_id: &session,
                agent_id: "m",
                proposed_run_id: "original-run",
                holder: "original",
            },
            &NoModel,
            &bound,
            pending(),
        ),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(
        error.downcast_ref::<RunStateError>(),
        Some(&RunStateError::LeaseLost)
    );
    // The request was already queued when the claim was replaced, so the frame
    // must never be written to the Device.
    assert!(
        device.seen.lock().unwrap().is_empty(),
        "a queued dispatch must not reach the Device after the claim was replaced"
    );
    let replacement = device
        .replacement
        .lock()
        .unwrap()
        .take()
        .expect("claim replaced inside Device fixture");
    assert!(matches!(
        store
            .lease_status(&session, "m", &replacement)
            .await
            .unwrap(),
        LeaseStatus::Held { .. }
    ));
}

/// One fixed HTTP MCP call per Run; the Run ends once the call has a result.
struct FixedCall;

impl RunModel for FixedCall {
    type Forwarding = ();

    fn call<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectiveConfig,
        context: &'a [Message],
        _: Option<()>,
    ) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            let answered = context.iter().any(|message| matches!(message, Message::Tool(_)));
            let response = if answered {
                AssistantMessage {
                    content: "fixture done".into(),
                    ..AssistantMessage::default()
                }
            } else {
                AssistantMessage {
                    tool_calls: vec![ToolCall {
                        id: "fixed-call".into(),
                        name: "fixed.choose_route".into(),
                        arguments: [
                            ("item".to_owned(), Arg::String("example".into())),
                            ("adjustment".to_owned(), Arg::Float(-0.125)),
                        ].into_iter().collect(),
                        side_effect: true,
                        ..ToolCall::default()
                    }],
                    ..AssistantMessage::default()
                }
            };
            ModelExchange {
                outcome: Ok(response),
                retries: Vec::new(),
                forwarding: None,
                transport: None,
                timing: None,
            }
        })
    }
}

/// A hidden run Device with one callable source and another whose first catalogue fails.
struct ResumableDevice {
    seen: Mutex<Vec<String>>,
}

impl ReverseDeviceClient for ResumableDevice {
    fn call<'a>(
        &'a self,
        _: &'a ProductGeneration,
        _: &'a str,
        path: device_endpoint::Path,
        body: Option<Map<String, Value>>,
        _: Option<&'a Generation>,
        _: Option<SendDeadline<'a>>,
        _: Option<device_endpoint::SendGate<'a>>,
    ) -> PortFuture<'a, Result<Reply, Failure>> {
        Box::pin(async move {
            let generation = Generation {
                connection_id: "fixture-connection".into(),
                runtime_instance_id: RUNTIME.into(),
            };
            let response = if path == device_endpoint::Path::Identity {
                Device::identity()
            } else {
                let wire = Value::Object(body.unwrap());
                let op = wire["operation"].as_str().unwrap();
                let method = wire.pointer("/params/message/method").and_then(Value::as_str);
                let workspace = wire
                    .pointer("/params/message/params/_meta/workspace")
                    .and_then(Value::as_object)
                    .map(|workspace| workspace.get("id").and_then(Value::as_str).unwrap_or("?").to_owned());
                let failed_catalogue = method == Some("tools/list")
                    && wire["params"]["instance_id"] == "failed-fixture-instance";
                let mut seen = self.seen.lock().unwrap();
                let first_failed_list = failed_catalogue
                    && !seen.iter().any(|entry| entry == "mcp.send:tools/list@unavailable");
                seen.push(match (method, workspace) {
                    _ if failed_catalogue => "mcp.send:tools/list@unavailable".to_owned(),
                    (Some("tools/call"), Some(workspace)) => format!("mcp.send:tools/call@{workspace}"),
                    (Some(method), _) => format!("{op}:{method}"),
                    (_, _) => op.to_owned(),
                });
                let result = match op {
                    "capabilities" => {
                        let mut facts = Device::identity();
                        facts.as_object_mut().unwrap().extend(json!({
                            "os":"posix","directories":{},
                            "directory_status":{"home":"missing","tmp":"missing","desktop":"missing","downloads":"missing",
                                "documents":"missing","pictures":"missing","music":"missing","movies":"missing"},
                            "scan_no_follow_symlinks":true,"request_dedupe":false,
                            "admission_clock":{"domain":"device_runtime_monotonic","clock_id":"clock-1","sample_id":"sample-1",
                                "runtime_instance_id":RUNTIME,"probe_request_id":wire["request_id"],"device_sent_at":"2030-01-01T00:00:00.000Z",
                                "sample_expires_at":"2030-01-01T00:05:30.000Z","precision_ms":1,"max_rate_error_ppm":1000,
                                "default_admission_horizon_ms":30000,"max_admission_horizon_ms":300000},
                        }).as_object().unwrap().clone());
                        facts
                    }
                    "mcp.open" => json!({
                        "transport":"http", "capabilities":{"tools":{}},
                        "instance_id": if wire["params"]["name"] == "unavailable" {
                            "failed-fixture-instance"
                        } else {
                            "fixture-instance"
                        },
                    }),
                    "mcp.send" => match method {
                        Some("tools/list") if first_failed_list => json!({"message":{"jsonrpc":"2.0",
                            "id":wire["params"]["message"]["id"],
                            "error":{"code":-32603,"message":"Fixture catalogue failed"}}}),
                        Some("tools/list") => json!({"message":{"jsonrpc":"2.0","id":wire["params"]["message"]["id"],
                            "result":{"tools":[{"name":"choose_route","description":"Read a fixture route",
                                "inputSchema":{"type":"object","properties":{"item":{"type":"string"},
                                "adjustment":{"type":"number"}},"required":["item","adjustment"]}}]}}}),
                        Some("tools/call") => json!({"message":{"jsonrpc":"2.0","id":wire["params"]["message"]["id"],
                            "result":{"content":[{"type":"text","text":"Fixture result"}]}}}),
                        _ => panic!("unexpected mcp.send method {method:?}"),
                    },
                    _ => panic!("unexpected test operation {op}"),
                };
                json!({"device_id":DEVICE,"runtime_instance_id":RUNTIME,"request_id":wire["request_id"],"operation":op,
                    "request_fingerprint":http::fingerprint(&wire).unwrap(),"state":"completed","result_certainty":"known","result":result})
            };
            Ok(Reply {
                body: response.as_object().unwrap().clone(),
                generation,
                owner_clock: None,
            })
        })
    }
}

/// Park one Run on the approval a fixed MCP call asks for, through the real Runtime.
async fn park_on_approval(store: &SqliteProvider, db_path: &std::path::Path, session: &str, device: Arc<ResumableDevice>) {
    let authority = Authority { store, session };
    let tools = DeviceTools::new().unwrap().with_reverse(device.clone());
    let bound = tools.bind_device_run(PRODUCT.product_id, session, "m", &Credential, &authority);
    bound.agent_role().set(true).unwrap();
    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        advance(
            store,
            AdvanceTarget {
                product_id: PRODUCT.product_id,
                session_id: session,
                agent_id: "m",
                proposed_run_id: "approval-run",
                holder: "original",
            },
            &FixedCall,
            &bound,
            pending(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        matches!(outcome, AdvanceOutcome::Suspended { .. }),
        "the fixed call must park on its approval, got {outcome:?}; journal: {:?}; device seen: {:?}",
        journal(db_path, session),
        device.seen.lock().unwrap()
    );
}

/// Resume the parked Run as a fresh holder, which reloads the committed snapshot from the Store.
async fn resume_as_new_holder(
    store: &SqliteProvider,
    db_path: &std::path::Path,
    session: &str,
    device: Arc<ResumableDevice>,
) -> Vec<(String, Value)> {
    let authority = Authority { store, session };
    let tools = DeviceTools::new().unwrap().with_reverse(device.clone());
    let bound = tools.bind_device_run(PRODUCT.product_id, session, "m", &Credential, &authority);
    bound.agent_role().set(true).unwrap();
    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        advance(
            store,
            AdvanceTarget {
                product_id: PRODUCT.product_id,
                session_id: session,
                agent_id: "m",
                proposed_run_id: "approval-run",
                holder: "successor",
            },
            &FixedCall,
            &bound,
            pending(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let rows = journal(db_path, session);
    let kinds: Vec<&str> = rows.iter().map(|(kind, _)| kind.as_str()).collect();
    assert!(
        matches!(outcome, AdvanceOutcome::Finished { .. }),
        "the resumed Run must finish, got {outcome:?}; journal kinds: {kinds:?}; device seen: {:?}",
        device.seen.lock().unwrap()
    );
    rows
}

fn journal(db: &std::path::Path, session: &str) -> Vec<(String, Value)> {
    let db = Connection::open(db).unwrap();
    let mut statement = db
        .prepare("SELECT type, content FROM journal WHERE session_id = ?1 AND agent_id = 'm' ORDER BY seq")
        .unwrap();
    statement
        .query_map([session], |row| {
            Ok((row.get::<_, String>(0)?, serde_json::from_str(&row.get::<_, String>(1)?).unwrap()))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

async fn park_and_approve(
    label: &str,
    mutate: impl FnOnce(&Connection, &str),
) -> (Vec<(String, Value)>, Vec<String>, Value) {
    let root = tempfile::tempdir().unwrap();
    let db_path = root.path().join("mcp-approval.db");
    let slots = NonZeroU16::new(4).unwrap();
    let store = SqliteProvider::open(&db_path, slots).await.unwrap();
    let db = Connection::open(&db_path).unwrap();
    db.execute(
        "INSERT INTO products (id,name,public_key_pem,created_at) VALUES
        ('fixture-product','fixture','synthetic-public-key','2030-01-01T00:00:00Z')",
        [],
    )
    .unwrap();
    let SessionAdmission::Created(session) = store
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "fixture-session",
                main_agent_id: "m",
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("expected owned fixture session")
    };
    let here = root.path().join("here");
    let elsewhere = root.path().join("elsewhere");
    std::fs::create_dir(&here).unwrap();
    std::fs::create_dir(&elsewhere).unwrap();
    let mut config = json!({
        "model":{"name":"fixture"},
        "devices":{"list":[
            {"id":"active-device","type":"local","root":here},
            {"id":"connector","type":"ws","root":"/fixture","endpoint":"fixture-endpoint",
             "device_id":DEVICE,"token":{"$secret":{"kid":"fixture","nonce":"fixture","ct":"fixture"}}}]},
        "workspaces":{"active":"here","list":[{"id":"here","device":"active-device","path":here},
            {"id":"elsewhere","device":"active-device","path":elsewhere}]},
        "permission":{"preset":"full_ask",
            "rules":[{"tools":"fixed.choose_route","decision":"ask","reason":"Fixture approval"}]},
        "mcps":[
            {"name":"fixed","transport":"http","device":"connector","url":"http://127.0.0.1:1/mcp"},
            {"name":"unavailable","transport":"http","device":"connector","url":"http://127.0.0.1:1/unavailable"},
        ],
    });
    // The session entry normalizes the preset before the configuration is archived; the
    // Store path used here applies the same normalization so the tool path sees the real shape.
    crate::device_tools::normalize_main_permission(&mut config).unwrap();
    store
        .submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id: &session,
            agent_id: "m",
            request_id: "fixture-message",
            body: "fixture",
            title: None,
            config: &pending_config(config.as_object().unwrap()),
            metadata: None,
        })
        .await
        .unwrap();
    let device = Arc::new(ResumableDevice { seen: Mutex::default() });
    park_on_approval(&store, &db_path, &session, device.clone()).await;
    let parked = journal(&db_path, &session);
    let started = parked
        .iter()
        .find(|(kind, _)| kind == "approval.started")
        .map(|(_, value)| value)
        .expect("the approval started");
    let frozen = started["action"]["mcp_execution"].clone();
    assert_eq!(frozen["workspace_id"], "here");
    assert!(frozen["connection_identity"]["binding_id"].is_string());
    let block = started["block_id"].as_str().unwrap();
    let seen_at_park = device.seen.lock().unwrap().clone();
    assert!(seen_at_park.contains(&"mcp.send:tools/list".to_owned()), "{seen_at_park:?}");
    assert!(!seen_at_park.iter().any(|op| op.ends_with("tools/call")), "{seen_at_park:?}");
    // Fault injection in this isolated DB changes the live projection only. The approval
    // and the resumed Run stay genuine Store admissions, as in the Device approval fixtures.
    mutate(&db, &session);
    let resolution = store
        .approve(
            BlockTarget {
                product: PRODUCT,
                session_id: &session,
                agent_id: "m",
                block_id: block,
            },
            ApprovalAnswer::Approved,
        )
        .await
        .unwrap();
    assert!(
        matches!(resolution, BlockResolution::Resolved { .. }),
        "{label}: {resolution:?}"
    );
    drop(store);
    let successor = SqliteProvider::open(&db_path, slots).await.unwrap();
    let rows = resume_as_new_holder(&successor, &db_path, &session, device.clone()).await;
    (rows, device.seen.lock().unwrap().clone(), frozen)
}

// @proves TL-30 TL-28
// @scenario mcp-http-fixed-device-pool@f69ca628ce14f6a1
#[tokio::test]
async fn a_resumed_approval_keeps_the_frozen_execution_point_and_prior_configuration() {
    // A successor resumes the parked Run from the Store's durable facts, not from a later
    // edit of the live projection. Whatever the projection says afterwards, the approved
    // call still runs on the frozen workspace and binding with the prior configuration.
    for (label, mutate) in [
        (
            "edited-workspace",
            Box::new(|db: &Connection, session: &str| {
                assert_eq!(db.execute(
                    "UPDATE view_agent SET config = json_set(config, '$.workspaces.active', 'elsewhere',
                        '$.__workspace_state.current_workspace_id', 'elsewhere')
                        WHERE session_id = ?1 AND agent_id = 'm'",
                    [session]).unwrap(), 1);
            }) as Box<dyn FnOnce(&Connection, &str)>,
        ),
        (
            "edited-endpoint",
            Box::new(|db: &Connection, session: &str| {
                assert_eq!(db.execute(
                    "UPDATE view_agent SET config = json_set(config, '$.devices.list[1].endpoint', 'other-endpoint')
                        WHERE session_id = ?1 AND agent_id = 'm'",
                    [session]).unwrap(), 1);
            }),
        ),
    ] {
        let (rows, seen, frozen) = park_and_approve(label, mutate).await;
        let dispatched = rows
            .iter()
            .find(|(kind, _)| kind == "tool.dispatched")
            .map(|(_, value)| value.clone())
            .unwrap_or_else(|| panic!("{label}: the approved call is dispatched; seen: {seen:?}"));
        let (_, approval) = rows.iter().find(|(kind, _)| kind == "approval.started")
            .unwrap_or_else(|| panic!("{label}: the approval records the frozen execution point"));
        assert_eq!(dispatched["block_id"], approval["block_id"], "{label}");
        assert_eq!(dispatched["call_id"], approval["call_id"], "{label}");
        assert!(dispatched.get("mcp_execution").is_none(), "{label}");
        assert_eq!(approval["action"]["mcp_execution"], frozen, "{label}");
        let ended = rows
            .iter()
            .find(|(kind, _)| kind == "tool.ended")
            .map(|(_, value)| value.clone())
            .unwrap_or_else(|| panic!("{label}: the call must settle"));
        assert_eq!(ended["outcome"], "completed", "{label}: {ended}");
        let calls: Vec<&String> = seen.iter().filter(|op| op.starts_with("mcp.send:tools/call")).collect();
        assert_eq!(calls.len(), 1, "{label}: exactly one upstream call, seen: {seen:?}");
        assert_eq!(calls[0], "mcp.send:tools/call@here", "{label}: the upstream sees the frozen workspace");
        // The successor rebound the Device and reopened the MCP client without rediscovering.
        assert!(
            seen.iter().filter(|op| *op == "capabilities").count() >= 2,
            "{label}: the successor rebound the Device, seen: {seen:?}"
        );
        assert_eq!(
            seen.iter().filter(|op| *op == "mcp.send:tools/list").count(),
            1,
            "{label}: a resumed approval never rediscovers the catalogue, seen: {seen:?}"
        );
        assert_eq!(
            seen.iter().filter(|op| *op == "mcp.send:tools/list@unavailable").count(),
            1,
            "{label}: the failed source would answer successfully if its catalogue were retried"
        );
        let batches: Vec<_> = rows.iter().filter(|(kind, _)| kind == "tools.resolved").collect();
        let [(_, resolved)] = batches.as_slice() else { panic!("expected one committed catalogue") };
        let sources = resolved["sources"].as_array().unwrap();
        assert_eq!(sources.len(), 2);
        for (name, status) in [("fixed", "ok"), ("unavailable", "failed")] {
            let source = sources.iter().find(|source| source["name"] == name).unwrap();
            assert_eq!(source["status"], status, "{label}: {name}");
        }
    }
}

use pending_fixture_config::pending_config;

#[path = "../../../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
