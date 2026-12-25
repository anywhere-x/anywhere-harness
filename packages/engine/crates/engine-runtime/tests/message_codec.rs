use std::num::NonZeroU16;

use anywhere_engine_core::{
    AgentMessageKind, AssistantMessage, Attachment, Message, ReminderSender, SummaryInfo,
    SystemMessage, SystemReminder, ToolCall, ToolStatus, UserMessage, UserOrigin,
    Value as CoreValue,
};
use anywhere_engine_runtime::message_codec::{decode_message, encode_message};
use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground,
        LeaseStore, NewSession, PreparedUserMessage, ProductSource, RunIntakeStore,
        ScheduledAdmissionStore,
        SessionAdmission,
    },
};
use rusqlite::Connection;
use serde_json::{Value, json};

#[tokio::test]
async fn reads_the_existing_sqlite_plain_user_projection() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(2).unwrap())
        .await
        .unwrap();
    let database = Connection::open(&path).unwrap();
    let product = ProductSource {
        product_id: "fixture-product",
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };
    database
        .execute(
            "INSERT INTO products (id, name, public_key_pem, created_at) \
             VALUES (?1, ?1, 'fixture', 'fixture')",
            [product.product_id],
        )
        .unwrap();
    let SessionAdmission::Created(session) = store
        .create_session_current(
            NewSession {
                product,
                request_id: "create",
                main_agent_id: "m",
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("expected a new session");
    };
    let config = json!({"model": {"name": "fixture"}});
    store
        .submit_pending_message(PreparedUserMessage {
            product,
            session_id: &session,
            agent_id: "m",
            request_id: "initial",
            body: "隔离夹具",
            title: Some("Fixture"),
            config: &pending_config(config.as_object().unwrap()),
            metadata: None,
        })
        .await
        .unwrap();
    let grant = store
        .acquire_lease(&session, "m", "node")
        .await
        .unwrap()
        .unwrap();
    let opened = store
        .open_run(&session, "m", "run", &grant.token)
        .await
        .unwrap()
        .unwrap();
    let persisted: String = database
        .query_row(
            "SELECT message FROM view_context WHERE session_id = ?1 AND agent_id = 'm'",
            [&session],
            |row| row.get(0),
        )
        .unwrap();
    let value: Value = serde_json::from_str(&persisted).unwrap();
    assert!(opened.snapshot.context.as_slice() == std::slice::from_ref(&value));
    let decoded = decode_message(value.clone()).unwrap();
    assert!(matches!(
        &decoded,
        Message::User(message)
            if message.origin == UserOrigin::User
                && message.content == "隔离夹具"
                && message.attachments.is_empty()
                && message.metadata.is_empty()
                && message.timestamp > 0.0
    ));
    assert!(encode_message(&decoded).unwrap() == value);
}

fn reminder() -> Value {
    json!({
        "role": "system-reminder",
        "content": "fixture note",
        "timestamp": 1789456789.1234567_f64,
        "metadata": {},
        "title": "Fixture",
        "kind": "subagent_result",
        "by": "parent",
        "payload": {"origin": {"agent_id": "child"}, "nested": [true, null, -3, 1.25]},
    })
}

fn assistant() -> Value {
    json!({
        "role": "assistant",
        "content": "fixture answer",
        "timestamp": 1789456789.1234567_f64,
        "metadata": {"flags": [true, null]},
        "tool_calls": [
            {
                "id": "call-1", "name": "fixture.read", "side_effect": false,
                "arguments": {"signed": -12, "unsigned": u64::MAX, "float": -1.75, "text": "fixture"},
            },
            {
                "id": "call-2", "name": "fixture.write", "side_effect": true,
                "arguments": {}, "argument_error": "invalid_json",
            },
        ],
        "reasoning": "fixture reasoning",
        "usage": {
            "prompt_tokens": 120, "completion_tokens": 0, "total_tokens": null,
            "cached_tokens": 7, "cache_creation_tokens": 2,
        },
        "model": "fixture-model",
        "finished_reason": "tool_calls",
        "latency_ms": 123.45678901234567_f64,
        "ttft_ms": 19.75,
        "throughput_tps": 41.125,
        "reasoning_ms": 4.75,
        "content_ms": 2.25,
        "tool_ms": 0.125,
        "system_reminders": [reminder()],
    })
}

fn tool() -> Value {
    json!({
        "role": "tool",
        "content": "fixture result",
        "timestamp": 1789456789.7654321_f64,
        "metadata": {"list": [{"nested": []}]},
        "tool_call_id": "call-1",
        "tool_name": "fixture.read",
        "is_error": true,
        "execution_time_ms": 0.0524681357913579_f64,
        "duration_ms": 15.123456789012345_f64,
        "attachments": [{
            "device_id": "dev-1", "path": "/fixture/p.png", "mime_type": "image/png",
            "filename": "p.png", "size": 12, "tokens_estimated": 0,
        }],
        "outcome": "interrupted",
        "system_reminders": [reminder()],
    })
}

#[test]
fn assistant_and_tool_preserve_declarations_and_fractional_time_through_json_text() {
    // Use both sides of the text boundary used by durable JSON readers and writers (M-09, M-10).
    let original = vec![assistant(), tool()];
    let persisted = serde_json::to_string(&original).unwrap();
    let values: Vec<Value> = serde_json::from_str(&persisted).unwrap();
    let messages: Vec<_> = values
        .into_iter()
        .map(|value| decode_message(value).unwrap())
        .collect();
    let [Message::Assistant(reply), Message::Tool(result)] = messages.as_slice() else {
        panic!("expected the persisted assistant and tool roles");
    };
    assert_eq!(reply.timestamp.to_bits(), 1789456789.1234567_f64.to_bits());
    assert_eq!(reply.latency_ms.to_bits(), 123.45678901234567_f64.to_bits());
    assert_eq!(reply.usage.unwrap().completion_tokens, Some(0));
    assert_eq!(reply.usage.unwrap().total_tokens, None);
    assert!(!reply.tool_calls[0].side_effect);
    assert!(reply.tool_calls[1].side_effect);
    assert!(reply.tool_calls[1].argument_error == "invalid_json");
    assert!(matches!(
        reply.tool_calls[0].arguments["unsigned"],
        CoreValue::Unsigned(u64::MAX)
    ));
    assert_eq!(result.outcome, ToolStatus::Interrupted);
    assert!(result.is_error);
    assert_eq!(result.timestamp.to_bits(), 1789456789.7654321_f64.to_bits());
    assert_eq!(
        result.duration_ms.unwrap().to_bits(),
        15.123456789012345_f64.to_bits()
    );
    assert_eq!(result.attachments[0].tokens_estimated, Some(0));
    assert_eq!(reply.system_reminders[0].by, Some(ReminderSender::Parent));
    assert_eq!(result.system_reminders[0].by, Some(ReminderSender::Parent));
    let projected: Vec<_> = messages
        .iter()
        .map(|message| encode_message(message).unwrap())
        .collect();
    let rewritten = serde_json::to_string(&projected).unwrap();
    assert!(serde_json::from_str::<Vec<Value>>(&rewritten).unwrap() == original);
}

// @proves M-01
#[test]
fn supports_each_remaining_role_and_agent_declaration() {
    let messages = [
        Message::System(SystemMessage {
            source: "persona".into(),
            ..SystemMessage::default()
        }),
        Message::User(UserMessage {
            origin: UserOrigin::Agent {
                agent_id: "parent".into(),
                kind: AgentMessageKind::Followup,
            },
            attachments: vec![Attachment {
                uri: Some("file://dev-1/fixture/p.png".into()),
                device_id: "dev-1".into(),
                path: "/fixture/p.png".into(),
                ..Attachment::default()
            }],
            ..UserMessage::default()
        }),
        Message::SystemReminder(SystemReminder {
            kind: "fixture".into(),
            ..SystemReminder::default()
        }),
        Message::SummaryInfo(SummaryInfo {
            covered_until: Some(42),
            ..SummaryInfo::default()
        }),
    ];
    for (message, role) in
        messages
            .iter()
            .zip(["system", "user", "system-reminder", "summary-info"])
    {
        let value = encode_message(message).unwrap();
        assert_eq!(value["role"].as_str(), Some(role));
        assert!(decode_message(value).unwrap() == *message);
    }
    let encoded = encode_message(&messages[1]).unwrap();
    assert_eq!(encoded["origin"].as_str(), Some("agent"));
    assert_eq!(encoded["agent_id"].as_str(), Some("parent"));
    assert_eq!(encoded["kind"].as_str(), Some("followup"));
    assert!(encoded["attachments"][0].get("tokens_estimated").is_none());
    assert!(encode_message(&messages[2]).unwrap().get("by").is_none());
}

#[test]
fn retains_the_distinction_between_unknown_zero_and_measured_tool_duration() {
    for duration in [None, Some(0.0), Some(12.3456789012345)] {
        let mut wire = tool();
        wire["duration_ms"] = json!(duration);
        let message = decode_message(wire).unwrap();
        assert!(matches!(&message, Message::Tool(result) if result.duration_ms == duration));
        let encoded = encode_message(&message).unwrap();
        assert_eq!(encoded.get("duration_ms").and_then(Value::as_f64), duration);
        assert_eq!(encoded.get("duration_ms").is_some(), duration.is_some());
    }
}

// @proves M-01
#[test]
fn rejects_unknown_fields_invalid_types_and_missing_producer_declarations() {
    let mut private_continuation = assistant();
    private_continuation["continuation"] = json!({});
    let mut private_identity = assistant();
    private_identity["context_identity"] = json!(["fixture", "m", 2, 0]);
    let mut wrong_note = assistant();
    wrong_note["system_reminders"] = json!([tool()]);
    let mut wrong_capability = assistant();
    wrong_capability["tool_calls"][0]["side_effect"] = json!("false");
    let mut missing_capability = assistant();
    missing_capability["tool_calls"][0]
        .as_object_mut()
        .unwrap()
        .remove("side_effect");
    let mut bad_usage = assistant();
    bad_usage["usage"]["prompt_tokens"] = json!(true);
    let mut bad_timestamp = assistant();
    bad_timestamp["timestamp"] = json!("1789456789.1234567");
    let mut bad_duration = tool();
    bad_duration["duration_ms"] = json!(-1);
    let mut unknown_outcome = tool();
    unknown_outcome["outcome"] = json!("lost");
    let mut bad_attachment = tool();
    bad_attachment["attachments"][0]["size"] = json!(1.25);
    let mut wrong_origin = reminder();
    wrong_origin["payload"]["origin"] = json!({"process_id": "fixture"});
    let mut unknown_sender = reminder();
    unknown_sender["by"] = json!("other");
    let mut untrusted_key = tool();
    untrusted_key["private-fixture-key"] = json!("private-fixture-value");
    for value in [
        json!([]),
        json!({"role": "developer", "content": "fixture"}),
        json!({"role": "user", "content": "fixture", "timestamp": 0, "metadata": {}, "attachments": []}),
        json!({"role": "user", "content": "fixture", "timestamp": 0, "metadata": {}, "attachments": [], "origin": "agent", "kind": "notice"}),
        private_continuation,
        private_identity,
        wrong_note,
        wrong_capability,
        missing_capability,
        bad_usage,
        bad_timestamp,
        bad_duration,
        unknown_outcome,
        bad_attachment,
        wrong_origin,
        unknown_sender,
        untrusted_key,
    ] {
        let Err(error) = decode_message(value) else {
            panic!("invalid message passed decoding");
        };
        assert!(!error.to_string().contains("private-fixture"));
        assert!(!format!("{error:?}").contains("private-fixture"));
    }
}

// @scenario persistent-tool-call-identity@94d0c365cbe37d43
// @proves M-03 M-06
#[test]
// @scenario image-read-policy@9b520b2ee32e64a0
fn recovers_historical_tool_outcomes_and_attachment_references_without_reclassification() {
    for outcome in ["invalid_params", "unknown"] {
        let mut wire = tool();
        wire["outcome"] = json!(outcome);
        let message = decode_message(wire.clone()).unwrap();
        let Message::Tool(result) = &message else {
            panic!("expected a tool message");
        };
        assert_eq!(result.attachments[0].device_id, "dev-1");
        assert!(result.is_error);
        assert_eq!(encode_message(&message).unwrap(), wire);
    }
}

// @proves M-06
#[test]
fn rejects_in_band_media_in_attachment_references() {
    let mut wire = tool();
    wire["attachments"][0]["data"] = json!("eA==");
    assert!(decode_message(wire).is_err());
}

#[test]
fn accepts_declared_background_origin_and_checks_the_timing_group() {
    let mut wire = reminder();
    wire["kind"] = json!("background_process");
    wire["payload"]["origin"] = json!({
        "process_id": "fixture-process", "device_id": "", "call_id": "fixture-call",
        "outcome": "lost", "reason": "runtime_ended",
        "stable_device_id": "fixture-device", "runtime_instance_id": "fixture-runtime",
        "started_at": 100.5, "finished_at": 101.75, "duration_ms": 5.125,
    });
    let decoded = decode_message(wire.clone()).unwrap();
    // The producer measured duration independently of the two epoch times.
    assert!(encode_message(&decoded).unwrap() == wire);
    wire["payload"]["origin"]["started_at"] = Value::Null;
    assert!(decode_message(wire).is_err());
}

#[test]
fn refuses_non_finite_numbers_before_json_can_turn_them_into_null() {
    for number in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let direct = Message::Assistant(AssistantMessage {
            latency_ms: number,
            ..AssistantMessage::default()
        });
        assert!(encode_message(&direct).is_err());
        let nested = Message::Assistant(AssistantMessage {
            tool_calls: vec![ToolCall {
                id: "fixture-call".into(),
                name: "fixture.read".into(),
                arguments: [(
                    "nested".into(),
                    CoreValue::Array(vec![CoreValue::Float(number)]),
                )]
                .into_iter()
                .collect(),
                ..ToolCall::default()
            }],
            ..AssistantMessage::default()
        });
        let Err(error) = encode_message(&nested) else {
            panic!("non-finite tool argument passed encoding");
        };
        assert!(error.to_string().contains("arguments"));
    }
}

use pending_fixture_config::pending_config;

#[path = "support/pending_fixture_config.rs"]
mod pending_fixture_config;
