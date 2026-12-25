// @scenario summary-reading-guidance@593fe43b8eed207a
use std::num::NonZeroU64;

use anywhere_engine_core::{Message, ModelFailed, SummaryInfo, UserMessage};
use anywhere_engine_runtime::{
    execution::{ResponsesRunModel, RunModel},
    run_state::{EffectiveConfig, RunIdentity},
};

use anywhere_engine_runtime::message_codec::{decode_message, encode_message};

use super::{
    CHAT, Json, MESSAGES, Mock, ModelPolicy, Reply, Request, ResponsesClient, ResponsesTool, complete_anthropic,
    complete_chat, event, json,
};

const RESPONSES: &str = "openai-responses";
const GUIDANCE: &str = "These are memories of earlier events. Continue reading the later messages in order and use their updates to continue the work.";
const BODY: &str = "# Summary\nThe agent learned to <read> files & keep notes.";

fn config(mock: &Mock, protocol: &str) -> EffectiveConfig {
    EffectiveConfig {
        source_seq: NonZeroU64::MIN,
        value: json!({
            "model": {
                "provider": protocol, "base_url": mock.base, "name": "fixture-model",
                "max_retries": 0, "timeout_s": 10, "output_idle_timeout_s": 10,
            },
        })
        .as_object()
        .unwrap()
        .clone()
        .into(),
    }
}

fn declare_tools(_: &EffectiveConfig) -> Result<Vec<ResponsesTool>, ModelFailed> {
    Ok(Vec::new())
}

fn run() -> RunIdentity {
    RunIdentity {
        product_id: "fixture".to_owned(),
        session_id: "summary-session".into(),
        agent_id: "main".into(),
        run_id: "summary-run".into(),
    }
}

fn fixture(protocol: &str) -> Mock {
    let reply = match protocol {
        CHAT => complete_chat(),
        RESPONSES => event(
            "response.completed",
            json!({"response":{"status":"completed","output":[{
                "type":"message", "role":"assistant", "status":"completed",
                "content":[{"type":"output_text","text":"继续"}]
            }]}}),
        ),
        MESSAGES => complete_anthropic(),
        _ => panic!("unknown fixture protocol {protocol}"),
    };
    Mock::start(vec![Reply::sse(reply, "Content-Type: text/event-stream\r\n")])
}

fn context(covered_until: Option<u64>) -> [Message; 2] {
    [
        Message::SummaryInfo(SummaryInfo {
            content: BODY.into(),
            covered_until,
            ..SummaryInfo::default()
        }),
        Message::User(UserMessage {
            content: "Continue after the summary".into(),
            ..UserMessage::default()
        }),
    ]
}

fn text_of(content: &Json) -> String {
    if let Some(text) = content.as_str() {
        return text.to_owned();
    }
    content
        .as_array()
        .map(|blocks| {
            blocks
                .iter()
                .filter(|block| block["type"] == "text" || block.get("text").is_some())
                .map(|block| block["text"].as_str().unwrap_or_default())
                .collect::<String>()
        })
        .unwrap_or_default()
}

fn user_items(request: &Request, protocol: &str) -> Vec<String> {
    let entries = match protocol {
        MESSAGES => request.body["messages"].as_array().unwrap().clone(),
        CHAT => request.body["messages"].as_array().unwrap().clone(),
        RESPONSES => request.body["input"].as_array().unwrap().clone(),
        _ => panic!("unknown fixture protocol {protocol}"),
    };
    entries
        .iter()
        .filter(|entry| entry["role"] == "user")
        .map(|entry| text_of(&entry["content"]))
        .collect()
}

async fn assert_summary_wire(protocol: &str, covered: bool) {
    let mock = fixture(protocol);
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
    let model = ResponsesRunModel::new(&policy, "fixture-product", None, declare_tools);
    let context = context(covered.then_some(42));
    model
        .call(&run(), &config(&mock, protocol), &context, None)
        .await
        .outcome
        .unwrap();
    let requests = mock.requests();
    assert_eq!(requests.len(), 1, "{protocol}: one request");
    let items = user_items(&requests[0], protocol);
    let [summary, followup] = items.as_slice() else {
        panic!("{protocol}: expected the summary envelope and the later message, got {items:?}")
    };
    assert!(summary.starts_with("<summary-info"), "{protocol}");
    let attributes = if covered {
        "<summary-info covered_until=\"42\" generated_at=\"unknown\">"
    } else {
        "<summary-info generated_at=\"unknown\">"
    };
    assert!(
        summary.starts_with(attributes),
        "{protocol}: envelope {summary:?} must open with {attributes}"
    );
    let rest = summary.strip_prefix(attributes).unwrap();
    assert!(
        rest.starts_with(GUIDANCE),
        "{protocol}: the fixed guidance must lead the summary body"
    );
    let body = rest.strip_prefix(GUIDANCE).unwrap();
    assert!(
        body.starts_with("\n\n"),
        "{protocol}: guidance and chapters separated by a blank line"
    );
    assert!(
        body.contains("&lt;read&gt; files &amp; keep notes"),
        "{protocol}: XML structure characters in the chapter body stay escaped"
    );
    assert_eq!(
        body.matches("<summary-info").count(),
        0,
        "{protocol}: no nested summary-info tags from the chapter body"
    );
    assert_eq!(summary.matches(GUIDANCE).count(), 1, "{protocol}");
    assert!(
        followup.contains("Continue after the summary"),
        "{protocol}: later messages still follow the summary"
    );
}

#[tokio::test]
async fn all_three_protocols_lead_each_summary_with_one_fixed_guidance() {
    for protocol in [CHAT, RESPONSES, MESSAGES] {
        assert_summary_wire(protocol, true).await;
        assert_summary_wire(protocol, false).await;
    }
}

#[tokio::test]
async fn repeated_projection_never_accumulates_guidance_into_stored_content() {
    let reply = event(
        "response.completed",
        json!({"response":{"status":"completed","output":[{
            "type":"message", "role":"assistant", "status":"completed",
            "content":[{"type":"output_text","text":"继续"}]
        }]}}),
    );
    let mock = Mock::start(vec![
        Reply::sse(reply.clone(), "Content-Type: text/event-stream\r\n"),
        Reply::sse(reply, "Content-Type: text/event-stream\r\n"),
    ]);
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
    let model = ResponsesRunModel::new(&policy, "fixture-product", None, declare_tools);
    let mut context = context(Some(42));
    for _ in 0..2 {
        model
            .call(&run(), &config(&mock, RESPONSES), &context, None)
            .await
            .outcome
            .unwrap();
    }
    let requests = mock.requests();
    assert_eq!(requests.len(), 2);
    for request in &requests {
        let items = user_items(request, RESPONSES);
        assert_eq!(
            items[0].matches(GUIDANCE).count(),
            1,
            "a second projection of the same stored summary still carries exactly one guidance"
        );
    }
    // The persisted message itself never learns the guidance: the codec round
    // trip keeps the chapter body verbatim, so only the projection adds it.
    let Message::SummaryInfo(summary) = &mut context[0] else {
        panic!("fixture context");
    };
    assert_eq!(summary.content, BODY);
    let wire = encode_message(&context[0]).unwrap();
    assert!(!wire.to_string().contains(GUIDANCE));
    let decoded = decode_message(wire).unwrap();
    let Message::SummaryInfo(decoded) = decoded else {
        panic!("codec round trip keeps the summary role");
    };
    assert_eq!(decoded.content, BODY);
}
