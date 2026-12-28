// @scenario system-prompt-assembly@325fac7dfde55ed7
use std::{num::NonZeroU64, sync::OnceLock};

use anywhere_engine_core::ModelFailed;
use anywhere_engine_runtime::{
    execution::{ResponsesRunModel, RunModel},
    run_state::{EffectiveConfig, RunIdentity},
};

use super::{
    CHAT, Json, MESSAGES, Message, Mock, ModelPolicy, Reply, Request, ResponsesClient,
    ResponsesTool, UserMessage, complete_anthropic, complete_chat, event, json,
};

const RESPONSES: &str = "openai-responses";
const PERSONA: &str = "Fixture persona for this model request.";
const PARENT_RULES: &str = "# Main agent";
const CHILD_RULES: &str = "# Subagent";
const SKILLS: &str = "<available-skills tool=\"Skill\">";
const DEFINITIONS: &str = "<available-subagents>";
const IDENTITY: &str = "# Current identity";

fn config(mock: &Mock, protocol: &str, persona: Option<&str>) -> EffectiveConfig {
    let mut value = json!({
        "model": {
            "provider": protocol, "base_url": mock.base, "name": "fixture-model",
            "max_retries": 0, "timeout_s": 10, "output_idle_timeout_s": 10,
        },
        "skills": [{
            "name": "browser-guide", "description": "Use <browser> & say \"hello\".",
            "device": "local", "path": "/skills/browser-guide",
        }],
        "subagents": [{
            "name": "explore", "label": "<path> \"quoted\" 'single'",
            "description": "Inspect <files> & keep \"notes\".", "model_policy": "automatic"
        }, {
            "name": "writer", "description": "Draft",
            "model_policy": { "model_id": "draft&review", "thinking_level": "high" }
        }, {
            "name": "reviewer", "description": "Review", "model_policy": "inheritFixed"
        }],
    });
    let config = value.as_object_mut().unwrap();
    if let Some(persona) = persona {
        config.insert("system_prompt".into(), Json::from(persona));
    }
    EffectiveConfig {
        source_seq: NonZeroU64::MIN,
        value: std::mem::take(config).into(),
    }
}

fn declare_tools(_: &EffectiveConfig) -> Result<Vec<ResponsesTool>, ModelFailed> {
    Ok(Vec::new())
}

fn run(agent_id: &str) -> RunIdentity {
    RunIdentity {
        product_id: "fixture".to_owned(),
        session_id: "prompt-session".into(),
        agent_id: agent_id.into(),
        run_id: "prompt-run".into(),
    }
}

fn fixture(protocol: &str) -> Mock {
    let reply = match protocol {
        CHAT => complete_chat(),
        RESPONSES => event(
            "response.completed",
            json!({"response":{"status":"completed","output":[{
                "type":"message", "role":"assistant", "status":"completed",
                "content":[{"type":"output_text","text":"完成"}]
            }]}}),
        ),
        MESSAGES => complete_anthropic(),
        _ => panic!("unknown fixture protocol {protocol}"),
    };
    Mock::start(vec![Reply::sse(reply, "Content-Type: text/event-stream\r\n")])
}

fn user_context() -> [Message; 1] {
    [Message::User(UserMessage {
        content: "Wire prompt fixture input".into(),
        ..Default::default()
    })]
}

fn system_slot(request: &Request, protocol: &str) -> String {
    let endpoint = match protocol {
        CHAT => "/gateway/v1/chat/completions",
        RESPONSES => "/gateway/v1/responses",
        MESSAGES => "/gateway/v1/messages",
        _ => panic!("unknown fixture protocol {protocol}"),
    };
    assert_eq!(request.line, format!("POST {endpoint} HTTP/1.1\r\n"));
    if protocol == MESSAGES {
        return request.body["system"].as_str().unwrap_or_default().to_owned();
    }
    let key = if protocol == CHAT { "messages" } else { "input" };
    let items = request.body[key].as_array().unwrap();
    let sections: Vec<_> = items
        .iter()
        .take_while(|item| item["role"] == "system")
        .map(|item| item["content"].as_str().unwrap())
        .collect();
    assert_eq!(items[sections.len()]["role"], "user", "{protocol}");
    assert!(items[sections.len()..].iter().all(|item| item["role"] != "system"));
    sections.join("\n\n")
}

fn assert_order(text: &str, fragments: &[&str], protocol: &str) {
    let mut tail = text;
    for fragment in fragments {
        let Some((_, after)) = tail.split_once(fragment) else {
            panic!("{protocol}: missing or out-of-order prompt fragment {fragment:?}\nsystem slot: {text}");
        };
        tail = after;
    }
}

/// CF-22: the identity chapter closes the system slot and names this agent.
fn assert_identity(text: &str, agent_id: &str, protocol: &str) {
    let chapter = text
        .split_once(IDENTITY)
        .map(|(_, chapter)| chapter)
        .unwrap_or_else(|| panic!("{protocol}: missing identity chapter\nsystem slot: {text}"));
    assert_eq!(
        chapter,
        format!(
            "\n\nThis run belongs to session \"prompt-session\" and agent \"{agent_id}\". \
             Quote these exact identifiers when a tool, report or stored record asks for the session or agent ID.\n"
        ),
        "{protocol}: preserve the plain identity chapter byte for byte",
    );
}

#[tokio::test]
async fn identity_prompt_round_trips_special_identifiers() {
    let mut identity = run(r#"ops&qa </system> "review" 'team' a\b"#);
    identity.session_id = "会话 <review> &lt; \u{2028} and agent \"west\"".into();
    for protocol in [CHAT, RESPONSES, MESSAGES] {
        let mock = fixture(protocol);
        let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
        let model = ResponsesRunModel::new(&policy, "fixture-product", None, declare_tools);
        model
            .call(&identity, &config(&mock, protocol, None), &user_context(), None)
            .await
            .outcome
            .unwrap();
        let [request]: [Request; 1] = mock.requests().try_into().ok().unwrap();
        let text = system_slot(&request, protocol);
        let (_, chapter) = text.split_once(IDENTITY).unwrap();
        let line = chapter.lines().nth(2).unwrap();
        let suffix = line.strip_prefix("This run belongs to session ").unwrap();
        let mut session_text = serde_json::Deserializer::from_str(suffix).into_iter::<String>();
        assert_eq!(session_text.next().unwrap().unwrap(), identity.session_id, "{protocol}");
        let suffix = &suffix[session_text.byte_offset()..];
        let suffix = suffix.strip_prefix(" and agent ").unwrap();
        let mut agent_text = serde_json::Deserializer::from_str(suffix).into_iter::<String>();
        assert_eq!(agent_text.next().unwrap().unwrap(), identity.agent_id, "{protocol}");
        assert!(suffix[agent_text.byte_offset()..].starts_with(". "), "{protocol}");
        assert!(!chapter.contains(['<', '>', '\u{2028}']), "{protocol}");
    }
}

fn persona_block(persona: &str) -> String {
    format!("<\\user-defined-system-prompt>\n{persona}\n<\\/user-defined-system-prompt>")
}

fn assert_engine_rules(text: &str, audience: &str, protocol: &str) {
    let rules = text.split_once("<\\user-defined-system-prompt>").unwrap().0;
    for fact in [
        audience, "<user>", "<tool-result>", "<system-reminder>", "<summary-info>",
        "context_compacted", "background_process", "WaitMailbox", "skipped", "timed_out",
        "message body", "next step", "file://<device-id>/absolute/path",
        "[HTTP MCP]", "STDIO MCP", "$device_id", "files and environment",
    ] {
        assert!(rules.contains(fact), "{protocol}: engine guidance is missing {fact}");
    }
    assert!(
        rules.contains("such as `sleep`"),
        "{protocol}: engine guidance is missing the no-filler-wait rule"
    );
    assert!(
        rules.contains("mid_run=\"true\"") && rules.contains("Acknowledge it first"),
        "{protocol}: engine guidance is missing the mid-run acknowledgement rule"
    );
    // CF-22 / BL-13: the engine states on its own that any inbox message ends
    // the wait, so the model never reads `resolved` as "the awaited source
    // replied" while the product persona says nothing about it.
    assert!(
        rules.contains("whether or not it is the one you were waiting for")
            && rules.contains("`resolved` does not mean the awaited source has replied"),
        "{protocol}: engine guidance is missing the resolved-does-not-mean-replied rule"
    );
    for retired in ["ChangeWorkspace", "ChangeDirectory", "SwitchWorkspace", "SwitchDevice"] {
        assert!(!rules.contains(retired), "{protocol}: engine guidance still advertises {retired}");
    }
    for internal in ["journal", "step boundary", "sandbox policy", "starts or reuses the process"] {
        assert!(!rules.contains(internal), "{protocol}: unexpected internal detail: {internal}");
    }
    assert!(rules.len() < 4_000, "{protocol}: keep the static engine guidance concise");
}

async fn main_prompt(protocol: &str) {
    let mock = fixture(protocol);
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
    let model = ResponsesRunModel::new(&policy, "fixture-product", None, declare_tools);
    let mut context = user_context().to_vec();
    for kind in ["subagent_message", "subagent_result"] {
        context.push(anywhere_engine_runtime::message_codec::decode_message(json!({
            "role":"system-reminder","kind":kind,"title":"Review \"tests\"",
            "content":"Verified <fixture>","timestamp":0.0,"metadata":{},
            "payload":{"origin":{"agent_id":"c-fixture"}},
        })).unwrap());
    }
    model
        .call(
            &run("custom-primary-id"),
            &config(&mock, protocol, Some(PERSONA)),
            &context,
            None,
        )
        .await
        .outcome
        .unwrap();
    let [request]: [Request; 1] = mock.requests().try_into().ok().unwrap();
    let text = system_slot(&request, protocol);
    let messages = &request.body[if protocol == RESPONSES { "input" } else { "messages" }];
    for kind in ["subagent_message", "subagent_result"] {
        assert!(text.contains(&format!(r#"kind="{kind}""#)), "{protocol}: missing {kind} guidance");
        let expected = format!(
            r#"<system-reminder kind="{kind}" title="Review &quot;tests&quot;" agent_id="c-fixture" occurred_at="unknown">Verified &lt;fixture&gt;</system-reminder>"#
        );
        assert!(messages.as_array().unwrap().iter().any(|message|
            message["role"] == "user" && message["content"] == expected
        ), "{protocol}: missing {kind} and its source on the wire");
    }
    assert_engine_rules(&text, PARENT_RULES, protocol);
    assert!(text.contains("SendParentMessage"), "{protocol}: main agent cannot recognize progress reports");
    assert!(
        !text.contains(CHILD_RULES),
        "{protocol}: child rules in a main-agent request"
    );
    assert_order(
        &text,
        &[
            PARENT_RULES,
            &persona_block(PERSONA),
            SKILLS,
            r#"<skill name="browser-guide">Use &lt;browser&gt; &amp; say "hello".</skill>"#,
            "</available-skills>",
            DEFINITIONS,
            r#"<subagent name="explore" label="&lt;path&gt; &quot;quoted&quot; 'single'" model-selection="automatic">Inspect &lt;files&gt; &amp; keep "notes".</subagent>"#,
            r#"<subagent name="writer" label="writer" model-selection="fixed" model-id="draft&amp;review" thinking-level="high">Draft</subagent>"#,
            r#"<subagent name="reviewer" label="reviewer" model-selection="inheritFixed">Review</subagent>"#,
            "</available-subagents>",
            IDENTITY,
        ],
        protocol,
    );
    assert_identity(&text, "custom-primary-id", protocol);
}

async fn child_prompt(protocol: &str, persona: Option<&str>) {
    let mock = fixture(protocol);
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
    let role = OnceLock::from(false);
    let model = ResponsesRunModel::new(&policy, "fixture-product", None, declare_tools)
        .with_agent_role(&role);
    model
        .call(
            &run("main"),
            &config(&mock, protocol, persona),
            &user_context(),
            None,
        )
        .await
        .outcome
        .unwrap();
    let [request]: [Request; 1] = mock.requests().try_into().ok().unwrap();
    let text = system_slot(&request, protocol);
    assert!(text.contains("SendParentMessage"),
        "{protocol}: missing guidance for mid-task updates");
    // BL-15: the tool has no wake argument and the producer always sets the
    // flag, so the child rules state that a report wakes an idle parent and no
    // longer tell the model to set `wake` itself.
    assert!(
        text.contains("A report wakes an idle parent") && !text.contains("wake: true"),
        "{protocol}: child guidance must declare that a report wakes an idle parent"
    );
    for kind in ["subagent_message", "subagent_result"] {
        assert!(!text.contains(kind), "{protocol}: recipient-only label in child guidance: {kind}");
    }
    assert_engine_rules(&text, CHILD_RULES, protocol);
    assert!(
        !text.contains(PARENT_RULES),
        "{protocol}: main-agent rules in a child request"
    );
    assert!(
        !text.contains(DEFINITIONS) && !text.contains("Inspect &lt;files&gt;"),
        "{protocol}: product definitions in a child request"
    );
    assert_order(
        &text,
        &[
            CHILD_RULES,
            &persona_block(""),
            SKILLS,
            r#"<skill name="browser-guide">Use &lt;browser&gt; &amp; say "hello".</skill>"#,
            "</available-skills>",
            IDENTITY,
        ],
        protocol,
    );
    assert_identity(&text, "main", protocol);
}

// @proves CF-22
#[tokio::test]
async fn openai_chat_child_prompt() {
    child_prompt(CHAT, None).await;
}

// @proves CF-22
#[tokio::test]
async fn openai_responses_child_prompt() {
    child_prompt(RESPONSES, Some("")).await;
}

// @proves CF-22
#[tokio::test]
async fn anthropic_child_prompt() {
    child_prompt(MESSAGES, None).await;
}

// @proves CF-22
#[tokio::test]
async fn openai_chat_main_prompt() {
    main_prompt(CHAT).await;
}

// @proves CF-22
#[tokio::test]
async fn openai_responses_main_prompt() {
    main_prompt(RESPONSES).await;
}

// @proves CF-22
#[tokio::test]
async fn anthropic_main_prompt() {
    main_prompt(MESSAGES).await;
}
