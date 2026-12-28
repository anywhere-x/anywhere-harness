use anywhere_engine_runtime::execution::DispatchFence;
use anywhere_engine_store::store::ToolState;

use super::*;

const KEY: &str = "skill-sync:fixture";

fn synced() -> Value {
    json!({"device":"fixture-device", "version":"v1", "path":"/assets/fixture/first"})
}

#[derive(Default)]
struct Model(AtomicUsize);

impl RunModel for Model {
    type Forwarding = ();

    fn call<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectiveConfig,
        context: &'a [Message],
        _: Option<()>,
    ) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            let mut reply = AssistantMessage::default();
            match (self.0.fetch_add(1, Ordering::SeqCst), context.last().unwrap()) {
                (0, _) => {
                    assert_initial_environment(context);
                    reply.tool_calls.push(tool_call("first"));
                }
                (1, Message::Tool(result)) if result.content == "synced" => {
                    reply.tool_calls.push(tool_call("second"));
                }
                (2, Message::Tool(result)) if result.content == "reused" => {
                    reply.content = "done".into();
                }
                _ => panic!("unexpected committed model context"),
            }
            reply.finished_reason = if reply.tool_calls.is_empty() { "stop" } else { "tool_calls" }.into();
            ModelExchange {
                outcome: Ok(reply), retries: Vec::new(), forwarding: None,
                timing: None, transport: None,
            }
        })
    }
}

fn tool_call(id: &str) -> ToolCall {
    ToolCall { id: id.into(), name: "Skill".into(), ..ToolCall::default() }
}

struct Tool;

impl RunTools for Tool {
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async { Ok(allow_fixture()) })
    }

    fn execute<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall) -> PortFuture<'a, ToolCompletion> {
        panic!("tool dispatch must include the committed state")
    }

    fn execute_fenced_with_tool_state<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        call: &'a ToolCall,
        _: &'a DispatchFence<'a>,
        state: &'a ToolState,
    ) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move {
            if call.id == "first" {
                assert!(!state.contains_key(KEY));
                assert_eq!(state.len(), 1);
                let environment = &state["environment"];
                assert_eq!((environment.updated_run.as_str(), environment.updated_step), ("r-original", 0));
                // CF-19: the identity is the display name form, never `provider/name`.
                assert_eq!(environment.value["model"]["identity"], "fixture");
                return ToolCompletion::WithToolState {
                    result: ToolMessage::new(call, "synced", ToolStatus::Completed),
                    tool_state_update: Map::from_iter([(KEY.into(), synced())]),
                };
            }
            assert_eq!(call.id, "second");
            let entry = state.get(KEY).unwrap();
            assert_eq!(entry.value, synced());
            assert_eq!((&*entry.updated_run, entry.updated_step), ("r-original", 1));
            ToolCompletion::Result(ToolMessage::new(call, "reused", ToolStatus::Completed))
        })
    }
}

// @proves TS-09 TS-10 V-19 R-06
#[tokio::test]
async fn confirmed_tool_state_reaches_the_next_dispatch_without_reloading_the_run() {
    let fixture = Fixture::start(&json!({"model":{"name":"fixture"}})).await;
    let store = ProbeStore::new(&fixture);
    let model = Model::default();
    let outcome = tokio::time::timeout(
        LIMIT,
        advance(&store, fixture.target(), &model, &Tool, pending()),
    ).await.unwrap().unwrap();
    assert!(matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
    assert_eq!(model.0.load(Ordering::SeqCst), 3);
    assert_eq!(store.snapshots.load(Ordering::SeqCst), 1);
    assert_eq!(store.reloads.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.column("SELECT count(*) FROM view_tool_state WHERE key = 'skill-sync:fixture'"), 1);
    assert_eq!(fixture.column("SELECT count(*) FROM view_tool_state WHERE key = 'environment' AND updated_run = 'r-original' AND updated_step = 0"), 1);
    assert_eq!(fixture.column("SELECT count(*) FROM view_tool_state"), 2);
    assert_eq!(fixture.column("SELECT count(*) FROM journal WHERE type = 'tool.ended'"), 2);
}
