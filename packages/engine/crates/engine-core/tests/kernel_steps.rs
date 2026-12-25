//! Kernel-side checks for kernel-edge-steps, tool-result-order and takeover-step-boundary.
//! The Runtime's persistence, wake scheduler and provider protocols need their own end-to-end evidence.
//! @proves K-05 K-10 K-11 K-12 K-13 K-14 K-15 K-16 K-17 K-18 M-03 M-04 M-05
//! @scenario takeover-gap-table@cdc7dec2e32fce10

use anywhere_engine_core::{
    AssistantMessage, ContextUpdate, HardLimit, Hooks, INTERRUPTED_TOOL_TEXT, Message, ModelFailed,
    ModelPort, PortError, PortFuture, PreStepAction, PreparedTool, RunOutcome, StepEntry,
    StepEvent, Stop, StopDecision, ToolCall, ToolMessage, ToolOutcome, ToolPort, ToolStatus, Usage,
    UserMessage, reorder_tool_results, run_steps,
};
use std::collections::{HashMap, VecDeque};
use std::future::{Future, pending, poll_fn};
use std::io;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

#[derive(Clone, Default)]
struct Trace(Arc<Mutex<Vec<String>>>);

impl Trace {
    fn push(&self, event: impl Into<String>) {
        self.0.lock().unwrap().push(event.into());
    }

    fn assert(&self, expected: &[&str]) {
        assert_eq!(*self.0.lock().unwrap(), expected);
    }
}

#[derive(Clone, Default)]
struct Signal(Arc<Mutex<(bool, Option<Waker>)>>);

impl Signal {
    fn release(&self) {
        let waker = {
            let mut state = self.0.lock().unwrap();
            state.0 = true;
            state.1.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    async fn wait(&self) {
        poll_fn(|cx| {
            let mut state = self.0.lock().unwrap();
            if state.0 {
                Poll::Ready(())
            } else {
                state.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
}

fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

fn run_ready<F: Future + Send>(future: F) -> F::Output {
    match poll_once(pin!(future)) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("fixture unexpectedly blocked"),
    }
}

struct Model {
    trace: Trace,
    replies: Mutex<VecDeque<Result<AssistantMessage, PortError>>>,
    contexts: Mutex<Vec<Vec<Message>>>,
    ordered_ids: Mutex<Vec<Vec<String>>>,
}

impl Model {
    fn new(trace: &Trace, replies: Vec<AssistantMessage>) -> Self {
        Self {
            trace: trace.clone(),
            replies: Mutex::new(replies.into_iter().map(Ok).collect()),
            contexts: Mutex::default(),
            ordered_ids: Mutex::default(),
        }
    }
}

impl ModelPort for Model {
    fn call<'a>(
        &'a self,
        messages: &'a [Message],
    ) -> PortFuture<'a, Result<AssistantMessage, PortError>> {
        Box::pin(async move {
            self.trace.push("model");
            self.contexts.lock().unwrap().push(messages.to_vec());
            // Exercise the common projection at the model port boundary.
            self.ordered_ids
                .lock()
                .unwrap()
                .push(tool_ids(reorder_tool_results(messages)));
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected model call")
        })
    }
}

struct Tools {
    trace: Trace,
    wait: HashMap<&'static str, Signal>,
    suspend: &'static [&'static str],
    fail: Option<&'static str>,
    conflicts: &'static [(&'static str, &'static str)],
}

impl Tools {
    fn new(trace: &Trace) -> Self {
        Self {
            trace: trace.clone(),
            wait: HashMap::new(),
            suspend: &[],
            fail: None,
            conflicts: &[],
        }
    }
}

impl ToolPort for Tools {
    fn conflicts(&self, earlier: &ToolCall, later: &ToolCall) -> bool {
        self.conflicts.contains(&(earlier.id.as_str(), later.id.as_str()))
    }

    fn execute<'a>(&'a self, call: &'a ToolCall) -> PortFuture<'a, Result<ToolOutcome, PortError>> {
        Box::pin(async move {
            self.trace.push(format!("dispatch:{}", call.id));
            if let Some(signal) = self.wait.get(call.id.as_str()) {
                signal.wait().await;
            }
            if self.fail == Some(call.id.as_str()) {
                return Err(io::Error::other("tool port failure").into());
            }
            if self.suspend.contains(&call.id.as_str()) {
                self.trace.push(format!("suspend:{}", call.id));
                return Ok(ToolOutcome::Suspended);
            }
            self.trace.push(format!("settled:{}", call.id));
            Ok(ToolOutcome::Settled(ToolMessage::new(
                call,
                &call.name,
                ToolStatus::Completed,
            )))
        })
    }
}

struct TestHooks {
    trace: Trace,
    actions: VecDeque<PreStepAction>,
    compact: Option<ContextUpdate>,
    inbox: Vec<Message>,
    stops: VecDeque<Result<StopDecision, PortError>>,
    hard_limit: Option<HardLimit>,
    prepared: Option<Vec<PreparedTool>>,
    hold_started: Option<Signal>,
    hold_ended: Option<Signal>,
    fail_event: Option<StepEvent>,
}

impl TestHooks {
    fn new(trace: &Trace) -> Self {
        Self {
            trace: trace.clone(),
            actions: VecDeque::new(),
            compact: None,
            inbox: Vec::new(),
            stops: VecDeque::new(),
            hard_limit: None,
            prepared: None,
            hold_started: None,
            hold_ended: None,
            fail_event: None,
        }
    }
}

impl Hooks for TestHooks {
    fn pre_step(&mut self, _: &[Message]) -> PortFuture<'_, Result<PreStepAction, PortError>> {
        self.trace.push("pre_step");
        Box::pin(async move { Ok(self.actions.pop_front().unwrap_or(PreStepAction::Normal)) })
    }

    fn compact(&mut self, _: &[Message]) -> PortFuture<'_, Result<ContextUpdate, PortError>> {
        Box::pin(async move {
            self.trace.push("compact");
            Ok(self.compact.take().expect("unexpected compaction"))
        })
    }

    fn before_model(&mut self, _: &[Message]) -> PortFuture<'_, Result<ContextUpdate, PortError>> {
        Box::pin(async move {
            self.trace.push("before_model");
            Ok(ContextUpdate::Append(std::mem::take(&mut self.inbox)))
        })
    }

    fn before_tool_batch<'a>(
        &'a mut self,
        calls: &'a [ToolCall],
    ) -> PortFuture<'a, Result<Vec<PreparedTool>, PortError>> {
        Box::pin(async move {
            self.trace.push("before_tool_batch");
            Ok(self
                .prepared
                .take()
                .unwrap_or_else(|| calls.iter().cloned().map(PreparedTool::Execute).collect()))
        })
    }

    fn stop_before<'a>(
        &'a mut self,
        stop: &'a Stop,
        _: &'a [Message],
    ) -> PortFuture<'a, Result<StopDecision, PortError>> {
        Box::pin(async move {
            self.trace.push(format!("stop_before:{}", stop.reason));
            self.stops.pop_front().unwrap_or(Ok(StopDecision::End))
        })
    }

    fn hard_limit(&mut self) -> PortFuture<'_, Result<Option<HardLimit>, PortError>> {
        Box::pin(async move { Ok(self.hard_limit) })
    }

    fn record<'a>(
        &'a mut self,
        event: StepEvent,
        _: &'a [Message],
    ) -> PortFuture<'a, Result<ContextUpdate, PortError>> {
        Box::pin(async move {
            let (name, hold) = match event {
                StepEvent::Started => ("started", &self.hold_started),
                StepEvent::Ended => ("ended", &self.hold_ended),
            };
            if let Some(signal) = hold {
                self.trace.push(format!("recording:{name}"));
                signal.wait().await;
            }
            if self.fail_event == Some(event) {
                return Err(io::Error::other("original record failure").into());
            }
            self.trace.push(name);
            Ok(ContextUpdate::Unchanged)
        })
    }
}

fn declared_call(id: &str, side_effect: bool) -> ToolCall {
    ToolCall {
        id: id.into(),
        name: "same label".into(),
        side_effect,
        ..ToolCall::default()
    }
}

fn assistant(content: &str, tool_calls: Vec<ToolCall>) -> AssistantMessage {
    AssistantMessage {
        content: content.into(),
        tool_calls,
        ..AssistantMessage::default()
    }
}

fn user(content: &str) -> Message {
    Message::User(UserMessage {
        content: content.into(),
        ..UserMessage::default()
    })
}

fn tool_ids<'a>(ctx: impl IntoIterator<Item = &'a Message>) -> Vec<String> {
    ctx.into_iter()
        .filter_map(|message| match message {
            Message::Tool(tool) => Some(tool.tool_call_id.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn record_is_awaited_on_both_boundaries_and_compaction_returns_to_pre_step() {
    let trace = Trace::default();
    let model = Model::new(&trace, vec![assistant("done", vec![])]);
    let tools = Tools::new(&trace);
    let mut hooks = TestHooks::new(&trace);
    let started = Signal::default();
    let ended = Signal::default();
    hooks.hold_started = Some(started.clone());
    hooks.hold_ended = Some(ended.clone());
    hooks.actions.push_back(PreStepAction::Compact);
    hooks.compact = Some(ContextUpdate::Replace {
        context: vec![user("retained")],
        added: vec![],
    });
    let input = user("arrives at boundary");
    hooks.inbox.push(input.clone());
    let mut ctx = vec![user("compacted away"), user("retained")];
    let mut run = pin!(run_steps(
        &mut ctx,
        StepEntry::Fresh,
        &model,
        &tools,
        &mut hooks,
        pending()
    ));
    assert!(poll_once(run.as_mut()).is_pending());
    trace.assert(&[
        "pre_step",
        "compact",
        "pre_step",
        "before_model",
        "recording:started",
    ]);
    started.release();
    assert!(poll_once(run.as_mut()).is_pending());
    assert_eq!(
        model.contexts.lock().unwrap()[0],
        vec![user("retained"), input.clone()]
    );
    trace.assert(&[
        "pre_step",
        "compact",
        "pre_step",
        "before_model",
        "recording:started",
        "started",
        "model",
        "stop_before:model_completed",
        "recording:ended",
    ]);
    ended.release();
    let Poll::Ready(result) = poll_once(run.as_mut()) else {
        panic!("step did not end")
    };
    assert!(matches!(result.outcome, RunOutcome::Completed { .. }));
    assert_eq!(
        result.context,
        vec![input, Message::Assistant(assistant("done", vec![]))]
    );
}

// @scenario kernel-edge-steps@e0eae49468930634
#[test]
fn only_explicit_veto_continues_and_inbox_is_read_at_the_next_normal_boundary() {
    for veto in [false, true] {
        let trace = Trace::default();
        let late_message = user("arrived during final answer");
        let model_ready = Signal::default();
        let inbox = Mutex::new(Vec::new());

        struct InboxHooks<'a> {
            hooks: TestHooks,
            inbox: &'a Mutex<Vec<Message>>,
        }
        impl Hooks for InboxHooks<'_> {
            fn pre_step<'a>(
                &'a mut self,
                ctx: &'a [Message],
            ) -> PortFuture<'a, Result<PreStepAction, PortError>> {
                self.hooks.pre_step(ctx)
            }
            fn compact<'a>(
                &'a mut self,
                ctx: &'a [Message],
            ) -> PortFuture<'a, Result<ContextUpdate, PortError>> {
                self.hooks.compact(ctx)
            }
            fn before_model(
                &mut self,
                _: &[Message],
            ) -> PortFuture<'_, Result<ContextUpdate, PortError>> {
                Box::pin(async move {
                    self.hooks.trace.push("before_model");
                    Ok(ContextUpdate::Append(std::mem::take(
                        &mut *self.inbox.lock().unwrap(),
                    )))
                })
            }
            fn before_tool_batch<'a>(
                &'a mut self,
                calls: &'a [ToolCall],
            ) -> PortFuture<'a, Result<Vec<PreparedTool>, PortError>> {
                self.hooks.before_tool_batch(calls)
            }
            fn stop_before<'a>(
                &'a mut self,
                stop: &'a Stop,
                ctx: &'a [Message],
            ) -> PortFuture<'a, Result<StopDecision, PortError>> {
                self.hooks.stop_before(stop, ctx)
            }
            fn hard_limit(&mut self) -> PortFuture<'_, Result<Option<HardLimit>, PortError>> {
                self.hooks.hard_limit()
            }
            fn record<'a>(
                &'a mut self,
                event: StepEvent,
                ctx: &'a [Message],
            ) -> PortFuture<'a, Result<ContextUpdate, PortError>> {
                self.hooks.record(event, ctx)
            }
        }
        struct WaitingModel<'a> {
            model: Model,
            ready: &'a Signal,
        }
        impl ModelPort for WaitingModel<'_> {
            fn call<'a>(
                &'a self,
                ctx: &'a [Message],
            ) -> PortFuture<'a, Result<AssistantMessage, PortError>> {
                Box::pin(async move {
                    self.ready.wait().await;
                    self.model.call(ctx).await
                })
            }
        }

        let model = WaitingModel {
            model: Model::new(
                &trace,
                vec![assistant("first", vec![]), assistant("second", vec![])],
            ),
            ready: &model_ready,
        };
        let tools = Tools::new(&trace);
        let mut hooks = InboxHooks {
            hooks: TestHooks::new(&trace),
            inbox: &inbox,
        };
        if veto {
            hooks.hooks.stops.push_back(Ok(StopDecision::Veto));
        }
        let mut ctx = Vec::new();
        let mut run = pin!(run_steps(
            &mut ctx,
            StepEntry::Fresh,
            &model,
            &tools,
            &mut hooks,
            pending()
        ));
        assert!(poll_once(run.as_mut()).is_pending());
        inbox.lock().unwrap().push(late_message.clone());
        model_ready.release();
        let Poll::Ready(result) = poll_once(run.as_mut()) else {
            panic!("run did not finish")
        };
        assert!(
            matches!(result.outcome, RunOutcome::Completed { stop_reason } if stop_reason == "model_completed")
        );
        if veto {
            trace.assert(&[
                "pre_step",
                "before_model",
                "started",
                "model",
                "stop_before:model_completed",
                "ended",
                "pre_step",
                "before_model",
                "started",
                "model",
                "stop_before:model_completed",
                "ended",
            ]);
            assert!(inbox.lock().unwrap().is_empty());
            assert!(model.model.contexts.lock().unwrap()[1].contains(&late_message));
        } else {
            trace.assert(&[
                "pre_step",
                "before_model",
                "started",
                "model",
                "stop_before:model_completed",
                "ended",
            ]);
            assert_eq!(*inbox.lock().unwrap(), vec![late_message]);
        }
    }
}

// @scenario kernel-edge-steps@e0eae49468930634
#[test]
fn end_gate_distinguishes_engine_fault_product_failure_and_record_failure() {
    for fail in [false, true] {
        let trace = Trace::default();
        let model = Model::new(&trace, vec![assistant("done", vec![])]);
        let tools = Tools::new(&trace);
        let mut hooks = TestHooks::new(&trace);
        let original = io::Error::other("stop hook error");
        hooks.stops.push_back(if fail {
            Ok(StopDecision::Fail(original.into()))
        } else {
            Err(original.into())
        });
        let mut ctx = Vec::new();
        let result = run_ready(run_steps(
            &mut ctx,
            StepEntry::Fresh,
            &model,
            &tools,
            &mut hooks,
            pending(),
        ));
        trace.assert(&[
            "pre_step",
            "before_model",
            "started",
            "model",
            "stop_before:model_completed",
            "ended",
        ]);
        if fail {
            assert!(
                matches!(result.outcome, RunOutcome::Failed { error } if error.downcast_ref::<io::Error>().unwrap().to_string() == "stop hook error")
            );
        } else {
            assert!(matches!(result.outcome, RunOutcome::Completed { .. }));
            assert_eq!(
                result
                    .stop_gate_error
                    .unwrap()
                    .downcast_ref::<io::Error>()
                    .unwrap()
                    .to_string(),
                "stop hook error"
            );
        }
    }

    for event in [StepEvent::Started, StepEvent::Ended] {
        let trace = Trace::default();
        let model = Model::new(&trace, vec![assistant("done", vec![])]);
        let tools = Tools::new(&trace);
        let mut hooks = TestHooks::new(&trace);
        hooks.fail_event = Some(event);
        let mut ctx = Vec::new();
        let result = run_ready(run_steps(
            &mut ctx,
            StepEntry::Fresh,
            &model,
            &tools,
            &mut hooks,
            pending(),
        ));
        assert!(
            matches!(result.outcome, RunOutcome::Failed { error } if error.downcast_ref::<io::Error>().unwrap().to_string() == "original record failure")
        );
        assert_eq!(
            model.contexts.lock().unwrap().len(),
            usize::from(event == StepEvent::Ended)
        );
    }
}

// @scenario kernel-edge-steps@e0eae49468930634
// @scenario tool-result-order@2435f85f63217f6a
// @proves K-15 M-04
// One dependency algorithm orders every batch (ruling A): the concurrent-safe
// calls declared before a mutating call form its preceding group, each mutating
// call waits for that group and runs alone, and the next group waits for the
// mutation to settle. Inside a group the safe calls overlap, so completion
// order can differ from the declared order while the model-context projection
// keeps the declared one.
#[test]
fn mixed_batch_keeps_declared_dispatch_and_projected_order_separate_from_completion() {
    let trace = Trace::default();
    let reply = assistant(
        "call tools",
        vec![
            declared_call("a", false),
            declared_call("c", false),
            declared_call("b", true),
            declared_call("d", true),
        ],
    );
    let model = Model::new(&trace, vec![reply, assistant("done", vec![])]);
    let mut tools = Tools::new(&trace);
    let [a, b, c, d] = std::array::from_fn::<_, 4, _>(|_| Signal::default());
    tools.wait.extend([
        ("a", a.clone()),
        ("b", b.clone()),
        ("c", c.clone()),
        ("d", d.clone()),
    ]);
    let mut hooks = TestHooks::new(&trace);
    let mut ctx = Vec::new();
    let mut run = pin!(run_steps(
        &mut ctx,
        StepEntry::Fresh,
        &model,
        &tools,
        &mut hooks,
        pending()
    ));
    assert!(poll_once(run.as_mut()).is_pending());
    // The safe group declared before the first mutation is in flight together;
    // neither mutating call has started.
    let mut expected = vec![
        "pre_step",
        "before_model",
        "started",
        "model",
        "before_tool_batch",
        "dispatch:a",
        "dispatch:c",
    ];
    trace.assert(&expected);
    // Complete the group out of declared order: C before A.
    c.release();
    assert!(poll_once(run.as_mut()).is_pending());
    expected.extend(["settled:c"]);
    trace.assert(&expected);
    a.release();
    assert!(poll_once(run.as_mut()).is_pending());
    // Only once the whole preceding group settled does the mutation start.
    expected.extend(["settled:a", "dispatch:b"]);
    trace.assert(&expected);
    b.release();
    assert!(poll_once(run.as_mut()).is_pending());
    // The next mutation waits for the previous one to settle.
    expected.extend(["settled:b", "dispatch:d"]);
    trace.assert(&expected);
    d.release();
    let Poll::Ready(result) = poll_once(run.as_mut()) else {
        panic!("run did not finish")
    };
    expected.extend([
        "settled:d",
        "ended",
        "pre_step",
        "before_model",
        "started",
        "model",
        "stop_before:model_completed",
        "ended",
    ]);
    trace.assert(&expected);
    // The caller's context keeps completion order: the order the results were produced.
    assert_eq!(tool_ids(&result.context), ["c", "a", "b", "d"]);
    assert_eq!(
        tool_ids(&model.contexts.lock().unwrap()[1]),
        ["c", "a", "b", "d"]
    );
    // The common model-context projection restores the declared order (M-04).
    assert_eq!(model.ordered_ids.lock().unwrap()[1], ["a", "c", "b", "d"]);
}

// @scenario kernel-edge-steps@e0eae49468930634
// @scenario tool-result-order@2435f85f63217f6a
// @proves K-15 D-04
// Ruling A, locked explicitly: the declared grouping is the dispatch order, so
// a concurrent-safe call declared *before* a mutating call runs before it, and
// a safe call declared *after* the mutation waits for its turn — but only for
// its turn. A suspension of the mutating call releases that group ordering: the
// trailing safe call is not parked behind a mutation that is only waiting on an
// answer, so an answer that arrives later still merges with the sibling tool in
// the same claim (D-04). This is a design decision, not an incidental property
// of the scheduler, and the third branch of the baseline (a separate ordering
// for a batch without a declared conflict) was removed in its favour.
#[test]
fn a_suspended_mutation_releases_only_the_trailing_safe_group_and_never_reorders_the_leading_one()
{
    let trace = Trace::default();
    // [safe, mutation (suspends), safe], with no tool-declared conflict.
    let reply = assistant(
        "call tools",
        vec![
            declared_call("a", false),
            declared_call("b", true),
            declared_call("c", false),
        ],
    );
    let model = Model::new(&trace, vec![reply]);
    let mut tools = Tools::new(&trace);
    tools.suspend = &["b"];
    let [a, b, c] = std::array::from_fn::<_, 3, _>(|_| Signal::default());
    tools.wait.extend([
        ("a", a.clone()),
        ("b", b.clone()),
        ("c", c.clone()),
    ]);
    let mut hooks = TestHooks::new(&trace);
    let mut ctx = Vec::new();
    let mut run = pin!(run_steps(
        &mut ctx,
        StepEntry::Fresh,
        &model,
        &tools,
        &mut hooks,
        pending()
    ));
    assert!(poll_once(run.as_mut()).is_pending());
    // Declared order is the group order: the leading safe call is dispatched
    // first and on its own, because the mutation behind it needs its result and
    // the trailing safe call needs the mutation's turn.
    let mut expected = vec![
        "pre_step",
        "before_model",
        "started",
        "model",
        "before_tool_batch",
        "dispatch:a",
    ];
    trace.assert(&expected);
    // The mutation starts only once the whole preceding safe group settled.
    a.release();
    assert!(poll_once(run.as_mut()).is_pending());
    expected.extend(["settled:a", "dispatch:b"]);
    trace.assert(&expected);
    // The mutation suspends. Ruling A: its suspension releases the side-effect
    // group ordering, so the trailing safe call is dispatched now — it is not
    // parked behind a mutation that merely waits for an answer.
    b.release();
    assert!(poll_once(run.as_mut()).is_pending());
    expected.extend(["suspend:b", "dispatch:c"]);
    trace.assert(&expected);
    // The trailing safe call settles and the step parks on the one open call.
    c.release();
    let Poll::Ready(result) = poll_once(run.as_mut()) else {
        panic!("run did not finish")
    };
    expected.extend(["settled:c"]);
    trace.assert(&expected);
    // Exactly the suspended mutation is awaiting; the safe calls are settled.
    let RunOutcome::Suspended { awaiting } = result.outcome else {
        panic!("the step must park on the suspended mutation")
    };
    assert_eq!(awaiting, ["b"]);
    // The caller's context holds the two settled results, never a made-up one
    // for the suspended mutation.
    assert_eq!(tool_ids(&result.context), ["a", "c"]);
    // The leading safe call was never reordered behind the mutation, and the
    // trailing one never ran before the mutation's turn.
    let trace = trace.0.lock().unwrap().clone();
    let position = |event: &str| trace.iter().position(|item| item == event).unwrap();
    assert!(position("dispatch:a") < position("dispatch:b"));
    assert!(position("dispatch:b") < position("dispatch:c"));
}

#[test]
fn dependent_calls_wait_in_model_order_while_independent_calls_overlap() {
    let trace = Trace::default();
    let reply = assistant(
        "call tools",
        vec![
            declared_call("producer", false),
            declared_call("reader", false),
            declared_call("independent", false),
            declared_call("mutation", true),
        ],
    );
    let model = Model::new(&trace, vec![reply, assistant("done", vec![])]);
    let producer = Signal::default();
    let independent = Signal::default();
    let mut tools = Tools::new(&trace);
    tools.conflicts = &[("producer", "reader")];
    tools.wait.extend([
        ("producer", producer.clone()),
        ("independent", independent.clone()),
    ]);
    let mut hooks = TestHooks::new(&trace);
    let mut ctx = Vec::new();
    let mut run = pin!(run_steps(
        &mut ctx,
        StepEntry::Fresh,
        &model,
        &tools,
        &mut hooks,
        pending()
    ));

    assert!(poll_once(run.as_mut()).is_pending());
    let mut expected = vec![
        "pre_step",
        "before_model",
        "started",
        "model",
        "before_tool_batch",
        "dispatch:producer",
        "dispatch:independent",
    ];
    trace.assert(&expected);
    producer.release();
    assert!(poll_once(run.as_mut()).is_pending());
    expected.extend(["settled:producer", "dispatch:reader", "settled:reader"]);
    trace.assert(&expected);
    independent.release();
    let Poll::Ready(result) = poll_once(run.as_mut()) else {
        panic!("run did not finish")
    };
    assert!(matches!(result.outcome, RunOutcome::Completed { .. }));
    assert_eq!(tool_ids(&result.context), ["producer", "reader", "independent", "mutation"]);
    expected.extend([
        "settled:independent",
        "dispatch:mutation",
        "settled:mutation",
        "ended",
        "pre_step",
        "before_model",
        "started",
        "model",
        "stop_before:model_completed",
        "ended",
    ]);
    trace.assert(&expected);
}

#[test]
fn a_suspended_predecessor_blocks_its_dependents_until_resume() {
    let before = Trace::default();
    let reply = assistant(
        "call tools",
        vec![
            declared_call("producer", false),
            declared_call("reader", false),
            declared_call("consumer", false),
            declared_call("independent", false),
        ],
    );
    let model = Model::new(&before, vec![reply.clone()]);
    let mut tools = Tools::new(&before);
    let conflicts = &[("producer", "reader"), ("reader", "consumer")];
    tools.conflicts = conflicts;
    tools.suspend = &["producer"];
    let mut hooks = TestHooks::new(&before);
    let mut ctx = Vec::new();
    let first = run_ready(run_steps(
        &mut ctx,
        StepEntry::Fresh,
        &model,
        &tools,
        &mut hooks,
        pending(),
    ));
    assert!(matches!(first.outcome, RunOutcome::Suspended { awaiting } if awaiting == ["producer"]));
    assert_eq!(tool_ids(&first.context), ["independent"]);
    before.assert(&[
        "pre_step",
        "before_model",
        "started",
        "model",
        "before_tool_batch",
        "dispatch:producer",
        "suspend:producer",
        "dispatch:independent",
        "settled:independent",
    ]);

    let after = Trace::default();
    let model = Model::new(&after, vec![assistant("done", vec![])]);
    let mut tools = Tools::new(&after);
    tools.conflicts = conflicts;
    let mut hooks = TestHooks::new(&after);
    let result = run_ready(run_steps(
        &mut ctx,
        StepEntry::Resume(&reply),
        &model,
        &tools,
        &mut hooks,
        pending(),
    ));
    assert!(matches!(result.outcome, RunOutcome::Completed { .. }));
    assert_eq!(tool_ids(&result.context), ["producer", "reader", "consumer"]);
    after.assert(&[
        "dispatch:producer",
        "settled:producer",
        "dispatch:reader",
        "settled:reader",
        "dispatch:consumer",
        "settled:consumer",
        "ended",
        "pre_step",
        "before_model",
        "started",
        "model",
        "stop_before:model_completed",
        "ended",
    ]);
}

#[test]
fn interruption_keeps_a_predecessors_receipt_without_starting_its_dependents() {
    let trace = Trace::default();
    let model = Model::new(
        &trace,
        vec![assistant(
            "call tools",
            vec![declared_call("producer", false), declared_call("reader", false)],
        )],
    );
    let producer = Signal::default();
    let stop = Signal::default();
    let mut tools = Tools::new(&trace);
    tools.conflicts = &[("producer", "reader")];
    tools.wait.insert("producer", producer.clone());
    let mut hooks = TestHooks::new(&trace);
    let mut ctx = Vec::new();
    let mut run = pin!(run_steps(
        &mut ctx,
        StepEntry::Fresh,
        &model,
        &tools,
        &mut hooks,
        stop.wait()
    ));

    assert!(poll_once(run.as_mut()).is_pending());
    producer.release();
    stop.release();
    let Poll::Ready(result) = poll_once(run.as_mut()) else {
        panic!("run did not interrupt")
    };
    assert!(matches!(result.outcome, RunOutcome::Interrupted { unfinished } if unfinished == ["reader"]));
    assert_eq!(tool_ids(&result.context), ["producer", "reader"]);
    trace.assert(&[
        "pre_step",
        "before_model",
        "started",
        "model",
        "before_tool_batch",
        "dispatch:producer",
        "settled:producer",
    ]);
}

#[test]
fn batch_hook_can_settle_or_rewrite_but_cannot_drop_or_reorder_call_identities() {
    let trace = Trace::default();
    let calls = vec![
        declared_call("a", true),
        declared_call("b", true),
        declared_call("c", true),
    ];
    let model = Model::new(
        &trace,
        vec![assistant("batch", calls.clone()), assistant("done", vec![])],
    );
    let tools = Tools::new(&trace);
    let mut hooks = TestHooks::new(&trace);
    let mut rewritten = calls[0].clone();
    rewritten.name = "rewritten".into();
    hooks.prepared = Some(vec![
        PreparedTool::Execute(calls[2].clone()),
        PreparedTool::Settled(ToolMessage::new(&calls[1], "filtered", ToolStatus::Denied)),
        PreparedTool::Execute(rewritten),
    ]);
    let mut ctx = Vec::new();
    let result = run_ready(run_steps(
        &mut ctx,
        StepEntry::Fresh,
        &model,
        &tools,
        &mut hooks,
        pending(),
    ));
    assert!(matches!(result.outcome, RunOutcome::Completed { .. }));
    trace.assert(&[
        "pre_step",
        "before_model",
        "started",
        "model",
        "before_tool_batch",
        "dispatch:a",
        "settled:a",
        "dispatch:c",
        "settled:c",
        "ended",
        "pre_step",
        "before_model",
        "started",
        "model",
        "stop_before:model_completed",
        "ended",
    ]);
    assert_eq!(model.ordered_ids.lock().unwrap()[1], ["a", "b", "c"]);
    assert!(result.context.iter().any(
        |m| matches!(m, Message::Tool(t) if t.tool_call_id == "a" && t.content == "rewritten")
    ));
    assert!(result.context.iter().any(|m| matches!(m, Message::Tool(t) if t.tool_call_id == "b" && t.outcome == ToolStatus::Denied)));

    let trace = Trace::default();
    let model = Model::new(&trace, vec![assistant("batch", calls.clone())]);
    let tools = Tools::new(&trace);
    let mut hooks = TestHooks::new(&trace);
    hooks.prepared = Some(vec![PreparedTool::Execute(calls[0].clone())]);
    let mut ctx = Vec::new();
    let result = run_ready(run_steps(
        &mut ctx,
        StepEntry::Fresh,
        &model,
        &tools,
        &mut hooks,
        pending(),
    ));
    assert!(matches!(result.outcome, RunOutcome::Failed { .. }));
    trace.assert(&[
        "pre_step",
        "before_model",
        "started",
        "model",
        "before_tool_batch",
    ]);
}

// @scenario takeover-step-boundary@b6e94812115d5a87
#[test]
fn suspension_leaves_step_open_and_resume_finishes_only_missing_calls() {
    let before = Trace::default();
    let reply = assistant(
        "tools",
        vec![
            declared_call("approve", true),
            declared_call("completed", false),
        ],
    );
    let model = Model::new(&before, vec![reply.clone()]);
    let mut tools = Tools::new(&before);
    tools.suspend = &["approve"];
    let mut hooks = TestHooks::new(&before);
    let mut ctx = Vec::new();
    let first = run_ready(run_steps(
        &mut ctx,
        StepEntry::Fresh,
        &model,
        &tools,
        &mut hooks,
        pending(),
    ));
    assert!(matches!(first.outcome, RunOutcome::Suspended { awaiting } if awaiting == ["approve"]));
    assert_eq!(tool_ids(&first.context), ["completed"]);
    before.assert(&[
        "pre_step",
        "before_model",
        "started",
        "model",
        "before_tool_batch",
        "dispatch:approve",
        "suspend:approve",
        "dispatch:completed",
        "settled:completed",
    ]);

    let after = Trace::default();
    let model = Model::new(&after, vec![assistant("done", vec![])]);
    let tools = Tools::new(&after);
    let mut hooks = TestHooks::new(&after);
    let result = run_ready(run_steps(
        &mut ctx,
        StepEntry::Resume(&reply),
        &model,
        &tools,
        &mut hooks,
        pending(),
    ));
    assert!(matches!(result.outcome, RunOutcome::Completed { .. }));
    assert_eq!(tool_ids(&result.context), ["approve"]);
    assert_eq!(tool_ids(&ctx), ["completed", "approve"]);
    after.assert(&[
        "dispatch:approve",
        "settled:approve",
        "ended",
        "pre_step",
        "before_model",
        "started",
        "model",
        "stop_before:model_completed",
        "ended",
    ]);
}

// @scenario takeover-step-boundary@b6e94812115d5a87
// @scenario takeover-resume@9150ba0ea99af196
// @scenario takeover-live-reask@7814e6c043ddb028
#[test]
fn takeover_closes_a_fully_paired_step_and_obeys_both_hard_limits() {
    for limit in [HardLimit::MaxStepsReached, HardLimit::MaxWallTimeReached] {
        for missing in [false, true] {
            let trace = Trace::default();
            let calls = vec![
                declared_call("unknown", true),
                declared_call("remaining", true),
            ];
            let reply = assistant("previous attempt", calls.clone());
            let model = Model::new(&trace, vec![]);
            let tools = Tools::new(&trace);
            let mut hooks = TestHooks::new(&trace);
            hooks.hard_limit = Some(limit);
            hooks.stops.push_back(Ok(StopDecision::Veto));
            let mut ctx = vec![
                Message::Assistant(reply.clone()),
                Message::Tool(ToolMessage::new(
                    &calls[0],
                    "unknown outcome",
                    ToolStatus::Interrupted,
                )),
            ];
            if !missing {
                ctx.push(Message::Tool(ToolMessage::new(
                    &calls[1],
                    "done",
                    ToolStatus::Completed,
                )));
            }
            let result = run_ready(run_steps(
                &mut ctx,
                StepEntry::Resume(&reply),
                &model,
                &tools,
                &mut hooks,
                pending(),
            ));
            let reason = match limit {
                HardLimit::MaxStepsReached => "max_steps_reached",
                HardLimit::MaxWallTimeReached => "max_wall_s_reached",
            };
            assert!(
                matches!(result.outcome, RunOutcome::Completed { stop_reason } if stop_reason == reason)
            );
            assert_eq!(tool_ids(&ctx), ["unknown", "remaining"]);
            if missing {
                trace.assert(&["dispatch:remaining", "settled:remaining", "ended"]);
            } else {
                trace.assert(&["ended"]);
            }
        }
    }
}

// @scenario takeover-step-boundary@b6e94812115d5a87
#[test]
fn resumed_final_answer_uses_the_declared_reply_and_retry_stays_inside_the_open_step() {
    let trace = Trace::default();
    let old = assistant(
        "unrelated historical answer",
        vec![declared_call("historic", true)],
    );
    let current = assistant("final answer of this step", vec![]);
    let mut ctx = vec![Message::Assistant(old), Message::Assistant(current.clone())];
    let model = Model::new(&trace, vec![]);
    let tools = Tools::new(&trace);
    let mut hooks = TestHooks::new(&trace);
    let result = run_ready(run_steps(
        &mut ctx,
        StepEntry::Resume(&current),
        &model,
        &tools,
        &mut hooks,
        pending(),
    ));
    assert!(matches!(result.outcome, RunOutcome::Completed { .. }));
    assert!(result.context.is_empty());
    trace.assert(&["stop_before:model_completed", "ended"]);

    let trace = Trace::default();
    let model = Model::new(&trace, vec![assistant("retried", vec![])]);
    let tools = Tools::new(&trace);
    let mut hooks = TestHooks::new(&trace);
    let result = run_ready(run_steps(
        &mut ctx,
        StepEntry::RetryModel,
        &model,
        &tools,
        &mut hooks,
        pending(),
    ));
    assert!(matches!(result.outcome, RunOutcome::Completed { .. }));
    trace.assert(&["model", "stop_before:model_completed", "ended"]);
}

#[test]
fn already_ready_interrupt_starts_no_hook_and_pairs_no_historical_calls() {
    let trace = Trace::default();
    let model = Model::new(&trace, vec![]);
    let tools = Tools::new(&trace);
    let mut hooks = TestHooks::new(&trace);
    let old = Message::Assistant(assistant(
        "historical",
        vec![declared_call("earlier", true)],
    ));
    let mut ctx = vec![old.clone()];
    let result = run_ready(run_steps(
        &mut ctx,
        StepEntry::Fresh,
        &model,
        &tools,
        &mut hooks,
        std::future::ready(()),
    ));
    assert!(
        matches!(result.outcome, RunOutcome::Interrupted { unfinished } if unfinished.is_empty())
    );
    assert!(result.context.is_empty());
    assert_eq!(ctx, [old]);
    trace.assert(&[]);
}

#[test]
fn interrupted_parallel_batch_keeps_ready_receipts_and_pairs_only_unfinished_calls() {
    let trace = Trace::default();
    let model = Model::new(
        &trace,
        vec![assistant(
            "parallel",
            vec![
                declared_call("pending", false),
                declared_call("ready", false),
            ],
        )],
    );
    let stop = Signal::default();
    let ready = Signal::default();
    let mut tools = Tools::new(&trace);
    tools
        .wait
        .extend([("pending", Signal::default()), ("ready", ready.clone())]);
    let mut hooks = TestHooks::new(&trace);
    let mut ctx = Vec::new();
    let mut run = pin!(run_steps(
        &mut ctx,
        StepEntry::Fresh,
        &model,
        &tools,
        &mut hooks,
        stop.wait()
    ));
    assert!(poll_once(run.as_mut()).is_pending());
    ready.release();
    stop.release();
    let Poll::Ready(result) = poll_once(run.as_mut()) else {
        panic!("run did not interrupt")
    };
    assert!(
        matches!(result.outcome, RunOutcome::Interrupted { unfinished } if unfinished == ["pending"])
    );
    assert_eq!(tool_ids(&result.context), ["ready", "pending"]);
    trace.assert(&[
        "pre_step",
        "before_model",
        "started",
        "model",
        "before_tool_batch",
        "dispatch:pending",
        "dispatch:ready",
        "settled:ready",
    ]);
}

#[test]
fn interrupted_resume_pairs_only_missing_calls_and_leaves_step_closure_to_runtime() {
    let trace = Trace::default();
    let calls = vec![
        declared_call("done", true),
        declared_call("running", true),
        declared_call("not-dispatched", true),
    ];
    let reply = assistant("open", calls.clone());
    let model = Model::new(&trace, vec![]);
    let mut tools = Tools::new(&trace);
    tools.wait.insert("running", Signal::default());
    let mut hooks = TestHooks::new(&trace);
    let stop = Signal::default();
    let mut ctx = vec![
        Message::Assistant(reply.clone()),
        Message::Tool(ToolMessage::new(&calls[0], "ok", ToolStatus::Completed)),
    ];
    {
        let mut run = pin!(run_steps(
            &mut ctx,
            StepEntry::Resume(&reply),
            &model,
            &tools,
            &mut hooks,
            stop.wait()
        ));
        assert!(poll_once(run.as_mut()).is_pending());
        trace.assert(&["dispatch:running"]);
        stop.release();
        let Poll::Ready(result) = poll_once(run.as_mut()) else {
            panic!("run did not interrupt")
        };
        assert!(
            matches!(result.outcome, RunOutcome::Interrupted { unfinished } if unfinished == ["running", "not-dispatched"])
        );
        assert_eq!(tool_ids(&result.context), ["running", "not-dispatched"]);
        assert!(result.context.iter().all(|m| matches!(m, Message::Tool(t) if t.outcome == ToolStatus::Interrupted && t.is_error && t.content.is_empty() && t.system_reminders[0].content == INTERRUPTED_TOOL_TEXT)));
    }
    assert_eq!(tool_ids(&ctx), ["done", "running", "not-dispatched"]);
    trace.assert(&["dispatch:running"]);
}

// @scenario compaction-only-boundary@cde8d9285bd562b5
#[test]
fn fresh_and_open_limits_do_not_allow_extra_stop_vetoes_or_model_calls() {
    let trace = Trace::default();
    let model = Model::new(&trace, vec![]);
    let tools = Tools::new(&trace);
    let mut hooks = TestHooks::new(&trace);
    hooks.actions.push_back(PreStepAction::Stop(Stop {
        reason: "compaction_done".into(),
        vetoable: true,
    }));
    let mut ctx = Vec::new();
    let result = run_ready(run_steps(
        &mut ctx,
        StepEntry::Fresh,
        &model,
        &tools,
        &mut hooks,
        pending(),
    ));
    assert!(
        matches!(result.outcome, RunOutcome::Completed { stop_reason } if stop_reason == "compaction_done")
    );
    trace.assert(&["pre_step", "stop_before:compaction_done"]);

    let trace = Trace::default();
    let model = Model::new(
        &trace,
        vec![assistant("finished on last available step", vec![])],
    );
    let tools = Tools::new(&trace);
    let mut hooks = TestHooks::new(&trace);
    hooks.hard_limit = Some(HardLimit::MaxStepsReached);
    hooks.stops.push_back(Ok(StopDecision::Veto));
    let result = run_ready(run_steps(
        &mut ctx,
        StepEntry::Fresh,
        &model,
        &tools,
        &mut hooks,
        pending(),
    ));
    assert!(
        matches!(result.outcome, RunOutcome::Completed { stop_reason } if stop_reason == "max_steps_reached")
    );
    trace.assert(&["pre_step", "before_model", "started", "model", "ended"]);
}

#[test]
fn model_category_survives_as_original_error_and_usage_preserves_unknowns() {
    let trace = Trace::default();
    let model = Model::new(&trace, vec![]);
    model.replies.lock().unwrap().push_back(Err(ModelFailed {
        category: "context_overflow".into(),
        detail: "input exceeded budget".into(),
    }
    .into()));
    let tools = Tools::new(&trace);
    let mut hooks = TestHooks::new(&trace);
    let mut ctx = Vec::new();
    let result = run_ready(run_steps(
        &mut ctx,
        StepEntry::Fresh,
        &model,
        &tools,
        &mut hooks,
        pending(),
    ));
    assert!(
        matches!(result.outcome, RunOutcome::Failed { error } if error.downcast_ref::<ModelFailed>().unwrap().category == "context_overflow")
    );
    assert!(result.context.is_empty());
    trace.assert(&["pre_step", "before_model", "started", "model"]);

    let trace = Trace::default();
    let mut first = assistant("tools", vec![declared_call("x", true)]);
    first.usage = Some(Usage {
        prompt_tokens: Some(10),
        completion_tokens: Some(3),
        total_tokens: Some(13),
        cached_tokens: 2,
        cache_creation_tokens: 4,
    });
    let mut second = assistant("finished", vec![]);
    second.usage = Some(Usage {
        prompt_tokens: None,
        completion_tokens: Some(4),
        total_tokens: None,
        cached_tokens: 3,
        cache_creation_tokens: 5,
    });
    let model = Model::new(&trace, vec![first, second]);
    let tools = Tools::new(&trace);
    let mut hooks = TestHooks::new(&trace);
    let result = run_ready(run_steps(
        &mut ctx,
        StepEntry::Fresh,
        &model,
        &tools,
        &mut hooks,
        pending(),
    ));
    assert_eq!(
        result.usage,
        Some(Usage {
            prompt_tokens: None,
            completion_tokens: Some(7),
            total_tokens: None,
            cached_tokens: 5,
            cache_creation_tokens: 9
        })
    );
}

// @scenario tool-result-order@2435f85f63217f6a
#[test]
fn tool_projection_reorders_only_the_contiguous_group_and_leaves_strays_stable() {
    let a = declared_call("a", false);
    let b = declared_call("b", false);
    let tool = |call: &ToolCall| Message::Tool(ToolMessage::new(call, "ok", ToolStatus::Completed));
    let messages = vec![
        user("question"),
        Message::Assistant(assistant("tools", vec![a.clone(), b.clone()])),
        tool(&b),
        tool(&declared_call("stray-1", false)),
        tool(&a),
        tool(&declared_call("stray-2", false)),
        user("boundary"),
        tool(&b),
    ];
    let ordered = reorder_tool_results(&messages);
    assert_eq!(
        tool_ids(ordered.iter().copied()),
        ["a", "b", "stray-1", "stray-2", "b"]
    );
    assert!(std::ptr::eq(ordered[0], &messages[0]));
    assert!(std::ptr::eq(ordered[6], &messages[6]));
    assert_eq!(tool_ids(&messages), ["b", "stray-1", "a", "stray-2", "b"]);
}
