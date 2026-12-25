//! Execute a logical step at a time, using only the caller's asynchronous ports.

use crate::parallel::{Dependencies, ParallelBatch};
use crate::{
    AssistantMessage, ContextUpdate, Hooks, Message, ModelPort, PortError, PreStepAction,
    PreparedTool, RunOutcome, RunResult, StepEntry, StepEvent, Stop, StopDecision, SystemReminder,
    ToolCall, ToolMessage, ToolOutcome, ToolPort, ToolStatus, Usage, order_tool_results,
};
use std::collections::HashSet;
use std::future::{Future, poll_fn};
use std::io;
use std::pin::{Pin, pin};
use std::task::Poll;

/// Shared with Runtime's closure producer (M-03, Q-0028).
pub const INTERRUPTED_TOOL_TEXT: &str =
    "Stopped: this call has already been handed out and its result is unknown";

/// Drive the kernel on the caller's executor. `context` is the current projection
/// supplied by the caller. An `interrupt` future is scoped to this invocation.
/// Use `std::future::pending()` when the caller has no interruption signal.
/// Dropping the whole driver models losing the executor and yields no result (K-06).
pub async fn run_steps(
    context: &mut Vec<Message>,
    entry: StepEntry<'_>,
    model: &dyn ModelPort,
    tools: &dyn ToolPort,
    hooks: &mut dyn Hooks,
    interrupt: impl Future<Output = ()> + Send,
) -> RunResult {
    let mut driver = Driver {
        messages: Messages {
            context,
            added: Vec::new(),
        },
        open_calls: Vec::new(),
        usage: None,
        stop_gate_error: None,
        model,
        tools,
        hooks,
        interrupt: Interrupt(pin!(interrupt)),
    };
    let outcome = match driver.advance(entry).await {
        Ok(outcome) => outcome,
        Err(Halt::Failed(error)) => RunOutcome::Failed { error },
        Err(Halt::Interrupted) => driver.interrupted(),
    };
    RunResult {
        outcome,
        context: driver.messages.added,
        usage: driver.usage,
        stop_gate_error: driver.stop_gate_error,
    }
}

struct Messages<'a> {
    context: &'a mut Vec<Message>,
    added: Vec<Message>,
}

impl Messages<'_> {
    fn push(&mut self, message: Message) {
        self.added.push(message.clone());
        self.context.push(message);
    }

    fn apply(&mut self, update: ContextUpdate) {
        match update {
            ContextUpdate::Unchanged => (),
            ContextUpdate::Append(messages) => {
                self.added.extend(messages.iter().cloned());
                self.context.extend(messages);
            }
            ContextUpdate::ConfirmTools { results, added } => {
                let by_id: std::collections::HashMap<_, _> = results.iter()
                    .map(|result| (result.tool_call_id.as_str(), result))
                    .collect();
                let confirm = |messages: &mut [Message]| {
                    for message in messages.iter_mut().rev() {
                        match message {
                            Message::Assistant(_) => break,
                            Message::Tool(result) => {
                                if let Some(committed) = by_id.get(result.tool_call_id.as_str()) {
                                    result.clone_from(committed);
                                }
                            }
                            _ => (),
                        }
                    }
                };
                confirm(self.context);
                confirm(&mut self.added);
                self.added.extend(added.iter().cloned());
                self.context.extend(added);
            }
            ContextUpdate::Replace { context, added } => {
                *self.context = context;
                self.added.extend(added);
            }
        }
    }
}

enum Halt {
    Interrupted,
    Failed(PortError),
}

impl From<PortError> for Halt {
    fn from(error: PortError) -> Self {
        Self::Failed(error)
    }
}

struct Interrupt<'a>(Pin<&'a mut (dyn Future<Output = ()> + Send)>);

impl Interrupt<'_> {
    async fn wait<T>(&mut self, future: impl Future<Output = T>) -> Result<T, Halt> {
        let mut future = pin!(future);
        let mut started = false;
        poll_fn(|cx| {
            // A ready receipt from in-flight work is observed before interruption.
            // Interruption takes precedence over starting another operation.
            if !started && self.0.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(Halt::Interrupted));
            }
            started = true;
            if let Poll::Ready(output) = future.as_mut().poll(cx) {
                return Poll::Ready(Ok(output));
            }
            if self.0.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(Halt::Interrupted));
            }
            Poll::Pending
        })
        .await
    }

    async fn port<T>(
        &mut self,
        future: impl Future<Output = Result<T, PortError>>,
    ) -> Result<T, Halt> {
        Ok(self.wait(future).await??)
    }
}

struct Driver<'a> {
    messages: Messages<'a>,
    // Only this step's declarations are eligible for interruption pairing.
    open_calls: Vec<ToolCall>,
    usage: Option<Usage>,
    stop_gate_error: Option<PortError>,
    model: &'a dyn ModelPort,
    tools: &'a dyn ToolPort,
    hooks: &'a mut dyn Hooks,
    interrupt: Interrupt<'a>,
}

impl Driver<'_> {
    async fn advance(&mut self, entry: StepEntry<'_>) -> Result<RunOutcome, Halt> {
        let resumed = match entry {
            StepEntry::Fresh => None,
            StepEntry::RetryModel => self.ask_and_run().await?,
            StepEntry::Resume(reply) => self.finish_open_step(reply).await?,
        };
        if let Some(outcome) = resumed {
            return Ok(outcome);
        }

        loop {
            let action = self
                .interrupt
                .port(async { self.hooks.pre_step(self.messages.context).await })
                .await?;
            match action {
                PreStepAction::Compact => {
                    let update = self
                        .interrupt
                        .port(async { self.hooks.compact(self.messages.context).await })
                        .await?;
                    self.messages.apply(update);
                }
                PreStepAction::Stop(stop) => {
                    let decision = self.end_gate(&stop).await?;
                    if let Some(outcome) = decide_stop(stop, decision)? {
                        return Ok(outcome);
                    }
                }
                PreStepAction::Normal => {
                    let update = self
                        .interrupt
                        .port(async { self.hooks.before_model(self.messages.context).await })
                        .await?;
                    self.messages.apply(update);
                    self.record(StepEvent::Started).await?;
                    if let Some(outcome) = self.ask_and_run().await? {
                        return Ok(outcome);
                    }
                }
            }
        }
    }

    async fn ask_and_run(&mut self) -> Result<Option<RunOutcome>, Halt> {
        let reply = self
            .interrupt
            .port(async { self.model.call(self.messages.context).await })
            .await?;
        if let Some(usage) = reply.usage {
            self.usage = Some(self.usage.map_or(usage, |total| total.combined(usage)));
        }
        validate_new_calls(&reply.tool_calls, self.messages.context)?;
        self.open_calls.clone_from(&reply.tool_calls);
        let has_tools = !reply.tool_calls.is_empty();
        self.messages.push(Message::Assistant(reply));
        if !has_tools {
            return self.finish_final_reply().await;
        }

        let prepared = self
            .interrupt
            .port(async { self.hooks.before_tool_batch(&self.open_calls).await })
            .await?;
        let declared: Vec<_> = self
            .open_calls
            .iter()
            .map(|call| call.id.as_str())
            .collect();
        let dispositions: Vec<_> = prepared.iter().map(|item| (item.call_id(), item)).collect();
        let ordered = order_tool_results(&declared, &dispositions).map_err(|error| {
            invalid(format!(
                "batch hook must settle or retain every declaration: {error:?}"
            ))
        })?;
        let execute = ordered
            .into_iter()
            .filter_map(|item| match item {
                PreparedTool::Execute(call) => Some(call),
                PreparedTool::Settled(_) => None,
            })
            .collect();
        // The hook has already recorded these dispositions; retain the order it returned.
        for item in &prepared {
            if let PreparedTool::Settled(message) = item {
                self.messages.push(Message::Tool(message.clone()));
            }
        }
        let awaiting =
            run_batch(&mut self.interrupt, &mut self.messages, execute, self.tools).await?;
        self.finish_tool_step(awaiting).await
    }

    async fn finish_open_step(
        &mut self,
        reply: &AssistantMessage,
    ) -> Result<Option<RunOutcome>, Halt> {
        let ids = declared_ids(&reply.tool_calls)?;
        if ids.is_empty() {
            return self.finish_final_reply().await;
        }
        let done = paired_ids(self.messages.context, &ids)?;
        self.open_calls.clone_from(&reply.tool_calls);
        let missing = reply
            .tool_calls
            .iter()
            .filter(|call| !done.contains(call.id.as_str()))
            .collect();
        let awaiting =
            run_batch(&mut self.interrupt, &mut self.messages, missing, self.tools).await?;
        self.finish_tool_step(awaiting).await
    }

    async fn finish_tool_step(
        &mut self,
        awaiting: Vec<String>,
    ) -> Result<Option<RunOutcome>, Halt> {
        if !awaiting.is_empty() {
            return Ok(Some(RunOutcome::Suspended { awaiting }));
        }
        self.record(StepEvent::Ended).await?;
        self.open_calls.clear();
        Ok(self
            .interrupt
            .port(async { self.hooks.hard_limit().await })
            .await?
            .map(|limit| RunOutcome::Completed {
                stop_reason: limit.reason().into(),
            }))
    }

    async fn finish_final_reply(&mut self) -> Result<Option<RunOutcome>, Halt> {
        let stop = if let Some(limit) = self
            .interrupt
            .port(async { self.hooks.hard_limit().await })
            .await?
        {
            limit.stop()
        } else {
            Stop {
                reason: "model_completed".into(),
                vetoable: true,
            }
        };
        let decision = self.end_gate(&stop).await?;
        self.record(StepEvent::Ended).await?;
        decide_stop(stop, decision)
    }

    async fn record(&mut self, event: StepEvent) -> Result<(), Halt> {
        let update = self
            .interrupt
            .port(async { self.hooks.record(event, self.messages.context).await })
            .await?;
        self.messages.apply(update);
        Ok(())
    }

    async fn end_gate(&mut self, stop: &Stop) -> Result<StopDecision, Halt> {
        if stop.reason.is_empty() {
            return Err(invalid("pre_step asked to stop but gave no reason").into());
        }
        if !stop.vetoable {
            return Ok(StopDecision::End);
        }
        // An engine error differs from a product's explicit on_failure: fail.
        match self
            .interrupt
            .wait(async { self.hooks.stop_before(stop, self.messages.context).await })
            .await?
        {
            Ok(decision) => Ok(decision),
            Err(error) => {
                self.stop_gate_error = Some(error);
                Ok(StopDecision::End)
            }
        }
    }

    fn interrupted(&mut self) -> RunOutcome {
        let done: HashSet<_> = self
            .messages
            .context
            .iter()
            .filter_map(|message| match message {
                Message::Tool(tool) => Some(tool.tool_call_id.as_str()),
                _ => None,
            })
            .collect();
        let missing: Vec<_> = self
            .open_calls
            .iter()
            .filter(|call| !done.contains(call.id.as_str()))
            .collect();
        let mut unfinished = Vec::with_capacity(missing.len());
        for call in missing {
            let mut message = ToolMessage::new(call, "", ToolStatus::Interrupted);
            message.system_reminders.push(SystemReminder {
                kind: "tool_interrupted".into(),
                content: INTERRUPTED_TOOL_TEXT.into(),
                ..SystemReminder::default()
            });
            self.messages.push(Message::Tool(message));
            unfinished.push(call.id.clone());
        }
        RunOutcome::Interrupted { unfinished }
    }
}

fn decide_stop(stop: Stop, decision: StopDecision) -> Result<Option<RunOutcome>, Halt> {
    match decision {
        StopDecision::End => Ok(Some(RunOutcome::Completed {
            stop_reason: stop.reason,
        })),
        StopDecision::Veto => Ok(None),
        StopDecision::Fail(error) => Err(Halt::Failed(error)),
    }
}

async fn run_batch(
    interrupt: &mut Interrupt<'_>,
    messages: &mut Messages<'_>,
    calls: Vec<&ToolCall>,
    tools: &dyn ToolPort,
) -> Result<Vec<String>, Halt> {
    if calls.iter().any(|call| tools.orders_batch(call)) {
        let mut awaiting = Vec::new();
        for call in calls {
            let outcome = interrupt.port(async { tools.execute(call).await }).await?;
            settle(messages, &mut awaiting, call, outcome)?;
            if !awaiting.is_empty() {
                break;
            }
        }
        return Ok(awaiting);
    }
    let dependencies = Dependencies::for_calls(&calls, tools);
    let mut awaiting = Vec::new();
    // Every batch that needs ordering uses the one dependency algorithm (K-15):
    // mutating calls wait for the preceding group of safe calls, and the next
    // group waits for the mutation to settle. There is no separate ordering for
    // a batch without a declared conflict. A batch with neither a conflict nor
    // a side effect is independent and runs fully in parallel.
    if let Some(dependencies) = dependencies {
        let mut parallel = ParallelBatch::new(calls, tools, Some(dependencies));
        let mut interrupted = false;
        while let Some((call, outcome)) = poll_fn(|cx| {
            interrupted |= !interrupted && interrupt.0.as_mut().poll(cx).is_ready();
            match parallel.poll_next(cx, !interrupted) {
                Poll::Ready(Some(result)) => Poll::Ready(Ok(Some(result))),
                _ if interrupted => Poll::Ready(Err(Halt::Interrupted)),
                Poll::Ready(None) => Poll::Ready(Ok(None)),
                Poll::Pending => Poll::Pending,
            }
        })
        .await?
        {
            settle(messages, &mut awaiting, call, outcome?)?;
        }
        return Ok(awaiting);
    }
    interrupt
        .port(async {
            let mut parallel = ParallelBatch::new(calls, tools, None);
            while let Some((call, outcome)) = parallel.next().await {
                settle(messages, &mut awaiting, call, outcome?)?;
            }
            Ok(())
        })
        .await?;
    Ok(awaiting)
}

fn settle(
    messages: &mut Messages<'_>,
    awaiting: &mut Vec<String>,
    call: &ToolCall,
    outcome: ToolOutcome,
) -> Result<(), PortError> {
    match outcome {
        ToolOutcome::Settled(message) => {
            if message.tool_call_id != call.id {
                return Err(invalid("tool port settled a different call ID"));
            }
            messages.push(Message::Tool(message));
        }
        ToolOutcome::Suspended => awaiting.push(call.id.clone()),
    }
    Ok(())
}

fn declared_ids(calls: &[ToolCall]) -> Result<HashSet<&str>, PortError> {
    let mut ids = HashSet::with_capacity(calls.len());
    for call in calls {
        if call.id.is_empty() || !ids.insert(call.id.as_str()) {
            return Err(invalid("model reply has an empty or repeated tool call ID"));
        }
    }
    Ok(ids)
}

fn validate_new_calls(calls: &[ToolCall], context: &[Message]) -> Result<(), PortError> {
    let ids = declared_ids(calls)?;
    if !ids.is_empty()
        && context.iter().any(|message| match message {
            Message::Assistant(reply) => reply
                .tool_calls
                .iter()
                .any(|call| ids.contains(call.id.as_str())),
            Message::Tool(tool) => ids.contains(tool.tool_call_id.as_str()),
            _ => false,
        })
    {
        return Err(invalid("model port reused an existing tool call ID"));
    }
    Ok(())
}

fn paired_ids<'a>(
    context: &'a [Message],
    declared: &HashSet<&str>,
) -> Result<HashSet<&'a str>, PortError> {
    let mut ids = HashSet::with_capacity(declared.len());
    for message in context {
        if let Message::Tool(tool) = message
            && declared.contains(tool.tool_call_id.as_str())
            && !ids.insert(tool.tool_call_id.as_str())
        {
            return Err(invalid(
                "open step has more than one result for a tool call",
            ));
        }
    }
    Ok(ids)
}

fn invalid(detail: impl Into<String>) -> PortError {
    io::Error::new(io::ErrorKind::InvalidData, detail.into()).into()
}
