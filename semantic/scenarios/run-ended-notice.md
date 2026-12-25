---
id: run-ended-notice
title: After a run fails or is stopped, the next run's model reads the run-ended reminder first
proves: [R-12]
edge: [地基：步数上限到顶（`stop_reason.kind=max_steps_reached`）, 地基：墙钟上限到顶（`stop_reason.kind=max_wall_s_reached`）, 地基：执行失败、拿得到异常, 地基：装配失败（没有开着的步）, 地基：执行失败但没有异常, 地基：用户停止执行, 地基：主代理停止子代理, 地基：内核交回被中断、执行权没丢（没有停止发起者）, 地基：执行正常完成, 地基：节点崩溃后接手续做]
---

# After a run fails or is stopped, the next run's model reads the run-ended reminder first

English | [中文](run-ended-notice.zh.md)

## Given

One main agent, with a model that will error and a model that answers normally, one each; the main agent can dispatch subagents.

## When

1. The user sends the first message, the model call throws an exception, and this run fails.
2. The user sends the second message, and this run completes normally.
3. The user sends the third message, and during the run the user presses stop.
4. The user sends the fourth message, the configuration makes assembly fail (model configuration missing), and this run fails.
5. A run fails, but the winding-down party cannot obtain the exception.
6. The main agent dispatches a subagent, and the main agent stops it while it is running.
7. A run is halfway when the node crashes, and another node takes over and finishes it.
8. In a run, the kernel hands back "interrupted", but the execution right is not lost and no one initiated a stop.

9. Runs reach the step cap and the wall-clock cap respectively, and after the wind-down the next model context is read.

## Then

- The 1st run's `stop_reason` is `{kind: failed, text: "Failure reason: {reason}"}`, where `{reason}` is identical to the original text of `model.call.reason`. The reminder title is `Previous Run Failed`, and the body is `The previous run failed and did not complete. ` followed by `stop_reason.text`.
- When the 2nd run asks the model, this reminder in the model context sits after the first message and before the second.
- The 2nd run completes normally; its run-ended row carries no reminder, and the model context gains no extra entry.
- The 3rd run is stopped; `stop_reason.kind` is `user_stopped`, the reminder title is `Previous Run Interrupted`, and the body is `The previous run was stopped by the user.`.
- The 4th run's reminder body contains the assembly-failure reason.
- For the failure where the exception cannot be obtained, `stop_reason.text` is `No failure reason was recorded.`, and the reminder body is `The previous run failed and did not complete. No failure reason was recorded.`.
- When the main agent stops a subagent, `stop_reason.kind` is `parent_stopped`. The subagent's model context receives `The previous run was stopped by the parent agent.`, and the main agent receives the existing subagent result.
- The run that takeover finished has only one run-ended row; the takeover itself leaves no reminder.
- The unexpected cancellation with no stop initiator is wound down as failed, and the reminder uses the failure wording.
- Both budget caps are wound down as `completed`, with `stop_reason.kind` being `max_steps_reached` and `max_wall_s_reached` respectively. The context receives a reminder titled `Previous Run Truncated`, whose body is `The previous run was truncated. ` followed by the same row's `stop_reason.text`, the latter stating explicitly that the step or wall-clock limit was reached.
- The timeline's run card is as before, gaining no card or field because of the reminder.
- Clear the model context and recompute from the journal: the reminder is still in its original position.

## Glossary

- **Run-ended reminder**: the reminder for the model carried on the run-ended row of a failed or stopped run (foundation R-12).
