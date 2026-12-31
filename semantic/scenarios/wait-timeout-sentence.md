---
id: wait-timeout-sentence
title: A product wait times out - the model is told what the product asked to be said, in the tool result
proves: [A-03, A-05, A-08, TL-10]
edge: [地基：工具等待超时（产品给了截止时间）, 工具与权限：挂起的 block 带了 `deadline_at`，到点没有人答复, 服务接口：工具要人审批，或产品工具挂起等答复]
---

# A product wait times out - the model is told what the product asked to be said, in the tool result

English | [中文](wait-timeout-sentence.zh.md)

<a id="given"></a>

## Given

Reproduce with a real engine process plus a scripted model service. The main agent `m` calls a product tool that suspends with a `question` block, a deadline a few seconds away, and a timeout sentence: "用户在 10 分钟内没有回答，已超时结束。". A second run suspends with the same kind of block and a deadline, but no sentence.

## When

1. The first deadline passes and nobody answers: patrol ends the wait as `timed_out`, and the call ends `failed`. The body of that `tool.ended` is exactly the sentence the product declared — not the engine's own words (A-03, A-08, TL-10).
2. The model's next turn reads that tool result and goes on with it as the outcome of its call: the run finishes normally, and no second wait is opened on the engine's initiative.
3. The second run reaches its deadline with no sentence declared: the call ends `failed` with the engine's own "The wait timed out.".
4. A tool that suspends with a sentence that is blank, not a string, or longer than 1024 characters: the call fails as `mcp_invalid_result` and nothing is suspended (TL-10).

## Then

- The timeout ends the wait with `wait.ended(timed_out)` and the call with `tool.ended(failed)`, in that order and once each (A-03).
- The failed tool result's body is the product's declared sentence, character for character; with none declared it is the engine's own sentence (A-08, TL-10).
- The sentence is read back from the committed `wait.started` row, so the body does not depend on which node's patrol closed the wait (A-08).
- The pending-block view no longer lists the wait once it has timed out (A-05).
- A malformed sentence is refused before anything is suspended, and leaves no `wait.started` (TL-10).

## Glossary

- **Timeout sentence**: the `timeout_result` a product writes on the block it suspends with; the engine makes it the failed tool result's body when the deadline passes unanswered.
