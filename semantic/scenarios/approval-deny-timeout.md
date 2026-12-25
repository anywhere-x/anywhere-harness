---
id: approval-deny-timeout
title: After a person denies, an approval times out or AI review ends, the call is no longer executed
proves: [A-02, A-03, A-08, D-04, D-05, PM-04, PM-11, RV-02, RV-03, RV-04, RV-05, RV-06, RV-07]
edge: [工具与权限：审批被拒, 地基：用户批准和停止同时到达, 地基：工具等待超时（产品给了截止时间）, 工具与权限：审查员判允许, 工具与权限：审查员判拒绝, 工具与权限：审查员输出不是约定的结构, 工具与权限：审查员超时, 工具与权限：审查中发起审查的节点崩溃, 工具与权限：巡检已写超时，审查结果才回来, 工具与权限：`ai_review` 且人在场，拿不准的写入, 工具与权限：`ai_review` 下的规则 `ask`, 工具与权限：审查员的用量]
---

# After a person denies, an approval times out or AI review ends, the call is no longer executed

English | [中文](approval-deny-timeout.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service.

The disposition conclusion of this call is to ask a person: the call has not been dispatched; the complete action is frozen first, then the run suspends waiting for approval, and the reason it was asked about in the first place is left behind. Another group of calls has the attitude AI review; the decision is unsure or ask by name (a rule `ask`), and the approval hook does not speak.

## When

1. The person denies and gives a reason. The tool is no longer executed. The model sees `The user denied this operation: ` followed by the original reason; with no reason it sees `The user denied this operation.`.
2. The deadline arrives and nobody has answered: it is recorded as an approval timeout, and the tool is no longer executed. The model sees "Approval timed out, and this operation was denied", followed by the reason approval was originally needed.
3. The person's approval and a stop arrive at the same time: whichever lands in the journal first ends the effect, and the later one writes no second row. A stop winds down as a cancellation.
4. The same approval is answered twice: the second answer writes no second ending row.
5. A product tool opens a wait with a deadline of its own, and the deadline passes with no answer: the wait ends as a timeout, the call ends in failure, and the body is not the approval-denied sentence.
6. The attitude is AI review, and it is the same whether the person is present or not: an unsure write and a call whose rule says `ask` are both handed to the reviewer, and no human approval is raised. On the timeline the tool card first carries the approval request, so "AI is approving" can be seen. The reviewer sees only the messages the person has sent and what is about to be done: the tool, the effective arguments, which agent, why it is being reviewed (the decision reason), and whether it is in the sandbox. It does not see assistant replies, tool results or subagent messages. It is asked exactly once and given no tools.
7. The reviewer decides allow: the approval result on the same tool card is allowed, and then the call executes as usual. The reviewer decides deny: the model sees "AI review denied this operation: " followed by the reason it gave, and the call is not passed on to a person.
8. The reviewer's answer is not the agreed "allow or deny, high or low risk, one-sentence reason": the approval ends as unavailable, and the model sees "AI review is unavailable, and this operation was denied: " followed by the failure reason.
9. The reviewer times out, or the node that initiated the review crashes before the deadline: at the deadline patrol records the approval as timed out and denies it as AI review unavailable, without reviewing again and without passing it to a person. A result that comes back after patrol has already written the timeout is discarded; the row committed first ends it.
10. The usage of the reviewer's call this time enters neither the model call record nor this step's step count; it is recorded only in the review information carried when the approval ends.

## Then

- A denial after asking a person and an approval timeout have the same shape: first one approval-ending row, then the call ends and is no longer executed.
- Denied by a person, denied by timeout, denied by AI and AI unavailable are each one plain sentence, and the model can tell them apart.
- One blocking has exactly one ending row. The ending row committed first takes effect.
- A product tool's own wait timing out goes through the wait ending, and the call ends in failure.
- AI review is intelligent unattended operation: unsure and ask by name are both handed to the reviewer, and there is no human approval. The reviewer's conclusion is the final conclusion.

## Glossary

- **Approval suspension**: the wait after the disposition conclusion is to ask a person or hand to the AI reviewer, while the call has not been dispatched and the conclusion has not come back.
- **Tool wait**: a wait the tool opens on its own once it is executing, for example a question from a product tool. Its timeout is a failure, not an approval denial.
- **AI reviewer**: when the attitude is AI review, the separate model call that looks on a person's behalf at an operation that is unsure or asks by name.
- **AI review unavailable**: the review failed or timed out. Handled as a denial, not passed to a person.
