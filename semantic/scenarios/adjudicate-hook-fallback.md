---
id: adjudicate-hook-fallback
title: Combining synchronous hooks and their failures — deny wins, failure is handled per declaration
proves: [HK-01, HK-03, HK-04, HK-05, HK-06, HK-08, HK-02]
edge: [工具与权限：`hooks` 里写了不认识的键, 工具与权限：同步处理者没写 `on_failure`, 工具与权限：`pre_tool` 改写了参数, 工具与权限：`pre_tool` 改写后的参数不合工具 schema, 工具与权限：两个 `pre_tool` 处理者一个改写、一个拒绝, 工具与权限：`approval` 钩子答 `allow`, 工具与权限：钩子超时]
---

# Combining synchronous hooks and their failures — deny wins, failure is handled per declaration

English | [中文](adjudicate-hook-fallback.zh.md)

## Given

Reproduce with a real engine process and a scripted model service. The product declares a pre-call hook and an approval hook, and every synchronous handler states a timeout and how to handle failure.

## When

1. An unrecognised timing key appears in the configuration: the whole configuration is rejected at the format validation stage. A synchronous handler does not state a failure disposition: it is loaded with the default, deny.
2. The same call hits two pre-call hooks, one rewriting the arguments and one denying: this call is denied and not dispatched.
3. The pre-call hook only rewrites the arguments: the decision, disposition and execution all use the rewritten arguments, and what the dispatch record writes down is also the rewritten ones. When both hooks rewrite, the last in declaration order is adopted. The rewritten arguments do not meet this tool's argument requirements: rejected as a pre-call hook denial.
4. The pre-call hook wants to release a write to `.env`, a file one rule says is not the model's to write: it cannot. It can only deny or rewrite, and the decision goes on as usual and denies it.
5. The disposition is to ask a person, and the approval hook answers allow: released directly, no approval is opened, and no approval appears on this call's tool card either. If one of several approval hooks denies: denied. If all take no stance: continue per the disposition table, asking a person when the person is present and cautious.
6. This time a rule denies the call: the approval hook is not asked at all, the call is refused by the judgement, and the file is not written.
7. The hook times out, cannot be connected, or its response is missing a field: no retry; handled per this handler's failure disposition. So when denied, the model sees a plain sentence such as `The hook failed (timeout). The operation was denied by default.` The handler id, conclusion and failure reason are written into this call's basis. The hook call itself does not enter the journal.

## Then

- Several handlers are called at once: any denial denies; several pre-call rewrites take the last; an approval hook with a denial nowhere and an allow somewhere releases.
- A pre-call hook cannot turn a call into a release. A call a rule denies does not ask the approval hook.
- The default failure disposition is deny, with no retry. When the conclusion was affected, or on failure, the basis keeps who, what conclusion and why it failed.

## Glossary

- **Pre-call hook** means called synchronously before the decision; it can only deny or rewrite the arguments.
- **Approval hook** means called synchronously before the disposition asks a person or hands to the AI; it may allow, deny or take no stance; a call the judgement already allows or denies does not call it.
- **Failure disposition** means the default answer when a synchronous handler's call fails, adopted on timeout, cannot connect or invalid response; when not written, it is deny.
