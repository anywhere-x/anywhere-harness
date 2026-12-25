---
id: ai-review-external-writeback
title: An AI approval writes its conclusion back independently and resumes the original run
proves: [RV-05, RV-06, D-04, D-05, C-09, L-06, W-02]
edge: [工具与权限：审查结果在执行租约释放前或释放后到达, 工具与权限：停止已取消审批后结果才回来, 工具与权限：审批结论写回或唤醒抛出异常]
---

English | [中文](ai-review-external-writeback.zh.md)

## Given

A person requests an action that needs AI approval. The engine has frozen the current action, started the approval and suspended this step; the background approval receives only this person's request and the current action, and holds no execution right of the running run.

## When

1. The reviewer judges allow after the original execution right has been released. The conclusion lands through the formal external entry shared with human approval, and the engine continues the original run.
2. Another approval returns quickly, while the original execution right is still valid. It writes its conclusion as usual and does not change the original execution right; starting an approval still MUST hold a valid execution right.
3. A timeout or stop ends the approval first, and only then does the reviewer return. A duplicate conclusion and a duplicate approval request MUST NOT execute the action a second time, and MUST NOT call the model again; a stop arriving repeatedly still ends the run only once.
4. While the approval is under review, the person modifies the request object elsewhere; the accepted approval keeps using the frozen content. The product and execution identity are kept as metadata of this model call.
5. When writing back the approval conclusion or the wake fails, a bounded failure diagnostic is left. After a process restart, an approval still pending waits for the patrol deadline and does not call the model again.

## Then

- After allow there is exactly one approval-end row, keeping the reason and the review information; the same run resumes, and the action is dispatched and completed exactly once.
- The formal conclusion write-back does not depend on the original execution right and cannot be used to create a new approval or execute a tool; the original advancer that lost the execution right still cannot write the approval start.
- A quick return does not change the original execution right. The first end row to take effect wins, and a timeout, stop or rejection cannot be overridden by a late conclusion.
- After the stop the original run stays idle with the outcome interrupted, and a late approval wakes no new run. A duplicate approval request calls the model only once.
- The diagnostic contains the failed stage and the exception category, and contains no exception body, human request or key. A failure does not retry the model, and a restart does not automatically review again.

## Glossary

- **Formal external conclusion entry**: the shared entry through which a person or an AI reviewer submits the conclusion of an existing approval; it is responsible for first-come-first-served and persistence.
- **Execution right**: the lease held while an advancer runs the model and tools; writing an approval conclusion does not depend on it.
- **Frozen content**: the request and action saved when the approval is accepted; later changes to the object do not change it.
