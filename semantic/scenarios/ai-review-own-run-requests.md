---
id: ai-review-own-run-requests
title: Approval reads only the user requests of this agent's current run and its previous two real runs
proves: [RV-03, RV-04, V-26]
edge: [工具与权限：子代理审批，本轮收到初始任务及后续任务，父代理已切到另一轮, 工具与权限：当前及前两次真实执行含空消息执行、多条请求，或当前执行未开始]
---

English | [中文](ai-review-own-run-requests.zh.md)

## Given

The main agent receives requests from a human; a subagent receives the tasks the parent agent assigns it. The reviewer receives only the legitimate user requests already intaken in the current run of the agent being approved and in the most recent two real runs before it, and the current action.

## When

1. The main agent hands a task to the subagent through the real dispatch flow; the subagent intakes the task and requests an action that needs approval; follow-up tasks may also be intaken within the same run. The parent agent then switches to another round and receives a different request.
2. The main agent and the subagent each have four real runs, each possibly with several user requests; after the current run there is another run. In another window one of the previous two runs has no user request.
3. The window contains at the same time assistant replies, tool results, peer reports, messages with an illegal origin or a forged identity field, and inputs not attributed to a run. When approval is requested again midway through the current run, only the requests already intaken at that moment are taken.
4. When the current run number is missing or the run has not started, an approval fact is still requested to be constructed even where same-numbered input exists; in another main-agent run an old authorisation is voided by a real rewind, then a new run is started, and the run is reopened after another rewind.
5. The reviewer receives the current action and produces one conclusion; an explicit reply-language requirement in the task decides the language of the approval reason, and English tool arguments do not change that language.

## Then

- The initial task and the follow-up tasks of the same round in the real dispatch flow enter the subagent's approval model input; the main agent's human requests and changes of the parent agent's current run do not affect the subagent's window.
- The window selects the current and the previous two runs by the start order of this agent's real runs, not by number, message count or a count of runs that have user messages; a run without messages still occupies a slot. The oldest runs and the runs after the current one are excluded, and every legitimate request of each round in the window is kept with its raw text and arrival order.
- Only intaken requests are included; a later request appears only after it has been intaken. When the current run number is missing or the run has not started, the request list is empty, and no other run is fetched instead nor is a run deemed to exist on same-numbered input alone.
- Inputs outside the window and not attributed to a run, other agents' journals, assistant replies, tool results, peer reports and messages with an illegal origin all do not enter the approval model input, and a forged identity field cannot change the type check.
- The old authorisation and run in a rewind's dead zone do not enter the approval, nor do they crowd out the two previous runs that are still valid; another rewind works the same way. If the specified current run has already been voided by a rewind, the request list is empty. The window and the raw requests come from the same committed view snapshot. When earlier history is added, still only the target run window is read, and the number of journal reads is zero.
- The input still has only two parts, the user requests and the current action; the action keeps the tool, the effective arguments, the agent display name, the decision, the reason and the sandbox facts; one approval calls the model exactly once and without tools.
- The review criteria keep the requirement that an explicit reply language takes precedence, and otherwise the language of the most recent non-empty user request is used; a Chinese approval reason for a Chinese-language subagent task is written back as is, and the language is not chosen from English tool arguments.

## Glossary

- **User request**: a legitimate request intaken by the agent being approved; the main agent receives requests from a human, and a subagent receives the tasks the parent agent assigns it and the follow-up tasks.
- **Run window**: this agent's current run and the two real runs immediately before it in start order, including runs without user requests.
- **Current action**: the tool call awaiting approval this time and its decision facts.
