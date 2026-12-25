---
id: archive-pending
title: Pending business before archiving - unread messages, running subagents, results in transit
proves: [IB-10, AR-12, AR-11]
edge: [地基：归档时收件箱里还有没读入的消息, 地基：归档时还有子代理结果在路上, 地基：单独归档某个子代理]
---

# Pending business before archiving - unread messages, running subagents, results in transit

English | [中文](archive-pending.zh.md)

## Given

Reproduced with a real engine process and a scripted model service. Main session `s-ar`, with one subagent `sub-1`.

## When

1. Archiving is requested for the session while the inbox still holds unintaken messages: these messages are saved with the archive block (IB-10), and put back into the inbox as-is on unarchiving.
2. Archiving is requested for the session while a subagent is still running or a subagent result is in transit: archiving is rejected (AR-12) — the precondition of archiving is "no delivery in transit", and no agent is stopped to make the condition hold.
3. Archiving a single subagent on its own: rejected (AR-11) — archiving takes the session as its unit, and a subagent is not an archive target.

## Then

- Unintaken messages are not lost to archiving (IB-10); once put back, they take part in intake and wake as usual.
- With a pending delivery, archiving is rejected and the state is unchanged (AR-12); no agent is stopped in passing.
- The only unit of archiving is the session (AR-11).

## Glossary

- **Archive block**: the journal and inbox content moved out as a whole when a session is archived; put back on unarchiving.
