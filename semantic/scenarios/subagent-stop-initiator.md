---
id: subagent-stop-initiator
title: The user closing a subagent and the main agent stopping a subagent show different reasons
proves: [DC-07, S-05, R-12, O-04, SA-08]
---

English | [中文](subagent-stop-initiator.zh.md)

## Given

The same session has a main agent and an executing subagent; the subagent may be outputting a model answer or executing a tool.

## When

1. A product user actively clicks to close a subagent, and the stop delivery takes effect.
2. In another round the main agent calls the stop-subagent tool, and the stop delivery takes effect.
3. Read the subagent's timeline and state again; the stop delivery is delivered repeatedly.
4. Deliver again with the same delivery identity but a different stop initiator, and observe the existing outcome.

## Then

- A product user closing a subagent is declared as stopped by the user; the main agent's tool stop is declared as stopped by the main agent, and both deliveries explicitly carry the stop initiator.
- The run termination reason, the model's half-finished output, the tool interruption and the corresponding model reminder all keep the actual stop initiator; the reasons in the timeline and the state agree.
- Re-reading and repeated delivery rewrite neither the stop reason nor end or hand back a result again; reusing an already-effective identity but changing the initiator conflicts and affects no later run.
- The subagent still accepts user messages only from the main agent; distinguishing the stop source does not change the message role.

## Glossary

- **Stop initiator**: the product user or the main agent that actually decides the stop, declared by the request producer.
