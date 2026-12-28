---
id: tool-result-order
title: Tool results sent to the model are arranged in declared order, independent of completion order
proves: [M-04, K-16]
edge: []
---

# Tool results sent to the model are arranged in declared order, independent of completion order

English | [中文](tool-result-order.zh.md)

## Given

Session `s-92`, main agent `m`. In step 1 the model hands over three tool calls, in declared order `[A (concurrency-safe), B (has side effects), C (concurrency-safe)]`. A and C each take 1 second, and B takes 3 seconds.

## When

1. The kernel executes in groups by the tool declaration: B (with side effects) executes first on its own in declared order; A and C are dispatched concurrently.
2. The completion order is A → C → B (B is the slowest).
3. This step is done, and the next time the model is asked: before the model socket hands the context to the provider adapter, it reorders the run of tool messages after this assistant message into the declared order A, B, C.
4. The tool-result order received by the provider adapter (any protocol) is A, B, C.

## Then

- In the provider request body the tool results match their order in the assistant message's `tool_calls` (A, B, C), independent of the completion order (A, C, B).
- The three adapters (openai-chat, anthropic, responses) have no reordering logic of their own — sorting happens in only one place, the model socket's common layer.

## Glossary

- **Declared order**: the order of the `tool_calls` array in the assistant message — the order in which the model expresses these calls.
- **Common layer**: the layer in the model socket outside the provider adapters (`reorder_tool_results` in `packages/engine/crates/engine-runtime/src/model_http/request.rs`, ordering by `order_tool_results` in `engine-core/src/lib.rs`), the sole reordering point designated by M-04.
