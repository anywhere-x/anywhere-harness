# `@anywhere-x/conversation-skeleton`

Headless building blocks for a conversation view: a store for projected entries, row derivation,
fold groups, scrolling and motion. The skeleton does not interpret entry kinds; the product supplies
the render hooks for its own cards.

## Install

```sh
npm install @anywhere-x/conversation-skeleton
```

It depends on `@anywhere-x/conversation-data`, which depends on `@anywhere-x/engine-sdk`. Mounting a view
requires a DOM; deriving rows does not.

## Usage

The `/classic` entry applies the classic style's folding and pin rules to entries produced by
`@anywhere-x/conversation-data`, and the stylesheet ships as `@anywhere-x/conversation-skeleton/classic.css`:

```ts
import { projectEntries } from "@anywhere-x/conversation-data";
import { ConversationStore, deriveRows } from "@anywhere-x/conversation-skeleton";
import { classic } from "@anywhere-x/conversation-skeleton/classic";

const entries = [
  { entry_key: "0", seq: 0, idx: 0, last_seq: 2, rev: 1, step: null, run_id: "run",
    kind: "input.received", replaces: [], payload: { messages: [{ content: "question" }] } },
  { entry_key: "1", seq: 1, idx: 0, last_seq: 2, rev: 1, step: 1, run_id: "run",
    kind: "tool.ended", replaces: [], payload: { name: "Read", outcome: "completed" } },
  { entry_key: "2", seq: 2, idx: 0, last_seq: 2, rev: 1, step: 1, run_id: "run",
    kind: "model.call.content", replaces: [], payload: { content: "answer" } },
];

const store = new ConversationStore("session");
store.reconcile(classic.project(projectEntries(entries)));

// Rows are derived from the stored nodes on every change.
const rows = deriveRows(store.state.nodes);
for (const row of rows) {
  // A row is a `runBlock` (with nested content rows), a `single` entry or a `fold` group.
  const content = row.kind === "runBlock" ? row.rows : [row];
  console.log(row.kind, content.map((inner) => (inner.kind === "single" ? [inner.item] : inner.items).length));
}
```

`ConversationView` wires the store, `deriveRows` and `RenderList` together and mounts them through
the render hooks the host provides.

## Documentation

- [Integration handbook](https://github.com/anywhere-x/anywhere-harness/blob/main/docs/integration/README.md)
- [Views and events](https://github.com/anywhere-x/anywhere-harness/blob/main/docs/integration/references/views-and-events.md)
- [`@anywhere-x/conversation-data`](https://github.com/anywhere-x/anywhere-harness/blob/main/packages/conversation-data/README.md)

## Terms

- **Skeleton core**: the client code that derives rows from structural declarations and manages row reuse, scrolling and release. It reads only the structural fields and does not interpret entry kinds or the engine protocol.
- **Skeleton style**: the set of rules, layout and motion that decide how entries are shown. `classic` is the current Anywhere conversation experience.
- **Presentation node**: one row of structural declaration that a style hands to the core. Business content passes through to the renderer.
- **Conversation entry**: the client-side projection of one timeline item, produced by `@anywhere-x/conversation-data`. The core never interprets its kind; the product supplies the render hooks.
- **DOM**: the browser's element tree. Reusing a row means keeping the same element and its updatable component instance mounted.
- **Projection**: a representation computed from existing data for another use, without changing the original record.
