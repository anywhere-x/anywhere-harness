# `@anywhere-x/conversation-data`

Turns the engine's timeline items into ordered, layout-independent conversation entries. It reads
what `@anywhere-x/engine-sdk` returns and decides nothing about how a conversation looks.

## Install

```sh
npm install @anywhere-x/conversation-data
```

It depends on `@anywhere-x/engine-sdk`; install that as well if your code imports from it directly.

## Usage

`projectEntries` sorts engine items by their `(seq, idx)` coordinates and maps each one to zero or
one conversation entry:

```ts
import { projectEntries } from "@anywhere-x/conversation-data";

const entries = [
  { entry_key: "0", seq: 0, idx: 0, last_seq: 1, rev: 1, step: null, run_id: "run",
    kind: "input.received", replaces: [], payload: { messages: [{ content: "question" }] } },
  { entry_key: "1", seq: 1, idx: 0, last_seq: 1, rev: 1, step: 1, run_id: "run",
    kind: "model.call.content", replaces: [], payload: { content: "answer" } },
];

const nodes = projectEntries(entries);
console.log(nodes.map((node) => node.kind)); // ["userMessage", "answer"]
```

`projectConversation` adds the live document and the pending inbox on top of the committed items.
The `/observation` entry (`startSessionObservation`, `projectSessionLive`) coordinates the stream,
history pages and run details behind those projections.

## Documentation

- [Integration handbook](https://github.com/anywhere-x/anywhere-harness/blob/main/docs/integration/README.md)
- [Views and events](https://github.com/anywhere-x/anywhere-harness/blob/main/docs/integration/references/views-and-events.md)
- [`@anywhere-x/engine-sdk`](https://github.com/anywhere-x/anywhere-harness/blob/main/packages/engine-sdk/README.md)

## Terms

- **Conversation data layer**: the layer that turns authorised observation results and pages read on demand into conversation entries usable by any presentation. It owns no server-side fact.
- **Conversation entry**: the client-side projection of one timeline item, keeping its original identity, position and business meaning. Whether it is grouped or hidden is not decided here.
- **Projection**: a representation computed from existing data for another use, without changing the original record.
