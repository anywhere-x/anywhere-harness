---
id: tool-adjudication
title: Each source of the decision speaks one way, and the conclusion takes the strictest
proves: [PM-21, PM-22, PM-24]
edge: [工具与权限：两条规则都命中同一次调用，一条 `allow` 一条 `ask`]
---

# Each source of the decision speaks one way, and the conclusion takes the strictest

English | [中文](tool-adjudication.zh.md)

## Given

The permissions of the main agent's current run delimit a writable scope, and there is also one rule that writes the tool as `allow`. The person is present, and the attitude is cautious.

## When

1. The model writes `.env`, and one rule denies writing it while another rule allows this tool. The rule source speaks deny, and the conclusion is deny; the model can see the reason the rule wrote. Move the `allow` rule to the front of the array and decide again: still deny. The engine keeps no list of dangerous names or commands of its own: without the denying rule this write is decided like any other, by the scope and the rules.
2. The model calls a read-only tool. The read-only source speaks trusted, and it is done directly.
3. The model writes a file: with the path inside the write scope, it speaks trusted and is done directly; with the path inside the denial list, it speaks deny; with it in neither, it speaks unsure, the person is present and cautious, and so the person is asked.
4. Some tool itself declares that this call needs a person's confirmation, and speaks unsure. An `allow` rule can lift this one to trusted. The same `allow` cannot lift a rule's `deny`.

## Then

- Each source speaks only one way: the rule, the path and read-only are each computed on their own.
- The conclusion takes the strictest one, and there is no order among sources.
- `allow` only changes unsure into trusted, and does not override deny. Whether a person is asked after unsure depends only on presence and attitude.

## Glossary

- **Source** means a party that speaks for itself at decision time, for example a rule, the path, the read-only declaration.
- **Trusted** means the decision is that it can be done directly.
- **Unsure** means no source vouches for this operation, or the tool itself requires confirmation.
