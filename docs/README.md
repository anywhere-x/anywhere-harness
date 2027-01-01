# Anywhere Harness documentation

English | [中文](README.zh.md)

This directory contains the public setup, deployment and integration entry points for Anywhere Harness.

## Start here

- [What belongs in the engine?](engine-design.md) explains how the engine, product plugins and the Device divide the work.
- [Repository setup](../CONTRIBUTING.md#setting-up) explains the local toolchain and verification commands.
- [Deployment](../deploy/README.md) covers the single-node and cluster deployment shapes.
- [Contribution guide](../CONTRIBUTING.md) describes the specification, scenario and test workflow.
- [Semantic specifications](../semantic/specs/README.md) (Chinese) define the engine's current behavior and constraints.
- [Integration handbook](integration/README.md) covers HTTP, Node, Java and device integration.
- [Bilingual documentation rules](../.agents/skills/bilingual-docs/SKILL.md) define how English and Chinese documents stay paired.

The specifications, contracts and scenarios are the source of truth for implementation. Guides explain how to use those contracts and should link back to the relevant specification when behavior is normative.

## Glossary

| Term | Meaning |
|---|---|
| Specification | the wording of a constraint; each constraint carries one id. The specifications, contracts and scenarios are the source of truth for implementation. |
| Constraint id | the unique identifier of one constraint, shaped like `L-09`. It is never reused; when a constraint is abolished the id is kept and marked "abolished". |
| Contract | a machine-readable schema beside a specification that defines interface fields and invariants, read directly by code. |
| Scenario | a "Given, When, Then" story that states which constraints it proves. |
| Integration handbook | the guides under `integration/` on HTTP, Node, Java and device integration. It explains how to use the contracts and links back to the specification wherever behaviour is normative. |
| Guide | a document that explains how to use something. A guide is not a source of truth for behaviour. |
