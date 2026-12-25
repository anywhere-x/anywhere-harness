# Contributing

English | [中文](CONTRIBUTING.zh.md)

This guide tells you how to start developing once you have the Anywhere Harness source: how to set up, how the code is organised, what path a change takes, and how to prove it broke nothing else.

Before proposing a feature, read [What belongs in the engine?](docs/engine-design.md). Describe a normal run and a crash halfway through it. Which decisions belong to the product, and which facts must the engine preserve?

**If you are an agent:** read [AGENTS.md](AGENTS.md) first. It is the construction rulebook for this repository — the test order, the delivery gates and the things that must not be done — and it points to the `develop-harness` skill. This guide is the same workflow written for people.

## First, understand how this repository works

Development here follows one line: **specification → scenario → test → implementation → verification**.

- The **specification** is the only authority on what the engine does. Each constraint is one numbered sentence (such as `R-06`, `TL-02`). The implementation answers to it.
- A **scenario** is a story a person can read — given, when, then — that declares which constraints it proves.
- **Tests** attach to scenarios through the `@scenario` marker.
- The **consistency check** confirms that the specification, the registries, the scenarios and the test markers do not contradict one another.

So changing the engine is not "edit the code". **Work out first which constraints the behaviour you are changing belongs to**, then decide whether this is a specification gap (the spec is missing it or has it wrong) or an implementation deviation (the spec is right, the code is not). The two take different paths.

Enter the specification through the [specification overview](semantic/specs/README.md); the [global principles](semantic/specs/01-foundation/principles.md) explain why the engine is designed the way it is, so read those first.

## Setting up

You need:

- **Node 24** — `npm run setup` rejects other versions
- **Rust 1.95.0** with `rustfmt` and `clippy` — `packages/engine/rust-toolchain.toml` pins the version, and rustup installs it for you
- **Git**

From the repository root:

```sh
npm ci
npm run setup      # 安装工具和依赖；首次会安装一份用于测试的 PostgreSQL
npm run doctor     # 逐项检查本机是否就绪，失败项会给出修法
```

`npm run setup` checks the Node version, checks the Rust toolchain, installs Node dependencies, builds the admin console and prepares the PostgreSQL the database contract tests use. It installs into a fixed location inside the repository and does not touch a system database; if that location is already occupied it tells you which environment variable points it elsewhere.

## How a change goes

### 1. Align: work out what to change

When a request is vague, or conflicts with an existing constraint, **do not guess the intent**. Read the relevant design, restate what you are about to do in its own words, and confirm you understood before touching anything.

Then judge the impact — which constraints and which open issues this change touches:

```sh
node .agents/skills/develop-harness/scripts/map.mjs --index              # 规范索引
node .agents/skills/develop-harness/scripts/map.mjs --changed <你改的文件…>   # 影响区域与阻塞项
```

### 2. Change the specification

If the change alters a behaviour, change the constraint's wording in the specification first, and the edge-scenario table beside it. Constraint numbers are **never reused**: a new constraint gets a new number; a retired one keeps its number and is marked "abolished".

If you hit a question you cannot settle, register it under `semantic/issues/` instead of deciding on your own.

### 3. Write the scenario

Under `semantic/scenarios/`, write the event as given, when, then. The story MUST read as a story, and it declares which constraints it proves.

### 4. Write the failing test first

Mark the test with `@scenario` and confirm it **fails before you touch the implementation** — otherwise it proves nothing.

### 5. Implement

Implement to the scenario. Follow the implementation principles in [AGENTS.md](AGENTS.md).

### 6. Verify

From the repository root, in this order:

```sh
npm run test:env     # 核对本机的锁定 Rust 依赖
npm run check        # 规范与场景的一致性检查
npm test             # Rust 工作区测试 + Node 包测试
```

All three MUST really exit 0. Then confirm there is no blocker in the area your change touches:

```sh
node .agents/skills/develop-harness/scripts/map.mjs --changed <你改的全部文件…>
```

It has passed only when the output says `no blockers`.

A bug fix takes the same path: **write the scenario that reproduces it first**, then decide whether it is a specification gap or an implementation deviation.

## Changing documentation

Public documentation in this repository is maintained in English–Chinese pairs: `foo.md` is English, `foo.zh.md` is Chinese and `foo.i18n.yaml` is the consistency record. A change to either side updates the other, then re-records:

```sh
node .agents/skills/bilingual-docs/scripts/verify-translation-pairing.mjs --write <文件>
npm run check:i18n
```

The rules are in [bilingual-docs](.agents/skills/bilingual-docs/SKILL.md). The specification corpus under `semantic/` is currently Chinese only and is not in the pairing scope.

## Command reference

| Command | Effect |
|---|---|
| `npm run setup` | Install tools and dependencies |
| `npm run doctor` | Check that the machine is ready |
| `npm run test:env` | Check the locked Rust dependencies |
| `npm run check` | Specification–scenario consistency |
| `npm test` | Full test: the Rust workspace, then each Node package |
| `npm run test:dev` | The targeted test entry for development |
| `npm run build` | Sync contracts and build the SDK and admin console |
| `npm run check:i18n` | Bilingual documentation pairing check |
| `node .agents/skills/develop-harness/scripts/serve.mjs` | Open the semantic map: each constraint's status and every open issue |

`npm test` cleans and rebuilds the shared SDK `dist`; **do not run it in parallel with another build that depends on the SDK**.

## A few rules to know

- **Changes already in the working tree are not yours.** Do not `stash`, `reset` or `clean` someone else's work.
- **`.harness/` is written by the test tooling only.** Put no hand-made file there.
- **Never make a check green by skipping a test, loosening an assertion or swallowing an exception.** A failure means find the root cause.
- **A flaky failure is still a failure.** "It passed the next time" does not mean the problem is solved.
- **API keys, tokens, private keys and unredacted business data stay out of logs, ordinary responses and the repository.**

The full rules are in [AGENTS.md](AGENTS.md).

## Glossary

| Term | Meaning |
|---|---|
| specification | The only authority on what the engine does; every constraint carries a unique number. |
| constraint number | A unique identifier such as `R-06`; never reused. |
| scenario | A given–when–then story that declares which constraints it proves. |
| impact judgement | Working out which constraints and open issues a change touches. |
| affected area | The constraints, modules and scenarios a change touches directly or indirectly. |
| blocker | An unmet condition inside the affected area; all must be cleared before merge. |
| semantic map | Each constraint's status, computed from the semantic material, test markers and code paths. |
