---
id: permission-redline-env
title: The engine has no list of sensitive names and no table of dangerous commands — a write to `.env` and a command's wording are decided by the rules and the sandbox
proves: [PM-11, PM-21, PM-22, PM-23, PM-24]
edge: [工具与权限：写 `.env`，没有任何规则提到它, 工具与权限：一条规则 `deny` 了写 `.env`, 工具与权限：一条规则 `ask` 了写 `.env`, 工具与权限：`Bash` 里 `rm -rf /`，没有任何规则提到它, 工具与权限：规则 `deny` 没写 `reason`]
---

# The engine has no list of sensitive names and no table of dangerous commands — a write to `.env` and a command's wording are decided by the rules and the sandbox

English | [中文](permission-redline-env.zh.md)

## Given

The permissions delimit a writable scope and declare no rule at first. The paths only take part in the decision; no real file is written and no real command runs. The engine is asked to decide, one call at a time, a file write to `.env`, a command that writes into `.env`, and a command that deletes the root directory.

## When

1. No rule mentions `.env`: a file write to it inside the write scope is allowed, and a command that writes into it is not refused by the engine. The name `.env` is not treated differently from any other.
2. One rule denies writing `.env`: the file write is denied, the command that writes into it is denied, and an authorized sandbox escape does not lift the denial. Nothing is dispatched. The denial is settled by the judgement, so the approval hook is not asked.
3. One rule asks about writing `.env`: the call is ask by name and waits for a person even when the attitude is proceed. A patch whose last target is that file waits as a whole, and a refusal leaves every file of it unwritten.
4. A command deletes the root directory and no rule mentions it: the engine reads no danger out of the command's text. With a sandbox policy the judgement is allow, to run inside the sandbox, and the sandbox is what stops it. One rule that denies it refuses it like any other command.
5. The denying rule of step 2 is rewritten without a `reason`: the write is still refused, the body the model sees is one plain sentence, and the basis still records this rule's number.

## Then

- The engine keeps no list of sensitive paths and no table of dangerous commands. A file name or a command's wording never by itself decides anything.
- Whether `.env` is protected is the configuration's to say: one `deny` rule refuses it, one `ask` rule asks about it, and with neither it is an ordinary write.
- What a command may touch is the sandbox's to enforce, and whether it may run at all is a rule's to say.
- The body of a denial is plain language, and internal identifiers are not handed to the model raw.

## Glossary

- **Sensitive path** means a path a person considers worth protecting, such as a credential file. It is not an engine concept: the configuration names it with a rule, or it is not protected.
- **Write scope** means the `paths.write.allow` of the permission. A write inside it is trusted; one outside it is unsure and goes to the disposition table.
