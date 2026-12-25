---
id: permission-redline-env
title: A write to a sensitive path is a red line — only a person can release it, and under AI review it is denied directly
proves: [PM-11, PM-13, PM-21, PM-23, PM-24, RV-02]
edge: [工具与权限：规则 `allow` 了敏感路径写入, 工具与权限：规则 `deny` 了敏感路径写入, 工具与权限：`proceed` 下写 `.env`, 工具与权限：`ai_review` 下写 `.env`, 工具与权限：`Bash` 里 `echo X >> .env`, 工具与权限：`Bash` 里 `cat .env`, 工具与权限：规则 `deny` 没写 `reason`, 工具与权限：`ai_review` 下的红线写入, 工具与权限：`ai_review` 下的规则 `ask`]
---

# A write to a sensitive path is a red line — only a person can release it, and under AI review it is denied directly

English | [中文](permission-redline-env.zh.md)

## Given

Reproduce with a real engine process and a scripted model service. The main agent is to write a sensitive path such as `.env`,
and also to read it by command or append into it. The permissions are bounded, and the current device has a sandbox.

## When

1. A rule `allow`s the write to the sensitive path: it is still ask by name. `allow` does not override the red line.
2. A rule `deny`s the write to the sensitive path: deny. The rule's denial is stricter than the red line, and can forbid this class of writes outright.
3. The attitude is proceed, and it still goes to write `.env`: the person is still asked. Only a person can release a red line.
4. The attitude is AI review, and it goes to write `.env`: denied directly, handed neither to the AI reviewer nor to a person. AI review is intelligent unattended operation, and for a red line nobody can release it.
   Also under AI review, a rule writes `ask` for another call: handed to the AI reviewer, not asking a person.
5. A command appends content into `.env`: the command's write form likewise counts as a red line, and it is still ask by name.
6. A command only reads `.env`: no red-line approval is triggered. When there is a sandbox policy, that command executes under the sandbox policy sent down.
7. A `deny` rule has no reason written: the body the model sees is one plain sentence, and the basis still records this rule's number.

## Then

- A red line is ask by name, and only a person can release it. Proceed and a rule `allow` both cannot change it; under AI review there is nobody to ask, and it is denied directly.
- Under AI review a rule `ask` goes to the reviewer, and no human approval pops up.
- A rule `deny` can tighten it into a direct denial.
- Reading a sensitive path is not a red line. The body of a denial is plain language, and internal identifiers are not handed to the model raw.

## Glossary

- **Red line** means a write to a sensitive path. The decision is ask by name, and in the disposition only a person can release it; under AI review it is denied directly.
- **Write form** means this call really writes content into some path, including writing a file, redirection, and the targets of `tee`, `cp`, `mv`.
- **Sensitive path** means credential files, credential directories and system directories. Reading them is not blocked; writing them is a red line.
