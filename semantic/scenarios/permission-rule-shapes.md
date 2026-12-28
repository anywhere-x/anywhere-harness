---
id: permission-rule-shapes
title: How rules are written, and when several hit at once the strictest is taken
proves: [PM-02, PM-21, PM-22, PM-24]
edge: [工具与权限：规则数组为空、写操作在 `write.allow` 之外, 工具与权限：两条规则都命中同一次调用，一条 `allow` 一条 `ask`, 工具与权限：规则里写了拼在名字中间的通配符, 工具与权限：规则带了工具不认识的匹配式（如给 `Bash` 写 `path_matches`）, 工具与权限：`match` 里的路径是相对路径、模式写成绝对路径]
---

# How rules are written, and when several hit at once the strictest is taken

English | [中文](permission-rule-shapes.zh.md)

## Given

Reproduce with a real engine process and a scripted model service. The product writes permission rules in the request configuration.
The person is present, and the attitude is cautious.

## When

1. The rule array is empty, and the model wants to write a path outside the write scope. The path source speaks unsure, no other source speaks, and the decision is unsure; the person is present and cautious, so the person is asked.
2. The same call hits two rules at once, one `allow` and one `ask`. Swap the two and decide again: both times it is ask by name. `allow` can only lift unsure to trusted, and does not override ask by name.
3. A rule's tool name is written as a wildcard in the middle of a name: the whole configuration is rejected at the format validation stage.
4. A path matcher the command tool does not know is written for it: this rule does not hit this call, and is not treated as hitting everything.
5. The path in the arguments is relative and the pattern is written as absolute: no hit. Matching compares the arguments as is, with no conversion between relative and absolute paths.

## Then

- When no source speaks the conclusion is unsure, and it is then disposed by presence and attitude.
- When several rules hit at once the strictest is taken, independently of array order.
- A tool name allows only a whole-segment wildcard and an exact full name; an argument matcher written wrongly quietly does not hit, and does not widen the permission.

## Glossary

- **Unsure** means the decision when no source vouches for this operation.
- **Ask by name** means a rule wrote `ask`. The engine has no list of sensitive paths of its own, so a path is asked about only because a rule says so.
- **Strictest** means deny is stricter than ask by name, ask by name is stricter than unsure, and unsure is stricter than trusted.
