---
id: permission-midrun-and-stop
title: Permissions change only at the next step, and stopping a subagent still needs a decision first
proves: [PM-05, PM-06, PM-21]
edge: [工具与权限：执行中途收紧了某个工具的规则或换了开关, 工具与权限：对 `StopSubagent` 声明 `ask`]
---

# Permissions change only at the next step, and stopping a subagent still needs a decision first

English | [中文](permission-midrun-and-stop.zh.md)

## Given

Reproduce with a real engine process and a scripted model service.
The main agent's run has got to step 3; the product has changed the request configuration midway.

## When

1. Mid-run, a tool's rule is tightened, or presence or attitude is switched: it takes effect from the next step. An approval already initiated in this step is not voided.
2. Declare `ask` for the orchestration tool that stops a subagent: the stop also asks by name, and only stops for real after the person confirms. When no source speaks, this call is decided as unsure, and then disposed per the switches.

## Then

- Within one step the permissions at the start of this step apply.
- Orchestration tools have no built-in exemption, and go through the same decision and disposition as other tools.

## Glossary

- **Step boundary** means the safe point between two steps of a run. The configuration switches to a new copy here.
- **Ask by name** means a rule wrote `ask`; in the disposition a person is asked when present, and it is denied when absent.
