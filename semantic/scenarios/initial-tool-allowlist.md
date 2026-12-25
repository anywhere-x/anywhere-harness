---
id: initial-tool-allowlist
title: The first assembly keeps the built-in tool allowlist the configuration declares
proves: [CF-01, TL-05, R-08]
---

English | [中文](initial-tool-allowlist.zh.md)

## Given

The request configuration allows only the built-in tool `Read`. The assembly layer builds the complete initial tool manifest from the agent role and the allowlist, and hands that manifest to the Runtime with the first StepAssembly.

## When

1. Generate the initial manifest with the official manifest constructor per `tools=[Read]`.
2. Create the Runtime and read the tool manifest the model will use.

## Then

- The first manifest contains exactly `Read`, and does not add `Write`, `Bash`, the orchestration tools or other unallowed tools back in.
- The manifest the assembly layer hands over is the authoritative result of the current configuration; the Runtime installs that manifest and does not expand it again by the default tool families.
- The existing test injection that constructs a Runtime directly from fixed parameters does not affect the official assembly manifest.

## Glossary

- **Allowlist**: the set of built-in tool names the request configuration explicitly allows.
- **Initial manifest**: the set of tools the assembly layer hands to the Runtime when the run starts.
