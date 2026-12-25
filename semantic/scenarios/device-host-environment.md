---
id: device-host-environment
title: The Rust device keeps working files after a restart, and old handles become invalid
proves: [DV-06, DV-30, DV-33]
---

English | [中文](device-host-environment.zh.md)

## Given

The host starts the Rust device for the platform, providing the device identity, access credentials and run permissions. The data root is empty, and the host allows commands and interactive terminals.

## When

1. Connect to the device through HTTP and write and read a file.
2. On the same instance explicitly submit the same append-to-file command request twice.
3. Start an interactive terminal; after receiving output cancel the observation and query the original terminal's status.
4. Shut the device down and restart it with the same device identity. Send the old command request and the old terminal query to the new instance, then check the data root.

## Then

- The file write and read succeed. The device declares no deduplication, so the command actually appends once on each delivery.
- After the observation is cancelled, output stops arriving, and the original terminal is still running.
- The restart produces a new run instance. The new instance refuses to bind the old instance's command and terminal query, and the old request produces no extra side effect.
- The data root contains only the two files written by requests. No identity file, lock file, request log or database is created during start, running or exit.

## Glossary

- Run instance: the identity produced each time the device process starts, used to judge whether requests and handles belong to the current process.
