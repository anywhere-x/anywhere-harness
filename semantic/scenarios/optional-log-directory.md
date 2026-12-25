---
id: optional-log-directory
title: By default the stream logs are not written to disk; only an explicit directory enables separate file logs
proves: [CF-27]
---

English | [中文](optional-log-directory.zh.md)

## Given

By default the engine uses only stdout/stderr. The deployer may explicitly designate one fixed log directory; the main process and each execution process have different node ids.

## When

1. No log directory is configured; the configuration is loaded and logs are emitted in an environment where file writes are forbidden.
2. An absolute log directory is explicitly provided, and two processes each emit stdout/stderr logs and exit.
3. A relative path, an empty string, a non-string or an unwritable directory is provided; in another case file logging fails while running.

## Then

- The default behaviour creates no directory and opens no log file, and the original stdout/stderr stay usable.
- After explicit enabling, each process writes only its own separate log file, and the stream output stays usable; closing releases only the files it owns and does not close the host streams.
- An illegal configuration or an unwritable directory fails explicitly at startup, echoing neither the original path, credentials nor the underlying exception text.
- A file failure while running produces one safe diagnostic and keeps the stream output; an old log object reference can still write the original stream after closing, and does not access an already closed log file.

## Glossary

- **Stream output**: the stdout/stderr the process hands to the host for collection; the engine creates no log file for it.
- **Log directory**: a fixed absolute directory explicitly chosen by the deployer and written only when file logging is enabled.
