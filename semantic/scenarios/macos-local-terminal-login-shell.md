---
id: macos-local-terminal-login-shell
title: The macOS workspace terminal starts with the account's login shell
proves: [DV-21]
edge: [执行设备环境：macOS 从会话工作空间打开交互终端]
---

English | [中文](macos-local-terminal-login-shell.zh.md)

## Given

The macOS Rust Device's system account is registered as `/bin/zsh`; an isolated working directory is selected and a restricted terminal is requested.

## When

1. Open an interactive terminal with the command omitted; inside the terminal read the process and environment and try writing inside and outside the authorisation.
2. Open another terminal with an explicit command, and execute one ordinary foreground command.

## Then

- The default terminal's actual process is the account's zsh, loading the login and interactive startup files, the default `SHELL` agreeing with the process, and the current directory coming from the request.
- The login start and commands inside the terminal are constrained by the same write boundary.
- The explicit terminal and the foreground command are both interpreted by the device-declared `/bin/sh`.

## Glossary

- Login shell: the command interpreter registered for the system account, reading the corresponding startup files in login mode.
