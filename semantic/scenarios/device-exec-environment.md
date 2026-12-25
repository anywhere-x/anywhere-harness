---
id: device-exec-environment
title: In-session device script environment - isolation and encryption
proves: [CF-28, CF-17, CF-19]
edge: [地基：设备的 `exec.env` 含非法名称、NUL 或与目标设备操作系统冲突的重复名称, 地基：设备的 `exec.env` 含 `$enc` 而部署没有主密钥环，或信封在执行前解不开, 地基：设备的 `exec.env` 里某变量与设备基础环境同名, 地基：下一轮完整配置省略了某设备的 `exec.env`]
---

# In-session device script environment - isolation and encryption

English | [中文](device-exec-environment.zh.md)

## Given

Two sessions of the same product use the same execution device, which can be connected either in-process or over HTTP. One configuration contains ordinary literal values, an empty string and a product-wrapped `$enc` variable; the engine is deployed with a master key ring.

## When

1. The session delivers the `exec.env` of the complete device configuration; on the way in, the encrypted leaf is sealed as `$secret`; the parent agent and the dispatched subagent read the same device declaration.
2. A system or installed program found through PATH is executed at the command and PTY entries on macOS, Linux and Windows.
3. The Agent starts a command on the device: the engine delivers this device's whole table with the execution request, literals as-is and sealed values decrypted only in this outbound request; the device merges the variables into the process environment. The command completes in the foreground or exceeds the wait budget and moves to the background.
4. Another session declares different values for the same device; executions without a declared script environment, commands executed directly by the product and the MCP port each use the same device.
5. The next complete configuration removes this device's script environment, and a command is started afterwards; the process already moved to the background keeps running.
6. Illegal script environments are submitted separately: an empty name, a name containing `=`, a name or value containing NUL, a name that is `$enc` or `$secret`, a duplicate name conflicting with the device operating system; and a table with a sealed value that cannot be unsealed before execution.

## Then

- The Agent script gets the literal values and the empty string; the subprocess and the same process already moved to the background keep using the original copy; the parent agent and the subagent get the same table.
- The plaintext of an encrypted variable appears in neither the parent agent's nor the subagent's journal; approval records, dispatch facts, model prompts and device environment reminders contain no variable value and no variable name either.
- Different sessions do not pollute each other, later executions without the variables cannot get them, and the device host's global environment is unchanged; commands executed directly by the product and MCP do not inherit.
- Whether the user terminal inherits is decided by the product and is not proven here: the engine injects no variables into the terminal.
- After the script environment is removed, newly started commands cannot get it, and already running processes keep the original environment.
- Every illegal table is explicitly rejected without starting a process, the error states that this device's `exec.env` is the problem, and carries no variable value; a sealed value that cannot be unsealed is likewise rejected, not starting with a missing variable.
- Both command and PTY obtain the device platform's trusted base PATH. Unix includes the standard system directories and the common local program directories; Windows includes the system directory, the PowerShell directory and the standard Node installation directory. The product-declared `exec.env` takes effect on top of the base environment.

## Glossary

- **Script environment**: the in-session device environment declared by `devices.list[].exec.env`.
- **Sealed envelope**: a master-key-encrypted inline `$secret` value.
