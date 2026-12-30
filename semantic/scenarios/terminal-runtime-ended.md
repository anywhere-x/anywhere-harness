---
id: terminal-runtime-ended
title: A terminal whose Runtime instance has ended is dismissed by a device fact, not a refusal
proves: [DV-28, DV-30, DV-53]
edge: [执行设备环境：terminal.status 带成对 original_* 且原 Runtime 实例不是当前实例]
---

English | [中文](terminal-runtime-ended.zh.md)

## Given

A caller opened an interactive terminal on a device, and kept the terminal id together with the stable device id and
the Runtime instance id that served the open. The device process later restarted, so the Runtime instance now serving
is a different one and the old terminal handle is no longer in memory. The caller holds a current credential for the
same stable device.

## When

1. The caller asks `terminal.status` with the paired `original_device_id` and `original_runtime_instance_id`.
2. The caller repeats the request with the original Runtime instance that is currently serving, with an unpaired
   member, with a malformed member, and naming another stable device.
3. The same request is made without the current credential, and by a caller the terminal was never opened for.

## Then

- The first request is answered with `state=lost` and `reason=runtime_ended`, naming the original terminal id, the
  original stable device id and the original Runtime instance id exactly as the request gave them; it is not answered
  `RUNTIME_INSTANCE_MISMATCH`, and the answer is produced on the private Local channel and on HTTP alike.
- The request whose original instance is the serving one is answered as an ordinary status lookup of that terminal;
  an unpaired or malformed member is refused as an invalid argument; another stable device is refused and no fact is
  produced.
- Without the current credential, or from another caller, nothing about the terminal is revealed and no fact is
  produced.
- The fact carries no exit code and no claim about the operating-system child process; no input, output or close of
  the old handle is accepted by the serving instance.

## Glossary

- **Runtime instance**: one run of a device process; a restart produces a new instance id and the old handles become
  invalid.
- **Device fact**: an answer the device states explicitly after checking the current credential and ownership, as
  opposed to a refusal the caller would have to interpret.
