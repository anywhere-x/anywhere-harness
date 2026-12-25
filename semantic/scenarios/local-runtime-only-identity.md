---
id: local-runtime-only-identity
title: A local device pairs its private channel by run instance only
proves: [DV-26, DV-28, DV-29, DV-33, DV-35]
---

English | [中文](local-runtime-only-identity.zh.md)

## Given

The host starts the local device through a dedicated pipe. The device reference used by business is managed by the host.

## When

1. Start the executor without passing a device id, and check the handshake, file-operation receipts and control requests.
2. Send a write carrying the old run instance id to the new instance, then submit an old-format frame carrying a device id.

## Then

- The device does not need to know the host's device reference. The handshake, commands, receipts and the local fingerprint carry no device id, and controlled execution still matches by the original request and authorised identity.
- A request for the old instance is explicitly refused, an old-format frame cannot pass the protocol check, and neither produces a write.
