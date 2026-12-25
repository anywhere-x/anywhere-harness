---
id: standalone-device-lifecycle
title: Installing a standalone device and restarting it on the original address
proves: [DV-02, DV-03, DV-28, DV-48, DV-51, DE-01, DE-02, DE-03, DE-04, DE-06]
---

English | [中文](standalone-device-lifecycle.zh.md)

## Given

The standalone device is installed on a machine with no product login information. The engine can accept reverse
connections. The device uses a private directory.

## When

1. Configure and start the device through the command line, check the status, restart, stop, then stop again.
2. Connect to the engine as a standalone WS, restart the device and reconnect using the original directory. Try
   to confirm the original address with another set of credentials.
3. Start a direct-connect device through the Node interface and verify the actually usable address.
4. Configure non-loopback plaintext WS: refuse, confirm and restart respectively, then try to switch the address.
   Non-interactive calls omit and explicitly give the plaintext permission respectively.
5. Read a file, execute a command and call MCP with a device operation token. After a restart keep using the
   original token, then try an operation with a wrong token.

## Then

- Configuration and status queries do not start the device; repeated starts produce no second active process;
  after stopping, the status can be verified.
- The standalone device needs no product JWT; a restart obtains the original endpoint and a different run
  instance. Wrong credentials cannot take over the original address.
- Ordinary output contains no credentials. An explicitly obtained operation token can be used for device
  operations and grants no reconnect right.
- A non-loopback plaintext WS first warns of the credential and data risks. Only after explicit consent is that
  address saved and used, and a restart does not ask again. On refusal, non-confirmation or an invalid address the
  original configuration is unchanged; the error explains the reason and does not echo credentials.
- There is no need to enable the execution capability separately or issue a new token; commands and MCP actually
  run on the target device, and a wrong token is refused before execution.
