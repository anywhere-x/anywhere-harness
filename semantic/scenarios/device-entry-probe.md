---
id: device-entry-probe
title: Liveness probe: cannot connect is a truthful result, not a rejection
proves: [DO-05, RS-02]
edge: [服务接口：探活一台关机的设备]
---

# Liveness probe: cannot connect is a truthful result, not a rejection

English | [中文](device-entry-probe.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. The product holds two device
definitions, given with the request as needed: `{id: local, type: local, root: <temporary directory>}`
(a local device) and `{id: down-1, type: http, base_url: …, token: <transport envelope>}` (a
transport stand-in simulating a connection failure — that machine is powered off). On the engine
side there is no device list and no cached device state.

## When

1. `POST /v1/devices/probe`, the request body carrying `local`'s `device` definition: capabilities are
   queried once on the spot, handing back `reachable: true`, `latency_ms`, `protocol_version`,
   `capabilities`, `system_info` and `root` (the device root's absolute path, where the product's
   file picker starts).
2. The same route with `down-1`'s `device` definition: hands back `reachable: false` plus `error`
   (the device-side error code) and `detail` — HTTP 200, not 503 and not a rejection.
3. The `device` definition lacks `id`, or the `type` is not recognised: rejected as
   `DEVICE_NOT_FOUND`. The engine has no "which devices this deployment knows" to check against;
   the judgement is made only on the definition this request brings.
4. Probe twice in a row: both really connect to the device — the engine does not cache probe
   results, nor start background polling for this (RS-02).
5. Issue a capabilities-only probe against a device authorised for read capabilities only, then a
   full probe against the same device. Another request writes the capabilities-only option as a string.

## Then

- A probe is "ask once, answer once": reachability is a fact on the spot, not a state the engine
  remembers (DO-05, RS-02).
- A powered-off device hands back `reachable: false` and an error code: by this the product greys it
  out in the interface, with no need to tell "the device is broken" from "the engine is broken"
  (DO-05).
- The engine has no device list to enumerate (`GET /v1/devices` has been deleted): the product's
  device list is its own declaration, and the powered-off device is in it too (DO-05, RS-01).
- When reading capabilities only, it successfully hands back the directory the device declares,
  omits the system information and triggers no system-information authorisation check. A full probe
  keeps the authorisation result of the system-information operation, and a non-boolean option is
  rejected as `INVALID_ARGUMENT` (DO-05).
