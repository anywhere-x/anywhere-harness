---
id: device-entry-addressing
title: Addressing and boundaries of the device operation entry: the device definition comes with the request, paths follow the device root, agent state is untouched
proves: [DO-01, DO-02, DO-03, DO-04, DO-05]
edge: [服务接口：请求里没带空间定义（本地设备尤其容易漏）, 服务接口：请求里带 `type: local` 但部署是云端形态（`server.local_devices` 不是 `allow`）, 服务接口：读 `../../etc/passwd` 或数据根外的绝对路径, 服务接口：产品改了代理工作目录里的文件]
---

# Addressing and boundaries of the device operation entry: the device definition comes with the request, paths follow the device root, agent state is untouched

English | [中文](device-entry-addressing.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. The product key `pk-admin` identifies
the caller `admin`. In session `s-90` the main agent `m` is working in the working directory
`proj/` on device `local` — that device state lives in the agent's own journal, invisible on the product side and with no need to be seen.

The product holds two device definitions, given with the request as needed, and the engine keeps no copy:

- `device-a`: `{id: local, type: local, root: <temporary directory>}` — a local device whose root is
  a temporary directory, allowed to appear only in the desktop embedded shape (the deployment configuration writes `server.local_devices: allow`).
- `device-b`: `{id: dev-9, type: http, base_url: http://…, token: <transport envelope>}`
  — a device service on another machine, the token being `$enc` ciphertext.

## When

1. `POST /v1/devices/files/list`, the request body carrying the `device` definition (`device-a`) and
   `paths`: the engine builds a connection on the spot by this definition, queries the directory once, and discards it after use.
2. There is no "device list" object in the engine, hence no entry to list devices: the former
   `GET /v1/devices` has been deleted. To know which devices exist, the product can only ask itself — the device
   definitions were only ever in its own requests (DO-05, RS-01).
3. Send the same route once more with the other `device` definition (`device-b`): the engine connects to exactly the one
   in the request. The engine caches no device definition and keeps no cross-request registry.
4. The request body carries no `device` definition: rejected as `DEVICE_NOT_FOUND` (DO-01).
5. The request carries `type: local` while the deployment is the cloud shape (`server.local_devices` not
   `allow`): rejected as `DEVICE_UNSUPPORTED`, without silently degrading to http (DO-01, CF-13).
6. `POST /v1/devices/files/read` reads `../../etc/passwd`: the relative path is resolved against the **device root**
   (a device operation has no session and is resolved against no agent's working directory), resolving to
   `/etc/passwd`, read as usual — this side sets no path boundary; the absolute path `/etc/passwd` likewise
   (DO-04). When it cannot be read, the operating system returns the failure.
7. Through `POST /v1/devices/files/write` (multipart: `meta` carrying `device`,
   `path`, `request_id`, `content` being the bytes) the product changes the
   `proj/app.py` in the agent's working directory: no journal written, no inbox written, no view table written;
   agent `m`'s device state is unchanged, and no reminder is sent to it. The next time the agent `Read`s this file it sees the new
   content — the same stance as a real person editing the file directly (DO-03).
8. Calling `/v1/devices/**` without the product key: 401 `UNAUTHORIZED`; calling it with the device token is likewise
   rejected — the device operation entry belongs to the product surface and recognises only the product key (DO-02, SK-09).

## Then

- The device definition comes with every request, and the engine holds no device list: there is no list entry, and no such thing as "which machines
  this deployment knows" (DO-01, DO-05, RS-01).
- The engine does not verify the caller's relation to the device: any caller holding a valid product credential can connect to the device
  it declares — one deployment is one trust domain, and whoever's request it is bears the responsibility (DO-02). The line of defence is
  the deployment-side `server.local_devices` (default `deny`) and the scope of product credential issuance.
- Device operations belong to no agent: no adjudication, no journal written, no reminder (DO-03).
- Path resolution follows the same rule as the device primitives: a relative path is computed from the device root and an absolute path is used as it is, and the entry
  sets up no second rule of its own; this side sets no access boundary — the product operates on the person's own machine on the person's behalf (DO-04,
  DV-16).
