# @anywhere-x/device

English | [中文](README.zh.md)

Run the Rust Device without a desktop app, or create a Device host from Node. The CLI and the SDK ship together. Installation, import, help and status do not start a Device. Node 22.16 or later is required. Install the matching optional native package for the current OS/architecture; do not use `--omit=optional`.

```sh
npm install -g @anywhere-x/device
anywhere-device config                     # interactive; only when explicitly requested
anywhere-device config --show
anywhere-device start
anywhere-device status
anywhere-device restart
anywhere-device stop
```

## Configure one transport

```sh
anywhere-device config --type ws --engine-url https://engine.example.com
anywhere-device config --type https --host 0.0.0.0 --port 8443 --cert /etc/device/server.pem --key /etc/device/key.pem
anywhere-device config --type http --host 127.0.0.1 --port 8080
```

Choose one line, then run `start`. After changing a running profile, run `restart`. HTTP without TLS is loopback-only. HTTPS needs the server certificate chain and an owner-private key. On Windows that is an access-list fact, the counterpart of `chmod 600` on POSIX: the certificate must not be writable by another account, and the key may be read by this account, `SYSTEM` and administrators alone, and by nobody else (`icacls <file> /inheritance:r /grant:r <account>:(F)`). A wildcard listen address is not a client URL: give clients the server name covered by the certificate. Use HTTPS/WSS for remote Engines. Engine URLs may have a deployment prefix. The selected Engine must accept reverse connections and have its master keyring configured. The independent connection does not require a product JWT. A client calling through the Engine still needs valid Engine access and the Device operation token.

### Explicit plaintext WS on a trusted network

`config` accepts `http://` or `ws://` for a remote Engine. The CLI warns that credentials and file contents can be intercepted or changed in transit. Enter `y` or `yes` to save that connection. Pressing Enter or answering `n` keeps the previous configuration. Restart uses the saved choice; configuring another address requires a new choice. This does not enable remote HTTP listeners or downgrade HTTPS/WSS.

Without a terminal, plaintext remote WS is rejected unless the command explicitly opts in:

```sh
anywhere-device config --type ws --engine-url http://engine.example.com:8788 --allow-insecure-ws
```

For `startDevice` in Node, set `allowInsecureWebSocket: true` only for the chosen plaintext WS connection. A secure URL or a loopback address needs no exception.

`start` runs a background host. `stop` addresses the private control socket, never a saved process ID. Add `--identity-dir /absolute/private/directory` to **each** command to select another profile. Defaults are `~/Library/Application Support/AnywhereDevice` on macOS, `~/AppData/Local/AnywhereDevice` on Windows and `~/.local/state/anywhere-device` on Linux. Use a dedicated directory (0700 on POSIX), outside workspaces and shared folders. The host uses private files instead of prompting for an interactive keychain unlock. No administrator privileges are required. On Unix the full path to `control.sock` must fit in 103 bytes; choose a shorter `--identity-dir` if necessary.

## Give a client access

```sh
anywhere-device token --out /absolute/private/new-token-file
```

Use a private destination directory (on Windows the file must inherit a private ACL). This explicit export creates a new private file; it does not replace existing files. Never paste the token into logs, command-line arguments or a repository. Transfer only this operation token and the `endpoint` (WS) or service URL (HTTPS). Never share the identity directory. **The same operation token authorizes files, shell commands, background processes and MCP on the selected Device.** This includes previously issued tokens; no new token, endpoint or extra launch setting is required. Anyone with access to this credential and a reachable service can operate the Device as its system account. Review who holds existing tokens before upgrading. Use a dedicated, least-privileged account and encrypted transport. Per-request sandbox requirements and resource ownership checks still apply. Interactive terminals require separate PTY support.

## Node

```js
import { startDevice } from '@anywhere-x/device';
const device = await startDevice({ type: 'ws', engineUrl: 'https://engine.example.com' });
try {
  const { endpoint } = device.status();
  await deliverToTrustedClient(endpoint, device.operationToken());
  await waitForShutdown();
} finally {
  await device.stop();
}
```

`startDevice` also accepts `{ type: 'https', host, port, tls: { certFile, keyFile } }` and loopback `{ type: 'http', host, port }`. `identityDir` selects a private profile and `executablePath` selects a trusted binary; there is no environment variable for it. The independent CLI takes the same path as `--device-binary`. `createHostedDevice` is the lower-level entry for an existing product host with an explicit operating scope, product authentication and endpoint persistence callbacks. The independent CLI does not use those callbacks.

## Resolve the Device executable

`deviceExecutable()` returns the absolute path of the Device executor of the platform package `@anywhere-x/device-<os>-<cpu>` that matches the operating system and CPU it runs on. An Engine platform package carries the Engine alone; the Device executor is reached through this package:

```js
import { deviceExecutable, verifyDeviceExecutable } from '@anywhere-x/device';

const device = await deviceExecutable();
await verifyDeviceExecutable(device);
```

The result is read from exactly one package, named from `process.platform` and `process.arch`. Nothing is searched on `PATH` or anywhere else. The platform package's manifest must state that platform, name the executable the platform uses and state the Device protocol this package speaks, because a Device of another protocol could not pair with the Engine. `deviceExecutable()` does not open the executable; `verifyDeviceExecutable()` reads it and compares it with the SHA-256 in the manifest, which `startDevice` does before it starts a Device from the package. `deviceExecutable()` raises `ERR_DEVICE_PLATFORM_PACKAGE_MISSING` when the platform package is not installed, and `ERR_DEVICE_PLATFORM_PACKAGE_INVALID` when its manifest is unreadable, describes another platform, carries no Device entry or states another Device protocol; `verifyDeviceExecutable()` raises the latter when the content differs from the digest or the path is not the one the package names. A file the operating system cannot read is reported by the operating system's own error, not wrapped.

This package holds two things under one name: the Node code of the reverse-WS Device (`startDevice`, `createHostedDevice`) and the resolution of where the Device executable is. They are kept apart inside the package, and both are imported from `@anywhere-x/device`. Whether the resolution moves into a package of its own is an open question that has not been ruled on; it is registered as issue registration Q-0078, which records the two ways to settle it and what each costs.

## Terms

- **Endpoint**: Engine-issued WS address. The address alone grants no access.
- **Operation token**: credential a client presents on Device requests.
- **Reconnect credential**: private proof scoped to the profile and target Engine address. The Engine stores only its verifier. Keep the directory across restarts; losing it loses the binding. A new runtime cannot reuse old terminal or process handles.
