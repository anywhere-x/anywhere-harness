# `@anywhere-x/engine-runtime`

Starts and stops an anywhere engine child process with the executable the host provides. This package does not distribute the engine. `startEngine()`
reads the actual listen address from the child's stdout ready line `Engine started: http://…`; the host then reaches
the engine's HTTP interface through `@anywhere-x/engine-sdk`.

## Start and stop

```ts
import { startEngine } from "@anywhere-x/engine-runtime";

const engine = await startEngine({
  executablePath: "/opt/anywhere/bin/anywhere",
  env: { ANYWHERE_ALLOW_PRODUCT_REGISTRATION: "true" },
});
console.log(engine.baseUrl);
await engine.stop();
```

You can also set the environment variable `ANYWHERE_ENGINE_BIN` before starting the Node host and omit `executablePath`.
The explicit argument wins; when neither is provided the call fails immediately. Relative paths resolve against the host's working directory at call time; `PATH` is not searched.
Stopping is idempotent: it first asks the child to exit gracefully and terminates it forcibly only after a timeout.

When startup times out or the engine exits before it is ready, `startEngine()` rejects with an `EngineStartupError` whose `message`
reports the timeout, exit code or signal. On an exit before readiness, `diagnostic` can carry the SQLite schema
version mismatch diagnostic emitted by the engine, for human-readable logs. The startup flow still judges by the stdout ready line and the real process state;
raw stderr never enters the error. When the executable cannot be started, the structured error returned by the operating system is preserved.

## Data and configuration

Use `dataDir` to choose the engine's data root and working directory. A caller-supplied directory is kept after stopping; when omitted, a temporary directory that cleans itself up is created.
The optional `config` is a deployment configuration object, for example:

```ts
const engine = await startEngine({
  dataDir: "/data/my-engine",
  config: {
    server: { deployment_mode: "single", host: "127.0.0.1", local_devices: "allow" },
    components: {
      store: { type: "sqlite", config: { path: "engine.db" } },
      message_bus: { type: "in_process", config: {} },
    },
    auth: { allow_product_registration: true },
  },
});
```

The configuration is written to `engine-config.json` under the data root, and its access is restricted before any content is written. An explicit `host` and `port`
override the corresponding values in the configuration object, and `port: 0` lets the engine choose a free port. The SDK uses the address returned by the ready line.

Archived content is cleaned up automatically by the engine's patrol; the default retention is 7 days (604800 seconds). The host can override it with a positive finite number of seconds in `config.server.archive_retention_s`.
`config.server.allow_archive_delete` is off by default; once enabled, an authenticated product can use
`client.deleteSession({ session_id, request_id })` to permanently delete its own archived sessions.
After a deletion, the tombstone of the session id and the product ownership are kept. Later write requests on that session return `SESSION_NOT_FOUND`.

## Build and verify

From the repository root, run `npm run build --workspace @anywhere-x/engine-runtime` to compile the launcher.
`npm test --workspace @anywhere-x/engine-runtime` tests process management and configuration passing with Node child processes; no engine binary is needed.

## Glossary

| Term | Definition |
|---|---|
| Runtime entry | `startEngine` and `stopEngine`, used to manage an external engine process. |
| Ready line | The line printed to stdout once the engine has started, carrying the actual listen address. |
| Data root | The working directory of the engine child process, and where relative data paths and the temporary configuration land. |
