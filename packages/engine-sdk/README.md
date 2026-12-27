# `@anywhere-x/engine-sdk`

The TypeScript SDK for the anywhere engine. It wraps the service interface contract
(HTTP + JSON, `semantic/specs/05-sdk/`) into a convenient API for a product's frontend and
backend; engine internals (journal, lease, delivery table) are invisible to it.

## Shape

- **One package, two entries**: `@anywhere-x/engine-sdk` (product backend, holds the product service key)
  and `@anywhere-x/engine-sdk/browser` (frontend data layer; never touches keys, reaches the engine
  through relay endpoints on the product backend).
- **API shape aligned with `@anywhere-x/engine-sdk`**: errors carry `code` / `retryable` / `category` /
  `recovery`; the streaming interface is `SseConnection` (`events` is an `AsyncGenerator`;
  `break` unsubscribes).
- **Ids go in the request body, not the URL** (SK-12): paths contain only resource and action
  names, and read endpoints are POST too; session/agent/process ids and paging cursors are placed
  in the body by the SDK, while method signatures still take positional arguments.
- **The engine does not manage devices** (DO-01): there is no "list devices" endpoint, and every
  device operation request carries its own `device` definition
  (`{id, type: "local"|"http", root?, base_url?, token?}`).
- **Translate only, never decide**: no scheduling, no caching of engine state, no judging on the
  engine's behalf -- the same principle as the entry layer.

## Typed request configuration

The SDK validates the detached JSON snapshot passed to `submitSessionInput` against the submission
schema, including full configurations and patches. The separately packaged `RequestConfig` schema
provides the generated types and helpers `validateRequestConfig(value)` and `assertValidRequestConfig(value)`.
Invalid input throws the local `RequestConfigValidationError` (a `TypeError`) before any HTTP request.
Errors contain declared field locations and validation categories, never values or dynamic JSON keys.
See [request configuration types and validation](./docs/api-reference.md#request-configuration-types-and-validation).

This is a structural check only. The SDK keeps the original declaration without filling defaults,
expanding permissions, resolving resources, inferring model identity or decrypting `$enc` values.
The engine owns admission, configuration resolution and normalization.

HTTP MCP declarations accept `timeout_s` as a total per-request deadline, including response reads:

```ts
const config: RequestConfig = {
  mcps: [{ name: "browser", transport: "http", url: "https://product.example/mcp", timeout_s: 150 }],
};
```

It must be finite, greater than zero and at most 300 seconds; the engine defaults it to 30 seconds.
The SDK preserves omission and never fills a default. This is independent of startup timeouts and
applies only to HTTP; STDIO retains device-managed deadlines. Stopping an in-flight HTTP MCP tool
sends best-effort `notifications/cancelled` for its original RPC id and closes only that request.
Delivery does not confirm termination or roll back side effects; interrupted results can remain unknown.

## Conversation device script environment

A message config may declare `devices.list[].exec.env`, a map of literal strings or `{ "$enc": "..." }` envelopes.
It applies only to Agent script execution on that device in this conversation, including delegated Agents using the
same device and processes promoted to background. Each message carries a complete configuration snapshot. It never
changes existing processes, the device global environment, interactive Terminal sessions, MCP, file operations, or
model requests. Environment values are never included in environment notices or model config projections.

Use `sealValue(value, transportPublicKeyPem)` to create an encrypted value. The engine reseals encrypted variables
for persistence and opens them only when starting a script; deployments without a master keyring reject encrypted
execution variables rather than persisting plaintext. An empty string is valid. Names cannot contain `=` or NUL; `$enc` and `$secret` are reserved envelope names and cannot be variable names;
values cannot contain NUL; Windows rejects duplicate names ignoring case.

The device SDK executes a single command with `device.exec(command, { env: { NAME: "literal value" } })`.
These device-wire values are already strings: the conversation encryption envelope is resolved by the engine before
the device call. Both `LocalDevice` and HTTP `DeviceClient` follow this contract; Terminal `env` is independent.

## Device protocol consumer (not a Runtime readiness claim)

`DeviceRequestClient` consumes the generated `@anywhere-x/device-protocol` contract; it does not
implement device operations, access policy, the ledger, or a second clock/fingerprint algorithm.
`connectDeviceRequestClient` uses only the authoritative `GET /v1/device/identity` and `POST /v1/device`
HTTP binding. Anonymous discovery is a TLS-source candidate: authenticated capabilities must
match device, Runtime instance and protocol version before the client binds it; pairing is decided
by that version alone and no contract digest takes part. An explicit
`stableDeviceId` for the low-level constructor must come from device-produced/verified identity,
not a product `device_ref`, URL, name or token hash.

```ts
import { connectDeviceRequestClient } from "@anywhere-x/engine-sdk";

// Produced by the trusted product backend from the authenticated user and
// their explicit device selection. Never borrow a random Agent session.
const device = await connectDeviceRequestClient({
  endpoint, credential: deviceCredential,
  authorizationContext: { kind: "direct_device", authorization_context_id: explicitDeviceAuthorizationId },
});
const prepared = await device.prepare("file.move", {
  root, from: "before.txt", to: "after.txt", overwrite: false,
}, { requestId: stableBusinessRequestId });
const reply = await device.send(prepared);
// Inspect the declared reply.state/result; HTTP200 is not execution success.
```

Every preparation captures parameters/context before awaiting its authenticated clock probe;
resending preserves the original identity, sample, deadline and fingerprint. If admission is no
longer provable, the SDK refuses to dispatch; recovery is a new typed `request.status` request,
not a silent new execution ID. Response identity/fingerprint mismatches and facts from another
protocol version fail closed. `DeviceRequestClient` covers JSON request/facts/auth/clock consumption;
the friendlier `DeviceClient` is a thin mapping onto the same dispatcher rather than a second path.
Runtime readiness, unified Local, follow streaming, product routes and closed-package/native
integration require their own later evidence.

## Quick start (product backend)

The product surface only accepts JWTs signed with a product private key (CF-16), and model keys
can only be delivered as an `$enc` envelope (CF-17). Full steps are in the
[integration guide](./docs/integration.md).

```ts
import {
  AnywhereClient, jwtAuth, observationPreviews, observationTimeline,
  probeProductIdentity, registerProduct, sealValue,
} from "@anywhere-x/engine-sdk";
import type { WorkspaceDefinition } from "@anywhere-x/engine-sdk";

// Local registration requires auth.allow_product_registration=true. Store the returned key securely.
const reg = await registerProduct({
  baseUrl: "http://127.0.0.1:8787",
  name: "My product",
});

const { identity } = await probeProductIdentity({ baseUrl: "http://127.0.0.1:8787",
  privateKeyPem: reg.private_key_pem, productId: reg.product_id });
const client = new AnywhereClient({
  baseUrl: "http://127.0.0.1:8787",
  auth: jwtAuth(reg.private_key_pem, reg.product_id, {
    productAuthVersion: identity.product_auth_version, productKeyVersion: identity.product_key_version,
  }),
  authorizationContextId: explicitDeviceAuthorizationId,
});

// Seal the model key into an $enc envelope (the engine always rejects plaintext keys)
const apiKey = sealValue(process.env.MODEL_API_KEY!, reg.transport_public_key_pem);

// Retain the creation request ID for retries of the same creation.
const session = await client.createSessionNext({ request_id: crypto.randomUUID() });

// The accepted receipt confirms the input is in the inbox.
await client.submitSessionInput({
  session_id: session.session_id,
  request_id: crypto.randomUUID(),
  input: { kind: "message", text: "Hello", title: "Greeting" },
  config: {
    agent: { model_policy: { model_id: "chat" } },
    models: [{ id: "chat", provider: "openai-responses", name: "gpt-4o-mini",
      base_url: "https://api.openai.com/v1", api_key: apiKey }],
    permission: { preset: "workspace_default" },
  },
});

// Later messages can reuse the effective configuration.
await client.submitSessionInput({
  session_id: session.session_id,
  input: { kind: "message", text: "Continue" },
});

// Read the first screen and follow updates. Pass an AbortSignal from the screen or request.
async function follow(signal: AbortSignal) {
  for await (const state of client.subscribeSessionUpdates(session.session_id, { signal })) {
    if (!state.snapshot) {
      clearSession(); // A reset is followed by a fresh first screen.
      continue;
    }
    render(state.snapshot, observationTimeline(state), observationPreviews(state));
  }
}

// Direct Device operations carry a workspace with its Device definition (DO-01).
const workspace: WorkspaceDefinition = {
  id: "work", path: "/Users/me/work", device: { id: "dev-1", type: "local", root: "/Users/me/work" },
};
await client.exec(workspace, { command: "ls -la" });
await client.filesWrite(workspace, "/Users/me/work/a.txt", new TextEncoder().encode("hi"));
```

Use `readSessionTimeline(sessionId)` for a one-time read of the first screen. The same method
accepts `{ before }` for an older history page or `{ run_id }` for the full contents of one Run.
Pass the same `agent_id` to reads and subscriptions when observing a child agent. Keep each
agent's pagination and subscription positions separately.

An older-page request returns either `{ items, before }` or `{ reset: { reason: "history_changed" } }`.
When a read returns `reset`, discard that agent's cached history and in-flight history results,
then load its first screen again. A page with `before: null` marks the end of the current history.

For product-owned non-agent operations against an HTTP Device Runtime, use the direct client exported as `connectDevice` from the same package. It carries the runtime credential only in the backend and does not create an engine business request:

```ts
const device = connectDevice({ deviceId, endpoint, credential, root });
await device.files.read("src/app.ts");
await device.exec("git status --short", { cwd: root, apply_sandbox: false });
```

`AnywhereClient` remains the engine client for agent sessions, permissions, approvals, process ownership, and agent execution. The two clients have different authority boundaries.

Use `connectLocalDevice` for a local Rust Device over private IPC. To make the host's Rust Device available through an Engine connection, use `createRustReverseDevice` to open the reverse WebSocket. Call `disconnect()` to retire just the WebSocket, or `close()` to also stop the owned Device process.
The host authenticates the connection with `getProductToken`. A different authenticated Engine client can use the same `endpoint` with a valid Device credential. Each operation retains that client's own authorization context; sharing the address does not share terminal or process handles.

## Frontend data layer (through the product backend relay)

The frontend uses the product's same-origin relay. The relay authenticates the viewer, checks
session access, and signs engine requests with the product key (SK-09). It forwards the request
bodies to `/sessions/timeline/read` and `/sessions/updates/subscribe`.
The stream relay preserves the SSE event names, data and IDs. Here `sid` and `signal` belong to the screen.

```ts
import {
  connectSessionUpdates, observationPreviews, observationTimeline, observeSession,
  openingShape, TransportError,
} from "@anywhere-x/engine-sdk/browser";

const states = observeSession({
  async readOpening() {
    let response: Response;
    try {
      response = await fetch("/api/anywhere/sessions/timeline/read", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ session_id: sid }),
        signal,
      });
    } catch (error) {
      throw new TransportError("Session timeline request failed", error, "safe");
    }
    if (!response.ok) throw new Error(`Session timeline request failed (${response.status})`);
    const opening: unknown = await response.json();
    if (!openingShape(opening) || opening.snapshot.session_id !== sid) {
      throw new Error("Unexpected session timeline response");
    }
    return opening;
  },
  connect: cursor => connectSessionUpdates({
    url: path => `/api/anywhere${path}`,
    fetchFn: fetch,
    authHeaders: {},
    async parse(response) {
      throw new Error(`Session subscription failed (${response.status})`);
    },
  }, "/sessions/updates/subscribe", sid, cursor, signal),
}, sid, signal);

for await (const state of states) {
  if (!state.snapshot) {
    clearSession();
    continue;
  }
  render(state.snapshot, observationTimeline(state), observationPreviews(state));
}
```

## Reliability model (required reading)

| Mechanism | What the SDK does | Spec basis |
|---|---|---|
| Idempotency | Retain the original `request_id` and payload for an exact retry. Supply the ID before dispatch when the product needs to recover from a lost receipt. | SK-01/SK-03, RQ-01/02 |
| Version numbers | The SDK accepts a replacement for a committed timeline item only when its `rev` increases. An update replaces the session snapshot as a whole. | [Session observation](https://github.com/anywhere-x/anywhere-harness/blob/main/semantic/specs/05-sdk/contracts/next-design-schemas/sessions/observation.schema.json) |
| SSE | The session observer applies the whole `update` and yields the merged state. After the consumer processes that state, the observer acknowledges the update and can reconnect from its cursor. Live previews leave the cursor untouched. A `reset` rebuilds from a new first screen. | [Session observation](https://github.com/anywhere-x/anywhere-harness/blob/main/semantic/specs/05-sdk/contracts/next-design-schemas/sessions/observation.schema.json) |
| Errors | `EngineError.code` is a closed catalog (`ERROR_CODES`, including `RUN_NOT_FOUND`); truthful forms (`not_active`/`not_found`) are return values, not exceptions | 05-sdk/errors.md |
| Webhook notifications | Delivery may be lost, duplicated, or out of order. Use arrival to trigger a fresh read of the session timeline. | SV-04/SV-05 |

## Docs

- [Integration guide](./docs/integration.md): start the engine, install the SDK, register the
  product, seal keys, run the first session
- [API reference](./docs/api-reference.md)
- [Reliability guide](./docs/reliability.md)
- [Runnable examples](https://github.com/anywhere-x/anywhere-harness/blob/main/packages/engine-sdk/examples/)

## Tests

```bash
cd packages/engine-sdk && npm test
```

`npm test` runs the Node SDK suites, including local HTTP/TLS fixtures and contract generator
checks. `npm run test:unit` runs the focused SDK tests. Both commands build the SDK first and
run without an engine service.

## Glossary

- **Request configuration**: the complete product declaration sent with one user message.
- **Configuration shape**: declared fields, types and fixed structures; it excludes runtime resource facts.
- **Transport envelope**: a `$enc` value encrypted for the engine; the SDK preserves it without opening it.
