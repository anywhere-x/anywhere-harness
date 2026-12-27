# Product integration guide

For product backend / frontend teams connecting to the engine: **install the SDK → register the
product → run one session end to end**.
The same public API is used by desktop and cloud products. Use the released SDK with matching Engine and Device protocol versions.

## Where the engine is: you only need two things

The engine exists in three forms, and **the integration code is exactly the same** -- always HTTP +
JWT, only the address and the source of credentials differ.

| Form | Where the engine runs | Where you get the address | Where you get credentials |
|---|---|---|---|
| **Desktop embedded** | Installed on this machine with the product and started by the desktop product's host process (loopback port on the local machine) | The host process tells you once it starts (e.g. `http://127.0.0.1:<port>`) | The product private key the host process holds; or the host signs on your behalf |
| **Cloud** | Our service; the product does not care where it runs | The fixed address we give you | The private key you get after registering the product (or one we provision for you) |
| **Local development self-test** | A process you start on your own dev machine | `http://127.0.0.1:8787` | You start the engine yourself and register the product yourself |

The desktop host uses `startEngine` from `@anywhere-x/engine-runtime` with the packaged `anywhere-engine`
path and the product's engine data directory. The returned `baseUrl` is the actual listener
address. Cloud products use their provisioned address and credentials. For an isolated local
startup, see [engine forms](https://github.com/anywhere-x/anywhere-harness/blob/main/docs/integration/references/engine-forms.md).

---

## 0. The big picture

```text
product frontend (browser / desktop renderer)
   │  SSE / HTTP (relayed through the product backend; the frontend holds no keys)
   ▼
product backend ── HTTP + JWT (RS256) ──►  engine service (address in the table above)
                                     │
                                     └─ device (the machine that runs commands and reads/writes files)
```

The product only sees session ids, agent ids, views and the event stream. Engine internals such as
the journal, leases and the delivery table are invisible to the product.

---

## 1. Install the SDK

The SDK is published to the public npm registry as `@anywhere-x/engine-sdk`, currently version
**0.1.0**.

### 1.1 Use the public registry

The public npm registry is the default. A project `.npmrc` is not required. If a product uses a custom registry, keep its credentials in the user's npm configuration, never in the repository.

### 1.2 Install

```sh
npm i --save-exact @anywhere-x/engine-sdk@0.1.0
```

### 1.3 Two entries

| Entry | For | Notes |
|---|---|---|
| `@anywhere-x/engine-sdk` | Product **backend** | Holds the product private key, signs, sends requests, reads views |
| `@anywhere-x/engine-sdk/browser` | Product **frontend** | Depends only on `fetch` and the relay address; never touches keys |

The frontend reaches the engine through a set of relay endpoints on the product backend (SSE
passthrough + timeline + agent status); the frontend cannot obtain the product private key.

---

## 2. Integration flow (product backend)

### 2.1 Step one: register the product and get the private key (once only)

The engine generates an RSA key pair for the product and **returns the private key once, on the
spot**. The product backend is responsible for storing it in its own key management.

```ts
import { registerProduct } from "@anywhere-x/engine-sdk";

const reg = await registerProduct({
  baseUrl: "http://127.0.0.1:8787",
  name: "My product",
});
// reg = { product_id, name, private_key_pem, transport_public_key_pem }
// Persist private_key_pem securely before proceeding.
```

The host explicitly sets `auth.allow_product_registration: true` for local loopback registration.
Its default is false: cloud products are provisioned by the authenticated administrator.
Valid stored credentials are reused. If a local registration response or private key is lost,
register again with the original `productId` to replace that product's key without changing its
sessions or state. A ciphertext decryption failure requires explicit recovery, never silent registration.
Ordinary `rotateProductKey()` requires the current valid private key and explicit record/auth/key CAS values.

### 2.2 Step two: sign a fresh JWT for every request

The product private key signs a product JWT: `iss` is the product id and `aud` is `anywhere-engine`.
Current product auth/key versions are required; the maximum lifetime is 300 seconds. User ownership
and multiple engine targets belong to the product, using owned connection IDs. `product_revision`
returned by identity is only a record CAS revision for management/rotation; it does not enter JWTs.

```ts
import { AnywhereClient, jwtAuth, probeProductIdentity } from "@anywhere-x/engine-sdk";

// Explicit connection validation; never retry a failed business request with a refreshed identity.
const baseUrl = "http://127.0.0.1:8787";
const { identity } = await probeProductIdentity({ baseUrl, privateKeyPem, productId });
const client = new AnywhereClient({
  baseUrl,
  auth: jwtAuth(privateKeyPem, productId, {
    productAuthVersion: identity.product_auth_version, productKeyVersion: identity.product_key_version,
  }),
  authorizationContextId: explicitDeviceAuthorizationId,
});
```

`bearerAuth(...)` may inject an already valid JWT unchanged. It does not sign or refresh tokens;
arbitrary static strings are rejected by the product surface.

### 2.3 Step three: seal the model key into `$enc`

The engine **rejects plaintext keys**: `model.api_key` must be a `{"$enc": "..."}` envelope --
ciphertext encrypted with the engine's transport public key. That way the key never appears in
plaintext in a request body, a log or the journal.

```ts
import { sealValue } from "@anywhere-x/engine-sdk";

const { public_key_pem } = await client.transportKey();   // the copy returned at registration works too
const apiKey = sealValue("sk-real-model-key", public_key_pem);   // → { $enc: "..." }
```

### 2.4 Step four: create a session, send a message

**Creating a session only creates the main agent** (no run, no current task, no config). Optional
`background_messages` supplies ordered initial context without copying or executing history; use
`(await client.context(sourceSessionId, sourceAgentId)).background_messages` as the source. Incomplete
tool batches must be completed or trimmed by the product before creation, otherwise creation is rejected.
Optional creation `metadata` is product-defined session data echoed in View Agent; it is separate from message
metadata and never enters model input. It remains stable across conversation rewind and recovery.

Submit a complete configuration with the first message. Later messages can reuse the effective
configuration or provide a recursive `config_patch`.

```ts
const session = await client.createSessionNext({ request_id: crypto.randomUUID() });
await client.submitSessionInput({
  session_id: session.session_id,
  request_id: crypto.randomUUID(),
  input: { kind: "message", text: "Hello", title: "Greeting" },
  config: {
    agent: { model_policy: { model_id: "chat" }, system_prompt: "You are a coding assistant." },
    models: [{ id: "chat", provider: "openai-responses", name: "gpt-4o-mini",
      base_url: "https://api.openai.com/v1", api_key: apiKey, context_window_tokens: 128000 }],
    permission: { preset: "workspace_default", name: "Product workspace mode" },
  },
});
```

The `accepted` receipt confirms the input is in the inbox. Use the timeline and SSE to observe execution.

```ts
await client.submitSessionInput({
  session_id: session.session_id,
  input: {
    kind: "message",
    text: "Look at this screenshot",
    images: [{ media_type: "image/png", data: pngBase64 }],
  },
});
```

The [execution configuration](../contracts/request-config.schema.json) defines the accepted fields.

#### Permission preset references, permission display names, and subagents

When a product offers common permission modes it sends `permission.preset`, and the engine looks it
up, expands it fully and merges it with explicit config.
Switches, paths and the like are overridden by the corresponding explicit value per the original
contract; explicit `rules` are appended after the preset's rules and must not replace them and drop
the preset's `ask` and `deny`.
When a product assembles a mode itself it marks it with `permission.name` and submits the complete
concrete permissions; `name` is passed through and echoed verbatim and takes no part in permission
computation, rule matching or AI review. The two fields may coexist, and neither may be dropped
when reading back or re-saving.
The authority is [PM-25, PM-26, PM-28](https://github.com/anywhere-x/anywhere-harness/blob/main/semantic/specs/03-tools/permissions.md); the full
field description is in the [API reference](./api-reference.md#permission-config-and-echo).

Subagents support preset references too. For example, with parent permissions `full_ask` you can
configure the narrower permission fragment below:

```json
{
  "preset": "readonly",
  "name": "Code review mode"
}
```

The fragment goes in `config.subagents[].permission`. The engine expands the preset and then
validates it under the original narrowing rules; the result must not exceed the parent permissions,
and the parent's `presence`, `attitude` and `reviewer` still come from the parent agent. When
permissions are widened, the error names the actual field; "can only narrow" must not be read as
forbidding `preset`, and the request must not be made to pass by deleting only `preset` or only the
permission object.

For a product mode with no engine preset, use `name` plus concrete permissions and leave `preset`
unset:

```json
{
  "name": "Product custom workspace mode",
  "presence": "attended",
  "attitude": "cautious",
  "paths": { "write": { "allow": ["{workspace}", "{tmp}"] } },
  "description": "Working directory and temp directory permissions declared by the product"
}
```

This is a root permission config; a subagent only supplies the allowed references, display names
and narrowing fragments, and does not copy the parent's handling switches.
`name` does not stand in for full permissions and does not by itself create authorisation; an
unknown `preset` still returns `INVALID_CONFIG` even when the rules are written out in full.
The engine owns the complete preset definitions, so the SDK and the product must not keep their own
copy of the path table and thereby miss the rules the preset carries. There is no custom preset
registration endpoint today.

### 2.5 Step five: read the run results

Use the session timeline for a one-time read. The first page aligns the snapshot, timeline items
and observation cursor at one commit. Use its `before` cursor to read older items or pass a Run ID
from the timeline to read that Run's full contents.

```ts
const sessionId = session.session_id;
const opening = await client.readSessionTimeline(sessionId);
if (opening.before) {
  const older = await client.readSessionTimeline(sessionId, { before: opening.before });
  console.log(older.items.length);
}
const run = opening.items.find(item => item.kind === "run");
if (run?.run_id) {
  const detail = await client.readSessionTimeline(sessionId, { run_id: run.run_id });
  console.log(detail.items.length);
}
```

For continuous observation, call `subscribeSessionUpdates(sessionId, { signal })`. It loads the
first page, opens SSE from that page's cursor and yields the merged state. After a disconnect it
resumes from the applied cursor. A reset reloads the first page. See the
[reliability guide](./reliability.md#3-session-sse-apply-updates-before-advancing-the-cursor).

Other commonly used entries (full list in the [API reference](./api-reference.md)): `stopSessionRun`,
`rewind`, `forkSession`, `archive` / `unarchive`, `respondToSessionBlock` (answering an approval or tool question), `agents` / `subagents` / `context`, direct device access
(`probeDevice` / `filesRead` / `filesWrite` / `exec`, each request carrying its own device
definition), and background processes (`processes` / `processLog` / `stopProcess`).

### 2.6 Device operations: the device definition goes in the request body

The product owns its device catalogue and stable identities. Use the Device SDK for direct Local IPC and HTTPS access from the product host. Use the selected engine for reverse WS access or to check whether that engine can reach an HTTPS device. Every `/v1/devices/*` request includes its workspace and complete device definition. Configure `authorizationContextId` on the authenticated `AnywhereClient` for the direct device selection.

```ts
import type { WorkspaceDefinition } from "@anywhere-x/engine-sdk";

const workspace: WorkspaceDefinition = {
  id: "work",
  path: "/srv/work",
  device: { id: "dev-2", type: "http", root: "/srv/work", base_url: "https://device.example", token: sealedToken },
};

await client.probeDevice(workspace);
await client.exec(workspace, { command: "ls -la" });
await client.filesWrite(workspace, "a.txt", new TextEncoder().encode("hi"));
// files/write is multipart/form-data: meta (JSON, with workspace/path/request_id/create_new?)
// + content (raw bytes). The SDK assembles it; you never touch the boundary.
```

### 2.7 Frontend

Use `observeSession` and `connectSessionUpdates` from `@anywhere-x/engine-sdk/browser` with your
product's same-origin relay. The relay authenticates the viewer, checks session access and signs
the engine requests. It forwards the POST bodies to `/sessions/timeline/read` and
`/sessions/updates/subscribe` and preserves each SSE event name, data and ID. The browser
observer applies first-screen and live updates using the same state helpers as the backend
observer. See the working [browser relay example](../README.md#frontend-data-layer-through-the-product-backend-relay).

---

## 3. Six contracts to remember

| # | Contract | Why |
|---|---|---|
| 1 | **Send full config with the first input** | Later messages may reuse the effective configuration |
| 2 | **Model keys can only be `$enc`** | Plaintext is always rejected; keys never reach logs or the journal |
| 3 | **Keep the original input `request_id`** | If the receipt is lost, observe the input by that ID in the timeline and SSE |
| 4 | **"Truthful forms" are return values, not exceptions** | `not_active`, `not_found`, `already_exists`, `reachable: false`, `timed_out: true` are all 200 responses, so branch on them instead of catching |
| 5 | **Apply each committed update as a unit** | Replace the session snapshot and merge items by `item_id` and increasing `rev` before advancing the observation cursor |
| 6 | **Error codes are a closed catalog** | `EngineError.code` (the closed catalog `ERROR_CODES`) plus `retryable` / `category` / `recovery`; do not judge by `detail` text |

Use `EngineError` for an engine rejection, `TransportError` for a network failure and
`ProtocolError` for an invalid response. Check the operation's resend safety before retrying.
If an input receipt is lost, follow the input by its original request ID in the session timeline
and SSE.

---

## 4. Troubleshooting table (all actual messages seen in testing)

| Symptom | Cause | Fix |
|---|---|---|
| `401 UNAUTHORIZED product not registered` | The private key used does not belong to any registered product | Run `registerProduct` first, or confirm that `product_id` and the private key are a pair |
| `401 UNAUTHORIZED missing product credentials` | A token is missing, invalid or has stale product auth/key versions | Explicitly validate the connection and current versions, then use `jwtAuth(privateKeyPem, productId, identityOptions)`; do not auto-refresh/replay the failed request |
| `400 INVALID_CONFIG` + a field name | A config key name, a required field, a preset reference or the narrowing result is invalid | Locate it by field; for an unknown `preset` fix the reference, and for a product-assembled mode use `name + concrete permissions`. If a legal subagent preset is rejected field by field, the contract is out of sync -- do not paper over it by deleting the permission object |
| A request with `api_key` is rejected | Plaintext key | Seal it into `$enc` with `sealValue` |
| Requests time out / cannot connect | Address, port, network reachability | Check the address with the deployment owner; when the engine has no primary keyring configured, requests carrying keys also fail |
| `TypeError: ... not async iterable` | Iterating the return value of `streamSessionUpdates(...)` directly, which is a `Promise<SseConnection>` | Iterate `(await client.streamSessionUpdates(sessionId, cursor)).events` |

---

## 5. A self-check script to get through in one go

Save the snippet below as `onboard.mjs` (Node 20+) and run it against the engine address the
deployment gives you. If all five steps pass, authentication, keys, config, views and the event
stream all work end to end.

```js
import { AnywhereClient, jwtAuth, registerProduct, probeProductIdentity, sealValue } from "@anywhere-x/engine-sdk";

const baseUrl = process.env.ANYWHERE_BASE_URL ?? "http://127.0.0.1:8787";

console.log("1 alive:", await (await fetch(`${baseUrl}/healthz`)).json());

const reg = await registerProduct({ baseUrl, name: "onboard-demo" });
const { identity } = await probeProductIdentity({ baseUrl, privateKeyPem: reg.private_key_pem, productId: reg.product_id });
const client = new AnywhereClient({ baseUrl, auth: jwtAuth(reg.private_key_pem, reg.product_id, {
  productAuthVersion: identity.product_auth_version, productKeyVersion: identity.product_key_version,
}) });
const apiKey = sealValue(process.env.MODEL_API_KEY ?? "sk-demo", reg.transport_public_key_pem);

const session = await client.createSessionNext({ request_id: crypto.randomUUID() });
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
console.log("2 session created:", session.session_id, session.status);

const sessionId = session.session_id;
console.log("3 session status:", (await client.readSessionStatuses([sessionId])).items[0]?.result);
const opening = await client.readSessionTimeline(sessionId);
console.log("4 timeline items:", opening.items.length);

const observation = await client.streamSessionUpdates(sessionId, opening.observation_cursor, {
  signal: AbortSignal.timeout(15_000),
});
try {
  const { value: frame } = await observation.events.next();
  if (frame?.event !== "live_snapshot") {
    throw new Error(`Unexpected first observation frame: ${frame?.event ?? "stream ended"}`);
  }
  console.log("5 subscription connected");
} finally {
  await observation.events.return(undefined);
}
```

---

## 6. Where to look up structural semantics

The SDK's types give you **shape** only. To understand why each item is the way it is -- when the
configuration takes effect, how `rev` is merged, what the tool card and run card
payloads mean, and when each error code appears -- read
`docs/integration/` in the engine repo: `README.md` is the router, and the five
chapter files under `references/` provide the integration details (engine-forms / session-flow /
request-config / views-and-events / errors-and-reliability).
Permission fields take [PM-25, PM-26, PM-28](https://github.com/anywhere-x/anywhere-harness/blob/main/semantic/specs/03-tools/permissions.md) as
the single specification authority; the integration notes and the product catalog do not form a
second definition of permission defaults.

## Product model identity (CF-23)

The product writes its own model record identity into the request's `model.id` (an optional
string); the engine stores it verbatim and echoes it back as `model.id` in agent status, where an
undeclared identity is `null`. `model.name` is the actual model name and `model.provider` is the
calling protocol; neither represents the product record identity. `id` takes no part in model
calls or environment reminders, and it must not be removed for that reason.

Main agents and subagents follow the same semantics: when no subagent model is declared, the
subagent inherits the parent model and its identity; an explicit model uses its own identity and
does not get the parent identity filled in. Product pickers echo by `id`; a missing or empty value
stays unselected, and a deleted catalog entry keeps the identity and asks the user to pick again --
no reverse lookup by model name, protocol, address or order. The existing full config journal
already handles saving, reloading and forking, so no extra model identity ledger is added.

## Model request extensions

首次派遣时，未声明模型的子代理继承派遣时的完整父模型。续发时，在子代理定义中用非空 `model.name` 选择模型，随定义下发该模型的完整配置。子代理读入续发任务时生效。定义省略模型时，子代理沿用自己最新生效的模型。

模型固定头通过 `model.extra_headers` 对象声明，三个协议、主模型、子代理、审查和压缩使用各自有效配置。普通值为字符串，敏感值用现有 `$enc` 信封；出站时临时解密。名称大小写不敏感，重复名称、控制字符以及鉴权、会话、协议版本和传输保留头覆盖在出站前拒绝。移除声明即停止发送，不根据模型名自动追加。

```json
{"model":{"name":"model-name","provider":"openai-responses","extra_headers":{"x-codex-beta-features":"remote_compaction_v2"}}}
```


### 模型响应头转发与 Responses 续接

`model.response_header_forwarding` 是响应头名到后续请求头名的映射。例如：

```json
{"model":{"name":"model-name","provider":"openai-responses","extra_headers":{"x-codex-beta-features":"remote_compaction_v2"},"response_header_forwarding":{"x-codex-turn-state":"x-codex-turn-state"}}}
```

引擎只采集声明的响应头；最新有效单值覆盖，缺头保留，空值、控制字符和重复响应值不更新。映射目标不得覆盖保留头或与固定头冲突。头值以主密钥封存到同一次模型调用流水，重试可使用新值，恢复只使用已提交值；任务、代理、模型来源、用途和规则变化不串状态。配置转发但没有主密钥的持久调用在出站前失败。没有规则就不采集响应头，不根据模型名或头名前缀猜功能。

Responses 自动使用 `store:false`，`include` 合并 `reasoning.encrypted_content`，不新增 `parallel_tool_calls` 缺省。完整加密推理按原顺序随工具历史续接，载荷封存保存，恢复后仍可使用；换来源不发送异源载荷，压缩隐藏的历史不重新混入。普通上下文和调试读面只显示载荷存在性，不输出载荷内容。

Responses 请求体自动生成 `client_metadata`（session_id、thread_id 与真实 turn_id）及稳定 `prompt_cache_key`；产品不在 extra_body 中填写或覆盖这两个字段。client_metadata 是目标接口需要接受的身份扩展；不支持的端点直接返回真实错误，不默默切换格式。产品的 model.id 仅保存回显，不参与模型请求。



## Glossary

| Term | Meaning |
|---|---|
| Permission preset reference | `permission.preset`; looks up an engine definition, takes part in config expansion and is kept in the echo |
| Permission display name | `permission.name`; a product mode label, echoed verbatim and taking no part in permission computation |
| Effective permissions | The permissions actually used for decisions after expansion, merge with explicit config, and validation against the parent ceiling |
| Parent permission ceiling | The parent boundary that a subagent's final effective permissions must not exceed |
| Fixed header | A model request header explicitly declared in model.extra_headers |
| Response header forwarding | A declared response-to-request header mapping using the latest valid value |
| Continuation carrier | Private Provider data stored under the standard continuation field for subsequent requests |
