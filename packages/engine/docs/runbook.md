# Cluster production and staging runbook

This runbook describes the deployment shape represented by `config/cluster-production.yaml`. It is a deployment template, not a claim that a cloud environment or a capacity assessment has been completed.

## Configuration and startup

Start each deployment instance with the same template and shared infrastructure/key settings. Each instance runs HTTP and execution in a single Rust Engine process. Each instance separately supplies `ANYWHERE_DEVICE_RPC_URL`, the numeric-IP HTTP(S) origin of its own internal listener, so other nodes can reach the sockets it owns. This value differs between instances and must not name the shared load balancer. The startup entry point generates a random `node_id` once per process; that id remains fixed until exit and changes on restart. Do not configure `server.node_id` or `ANYWHERE_NODE_ID`. Inject the placeholders from the deployment secret manager or process environment before starting. Required values include the PostgreSQL DSN, Redis host, Redis password, the active and previous master-key values and kids, the shared transport private-key PEM, `ANYWHERE_ADMIN_ORIGIN` (the exact HTTPS administrator origin), `ANYWHERE_ADMIN_INITIAL_PASSWORD` (the bootstrap password for initial setup or offline reset), and `ANYWHERE_ADMIN_TRUSTED_PROXY_CIDR` (the actual TLS ingress transport-peer network). Add explicit `auth.admin.trusted_proxy_cidrs` list entries when more than one proxy network is used. All nodes sharing a schema use the same administrator initialization password. The loader rejects an unset placeholder or an invalid key shape before assembly.

The template selects `deployment_mode: cluster`, PostgreSQL storage and Redis messaging, and explicitly sets `server.local_devices: deny`. A real `cluster` process uses Redis alongside PostgreSQL or MySQL. Use `cluster` even when deploying one Pod. The process startup boundary rejects SQLite in `cluster` and PostgreSQL or MySQL in `single`. Configuration normalization and mode validation precede any SQLite temporary-directory preparation, local guard acquisition or business-store assembly. Trusted embedded Engine/Store multi-node tests may still construct SQLite cluster configurations.

Deployment configuration contains infrastructure only; models, devices, MCP servers and hooks are supplied by request configuration and must use endpoints reachable from every node. Inject the selected database, Redis and keys through the declared YAML plus environment variables or deployment Secrets. Program resources and external YAML may be read-only. Do not place real credentials, private keys or tokens in this repository, container image, ordinary logs or health responses.

Default cluster startup requires no writable local directory: the root filesystem and working directory may be read-only, with no writable volumes. The main process and every execution process must start without creating startup locks, log files, bytecode caches or temporary state on disk. This requirement includes `/tmp`, `emptyDir` and shared volumes. Logs go to stdout/stderr for the deployment environment to collect. Optional `server.log_dir`, defined by CF-27, enables per-process files only when explicitly set to a fixed absolute directory; it is not a required startup directory and must not hold startup locks or other temporary state.

Start with the engine's normal entry point and the template path:

```sh
anywhere-engine --config packages/engine/config/cluster-production.yaml
```

Use an absolute path for `--config` when starting outside the repository root. For the release image, see the [deployment guide](../../../deploy/README.md) and [complete configuration reference](../../../deploy/configuration.md), including database capacity examples.

## Network and shared infrastructure

All nodes in a cluster use the same database and Redis deployment. For PostgreSQL they also use the same canonical schema. An omitted or empty `components.store.config.schema` means `public`. Business Store and readiness connections fix `search_path` to that canonical schema regardless of the connection role's default or DSN options. Different working directories, DSN spellings or roles that reach the same database and schema still share the same business data. Use explicitly different schemas when isolation is intended.

Cluster instances start independently without a deployment mode lock. Database transactions enforce idempotency, and per-agent leases determine execution rights.

Redis is used through the supported host/port/db/password connection fields. Direct Sentinel and Redis Cluster connection modes are not supported by this configuration contract; provide a compatible endpoint through the deployment layer if high availability is required.

Put TLS termination in the approved ingress or load balancer and forward traffic to the engine listener according to the chosen network policy. For the administrator surface, configure only the ingress's actual transport-peer CIDRs as trusted; the proxy must overwrite `X-Forwarded-Proto` with one `https` value and preserve the public Host and browser Origin. Declaring an HTTPS administrator origin alone does not attest TLS: the default empty proxy list rejects plaintext upstream administration even when a client supplies that header. Do not trust all client networks or pass through client-controlled forwarded-protocol headers.

Forward the WebSocket Upgrade for `GET /v1/device-endpoints/connect`, preserve the upgraded bidirectional connection, and allow heartbeat frames. Use non-sticky ingress routing. The shared database locates the socket owner by the authenticated product, stable Device and current connection. Send internal `POST /v1/device-endpoints/dispatch` to that owner's explicitly declared `server.device_rpc_url`. Use direct owner addresses, preserve client disconnects, and disable proxy retries on this path. Both Device endpoint routes reject query strings.

All participating nodes need the same master keyring to seal and open each connection's independent routing bearer. Product JWTs authenticate the initial WebSocket hello. Each operation carries the current Device bearer independently. Redis remains a lossy hint bus. Device operation and observation data use the bounded authenticated transport.

Every node must reach the shared database, Redis, configured model providers, HTTP devices, engine-direct MCP servers, hook endpoints and the declared socket-owner RPC origins. A fixed-device HTTP MCP connects from its Device Runtime, where loopback refers to that Device. Local devices remain denied in this cluster form.

Production PostgreSQL and Redis high availability, backups, failover, certificates and capacity are supplied and operated by the deployment environment. They are prerequisites for this template, not services provisioned by the engine repository.

## Readiness and traffic

Use `/readyz` as the traffic gate. A ready cluster response requires the configured storage and Redis event pipeline to be usable, patrol to be running, required deployment settings to be valid, the instance to be accepting traffic, and execution processes to be ready. In `cluster`, `checks.mode_guard` is `null` and does not affect readiness. Readiness does not wait for model calls, tools or Agent Runs to finish. A failing readiness response is HTTP 503 and the load balancer must stop sending new traffic to that deployment instance. `/healthz` keeps its existing liveness and configuration-reporting behavior and is not a replacement for readiness.

The two-process load-balancer and capacity acceptance is a separate deployment validation. This runbook does not claim that validation has passed.

## Reverse Device contract test

From the repository root, use Node 24.2 or a later 24.x and build the Rust Device, Device protocol and SDK artifacts. Set `ANYWHERE_REVERSE_FIXTURE_SDK_DIST` to the built SDK directory when using an isolated build. The Rust Device, Engine and SDK must use the same generated Device protocol digest. For the public API test, pass the matching binaries through `ANYWHERE_TEST_WS_ENGINE_BIN` and `ANYWHERE_TEST_WS_RUST_DEVICE_BIN` and use `--device-endpoint-public`.

```sh
CARGO_BUILD_JOBS=1 node packages/engine/crates/engine-server/tests/cluster_support/run.mjs --device-endpoint --test-threads=1
```

The runner provisions disposable loopback services and runs two broker listeners with independent provider pools against each of PostgreSQL and MySQL. It checks Device registration, authenticated cross-node forwarding, Runtime replacement, stale generation refusal, and a file publication whose receipt is lost. A separate check starts the packaged `anywhere-engine` binary using a private SQLite database and sends a file read through the production WebSocket and RPC routes. It verifies that shutdown removes the active route and preserves the binding. Use `--help` for the service executable overrides.

## MySQL latency diagnostics

Set `ANYWHERE_MYSQL_TIMING_DIR` to an absolute directory on the engine host to enable MySQL timing. The engine creates a private `mysql-*.log` file per main or execution process. It writes one `[engine-mysql]` summary per five-second window with samples and attempts to write the final partial window on exit. The summaries contain timing, counts, process ID and fixed categories. SQL text, values, connection strings, business identifiers and driver error messages stay out of the summary.

- `db.pool.connect` measures opening and authenticating a new connection. `pool_wait`, `pool_reenter` and `pool_publish` show time spent getting a slot and registering its lease. `session_setup` covers statements such as `USE` and session `SET`.
- `query`, `begin`, `savepoint`, `commit`, `rollback`, `lock_acquire` and `lock_release` measure client-side SQL round trips, including network and server time. `p95_upper_ms` is an upper bound from a fixed histogram. `health` and `readiness` use separate connections and separate buckets.
- `http` summarizes completed non-streaming product POST operations with measured MySQL activity. Compare `avg_ms` with `mysql_avg_ms` and divide `sql_calls` by `count` for SQL calls per request. The reported MySQL time sums the measured pool, connection and query stages on that request thread. Worker summaries cover background execution.

Use a writable directory on the host where the engine runs. The launcher passes `ANYWHERE_MYSQL_TIMING_DIR` to an embedded engine like any inherited setting. The files are independent of `server.log_dir` and require no collector or product-side log service. Unset the variable on the next start to disable diagnostics.

`components.store.config.min_pool_size` and `max_pool_size` default to 1 and 16 per engine process. Plan for up to `nodes × max_pool_size` business connections, plus the health and readiness connections. `statement_cache_size` defaults to 256 prepared statements per connection. On MySQL, keep `nodes × max_pool_size × statement_cache_size` within the server's `max_prepared_stmt_count`. Consider database capacity across all workloads using the instance. Raising the pool limit helps only when requests are waiting for connections and the database can handle more concurrency.

## Keys and rotation

All nodes use the same transport private key so a `$enc` envelope can be decrypted regardless of which node receives the request. The implementation accepts one transport private key at a time; transport-key rotation therefore requires generating and distributing the replacement key, obtaining its corresponding public key for producers, and using a controlled maintenance or drain window while every producer switches to that public key. The runbook does not promise dual transport-key overlap or a seamless transport-key rotation.

Master keys are a versioned keyring: `active` selects the key for new sealing, while historical kids remain configured for decrypting existing `$secret` envelopes. Rotate master keys in two phases: first distribute the new kid and key to every node while leaving the old kid active, then verify every node accepts both the old and new kids; only after that switch `active` to the new kid and roll nodes. Keep the old kid until no retained ciphertext needs it, including throughout rollback. A node that has only the old key must never receive ciphertext written with the new active key.

Public product registration is disabled by `auth.allow_product_registration: false` in this template; the process initializes or validates its administrator through the normal startup gate before serving. Supply the declared administrator origin and initialization password through the deployment secret manager. Enable public registration explicitly only when intended; there is no bootstrap-token gate. Public registration and the administrator surface are mutually exclusive.

The shipped `single.yaml` is explicitly a local loopback/SQLite example and enables public registration. Registration is controlled by `auth.allow_product_registration`. Keep it `false` and supply the administrator settings for cloud `cluster` deployments. Never print key material or resolved secret values while diagnosing startup.

## Onboard Anywhere through the administrator and reverse devices

1. Deploy the service behind HTTPS/WSS with `auth.allow_product_registration: false`, `server.local_devices: deny`, persistent shared keys and the per-instance RPC/ingress settings above. This is the administrator-enabled shape. The local `single.yaml` example and the isolated loopback registration demo explicitly enable anonymous local registration and therefore have no administrator surface; they are not the production onboarding path.
2. Open the public `/admin` page. The initial `admin` login can only set a different formal password; log in again with that formal password before creating a product. Create with a stable request ID and product name. Save the returned product ID and first-response private key securely. Lists, audit and retries contain only non-secret receipts and cannot redeliver the private key; a lost key requires explicit recovery. Passwords, cookies and private keys do not belong in deployment logs or ordinary repository files.
3. In Anywhere, add the remote engine's HTTPS address, product ID and private key. Anywhere verifies a nonce-bound product identity probe, captures the current product auth/key versions, encrypts the credential in its product vault and signs fresh ordinary product JWTs. The administrator cookie or password is not a Anywhere connection credential. Normal startup reuses the product instead of registering or rotating it again.
4. Explicitly allow configuration sharing for that owned connection. Selecting it in a product window opens the device's outbound WSS connection; no inbound desktop port is required. The engine returns a stable opaque endpoint, which the product host saves. The product sends the device operation bearer encrypted as `$enc` in a request-owned WS device definition. Product JWT connection admission, node routing bearer, device operation bearer and MCP upstream headers remain separate authorities.
5. A fixed HTTP MCP declaration uses `transport: http`, its URL and `device: <devices.list[].id>`. That device can be hidden from workspaces. Its Runtime performs initialize, discovery, invocation, cancellation and session close, while `_meta.workspace` still describes the calling agent. Missing/offline/unauthorized devices fail explicitly without engine fallback. Switching away from the remote engine releases that window's connection claim; the last window leaving disconnects and stops reconnecting without ending Runtime jobs. Selecting it again can resume the same Runtime. Terminal connection errors have an explicit current-selection retry action.

A product disable, key rotation or security recovery is an administrator/product operation with its declared version checks. A revoked connection must not use old credentials to reconnect. Long-lived device channels recheck current product state and their original auth/key versions; normal expiry of the already-used JWT is not a periodic-disconnect policy. None of these administration actions proves that already-started operating-system jobs or external MCP side effects were rolled back.

## Node replacement and execution rights

A fresh random node ID identifies each engine process in logs and leases. Cluster startup declares `expired_only`, so a replacement leaves unexpired leases intact. The database checks the token and expiry on renewal and commit. Another node can claim an absent or expired lease.

Local SQLite startup authorizes `local_exclusive_reclaim` after acquiring the deployment guard and node lock for the resolved database path. The guard excludes a second local deployment over the same database. The engine revokes the old leases in pages before dispatch starts. HTTP can persist inputs during recovery. Readiness becomes available after recovery completes.

The Rust process entry point selects the recovery policy. The SDK starts the same engine process for local use. Both policies use the same database lease and takeover rules after a claim succeeds.

Docker and Kubernetes own process lifecycle, including restart, drain and termination. They do not replace database lease validation, stable-source-key idempotency, takeover or actual HTTP/worker exit confirmation. Preserve the ownership and parent-EOF handling required by EW-06. Never clear lease rows or invent an early-expiry override to accelerate cluster replacement.

## Shutdown ownership and retained resources

The HTTP connection owns its request tasks and waits for them to exit, including tasks still reading a body or using the Store. The engine process keeps the deployment guard until its HTTP and execution tasks and Tokio runtime have exited.

Shutdown follows this order:

1. Withdraw readiness, stop accepting connections, and signal HTTP, recovery, and the dispatcher to stop accepting new work.
2. Give admitted HTTP requests five seconds to finish. At the deadline, report incomplete shutdown and close HTTP transports to wake slow body readers. Keep waiting for admitted tasks and retain their dependencies.
3. On shutdown, startup recovery stops opening new pages. If an in-flight recovery operation exceeds five seconds, report incomplete shutdown and wait for the operation to finish.
4. After the HTTP tasks exit, join advancement and close the owned Device resources. Each departing holder releases its own lease after advancement stops. The process releases the local deployment guard and any temporary database after the runtime exits.

The observable acceptance story is [HTTP shutdown ownership](../../../semantic/scenarios/http-shutdown-ownership.md). A local single replacement must remain excluded while old admitted HTTP work lacks exit proof; only after confirmed shutdown may its explicitly authorized local recovery proceed. Recovery authorization still comes solely from the declared policy, without an additional production-mode condition.

## Rolling release and rollback

Mixed-version nodes require compatible database schemas, journal formats, and HTTP/device contracts. The current development policy provides no online database migration or old-schema compatibility. An incompatible schema change requires a controlled maintenance window and the explicit one-time database update before starting the new revision. The local process acceptance exercises replacement using the same source revision; it does not certify arbitrary old/new release combinations.

Deploy a new image or configuration to one node, wait for `/readyz`, then drain and replace the next node. Keep at least one ready node serving while a replacement starts. A node that cannot reach shared PostgreSQL or Redis must remain out of service. Rollback uses the previous image and a compatible configuration while retaining all master-key kids needed by stored ciphertext. Do not roll back by deleting database rows, changing schema ownership, or removing an active historical key.

## Read-only deployment acceptance

Validate multiple cluster instances and every configured worker with a read-only root filesystem, read-only working directory and program/configuration resources, no writable volumes, and the database, Redis and keys supplied through YAML plus environment or Secrets. Verify readiness, ordinary idempotent work and expired-lease takeover, default stdout/stderr output, and the absence of local filesystem writes. Verify concurrent cluster startup against the same database, rejection of `single` with PostgreSQL or MySQL, PostgreSQL schema defaults and explicit isolation, and preservation of valid leases during cluster replacement. The observable stories are [read-only cluster startup](../../../semantic/scenarios/cluster-readonly-startup.md), [PostgreSQL cluster admission and takeover](../../../semantic/scenarios/deployment-mode-guard.md), and [MySQL cluster admission](../../../semantic/scenarios/mysql-cluster-admission.md).

These are acceptance targets, not a report of completed container validation. The current macOS machine has no Docker or Podman; `sandbox-exec` may provide a local filesystem-denial check, but cannot establish that Linux container or Kubernetes read-only-root acceptance passed. Record the actual platform and executed checks with the deployment evidence.

## Terminology

- **Node**: one main or execution process with a random startup id that remains fixed until exit.
- **Deployment guard** is the fixed exclusive SQLite file lock that prevents a second local `single` deployment from starting against the same database. Database leases govern agent execution rights.
- **Canonical schema** is the selected PostgreSQL schema. Omitted and empty values mean `public`. Business Store and readiness connections fix the same `search_path`.
- **Recovery policy**: explicit startup authorization; `expired_only` is the safe default, and `local_exclusive_reclaim` requires a trusted local exclusion guarantee.
- **Lease**: the database execution right guarded by its token and expiry.
- **Transport key**: the shared private key used to open inbound `$enc` envelopes.
- **Master-key kid**: the version identifier retained with a `$secret` envelope.
- **Readiness**: the traffic eligibility check; it is separate from liveness.
- **Socket-owner RPC origin**: the numeric-IP HTTP(S) listener origin of one HTTP instance; peers use it to dispatch to that instance's current device socket, not as a product credential or public load balancer.
- **Trusted ingress peer**: a transport peer explicitly covered by an administrator proxy CIDR; only its cleaned HTTPS metadata can attest TLS termination.
- **Fixed-device HTTP MCP**: a request-declared source whose complete HTTP MCP protocol lifecycle runs on the named device, independently of the agent's workspace.
