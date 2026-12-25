# Engine release configuration reference

English | [中文](configuration.zh.md)

Copy [the complete example](./engine.example.yaml) into a cluster configuration, replace the placeholders outside the repository, and mount it following the [image deployment guide](./README.md#starting-a-deployment). The database, Redis, domain names and keys in the example are all filled in by the deployer. The image reads `/etc/anywhere/engine.yaml`. The nodes of a cluster can share the template; each instance fills in its own node-specific address.

Both YAML and JSON work. The loader expands `${VAR}` in text values, and an unset variable fails startup. Write boolean and numeric fields with YAML's native types. Compose's variable substitution and the engine's configuration expansion are two separate operations. If the engine YAML uses variables, the deployment system passes the corresponding variables into the container. The real configuration and keys are managed by the deployment environment.

## Startup and nodes

| `server` field | Default and constraint | How to configure |
|---|---|---|
| `deployment_mode` | Defaults to `cluster` in a configuration file; accepts `single` or `cluster` | Use `cluster` in the cloud, including a single-replica cloud deployment. Embedded local use uses [single.yaml](../packages/engine/config/single.yaml). A bare engine defaults to `single` when no configuration file is passed. |
| `host` / `port` | `127.0.0.1` / `8787`. The host is an IP address or host name; the port range is `0..65535`, where `0` requests an ephemeral port | The image example uses `0.0.0.0:8787`; the Compose default publishes the port on the host loopback address only. When changing the port the container listens on, change the mapping and the probes to match. |
| `local_devices` / `local_runtime` | `deny` / none. The cluster requires `deny` to be written explicitly | `local_runtime` is the trusted local-host configuration. In the cloud, the Device actually in use arrives through the product's request configuration. |
| `device_rpc_url` | None. When filled in, an HTTP(S) IP-literal address with an explicit port | It MUST be set when the cluster enables the reverse Device, single-replica cloud deployments included. See [Multi-instance address injection](#multi-instance-address-injection). |
| `log_dir` | None; logs go to stdout/stderr | Leave it empty to use container log collection. When writing to a file explicitly, use a separate, writable, absolute path. |

## Multi-instance address injection

All replicas can mount the same `engine.yaml`, and each process reads its address from its own environment. To enable the cluster's reverse Device, use the following under `server`:

```yaml
server:
  device_rpc_url: "${ANYWHERE_DEVICE_RPC_URL}"
```

This address is for other Engine nodes to reach directly the node that holds the current Device connection. Fill in an **HTTP(S) address reachable from the other nodes, containing an IP literal and an explicit port**. Load balancers, Ingress and a shared Kubernetes Service are for the external entry point. Internal forwarding uses the instance's direct address.

### Kubernetes

Merge the following into the `env` of the Engine container inside the Deployment's `spec.template.spec.containers`. Kubernetes takes the Pod's primary IP from `status.podIP` through the Downward API, then assembles the complete node address from it. `ANYWHERE_POD_IP` MUST be declared before the variable that references it.

```yaml
env:
  - name: ANYWHERE_POD_IP
    valueFrom:
      fieldRef:
        fieldPath: status.podIP
  - name: ANYWHERE_DEVICE_RPC_URL
    value: "http://$(ANYWHERE_POD_IP):8787"
```

This example uses IPv4 and the container listening port `8787` from the template. When the primary Pod IP is IPv6, change the last line to `value: "http://[$(ANYWHERE_POD_IP)]:8787"`. A dual-stack deployment picks the form by the primary address family of `status.podIP`, and you confirm that the other Engine Pods can reach that address family. When a NetworkPolicy is in use, allow Engine Pods to reach each other on the actual listening port. After a Pod is replaced, the new Pod takes its own new address at startup.

Kubernetes expands `$(ANYWHERE_POD_IP)` in the container's `env`. The engine then expands `${ANYWHERE_DEVICE_RPC_URL}` in the mounted file.

### Compose, systemd, or other orchestrators

Each instance gets its own `ANYWHERE_DEVICE_RPC_URL` injected. For example, when an Engine is reachable from the other nodes on port `18787` of the host's private-network IP, that instance gets `http://192.0.2.10:18787` injected, and the port mapping needs to forward `18787` to its Engine listening port.

Compose passes the variable in through each instance's service environment. The following can go into a Compose override file loaded together with the main file:

```yaml
services:
  engine:
    environment:
      ANYWHERE_DEVICE_RPC_URL: "${ANYWHERE_DEVICE_RPC_URL:?Set the direct Engine instance URL}"
```

Fill in the environment value and the direct port for each instance separately. For example, start a separate Compose project per node, or declare distinct Engine services in the same project. Running `--scale engine=N` with one fixed environment value makes every replica declare the same address. systemd can hold each instance's own address in its `EnvironmentFile=`, and other orchestrators can use an equivalent instance-level environment injection.

## Concurrency and background work

| `server` field | Default and constraint | How to configure |
|---|---|---|
| `max_active_runs` | `256`, range `1..512` | The upper limit of in-flight Runs on one node. A parent agent and each concurrently running subagent take one slot each. Adjust it by the real concurrency peak, scheduling wait, CPU and end-to-end tail latency. |
| `secret_preparation_slots` | `8`, range `1..32` | Limits the number of tasks preparing encrypted requests concurrently per node. Inspect the queueing with real admitted load that carries an encrypted configuration, and adjust by the CPU headroom. |
| `session_idle_retry_interval_s` | `1` second; must be a positive finite number | The retry interval for session-idle receipts. When adjusting it, observe receipt latency and failed-retry traffic. |
| `archive_retention_s` | `604800` seconds, that is, 7 days; must be a positive finite number | Decide it by the retention policy and the database disk budget. The expiry time is fixed when a new archive is made. |
| `allow_archive_delete` | `false`; accepts booleans only | Enable it only when the deployment explicitly allows the product to permanently delete archive content ahead of expiry. The cleanup of expired archives follows the retention policy. |

## Database

The cluster's `components.store.type` is one of `postgres` and `mysql`. One cluster shares one database. PostgreSQL additionally uses one schema.

| `components.store.config` field | Default and constraint | How to configure |
|---|---|---|
| `dsn` | Required | Use the connection string of the target database. A MySQL DSN must include the database name. |
| `schema` | PostgreSQL only; an omitted or empty value means `public` | Fill it in by the isolation scheme of the existing database. A MySQL configuration omits this key. |
| `min_pool_size` | `1`, an integer `0..max_pool_size` | The number of connections warmed up when each engine process starts. When increasing it, count it together with the nodes that start in parallel during a rolling release. |
| `max_pool_size` | `16`, a positive integer | The upper limit of business connections per node. Check the database's total quota first, and increase it only after pool queueing actually shows up. |
| `statement_cache_size` | `256`, an integer `1..4096` | The number of prepared statements kept per connection. All connections on one MySQL instance share the server's statement-slot limit. |

To switch to MySQL, replace the whole `store` section in the complete example. The rest of the configuration carries over:

```yaml
store:
  type: mysql
  config:
    dsn: "mysql://USER:PASSWORD@mysql.example.internal:3306/anywhere"
    min_pool_size: 1
    max_pool_size: 16
    statement_cache_size: 256
```

### Server requirements

PostgreSQL deployments require **PostgreSQL 14 or later with server-side LZ4 support** (built with `--with-lz4`). A version number alone does not establish support: current table creation declares `COMPRESSION lz4`, and the storage tests create an isolated schema, inspect `attcompression`, and exercise compression on a real large value. An unsupported server fails instead of falling back. The gzip archive byte column has no extra compression declaration. PostgreSQL autovacuum manages dead-row space for reuse; ordinary autovacuum does not generally shrink table files back to the operating system.

New SQLite databases enable incremental auto-vacuum before tables are created. After each completed background patrol round, the engine reclaims at most 256 free pages under the connection lock and outside its native transaction. This is a page bound, not a promise about milliseconds or writing latency; page size, disk, layout and concurrent work affect the cost. Reclamation failures are diagnosed and the next patrol round continues. Facts and view revisions are unchanged by physical reclamation.

The engine does not migrate existing schemas, automatically convert an existing SQLite database with tables in `auto_vacuum=NONE` (0), alter existing PostgreSQL compression declarations or run full `VACUUM`. SQLite natively permits an existing `FULL` (1) database to switch to `INCREMENTAL` (2) through the startup PRAGMA, without a rebuild; an existing database with tables in `NONE` (0) remains in that mode. Preparing such a NONE database for incremental reclaim is a separate offline deployment task. A full SQLite `VACUUM` rewrites the database and requires substantial spare disk space: [SQLite documents](https://sqlite.org/lang_vacuum.html) that free disk space of as much as twice the original database file size may be needed. Budget temporary files and journals for the actual deployment; do not assume one extra database-size copy is sufficient. Incremental reclaim duration is not fixed by the patrol interval alone.

### Capacity planning

1. **Check database connections first.** The engine's business-connection budget is `peak replicas × max_pool_size`. Reserve connections for the engine probe, operations and other applications; the total should stay within the connections the database can allocate. The peak replica count includes the elastic-scaling ceiling and the old and new instances that both hold connections during a rolling release.
2. **For MySQL, budget prepared statements separately.** The engine's cache budget is `peak replicas × max_pool_size × statement_cache_size`. Compare it with MySQL's global `max_prepared_stmt_count`, and leave headroom for other applications and for statements momentarily in flight on a connection. Check the connection ceiling and the statement slots separately.
3. **Work the configuration back from the budget.** The cache ceiling per connection is `floor(statement slots allocated to the engine cache ÷ (peak replicas × max_pool_size))`. When node groups have different configurations, add up each group's actual peak budget. A result below 1 means the deployment does not have enough capacity. Verify with measured connections, statement slots, lock waits and end-to-end p95.
4. **Choose node concurrency from real load.** With the workflow the release prescribes, measure resources, errors and latency separately with and without subscriptions. Run slots, decryption slots and the connection pool each have their own budget; the number of product sessions is not a direct conversion of any one of them.

For example, the target MySQL ceiling is **16,382**, and **12,288** of those slots are allocated to the engine cache after checking. With 3 peak replicas and 16 connections per node, the cache budget is `3 × 16 × 256 = 12,288`. With 32 connections per node, the same budget allows at most `128` per connection. If a rolling release can bring up a 4th replica, the same budget allows at most `96`. Recompute these figures together with the target database, shared usage and the release policy.

MySQL's current quota and usage can be checked with these read-only statements:

```sql
SHOW GLOBAL VARIABLES WHERE Variable_name IN ('max_connections', 'max_prepared_stmt_count');
SHOW GLOBAL STATUS WHERE Variable_name IN ('Threads_connected', 'Prepared_stmt_count', 'Com_stmt_prepare', 'Com_stmt_execute');
```

When close to MySQL's statement-slot ceiling, or when lowering the cache, look at the statement preparation frequency, database round trips and end-to-end p95 together. PostgreSQL's connection budget is likewise summed per instance; `SHOW max_connections;` checks the server ceiling, and its administrative connection reservation is kept out of that.

## Redis

The cluster's `components.message_bus.type` is `redis`. All nodes point at the same Redis endpoint and use the same logical database.

| `components.message_bus.config` field | Default and constraint | How to configure |
|---|---|---|
| `host` / `port` | Both required in YAML. The example port is `6379`; the valid range is `1..65535` | Point it at an endpoint provided by the deployer that every Engine node can reach. |
| `db` | `0`, a non-negative integer | Choose the logical database number the target Redis actually provides. |
| `password` | None | Provided through the deployer's secret injection process when Redis has authentication enabled. |

Measure Redis capacity on the shared instance. Record the command count, bytes in and out, and the memory peak with no subscriptions and with one subscription per session separately. Measure the run hints, subscription management and observation publishing separately. The release specification requires the number of published observations for `docs` and `live` to be zero when there is no active subscription in the corresponding scope.

## Keys and the admin console

| Field | Default and constraint | How to configure |
|---|---|---|
| `server.transport_key` | Required in a cluster; an RSA private key PEM of at least 2048 bits | The cluster's nodes share one persistent transport private key. |
| `server.master_keys.active` / `keys[]` | A key ring required in a cluster. At least one `{kid,key}` entry, where `kid` is a unique non-empty ASCII identifier of at most 64 bytes and `key` is 32 bytes Base64-encoded. When `active` is omitted, the first entry is used | All nodes share the key ring. Newly sealed values use the active `kid`; keep the corresponding history entry while old ciphertext still needs unsealing. |
| `auth.allow_product_registration` | Defaults to `false`; the cluster requires an explicit `false` | Keep public registration disabled when the admin console is enabled. |
| `auth.admin.origin` / `initial_password` | The admin console is unconfigured by default. When enabling it, fill in the exact HTTPS origin and the initial admin password | The origin contains the protocol, the host and the port where needed; omit the path. The initial password is injected through the secret-management facility and is used for the first password setup or an offline reset. The formal password is set per the admin console contract, 12–1024 bytes in length. |
| `auth.admin.trusted_proxy_cidrs` / `allow_insecure_loopback` / `allow_insecure_http` | An empty list / `false` / `false` by default | Trust only the peer ranges of the entry point that actually terminates TLS. The two plaintext exceptions are for development or explicitly authorised testing only. |

## Compose inputs

- `ANYWHERE_ENGINE_IMAGE` is required; use a release tag or an image digest.
- `ANYWHERE_ENGINE_CONFIG` is required and points to the configuration file on the host. It must be readable by the container run user `10001:10001`.
- `ANYWHERE_ENGINE_BIND_ADDRESS` defaults to `127.0.0.1`, and `ANYWHERE_ENGINE_PORT` defaults to `8787`. Both configure the host's port publication. When running several instances on one machine, arrange a separate port for each instance, or let the deployment network provide separate addresses.
- Models, Device, MCP and hooks follow the product or session request configuration. The cloud deployment file only configures the service and the shared infrastructure.

The configuration fields and defaults are governed by [CF-13, CF-14, CF-27](../semantic/specs/01-foundation/config.md#deployment-configuration) and, in the repository, by the machine contracts for the [database connection fields](../semantic/specs/01-foundation/contracts/store-connections.schema.json) and the [node concurrency fields](../semantic/specs/01-foundation/contracts/server-concurrency.schema.json).

## Glossary

- **Business connection pool**: the set of database connections one Engine process reuses.
- **Prepared statement slot**: MySQL's unit of capacity for keeping compiled SQL. All connections share the server quota.
- **Peak replica count**: the maximum number of Engine processes occupying the same database resource at one moment.
- **SSE**: the HTTP long connection over which the client receives session updates.
- **Downward API**: the way Kubernetes hands a Pod's own information, such as its IP, to the container.
