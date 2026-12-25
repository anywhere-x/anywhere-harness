# Engine image deployment

English | [中文](README.zh.md)

`anywhere-engine` is the cloud service image. It contains the Rust engine with the admin console embedded. The SDK and the Device keep their separately installed artifacts; the product configures the Device it has chosen at run time. Deployment uses an external PostgreSQL or MySQL together with an external Redis.

## Building and publishing

Run this in a build environment where Docker Buildx can reach the base images, npm and the Cargo dependencies:

```sh
./scripts/build-engine-image.sh --image anywhere-engine:local --platform linux/amd64
```

The Dockerfile first builds the admin console with Node, then compiles the Linux release engine that contains the console. The runtime layer is Debian Slim; it keeps glibc, the CA certificates, `getent` for Redis domain-name resolution and `curl` for the health check. The build checks `getent` and the engine entry point as the run user.

After signing in to the actual image registry, publish the same tag with a Buildx builder that has both target architectures:

```sh
./scripts/build-engine-image.sh \
  --image registry.example.com/anywhere/anywhere-engine:REVISION \
  --platform linux/amd64,linux/arm64 --builder multiarch --push
```

`--builder NAME` selects the builder explicitly. A builder node can run the target architecture natively or be configured for emulation. The delivery record keeps the source revision and the image digest. Formal deployments are recommended to reference the digest.

## Starting a deployment

The [complete configuration example](./engine.example.yaml) marks the required cloud fields and their defaults. The [release configuration reference](./configuration.md) explains the field ranges, the configuration differences between PostgreSQL and MySQL, and how to compute multi-node connections and statement caches.

1. Prepare the real cluster configuration from [engine.example.yaml](./engine.example.yaml), write it outside the repository and restrict access to it. The container runs as UID/GID `10001:10001`; the configuration file is delivered through a read-only mount and must be readable by the run user inside the container. Set `type: postgres` for PG, and `type: mysql` plus a DSN with the database name for MySQL. Redis, the transport key and the master key ring stay the same across the nodes of one deployment.
2. Pass the real image and configuration path to Compose:

   ```sh
   export ANYWHERE_ENGINE_IMAGE=anywhere-engine:local
   export ANYWHERE_ENGINE_CONFIG=/absolute/path/to/engine.yaml
   docker compose -f deploy/compose.yaml up -d --wait
   curl -fsS http://127.0.0.1:8787/readyz
   ```
3. By default the template publishes the port on the host loopback address only. The public entry point uses TLS; the deployer forwards the traffic to the Engine and keeps long connections for SSE. If the host entry point uses a different port, set `ANYWHERE_ENGINE_PORT`. For multiple nodes, the deployer arranges a separate port or network address for each node, all pointing at the same database and Redis. Check the database quota against the [capacity planning](./configuration.md#capacity-planning) and fill in the TLS entry point and trust scope per the [admin console configuration](./configuration.md#keys-and-the-admin-console).

The Engine root file system and the configuration mount are both read-only; logs go to stdout/stderr. Persistent facts are written to SQL, temporary observation uses Redis, and file work is handed to the Device.

An empty database is initialised by the Engine. The MySQL baseline creates triggers. If the database has binary logging enabled and the service account fails to create the triggers with `1419`, a DBA completes the empty-database initialisation with the [MySQL baseline](../packages/engine/crates/engine-store/src/providers/mysql/schema.sql) of the matching source revision. When running it with the `mysql` client, the compound trigger statements need a custom delimiter. Then start the Engine with the business account and confirm that it has the permissions needed to access the application database and verify the triggers.

For an existing database, the same image can check the version with `db status --config /etc/anywhere/engine.yaml`. When an upgrade is needed, follow the project's stopped-upgrade process: back up the database, stop every Engine node, and explicitly run `db upgrade` with the same image.

## Glossary

- **Image digest**: the fixed value that identifies image content. Deploying by digest ensures that replicas use the same release result.
- **Buildx builder**: the build node or node group that runs the Docker image build.
- **SSE**: the HTTP long connection over which the engine continuously pushes session updates to the client.
