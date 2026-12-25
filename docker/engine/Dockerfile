ARG NODE_IMAGE=node:24-bookworm-slim
ARG RUST_IMAGE=rust:1.95.0-bookworm
ARG RUNTIME_IMAGE=debian:bookworm-slim
ARG RUST_DEPS_IMAGE=scratch

# CI can supply a digest-pinned archive of public registry crates only.
# Ordinary Docker builds use an empty directory and require no private registry.
FROM ${RUST_DEPS_IMAGE} AS rust-deps
WORKDIR /warm

FROM --platform=$BUILDPLATFORM ${NODE_IMAGE} AS admin
# Keep the install layer keyed only by the manifests. Native snapshotters
# otherwise copy the entire Node filesystem for each separate COPY.
RUN --mount=type=bind,source=package.json,target=/inputs/package.json \
    --mount=type=bind,source=package-lock.json,target=/inputs/package-lock.json \
    --mount=type=bind,source=packages/admin-console/package.json,target=/inputs/admin.json \
    --mount=type=cache,target=/root/.npm \
    mkdir -p /source/packages/admin-console \
    && cd /source \
    && cp /inputs/package.json /inputs/package-lock.json . \
    && cp /inputs/admin.json packages/admin-console/package.json \
    && npm ci --workspace @anywhere-x/admin-console --include-workspace-root=false --no-audit --no-fund
RUN --mount=type=bind,source=packages/admin-console,target=/admin-src \
    cd /source \
    && cp -R /admin-src/. packages/admin-console/ \
    && npm run build:admin

FROM ${RUST_IMAGE} AS build
ARG TARGETARCH
ARG CARGO_NET_OFFLINE=false
ARG RUST_BUILD_ID=local
# Mount only build inputs. The image supplies the compiler; including the
# developer rust-toolchain.toml would make rustup fetch extra components.
RUN --mount=type=bind,source=packages/engine/Cargo.toml,target=/source/packages/engine/Cargo.toml \
    --mount=type=bind,source=packages/engine/Cargo.lock,target=/source/packages/engine/Cargo.lock \
    --mount=type=bind,source=packages/engine/crates,target=/source/packages/engine/crates \
    --mount=type=bind,source=packages/engine/vendor,target=/source/packages/engine/vendor \
    --mount=type=bind,source=packages/device-protocol/contracts,target=/source/packages/device-protocol/contracts \
    --mount=type=bind,source=semantic/specs,target=/source/semantic/specs \
    --mount=type=bind,source=semantic/specs/05-sdk/contracts/next-design-schemas,target=/source/semantic/specs/05-sdk/contracts/next-design-schemas \
    --mount=type=bind,from=admin,source=/source/packages/admin-console/dist,target=/source/packages/admin-console/dist \
    --mount=type=bind,from=rust-deps,source=/warm,target=/warm \
    --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,target=/build/target,id=anywhere-engine-target-${TARGETARCH}-${RUST_BUILD_ID},sharing=locked \
    cd /source/packages/engine \
    && if [ "$RUST_BUILD_ID" != local ]; then test -z "$(ls -A /build/target)"; fi \
    && if [ -f /warm/public-deps.tar.gz ] && [ -z "$(ls -A /build/target)" ]; then \
         tar -xzf /warm/public-deps.tar.gz -C /build/target \
         && echo "Restored public dependencies into a fresh target"; \
       fi \
    && CARGO_TARGET_DIR=/build/target cargo build --locked --release --bin anywhere-engine \
    && install -D -m 0755 /build/target/release/anywhere-engine /out/anywhere-engine

FROM ${RUNTIME_IMAGE} AS runtime
RUN apt-get -o APT::Update::Error-Mode=any update \
    && apt-get install -y --no-install-recommends ca-certificates curl libc-bin libgcc-s1 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/anywhere-engine /usr/local/bin/anywhere-engine
USER 10001:10001
RUN /usr/bin/getent ahosts localhost >/dev/null && /usr/local/bin/anywhere-engine --help >/dev/null
EXPOSE 8787
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/anywhere-engine"]
CMD ["--config", "/etc/anywhere/engine.yaml"]
