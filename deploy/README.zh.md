# Engine 镜像部署

[English](README.md) | 中文

`anywhere-engine` 是云端服务镜像，包含 Rust 引擎与内嵌管理台。SDK 和 Device 沿用独立安装工件，由产品在运行时配置所选 Device。部署使用外部 PostgreSQL 或 MySQL，并配合外部 Redis。

<a id="building-and-publishing"></a>

## 构建与发布

在 Docker Buildx 能访问基础镜像、npm 和 Cargo 依赖的构建环境运行：

```sh
./scripts/build-engine-image.sh --image anywhere-engine:local --platform linux/amd64
```

Dockerfile 先使用 Node 构建管理台，再编译包含管理台的 Linux Release 引擎。运行层为 Debian Slim，保留 glibc、CA 证书、Redis 域名解析所用的 `getent` 和健康检查所用的 `curl`。构建会以运行用户检查 `getent` 和引擎入口。

登录实际镜像仓库后，使用具备两个目标架构的 Buildx builder 发布同一标签：

```sh
./scripts/build-engine-image.sh \
  --image registry.example.com/anywhere/anywhere-engine:REVISION \
  --platform linux/amd64,linux/arm64 --builder multiarch --push
```

`--builder NAME` 可显式选定 builder。节点可以原生运行目标架构，也可以配置仿真。交付记录保留源码修订与镜像 digest。正式部署推荐引用 digest。

<a id="starting-a-deployment"></a>

## 启动部署

[完整配置示例](./engine.example.yaml) 标出了云端字段的必填项和默认值。[发布配置参考](./configuration.zh.md) 说明字段范围、PostgreSQL 与 MySQL 的配置差异，以及多节点连接与语句缓存的计算方法。

1. 按 [engine.example.yaml](./engine.example.yaml) 准备实际集群配置，写到仓库外并限制访问权限。容器以 UID/GID `10001:10001` 运行，配置文件通过只读挂载交付，容器内的运行用户必须可读。PG 设置 `type: postgres`，MySQL 设置 `type: mysql` 及带数据库名的 DSN。Redis、传输密钥与主密钥环在同一部署的节点间保持一致。
2. 将实际镜像与配置路径传给 Compose：

   ```sh
   export ANYWHERE_ENGINE_IMAGE=anywhere-engine:local
   export ANYWHERE_ENGINE_CONFIG=/absolute/path/to/engine.yaml
   docker compose -f deploy/compose.yaml up -d --wait
   curl -fsS http://127.0.0.1:8787/readyz
   ```
3. 模板默认仅在宿主机回环发布端口。公网入口使用 TLS，由部署方将流量转给 Engine，并为 SSE 保留长连接。如果宿主机入口使用不同端口，设置 `ANYWHERE_ENGINE_PORT`。多节点由部署方分别安排端口或网络地址，指向同一数据库和 Redis。按[容量计算](./configuration.zh.md#capacity-planning)核对数据库额度，并按[管理台配置](./configuration.zh.md#keys-and-the-admin-console)填写 TLS 入口和信任范围。

Engine 根文件系统和配置挂载都为只读，日志输出到 stdout/stderr。持久事实写入 SQL，临时观测使用 Redis，文件工作交给 Device。

空库由 Engine 初始化。MySQL 基线会创建触发器。若数据库开启二进制日志且服务账户创建触发器时报 `1419`，由 DBA 使用对应源码修订的 [MySQL 基线](../packages/engine/crates/engine-store/src/providers/mysql/schema.sql) 完成空库初始化。用 `mysql` 客户端执行时，复合触发器语句需要自定义分隔符。随后用业务账户启动 Engine，确认其具备访问应用库及核验触发器所需的权限。

已有数据库可用同一镜像执行 `db status --config /etc/anywhere/engine.yaml` 核对版本。需要升级时，按项目停机升级流程备份数据库、停掉所有 Engine 节点，并以同一镜像显式执行 `db upgrade`。

<a id="glossary"></a>

## 术语表

- **镜像 digest**：标识镜像内容的固定值。按 digest 部署可确保副本使用同一发布结果。
- **Buildx builder**：负责执行 Docker 镜像构建的构建节点或节点组。
- **SSE**：引擎将会话更新持续推送到客户端的 HTTP 长连接。
