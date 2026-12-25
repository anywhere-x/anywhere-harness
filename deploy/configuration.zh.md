# Engine 发布配置参考

[English](configuration.md) | 中文

从 [完整示例](./engine.example.yaml) 复制一份集群配置，在仓库外替换占位符，再按[镜像部署手册](./README.zh.md#starting-a-deployment)挂载。示例中的数据库、Redis、域名与密钥均由部署方填写。镜像读取 `/etc/anywhere/engine.yaml`。集群的节点可以共享模板，节点专用地址由各实例分别填写。

YAML 和 JSON 都可用。加载器会展开文本值中的 `${VAR}`，未设置的变量会导致启动失败。布尔值和数字字段用 YAML 的原生类型写。Compose 的变量替换与引擎的配置展开是两次不同的操作。若在引擎 YAML 使用变量，应由部署系统把相应变量传给容器。实际配置和密钥由部署环境管理。

<a id="startup-and-nodes"></a>

## 启动与节点

| `server` 字段 | 默认值和约束 | 如何配置 |
|---|---|---|
| `deployment_mode` | 配置文件中缺省为 `cluster`，接受 `single` 或 `cluster` | 云端使用 `cluster`，包括单副本云端部署。本机嵌入使用 [single.yaml](../packages/engine/config/single.yaml)。裸引擎不传配置文件时默认 `single`。 |
| `host` / `port` | `127.0.0.1` / `8787`。主机为 IP 或主机名，端口范围 `0..65535`，`0` 请求临时端口 | 镜像示例用 `0.0.0.0:8787`，Compose 默认仅把端口发布在宿主机回环地址。修改容器监听端口时同步修改映射与探针。 |
| `local_devices` / `local_runtime` | `deny` / 无。集群要求显式写 `deny` | `local_runtime` 是受信本机宿主配置。云端通过产品请求配置实际使用的 Device。 |
| `device_rpc_url` | 无。填写时为带显式端口的 HTTP(S) IP 字面值地址 | 集群启用反向 Device 时必须填写，单副本云端部署也一样。参见[多实例地址注入](#multi-instance-address-injection)。 |
| `log_dir` | 无，日志输出到 stdout/stderr | 保持为空即可使用容器日志采集。显式写文件时使用独立、可写的绝对路径。 |

<a id="multi-instance-address-injection"></a>

## 多实例地址注入

所有副本可以挂载同一个 `engine.yaml`，每个进程从自己的环境读取地址。启用集群反向 Device 时，在 `server` 中使用：

```yaml
server:
  device_rpc_url: "${ANYWHERE_DEVICE_RPC_URL}"
```

这个地址用于其他 Engine 节点直连当前 Device 连接的持有节点。填写其他节点可访问的 **HTTP(S) 地址，包含 IP 字面值和显式端口**。负载均衡、Ingress 和共享 Kubernetes Service 用于外部入口。内部转发使用实例直达地址。

### Kubernetes

将以下内容合并到 Deployment 的 `spec.template.spec.containers` 内 Engine 容器的 `env`。Kubernetes 通过 Downward API 从 `status.podIP` 取该 Pod 的主 IP，再用它拼成完整的节点地址。`ANYWHERE_POD_IP` 必须先于引用它的变量声明。

```yaml
env:
  - name: ANYWHERE_POD_IP
    valueFrom:
      fieldRef:
        fieldPath: status.podIP
  - name: ANYWHERE_DEVICE_RPC_URL
    value: "http://$(ANYWHERE_POD_IP):8787"
```

此例使用 IPv4 和模板中的容器监听端口 `8787`。主 Pod IP 为 IPv6 时，将最后一行改为 `value: "http://[$(ANYWHERE_POD_IP)]:8787"`。双栈部署按 `status.podIP` 的主地址族选写法，并确认其他 Engine Pod 能访问该地址族。使用 NetworkPolicy 时允许 Engine Pod 间访问实际监听端口。Pod 替换后，新 Pod 启动时取自己的新地址。

Kubernetes 展开容器 `env` 里的 `$(ANYWHERE_POD_IP)`。引擎随后展开挂载文件里的 `${ANYWHERE_DEVICE_RPC_URL}`。

<a id="compose-systemd-or-other-orchestrators"></a>

### Compose、systemd 或其他编排器

每个实例分别注入 `ANYWHERE_DEVICE_RPC_URL`。例如某个 Engine 通过宿主私网 IP 的 `18787` 端口供其他节点访问，该实例就注入 `http://192.0.2.10:18787`，端口映射需要把 `18787` 转到它的 Engine 监听端口。

Compose 通过每个实例的服务环境传入变量。以下内容可以放入 Compose 覆盖文件，与主文件一同加载：

```yaml
services:
  engine:
    environment:
      ANYWHERE_DEVICE_RPC_URL: "${ANYWHERE_DEVICE_RPC_URL:?Set the direct Engine instance URL}"
```

为每个实例单独填写环境值与直达端口。例如按节点启动独立的 Compose 项目，或在同一项目里写明不同的 Engine 服务。用同一个固定环境值执行 `--scale engine=N` 会让副本声明同一地址。systemd 可以在各实例的 `EnvironmentFile=` 中填写各自的地址，其他编排器可用等价的实例级环境注入。

<a id="concurrency-and-background-work"></a>

## 并发与后台工作

| `server` 字段 | 默认值和约束 | 如何配置 |
|---|---|---|
| `max_active_runs` | `256`，范围 `1..512` | 单节点在途 Run 数上限。父代理与同时运行的子代理各占名额。根据实际并发峰值、调度等待、CPU 和端到端尾延迟调整。 |
| `secret_preparation_slots` | `8`，范围 `1..32` | 限制每节点同时准备加密请求的任务数。用带加密配置的真实受理负载查排队，按 CPU 余量调整。 |
| `session_idle_retry_interval_s` | `1` 秒，须为正有限数 | 会话空闲回执重试间隔。调整时观测回执延迟与失败重试流量。 |
| `archive_retention_s` | `604800` 秒，也就是 7 天，须为正有限数 | 根据保留政策与数据库磁盘预算决定。新归档时确定到期时间。 |
| `allow_archive_delete` | `false`，仅接受布尔值 | 部署明确允许产品提前永久删除归档内容时才启用。归档到期的清理按保留策略执行。 |

<a id="database"></a>

## 数据库

集群的 `components.store.type` 在 `postgres` 和 `mysql` 中二选一。同一集群共享同一数据库。PostgreSQL 还要使用同一 schema。

| `components.store.config` 字段 | 默认值和约束 | 如何配置 |
|---|---|---|
| `dsn` | 必填 | 使用目标数据库的连接串。MySQL DSN 要包含数据库名。 |
| `schema` | PostgreSQL 专属，缺省或空值按 `public` | 按已有数据库的隔离方案填写。MySQL 配置省略此键。 |
| `min_pool_size` | `1`，整数 `0..max_pool_size` | 每个引擎进程启动时预热的连接数。增大时连同滚动发布期间并行启动的节点一起核算。 |
| `max_pool_size` | `16`，正整数 | 每节点业务连接上限。先核对数据库总额度，确认实际出现池排队后再增加。 |
| `statement_cache_size` | `256`，整数 `1..4096` | 每条连接保留的预编译语句数。同一 MySQL 实例上的所有连接共用服务器语句槽上限。 |

改用 MySQL 时，在完整示例中替换整个 `store` 段。其余配置沿用：

```yaml
store:
  type: mysql
  config:
    dsn: "mysql://USER:PASSWORD@mysql.example.internal:3306/anywhere"
    min_pool_size: 1
    max_pool_size: 16
    statement_cache_size: 256
```

<a id="server-requirements"></a>

### 服务器要求

PostgreSQL 部署要求 **PostgreSQL 14 或更高版本，且服务端支持 LZ4**（以 `--with-lz4` 构建）。只看版本号不能确定是否支持：当前建表声明了 `COMPRESSION lz4`，存储测试会创建隔离 schema、检查 `attcompression`，并在一个真实的大值上实际演练压缩。不支持的服务器直接失败，不退回其他做法。gzip 归档字节列没有额外的压缩声明。PostgreSQL autovacuum 负责回收死元组空间以供复用；普通 autovacuum 一般不会把表文件占用的空间还给操作系统。

新建 SQLite 数据库在建表之前启用增量自动清理。每完成一轮后台巡检，引擎在连接锁内、在其原生事务之外，最多回收 256 个空闲页。这是页数上的界限，不是对毫秒数或写入延迟的承诺；页大小、磁盘、布局和并发工作都会影响代价。回收失败会留下诊断，下一轮巡检继续。物理回收不改变事实和视图版本。

引擎不迁移已有 schema，不会把已有表处于 `auto_vacuum=NONE`（0）的 SQLite 数据库自动转换，不修改已有的 PostgreSQL 压缩声明，也不执行完整 `VACUUM`。SQLite 原生允许已有的 `FULL`（1）数据库通过启动 PRAGMA 切换到 `INCREMENTAL`（2），无需重建；已有表处于 `NONE`（0）的数据库保持该模式。把这样的 NONE 数据库准备成可增量回收，是一项单独的离线部署任务。完整 SQLite `VACUUM` 会重写数据库，并需要大量闲置磁盘空间：[SQLite 文档](https://sqlite.org/lang_vacuum.html)说明可能需要多达原数据库文件大小两倍的闲置磁盘空间。按实际部署核算临时文件和日志的空间；不要假设多留一份数据库大小的副本就够用。增量回收的时长不只由巡检间隔决定。

<a id="capacity-planning"></a>

### 容量怎么算

1. **先核对数据库连接。** 引擎业务连接预算是 `峰值副本数 × max_pool_size`。再给引擎探针、运维和其他应用预留连接；合计应在数据库可分配连接数以内。峰值副本数包含弹性扩容上限及滚动发布期间同时持有连接的新旧实例。
2. **MySQL 另算预编译语句。** 引擎的缓存预算是 `峰值副本数 × max_pool_size × statement_cache_size`。将其与 MySQL 全局 `max_prepared_stmt_count` 比较，并为其他应用和连接中暂时在途的语句留出余量。连接上限和语句槽分别核对。
3. **用预算反算配置。** 每连接可分配的缓存上限为 `floor(为引擎缓存分配的语句槽 ÷ (峰值副本数 × max_pool_size))`。多组节点配置不同时逐组累加实际峰值预算。计算结果小于 1 表示部署容量不够。以连接、语句槽、锁等待和端到端 p95 实测验证。
4. **按真实负载选节点并发。** 用发布规定的 workflow 分别量有订阅和无订阅时的资源、错误与延迟。Run 槽、解密槽和连接池各有独立预算，产品会话数不是三者中任一值的直接换算。

例如目标 MySQL 上限为 **16,382**，经核对将其中 **12,288** 个槽分给引擎缓存。3 个峰值副本、每节点 16 条连接时，缓存预算为 `3 × 16 × 256 = 12,288`。若每节点使用 32 条连接，同一预算下每连接最多 `128`。若滚动发布可出现第 4 个副本，在同一预算下最多 `96`。这些数字随目标数据库、共享用量和发布策略一起重算。

MySQL 可用以下只读指令核对当前额度和占用：

```sql
SHOW GLOBAL VARIABLES WHERE Variable_name IN ('max_connections', 'max_prepared_stmt_count');
SHOW GLOBAL STATUS WHERE Variable_name IN ('Threads_connected', 'Prepared_stmt_count', 'Com_stmt_prepare', 'Com_stmt_execute');
```

在接近 MySQL 语句槽上限或调低缓存时，一起查看准备语句的频率、数据库往返和端到端 p95。PostgreSQL 的连接预算同样按实例合计，可用 `SHOW max_connections;` 核对服务器上限，并保留其管理连接预留。

## Redis

集群的 `components.message_bus.type` 为 `redis`。全部节点指向同一 Redis 端点，并使用同一逻辑库。

| `components.message_bus.config` 字段 | 默认值和约束 | 如何配置 |
|---|---|---|
| `host` / `port` | YAML 均必填。示例端口是 `6379`，合法范围 `1..65535` | 指向部署方提供、每个 Engine 节点都可达的端点。 |
| `db` | `0`，非负整数 | 选择目标 Redis 实际提供的逻辑库编号。 |
| `password` | 无 | Redis 启用鉴权时通过部署方的密钥注入流程提供。 |

Redis 容量按共享实例实测。分别用无订阅和每会话一个订阅的负载记录命令数、进出字节和内存峰值。运行提示、订阅管理和观测发布分别量。发布规范要求对应范围没有活跃订阅时，`docs` 与 `live` 的观测发布数为零。

<a id="keys-and-the-admin-console"></a>

## 密钥和管理台

| 字段 | 默认值和约束 | 如何配置 |
|---|---|---|
| `server.transport_key` | 集群必填，至少 2048 位 RSA 私钥 PEM | 集群节点共享同一持久传输私钥。 |
| `server.master_keys.active` / `keys[]` | 集群必填密钥环。至少一项 `{kid,key}`，`kid` 为唯一非空 ASCII 标识，最多 64 字节，`key` 为 32 字节经 Base64 编码。省略 `active` 时取第一项。 | 所有节点共享密钥环。新封存值使用活动 `kid`，旧密文仍需解封时保留对应历史项。 |
| `auth.allow_product_registration` | 默认 `false`，集群要求显式 `false` | 管理台启用时保持禁止公开注册。 |
| `auth.admin.origin` / `initial_password` | 默认未配置管理台。启用时填准确的 HTTPS 源地址和初始管理密码 | 源地址包含协议、主机和必要端口，省略路径。初始密码由密钥管理设施注入，用于首次设密或离线重置。正式密码按管理台契约设置，长度为 12–1024 字节。 |
| `auth.admin.trusted_proxy_cidrs` / `allow_insecure_loopback` / `allow_insecure_http` | 默认空列表 / `false` / `false` | 仅信任实际终止 TLS 的入口对端网段。两种明文例外仅用于开发或明确授权的测试。 |

<a id="compose-inputs"></a>

## Compose 入口

- `ANYWHERE_ENGINE_IMAGE` 必填，使用发布标签或镜像 digest。
- `ANYWHERE_ENGINE_CONFIG` 必填，指向宿主机的配置文件。容器运行用户 `10001:10001` 须可读。
- `ANYWHERE_ENGINE_BIND_ADDRESS` 默认 `127.0.0.1`，`ANYWHERE_ENGINE_PORT` 默认 `8787`。两者配置宿主机的端口发布。同机起多个实例时为每个实例安排独立端口或由部署网络提供独立地址。
- 模型、Device、MCP 和 Hook 按产品或会话请求配置。云端部署文件只配置服务与共享基础设施。

配置字段和默认值以 [CF-13、CF-14、CF-27](../semantic/specs/01-foundation/config.zh.md#deployment-configuration) 和仓库中的 [数据库连接字段](../semantic/specs/01-foundation/contracts/store-connections.schema.json)、[节点并发字段](../semantic/specs/01-foundation/contracts/server-concurrency.schema.json) 机器契约为准。

<a id="glossary"></a>

## 术语表

- **业务连接池**：一个 Engine 进程复用的一组数据库连接。
- **预编译语句槽**：MySQL 用来保留已编译 SQL 的容量单位。所有连接共享服务器额度。
- **峰值副本数**：某一时刻占用同一数据库资源的 Engine 进程最大数量。
- **SSE**：客户端接收会话更新的 HTTP 长连接。
- **Downward API**：Kubernetes 把 Pod 的 IP 等自身信息交给容器的方式。
