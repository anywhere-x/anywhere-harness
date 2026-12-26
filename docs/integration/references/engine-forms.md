# Anywhere Harness 部署：已有服务、独立部署与内嵌进程

已有服务的接入方只需要可信的服务地址和产品凭据，直接使用[后端接口](session-flow.md)。以下启动与升级操作仅适用于负责部署的运维方或产品宿主。

| 形态 | 启停和地址 | 身份与设备 |
|---|---|---|
| 已有服务 | 运维提供固定 HTTPS 地址，产品不管理进程和库 | 管理员交付产品凭据，关闭公开注册和引擎宿主本机设备 |
| 产品内嵌 | 宿主管理 `single` 子进程和独立数据目录，使用返回的 `engine.baseUrl` | 首次显式开放回环注册；需要本机设备时另外绑定运行时 |
| 本地开发 | 独立临时目录、随机回环端口和测试凭据 | 只用隔离数据和受控模型，不复用用户正在工作的实例 |

部署配置控制监听地址、存储、消息总线、密钥和认证；产品通过执行配置提供模型、工作空间、工具等业务资源，不为换模型重启服务。

## 服务交接

接入方要从服务提供者取得：受信地址（含部署前缀）、产品编号、私钥安全交付方式、服务允许的网络出口和设备能力。独立集群的数据库、Redis、证书、密钥轮换和离线升级由服务运维负责。客户端不连接这些基础设施。单节点和集群使用同一组产品 API，切换节点不改变会话绑定。

用 [服务探活与身份接口](api-identity.md) 区分三个问题：进程是否存活、是否可以接流量、当前产品凭据是否有效。仅 HTTP 探活成功不代表已获授权。开发联调使用隔离实例和测试产品；如果只有服务地址，跳过下方的宿主管理示例。

## 可选：宿主管理本机引擎进程

`@anywhere-x/engine-runtime` 是启动器，不附带二进制。产品准备目标平台的 `anywhere-engine`、需要时的 `anywhere-device` 和隔离的应用数据目录。新安装生成并安全保存传输私钥及主密钥环，主密钥是 Base64 编码的 32 字节随机值；已有目录必须复用原材料。下面是只开对话、不开本机设备的最小启动函数。`keys` 由宿主密钥管理提供。

```ts
import { startEngine, upgradeEngineDatabase } from '@anywhere-x/engine-runtime';

export async function startLocal(executablePath: string, dataDir: string, keys: {
  transportPrivatePem: string;
  ring: { active: string; keys: { kid: string; key: string }[] };
}) {
  const sqlitePath = 'engine.db';
  await upgradeEngineDatabase({ executablePath, dataDir, sqlitePath });
  return startEngine({
    executablePath, dataDir, host: '127.0.0.1', port: 0,
    config: {
      server: { deployment_mode: 'single', local_devices: 'deny',
        transport_key: keys.transportPrivatePem, master_keys: keys.ring },
      components: {
        store: { type: 'sqlite', config: { path: sqlitePath } },
        message_bus: { type: 'in_process', config: {} },
      },
      auth: { allow_product_registration: true },
    },
  });
}
```

1. 产品库由产品自己升级。内嵌引擎使用文件 SQLite 时，先确保旧进程退出、目标库可独占，按策略备份并取得数据操作授权。只对本应用的引擎库调用 `upgradeEngineDatabase`，升级和启动用同一套路径和程序。内存库不传给该接口。
2. 正常启动只初始化空库或核验当前版本。升级失败、版本未知、历史密钥不可用时停止，保留原库，不删库重建。独立部署由运维停机升级，远端客户端不操作服务端数据库。
3. 引擎可执行文件只由 `executablePath` 参数指定，省略时使用当前平台的引擎平台包；没有环境变量指名引擎可执行文件。`dataDir` 由调用者提供时停止后保留，省略时使用临时目录。启动器写入的 `engine-config.json` 含部署配置，目录只交给受信账户，不进仓库、日志或普通诊断包。
4. 需要本机设备再配置 `server.local_devices: allow` 和 `server.local_runtime`。核对认证身份的 `local_devices.allowed / runtime_bound / available`，不能因地址是回环就认定具备本机能力。产品本机文件操作仍经 Device。
5. 退出时停止接收请求、关闭订阅和设备连接，再在宿主的 `finally` 中 `await engine.stop()`。不要在单次业务请求结束时停掉全局引擎。

## 部署排查

| 现象 | 核对 |
|---|---|
| 本地注册返回 404 | `auth.allow_product_registration` 默认关闭。开启要求监听地址和实际连接来源均为回环；不在云端为排障开启 |
| 已有地址但身份验证失败 | 地址可能指向另一实例；核对产品编号、密钥和版本，不自动新建产品 |
| 同目录第二个 single 启动失败 | 已有实例持有部署锁，不强删锁，不手动修改租约 |
| 本机设备被拒 | 确认部署允许且运行时已绑定；远端服务改接已授权的 HTTP 或反向连接设备，不使用云端宿主目录 |

## 术语表

| 术语 | 含义 |
|---|---|
| 宿主 | 启动、持有并回收本地引擎进程的产品进程 |
| 数据目录 | 引擎工作目录和相对数据库路径的解析基准，不是用户工作空间 |
| 传输密钥 / 主密钥环 | 接收产品封存值用的密钥 / 保护引擎持久秘密的密钥集合，均不同于产品签名私钥 |
