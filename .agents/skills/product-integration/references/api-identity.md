# Anywhere Harness 接口：可用性与产品身份

[全部接口](api-index.md) · [签名、传输封装与完整请求头](http-api.md) · [身份 JSON Schema](schemas/deployment-identity.schema.json)

已有服务的调用顺序通常是 **核验产品身份 → 取得传输公钥 → 签业务 JWT → 调用会话接口**。探活是可选运维动作；注册和轮换会改变凭据，不属于每次连接的步骤。以下 GET 均无请求体、无查询参数。

## GET /healthz

**用途**：判断进程能否响应、存储能否连接。匿名，适合排查地址和网络问题。

**返回**：HTTP 200，例如 `{"ok":true,"store":"ok","components":{"store":"sqlite","message_bus":"in_process"}}`。`components` 是本次部署选用的实现，不用于推断用户权限。存储不可达时 HTTP 503、`ok:false`、`store:"unreachable"`。

**注意**：健康不代表已经可以接收新执行；下游负载均衡用 `/readyz`。不要通过创建真实会话来做探活。

## GET /readyz

**用途**：服务发现或运维判断节点能否承接业务。匿名。与具体用户是否有权操作会话无关。

**返回**：HTTP 200 表示就绪，503 暂不可用。读 `ok`、`checks`、`configuration` 和 `diagnostics`。`checks.store / realtime / recovery / patrol / configuration / accepting` 分别表示存储、实时设施、启动恢复、巡检、必要配置和接收流量情况。`mode_guard:null` 表示未提供部署保护检查，不等于失败。

**处理**：摘除未就绪节点，按运维策略重查；不要据此重发刚才丢失回执的业务写入。诊断数据仅供受控运维使用。

## GET /v1/product-identity

**用途**：首次连接时确认产品身份并取得当前版本；已有业务 JWT 时也可核对产品能力。请求头 `Authorization: Bearer <探测 JWT 或业务 JWT>`。探测凭据只对本接口有效。

**返回**：以下为探测响应示意，版本、能力和随机值必须使用真实响应。用业务 JWT 查询时没有 `probe_nonce`。

```json
{
  "product_id":"product-demo", "product_auth_version":"12", "product_key_version":"45",
  "product_revision":"61", "engine_api_version":"1", "supported_transports":[], "features":[],
  "probe_nonce":"<本次随机值>",
  "local_devices":{"allowed":false,"runtime_bound":false,"available":false}
}
```

- 校验 `product_id` 和探测随机值完全相等，三项版本为正十进制字符串，不转为浮点数。`product_revision` 只用于管理操作。`local_devices` 可省略，不能由服务地址推断设备可用。
- `UNAUTHORIZED / FORBIDDEN`：检查时钟、私钥与产品状态；404/501 先核对服务前缀和版本。不能猜两个版本都是 `"1"`，不能自动注册新产品。

## GET /v1/transport-key

**用途**：首次发送模型密钥、设备令牌等敏感值前，取得目标引擎的加密公钥。匿名；服务地址和证书必须可信。

**返回**：`public_key_pem`、`algorithm`、`transport_key_revision`、`engine_api_version`。只接受 `rsa-oaep-sha256+aes-256-gcm`。按[封装格式](http-api.md)校验公钥版本并生成每个字段自己的 `$enc`。

**注意**：不可用产品签名公钥代替，不跨引擎复用密文。发现算法、版本或摘要不符时停止提交；`DEVICE_UNAVAILABLE` 或网络断开可重试该只读操作。公钥更换后重新封装尚未发送的请求，已发送的先查受理结果。

## POST /v1/products

**用途**：仅供显式开放本地注册、监听地址和实际来源均为回环的安装宿主首次初始化。远端服务由管理员交付凭据，不向此接口试注册。无产品 JWT。

**请求**：`{"name":"产品显示名","product_id":"product-demo"}`。`name` 必填，`product_id` 可省略由服务生成。宿主若要支持丢回执恢复，先安全记录稳定编号。

**返回**：成功包含 `product_id`、`name`、`private_key_pem`、`transport_public_key_pem`。立即将私钥写入密钥库，不记录整个响应。正常启动复用已有凭据。

**危险边界**：已有 ID 再注册会更换密钥，不是无副作用的登录，也不会重新启用停用产品。响应丢失须由宿主明确恢复；并行注册可使先返回的私钥失效。入口关闭时返回 404，不能因此改用匿名业务请求。

## POST /v1/products/rotate-key

**用途**：已有有效私钥时主动轮换。由获授权的产品管理流程调用，带当前业务 JWT。私钥已丢失时走服务管理员恢复流程。

**请求**：四项必填。以刚核实的三项版本做条件更新，防止覆盖其他管理员的并发修改。

```json
{"request_id":"rotate-001","expected_product_auth_version":"12","expected_product_key_version":"45","expected_product_revision":"61"}
```

**返回**：`receipt` 包含 `request_id`、`action:"rotate-key"`、`product_id`、`result_code`、三项产品版本和 `delivery:"first_response_only"`。仅首次成功交付 `private_key_pem`。核对目标、编号和 `result_code:"OK"` 后原子替换密钥，重新建立客户端。重复回执不含私钥，不要用空值覆盖已有凭据。

**失败**：`VERSION_CONFLICT` 重新核实管理状态，`PRODUCT_NOT_FOUND` 核对产品，`ADMIN_REQUEST_CONFLICT` 核对原意图。结果未知时不能靠旧私钥重试取回新私钥。轮换影响其他实例和订阅，操作前安排凭据分发与重新连接。

## 术语表

- 认证版本：产品授权状态的版本；密钥版本：当前签名密钥的版本；记录版本：管理更新的并发检查条件。
- 回环：仅同一主机内部通信的地址，例如 `127.0.0.1`。
