---
title: 产品身份与认证
artifact: design
carrier: markdown
---

# 产品身份与认证

[English](deployment-identity.md) | 中文

引擎以产品编号和该产品的公钥判断调用方。URL 是产品选择的连接入口；引擎不分配或保存部署身份，不用占位 UUID、空身份、公钥指纹或 node_id 代替部署身份。产品内部用户隔离由产品保存的归属事实负责。机器字段统一定义在 [deployment-identity.schema.json](contracts/deployment-identity.schema.json)；该文件名与绝对 `$id` 是既有文档定位符，不代表仍有部署身份字段或服务。

<a id="constraints"></a>

## 约束

- **DI-01** 已废除。
- **DI-02** 产品 auth/key 版本与产品记录 revision 使用原生有符号 64 位整数，范围 1..9223372036854775807，以正十进字符串输出，溢出拒绝。默认 status=enabled，三个计数默认 1，由机器契约单源声明。既有产品编号、owner、历史来源和账本归属不得因简化设计而被猜测、丢弃或在线迁移；旧精确来源结构需要独立离线处置，历史 journal 不改写。
- **DI-03** 普通产品认证验证 RS256、非空 iss=product_id、有限数字 iat/exp、0<exp-iat<=300、aud 为 anywhere-engine 或包含该项的字符串数组、当前产品 enabled/公钥，以及明确匹配当前 Store 的 product_auth_version 与 product_key_version。iat 与 nbf 使用 60 秒时钟容差校验：签发方与存储时钟的少量偏差不导致拒绝；exp 不加容差。普通 JWT 不包含用户 sub、deployment_id 或 purpose，不接受未知 claim。认证后来源从已验证快照输出，不把旧版本替换为当前值。首连只读 product_identity_probe 不能产生 AuthPrincipal 或业务授权。认证归属只比较 product_id，产品用户字段不进入引擎认证。
- **DI-04** product_revision 是产品记录并发 CAS 的唯一 revision；状态变化只递增 revision，普通轮换递增 key+revision，安全恢复递增 auth+key+revision，均不改产品编号和历史，不隐式启用 disabled 产品。既有双 expected auth/key 字段继续严格核验当前事实，和 expected_product_revision 一起决定同一原子更新，不构成额外状态 owner。已接受 source_principal 恰好为 product_id/product_auth_version/product_key_version 三项，保留原值、不带 revision。后续已接受工作只核对产品存在及原 auth 代际，停用、普通轮换、JWT 到期不撤销已接受、排队或内部派生工作；安全恢复仍撤销旧 auth 来源。新的外部请求完整验证 JWT 的签名与有效期、enabled 和当前双版本；已完成认证的产品观察长流只复核当前产品存在且 enabled、原 auth/key 双版本，最迟每 5000ms 重验并在业务帧写出前检查。原 JWT 正常到期不关闭已建立的对话或进程日志观察连接，不触发续签或周期重连；断线后的新请求重新验签和检查有效期。连接复核不授新的设备执行权，普通设备请求与独立设备观察凭据仍按各自契约校验。状态变化不自动取消执行或 kill 设备资源。

<a id="authentication-and-provenance"></a>

## 认证与来源

`AuthPrincipal(product_id, product_auth_version, product_key_version, issued_at, expires_at)` 只由真实验签建立。`source_principal()` 输出恰好三项持久来源，与请求 config 和业务 origin 分开；创建归属不可变，执行来源只在合法用户输入读入时更新。`validate_current_principal()` 用于新的外部请求与普通设备准入，包含当前 JWT 有效期；已建立观察连接的授权复核单独验证当前产品状态与原双版本，不重验该连接原 JWT 的到期时间。`validate_accepted_principal()` 用于已接受执行和其内部设备派发，三种语义不得互相替代。

请求认证失败按 `UNAUTHORIZED`（401）拒绝。请求已认证，但代理缺少持久调用来源、无法建立 v11 设备授权时，按 `FORBIDDEN`（403）拒绝；不拿本次请求身份补写旧来源，也不把缺少资源授权来源解释为登录失效。

会话 HTTP 请求始终先认证，受理事务内再次核验真实 principal。新会话必须有认证产品归属。子代理由引擎在同一会话内调度，派遣、续发与接手沿用已受理工作的产品来源（SA-05、DI-04）。访问历史会话时，如无 `creation_principal`，认证产品必须与已记录的 `state.product_id` 一致。没有明确产品归属的历史记录须经离线确认，访问请求按未获授权处理，保留原始创建事实。

`sdk.product_auth.sign_jwt(private_key_pem, product_id, now=None, ttl_s=300, *, product_auth_version, product_key_version)` 不接收 subject/deployment 参数；JWT 的完整身份就是产品 issuer。`verify_jwt()` 只做签名和静态 claims 校验，不能取代 `authenticate_product(store, token)` 的实时状态核验。数据库错误不得变成匿名允许或缓存允许。

<a id="http-discovery"></a>

## HTTP 发现

`GET /v1/transport-key` 匿名返回 public_key_pem、algorithm、transport_key_revision、engine_api_version。transport_key_revision 是当前公钥 SPKI DER SHA256；它用于声明传输公钥版本，不是引擎身份。传输密文和凭据 AAD 的数据升级另行离线处理，本协议不猜旧绑定。

`GET /v1/product-identity` 接受普通产品 JWT 或明确只读 probe。普通响应为 product_id、product_auth_version、product_key_version、product_revision、engine_api_version、supported_transports、features，以及可选 local_devices。probe 响应另带 probe_nonce。旧路由没有兼容别名。

首连 probe claims 恰好为 iss、purpose=product_identity_probe、aud=anywhere-engine:identity-probe、nonce、iat、exp 六项。用当前产品私钥 RS256 签名，产品必须 enabled，0<exp-iat<=60；nonce 至少 128 bit 随机值，canonical 无 padding base64url。高层调用必须核对返回 nonce 和产品编号，再采用当前版本。probe 只证明当前产品私钥持有者能读取公开认证事实，不授予会话或设备操作权。服务不接受旧 deployment probe、用户 sub 或额外字段。

<a id="store-and-concurrency"></a>

## Store 与并发

`product_put(product_id,name,public_key_pem)` 只创建。`product_register_local()` 在共享管理事务中创建或仅轮换当前 ID 的 key+revision，保留名称、status、auth 和其他事实。`product_rotate()`、`product_recover_key()`、`product_set_status()` 在同一更新里比较三项 expected 计数，避免并发停用和恢复都声称成功。管理回执和审计与 mutation 同事务提交，不保存私钥。

## 异常和边界场景

| 场景 | 应看到 |
|---|---|
| 无部署身份的新库启动 | 不建部署身份表即可装配引擎，旧seed明确拒绝。 |
| 普通轮换后旧请求与已 accepted 工作并存 | 旧key新请求拒绝，已接受来源不改写。 |
| 停用后已接受工作继续而安全恢复撤销 | 新外部拒绝；已接受/排队/派生继续；恢复后旧auth拒绝。 |
| CAS 冲突、整数溢出或事务回滚 | 单一revision保护完整记录，失败不留半更新。 |
| 首次连接缺少产品版本 | 专用probe只读当前版本，不猜1、不产生业务principal。 |
| 产品probe用途、nonce或签名错误 | 拒绝，不按普通JWT fallback授权。 |
| 产品JWT不携带用户sub | 产品issuer是租户身份，sub和deployment字段拒绝。 |
| 签发方时钟略快于存储时钟 | 60 秒内通过；超过拒绝；exp 过期仍拒绝。 |
| 无认证的 HTTP 请求修改会话 | 返回 401 `UNAUTHORIZED`，收件箱、创建事实和流水保持原样。 |
| 旧部署配置或旧部署路由 | 明确拒绝或404，不填假身份。 |

<a id="glossary"></a>

## 术语表

- 产品编号：引擎唯一的业务租户身份。
- 产品记录 revision：产品记录的并发更新水位，不是执行来源或安全撤销代际。
- auth 代际：只由显式安全恢复递增，用于撤销旧认证及已接受来源。
- 只读 probe：用当前产品私钥证明持有者并读取公开版本的专用途径。
