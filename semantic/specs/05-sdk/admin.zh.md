---
title: 引擎管理后台
artifact: design
carrier: markdown
---

# 引擎管理后台

[English](admin.md) | 中文

云端通过独立管理员会话管理产品。本地宿主明确开放产品注册时不提供管理入口。私钥只在当前成功响应交付，丢失不能重新下载；回执和审计均不保存秘密。机器单源为 [admin.schema.json](contracts/admin.schema.json)。

<a id="constraints"></a>

## 约束

- **AM-01** 云端启动自动创建唯一管理员，用户名固定 admin。初始口令由运维通过 auth.admin.initial_password: ${ANYWHERE_ADMIN_INITIAL_PASSWORD} 提供，不设公开默认值，不打印或入库明文。初始口令只建立受限设密会话；password_state=initial 时除 me/logout/set-password 外拒绝所有管理动作。正式密码使用至少 16-byte 随机 salt 的 scrypt verifier，参数由机器 policy 声明；set-password 成功令 password_state=formal、递增 auth_version 并撤销全部旧管理员会话，初始口令不能再登录。配置变更不得覆盖已有正式密码。运维必须停全部实例后离线明确清空现有账号 password_hash 为 SQL NULL 或空字符串；只有这两种明确空值表示重置，启动仍要求初始口令、保留账号 ID、递增 auth_version 并撤销旧会话。缺配置、数据库错误或损坏不作为重置指令。产品 JWT、设备凭证和 socket 不能替代管理员身份。不提供 CLI init/recover 或匿名 HTTP 初始化路径。
- **AM-02** 管理会话使用独立 256-bit 随机 opaque cookie；Store 只存 cookie/CSRF 摘要及期限。生产 HTTPS，cookie 名为 __Host-anywhere_admin，使用 __Host-、Secure、HttpOnly、SameSite=Strict、Path=/，无 Domain。所有 POST 必须精确匹配 Origin、JSON content type 和会话 CSRF；预登录和登录后更换会话材料。空闲、绝对期限、密码复验、共享限速参数由机器 policy 单源声明，活动不延长绝对期限。显式 loopback HTTP 例外要求配置和真实 peer 均 loopback，使用独立 cookie 名 anywhere_admin_dev。代理 TLS 头只接受显式可信 peer CIDR，按 CIDR 标准语义匹配（`/0` 前缀匹配同地址族的全部地址，不同地址族之间永不匹配），重复安全头与超限管理 body 拒绝。显式声明 auth.admin.allow_insecure_http=true 时，管理员入口接受任意声明 HTTP origin 与非回环真实 peer（受控降级，用于可信内网测试部署）：cookie 名保持 anywhere_admin_dev 且不带 Secure，Origin/CSRF/限速与安全头校验不变；缺省 false 时维持「HTTPS 或仅回环 HTTP」闸门，声明 allow_insecure_http 不改变产品接口与设备面的任何要求。
- **AM-03** 创建、启停、恢复和普通产品轮换使用稳定 request_id 和非秘密规范化指纹。同 actor/request 相同意图仅执行一次，异内容冲突；产品 ID 由引擎生成并通过持久回执关联请求。首次成功响应才交付新私钥，任何重试/查询只返回非秘密回执，不保存私钥缓存或可恢复副本。页面只在内存展示，离页/退出清除，不写 localStorage、会话存储或日志。本地匿名同 ID 注册的再次轮换由 CF-16 单独定义。
- **AM-04** 管理 mutation 在共享数据库事务中读取状态，以 expected_product_revision 和当前 expected auth/key 原子 CAS，遵守 DI-04 的状态/轮换/安全恢复边界。同一 revision 并发变更仅一个胜者；禁用不撤销已接受、排队和内部派生工作，安全恢复仍撤销旧 auth，普通轮换不改变 auth。恢复不隐式启用 disabled 产品；不得改写历史来源或宣称停用已经 kill 全部设备进程。
- **AM-05** 产品 mutation、非秘密回执和成功/业务拒绝审计同事务提交；回执/审计失败必须回滚产品变更。审计使用封闭非秘密字段：事件、actor、动作、目标、请求、expected/actual auth/key、数据库时间和结果码。不得包含密码、cookie/JWT/设备 token、私钥、完整命令/env/config 或原 body。审计失败和业务冲突分别分类，安全日志只输出固定分类；列表、详情和审计分页脱敏。

<a id="configuration-and-startup"></a>

## 配置与启动

唯一开关 `auth.allow_product_registration` 默认 false。false 关闭 POST /v1/products、开放独立认证管理员入口；管理员 origin 必须明确声明，未有正式密码时必须有初始口令。true 只允许回环监听，产品注册无需口令或 HTTPS，管理员入口关闭；非空管理员配置与该形态冲突时启动明确拒绝。不再接受 bootstrap_token 或 admin.enabled，不根据字段缺失猜部署形态。

```yaml
auth:
  allow_product_registration: false
  admin:
    origin: https://engine.example.invalid
    initial_password: ${ANYWHERE_ADMIN_INITIAL_PASSWORD}
```

`origin` 不含 path/query/fragment/userinfo；另有 allow_insecure_loopback（默认 false）、allow_insecure_http（默认 false）与 trusted_proxy_cidrs（默认空）。普通产品接口监听和管理员 TLS gate 分别校验；仅声明 HTTPS origin 不会把明文 admin 请求变成安全请求。allow_insecure_http 是显式声明的受控降级：声明后 HTTP origin 不要求回环、真实 peer 可为任意地址，cookie 使用 anywhere_admin_dev 名且不带 Secure；Origin/CSRF/限速与安全头校验全部保留。它只适用于可信内网测试部署，与 allow_insecure_loopback 互不替代；两者都缺省时保持「HTTPS 或仅回环 HTTP」的既有闸门。

管理员配置在装配 Store 前校验。声明 `auth.admin` 后，SQLite、PostgreSQL 和 MySQL 共用启动入口，在监听和恢复工作前读取或初始化管理员。云端实例从同一 PostgreSQL schema 或 MySQL 数据库读取唯一账号，并通过共享事务串行提交账号变更。已有正式密码直接使用数据库 verifier，不用 env 初始值覆盖。pending 初始阶段若运维改初始值会重新生成 verifier 并撤销旧受限会话；多实例应提供一致初始值。登录验证成功后必须按验证时的 `auth_version` 创建会话，设密必须按会话授权时的版本提交，两者均拒绝已失效的旧版本。

<a id="setup-password-change-and-offline-reset"></a>

## 设置、改密与离线重置

GET /admin/v1/csrf 只创建预登录 CSRF。页面重新打开时，通过 GET /admin/v1/session-csrf 凭有效管理员 Cookie 恢复当前会话的 CSRF 令牌，要求匹配的 Origin、浏览器的同源请求标记，或不可通过普通跨站导航发送的专用请求头。明确声明外部来源的请求一律拒绝。恢复不会更换 Cookie 或延长绝对期限。会话 CSRF 由 Cookie 做密钥并按固定用途做 HMAC，Store 仍只保存摘要。恢复旧会话时，在校验有效期的同一事务中将其旧摘要替换为可恢复令牌的摘要，多标签页恢复得到同一令牌。无有效会话返回 401。POST login 返回 password_setup_required；初始登录页面只显示正式密码设置表单。set-password 只接受 new_password，须与初始口令不同；成功后清 cookie，要求正式密码重新登录。初始会话不能访问产品列表、创建、审计、请求查询、reauthenticate 或正常改密。

已有正式会话通过 change-password 提交当前正式密码和新密码；成功撤销所有旧会话。遗忘正式密码时，运维停止所有实例，备份确认目标库；仅离线将唯一账号 password_hash 置为 SQL NULL 或空字符串；其余字段和账号不删除。再次启动先用配置初始口令进入受限设密，再设置新正式密码。运行时不提供清 hash 接口，不自动 ALTER 或迁移旧表。本阶段不执行现用库操作，升级方案单独记录。

<a id="http-and-pages"></a>

## HTTP 与页面

`AdminService(store, settings).handle(AdminRequest(...))` 返回 AdminResponse。main 只适配可信 transport metadata，body 上限 32768 bytes，拒绝重复安全头。路由和输入/输出 schema 由机器 x-routes/x-operation-schemas 声明；新增 set-password 和 ADMIN_PASSWORD_SETUP_REQUIRED(403)、ADMIN_PASSWORD_ALREADY_SET(409)。所有响应含 no-store、nosniff、no-referrer 与 CSP。

后台产品创建仅需 request_id/name，ID 与 key 都由引擎生成。状态/恢复和普通轮换必须带 expected_product_revision/auth/key，回执返回 product_revision。普通轮换使用真实当前产品 principal，只能轮换自身。管理回执键为 actor_id/request_id，不含部署身份。

静态白名单只包含 `/admin`、`/admin/` 与两项静态资源。控制台由 Vue 3 和 Element Plus 预编译为 HTML、JavaScript 和 CSS，由引擎同源交付。页面按总览、产品管理、审计日志与账户设置组织，动态名称按纯文本展示。

页面内部生成请求编号。响应不明确时，页面用原编号自动查询回执。需要重试时继续同一次操作，已完成的操作只返回回执。页面可在当前标签页保留待确认操作的非秘密参数，以便刷新后继续核对。管理员 Cookie 由浏览器按 AM-02 管理。页面脚本仅在内存中使用输入的密码、CSRF 令牌和首发私钥，离页或退出时清除私钥。私钥遗失时，从产品管理为该产品恢复新私钥。

## 异常和边界场景

| 场景 | 应看到 |
|---|---|
| 无初始口令的新库或明确空 hash | 启动失败，不生成公开密码，不覆盖正式密码。 |
| 初始会话请求管理动作 | 403 ADMIN_PASSWORD_SETUP_REQUIRED；只有设置正式密码可提升。 |
| 正式密码后改 env | 原正式密码保持，初始口令不恢复。 |
| 明确离线空 hash 重启 | 原账号保留，旧会话撤销，仅初始口令受限设密。 |
| 管理员刷新、重开或在多个标签页打开管理页 | 有效会话恢复，不保存 CSRF 到浏览器存储。退出、过期与跨来源恢复仍被拒绝。 |
| 错 TLS、Origin、CSRF、过期或产品凭证 | 拒绝管理员授权；未声明 allow_insecure_http 时非回环 HTTP 一律 ADMIN_TLS_REQUIRED。 |
| 声明 allow_insecure_http 后的明文内网访问 | 接受非回环 HTTP；dev cookie 生效，Origin/CSRF/限速照常。 |
| 并发 mutation、丢响应、审计失败 | CAS 单赢家、重试无秘密、失败整体回滚。 |
| 静态路径伪造或页面展示恶意名称 | 仅白名单资产，名称按文本显示，秘密不写缓存。 |

<a id="glossary"></a>

## 术语表

- 受限设密会话：已经验证初始口令但尚无管理权限的会话。
- 正式密码：管理员通过受限设置或正常改密写入的当前认证 verifier。
- 管理回执：稳定 mutation 的非秘密结果，不能恢复私钥。
- 产品记录 revision：产品状态/密钥记录的并发 CAS 水位，不进入执行来源。
