# Anywhere Harness 后端集成：身份、会话管理与执行

产品后端使用可信连接和产品凭据代表已授权的用户或服务发起工作。纯后端任务可以直接读取结果；有客户端时，后端还负责授权和转发，私钥与资源凭据不下发。会话目录与授权规则适用于所有后端；接口调用可选 [Java SDK](java-sdk.md) 或 [HTTP API 直连](http-api.md)。本章代码按 [安装说明](../README.md) 使用 Node ESM；复制 [backend.ts](../assets/backend.ts) 到后端源码目录。示例导出四个函数，不启动 Web 服务、不替产品实现登录和存储。

## 1. 建立连接和产品身份

1. 连接已有服务时，从管理员取得可信的 `baseUrl`、`productId` 和首次交付的私钥，在后端保存连接记录和密钥引用。远端使用受信 HTTPS。不要允许客户端直接指定目标 URL。
2. 正常启动从密钥库读取并调用 `connectProduct(baseUrl, productId, privateKeyPem)`。示例用 `probeProductIdentity` 验证身份，再向 `jwtAuth` 传入 `product_auth_version` 和 `product_key_version`，每次请求现签。`product_revision` 是管理操作比较版本，不是 JWT 字段。私钥、JWT 和传输密钥不能进入浏览器或日志。
3. 连接失效先停用并重新核对。凭据解密失败不要自动注册；本机同一编号重新注册会更换密钥，只能走明确恢复。正式轮换用 `rotateProductKey`，按 SDK 要求提供原有效凭据、请求编号和预期记录、认证、密钥版本；更新密钥库后重建客户端和订阅，不重放在途写入。

## 2. 建空会话，绑定后再允许访问

创建前由产品保存创建意图和唯一 `createId`，例如由服务端生成 `crypto.randomUUID()`。同一产品下不同成员的创建意图不能仅凭客户端提供的同号请求合并。创建不发送首条消息，也不会启动 Run。创建响应丢失时，用同一连接、同一编号和相同请求内容恢复。

```ts
import type { AnywhereClient } from '@anywhere-x/engine-sdk';

export async function create(client: AnywhereClient, createId: string) {
  const { session_id, main_agent_id } = await client.createSessionNext({ request_id: createId });
  return { session_id, main_agent_id };
}
```

产品持久化会话绑定和初始访问关系后，再向调用方返回产品会话编号。**切换默认引擎不能改变已有会话的连接**。示例直接复用引擎会话编号；若另有产品编号，见[两端编号映射](integration-checks.md)。有初始背景时用 `background_messages`，保留工具调用与结果配对；会话 `metadata` 和单条 `input.metadata` 分开保存，均不用于授权或存放秘密。

### 产品如何管理会话目录

产品为自己的业务保存以下信息。可以沿用已有项目或工单系统，不要求建立特定表，也不要求会话只属于单个用户。原因见[会话与用户的设计取舍](design-decisions.md)。

| 产品维护的内容 | 示例 | 使用方式 |
|---|---|---|
| 会话绑定 | 产品会话编号、引擎连接（含产品身份）、引擎 `session_id`、`main_agent_id` | 打开、提交、观察和恢复都按原绑定寻址；同一编号在不同连接上不能混用 |
| 访问关系 | 项目成员、共享对象、可执行的动作 | 先查当前主体能否查看、发言、审批或管理，再校验本次资源授权。多个成员可以关联同一绑定 |
| 业务展示 | 可选的会话名称、所属项目、分组、个人别名或置顶 | 列表、名称搜索和改名都在产品侧完成；不从 `input.title`、`last_title` 推导会话名称 |

**列出会话**：在产品存储中按当前主体的权限筛选、排序和分页。需要运行状态时，按引擎连接和产品身份分组，每组对已授权的引擎会话编号调用 `client.readSessionStatuses(ids)`，每批最多 200 个。该方法不能枚举会话。按编号把结果合回原列表，保留产品顺序和名称。空列表不请求引擎。

- `result: 'ok'` 时读 `lifecycle` 和 `activity`；只有 `active` 项有 `summary`。会话活动包含子代理，不用主代理状态代替整个会话的状态。
- `result: 'not_found'` 或读取失败时，保留产品记录并核对绑定、权限与生命周期，不自动删记录、切换引擎或重建会话。
- **查正文**与查名称不同：`searchSessions(ids, query)` 只在产品给出的已授权编号中检索主代理公开正文，每批 1 至 32 个不同编号。不能用搜索命中反推访问权。见[观察契约](schemas/observation.schema.json)。

**修改目录**：改名、退出共享或个人隐藏只改相应产品记录。分叉成功后为新会话另建绑定，独立决定可见范围。归档、恢复和永久删除要另外检查影响整个会话的操作权限，并根据引擎回执或确认的生命周期同步产品记录。产品写入失败时按原意图恢复，不能重建另一份历史。

## 3. 首发、续发与配置生效

用户选模型后，后端按用户和模型 ID 从自己的目录取得 `model`。先保存本次意图和独立的 `requestId`，再调用 `sendFirst(client, sessionId, requestId, text, model)`。该函数展示完整请求：

- `models[]` 中 `id` 是产品身份，`name` 是实际型号，示例 `provider` 固定为 `openai-responses`，请选用匹配该协议的端点。`agent.model_policy.model_id` 引用同一 `id`。要保留该角色的全部内置工具就省略 `tools`；写 `[]` 是不装载任何内置工具，纯文本对话无需设备。
- `transportKey()` 返回**所选引擎**的传输公钥，`sealValue` 把模型凭据封成 `$enc`。配置里不传明文；引擎要有可用的主密钥环。不要把封存结果跨引擎复用。
- `accepted` 表示持久入箱，不代表已经读入、模型已启动或请求成功完成。观察 `queued_inputs`、`input`、`input.rejected` 和相应 Run。回执丢失用 `readSessionInput(sessionId, requestId)` 查证，[不要自动重发](errors-and-reliability.md)。

以下续发示例的前提是配置已生效，且当前操作者有权使用这套执行上下文。共享会话中不能因为允许发言就自动沿用另一成员的模型、工具和设备授权。无法保证资源隔离时，不在原上下文续发。

```ts
import type { AnywhereClient } from '@anywhere-x/engine-sdk';

export function sendNext(client: AnywhereClient, sessionId: string, requestId: string, text: string) {
  return client.submitSessionInput({
    session_id: sessionId, request_id: requestId, input: { kind: 'message', text },
  });
}
```

图片放 `input.images[]`，每项给 `media_type` 和 Base64 `data`，先核对模型输入能力。压缩用 `input.kind: 'compact'` 和可选 `instruction`，不解析文本命令推断。仅更新配置用 `input.kind: 'config_update'` 配合 `config` 或 `config_patch`，详见[执行配置](request-config.md)。

## 4. 一次读取与持续订阅是两种接口

| 目标 | 后端调用 | 交付方式 |
|---|---|---|
| 浏览器首屏 / 更早历史 / 单轮详情 | `readTimeline(target, read, signal)` | 返回原形 JSON，三种请求不能混用游标 |
| 浏览器订阅 | `relayUpdates(target, cursor, res, revoked)` | 一个 POST 对应一条上游 `streamSessionUpdates`，逐帧写入 Node `ServerResponse` |
| 后端独自观察，无浏览器 | `client.subscribeSessionUpdates(sessionId, { agent_id, signal })` | `for await` 得到合并后的 `ObservationState`，结束时取消；不能把状态对象当 SSE 帧转发 |

路由先认证、校验参数、检查当前主体对会话、目标代理及所请求数据的访问权限，才构造 `target = { client, sessionId, agentId }`。页面取消、用户退出或权限撤销时要终止读请求和上游流。`revoked` 是**产品授权失效**信号，不是一次 HTTP 请求读完的信号。示例的普通读取也需产品将下游关闭与撤权合并为 `signal`。授权失败不得先写 200。

中继关闭代理缓冲与响应缓存；保留 `event`、JSON `data`，仅 `update` 带原始 `id`。下游写缓冲满时等 `drain`，再调用 `acknowledge(frame)`，结束时 `close()`。未开流的错误映射成脱敏 HTTP 响应；已开流不追加 HTML 或 JSON 错误页。具体路由和回调对照见[联调表](integration-checks.md)。

## 5. 交互动作只使用引擎声明的身份

| 用户操作 | SDK 方法与字段 | 关键判断 |
|---|---|---|
| 撤回排队消息 | `withdrawSessionInput({ session_id, input_request_id, expected_arrival })` | 用所见队列行的请求编号和 `arrival`；已读入不能用撤回代替回退 |
| 停止工作 | `stopSessionRun({ session_id, run_id })`；子代理用 `stopSubagent(sessionId, agentId)` | 只作用于指定目标；受理后继续观察终态 |
| 答复等待 | `respondToSessionBlock({ session_id, block_id, response })` | 取开放的 `pending_blocks`；人工审批 `{kind:'approval', decision:'approved'}` 或将 `decision` 设为 `rejected`，工具等待 `{kind:'tool_result', outcome:'resolved', content}` 或 `outcome:'cancelled'`。AI 审批不是人工按钮 |
| 回退 / 分叉 | `rewindSessionFromCheckpoint` / `forkSessionFromCheckpoint`，传 `{ session_id, request_id, checkpoint_id }` | 分别取 `rewind_checkpoint_id` / `fork_checkpoint_id`；不从行号计算。分叉返回新会话，另建归属绑定 |
| 归档 / 恢复 | `archiveSessionNext` / `restoreSession`，传 `{ session_id, request_id }` | 受阻按 `archiveDetails` 处理；永久删除是另一项需显式授权的操作 |

补充读取：子代理目录用 `readSessionSubagents`，进程目录用 `readProcessDirectory` / `streamProcessDirectory`，进程日志用 `processLog`。分别维护游标，不把日志或内部流水拼入对话。设备文件读写见[设备与工作空间](request-config.md)。

## 可选：本机宿主首次注册

只适用于[显式开放回环注册](engine-forms.md)的本机宿主。宿主先保存稳定的 `productId`，串行注册，立即把返回的私钥交给密钥库。不要输出注册响应；连接已有服务不执行此步骤。

```ts
import { registerProduct } from '@anywhere-x/engine-sdk';

export async function provisionLocal(baseUrl: string, productId: string,
  saveSecret: (id: string, pem: string) => Promise<void>) {
  const registration = await registerProduct({ baseUrl, productId, name: '我的产品' });
  await saveSecret(registration.product_id, registration.private_key_pem);
}
```

## 术语表

| 术语 | 含义 |
|---|---|
| 产品 JWT | 产品后端每次请求签出的短期凭证，不代表产品内用户 |
| 请求编号 | 一次用户意图的编号，重试语义取决于具体入口 |
| `Target` | 示例中产品已校验的客户端、会话和代理，不是可直接相信的浏览器请求体 |
| 检查点 | 引擎明确允许回退或分叉的位置，用不透明编号标识 |
