# Anywhere Harness 执行配置：模型、权限和设备

同一个字段放错位置，界面看似选了模型，实际输入却不能执行。以下按 `submitSessionInput` 的目录式配置说明。直接可用的首发代码见 [sendFirst](../assets/backend.ts)。SDK 的 `validateRequestConfig` 校验的是另一种扁平结构，不能当作此入口的校验器。以[提交契约](schemas/submit.schema.json)和实际提交、读入结果核对。

产品维护模型目录、资源可见范围和成员授权。这里的 `config` 是一次执行要使用的资源声明，`permission` 约束代理可做的操作，两者都不代替产品用户的权限管理。共享会话续发时尤其要检查**沿用后的全部有效能力**，见[设计取舍](design-decisions.md)。

## 1. 全量、局部与沿用

| 请求顶层 | 作用 |
|---|---|
| `config` | 完整期望状态，不隐式保留上次省略的资源。首发提供可用模型、选模策略和根权限 |
| `config_patch` | 对已有状态递归更新对象；数组整组替换，标量或允许的 `null` 直接替换。`remove` 用从配置根起算的 JSON Pointer 删除对象成员，不按数组下标修改 |
| 两者都省略 | 消息和压缩可沿用已生效配置；不能依靠尚未读入的排队配置。`config_update` 必须选一种 |

两者互斥，补丁不能为空；同一路径不能既写又删。配置随输入读入生效，不能用 `accepted` 覆盖页面的当前模型与权限。后续合并可能失败，按 `input.rejected` 的声明处理。下面是仅修改主代理提示并移除标签的请求片段：

```json
{
  "input": { "kind": "config_update" },
  "config_patch": { "agent": { "system_prompt": "请简洁回答。" }, "remove": ["/agent/label"] }
}
```

## 2. 配置层级速查

| 在 `config` 下 | 负责什么 |
|---|---|
| `agent` / `subagents[]` | 各自主体的 `name`、`label`、`description`、`system_prompt`、`model_policy`、`context`、`budget`、内置工具选择 `tools`、服务选择 `mcps`（子代理定义）、`skills` 和权限限制 |
| `models[]` / `subagent_model_ids` | 工作模型目录、允许派遣选择的模型；`max_running_subagents` 限制并发 |
| `devices.list` / `workspaces` | 设备连接与数据根 / 工作空间清单及活跃项 |
| `permission` | 会话权限边界，主体权限只能在其内收窄 |
| `mcps[]` / `hooks[]` | 外部工具服务 / 产品同步与异步回调 |

## 3. 模型身份、调用与封存

- `models[].id` 是产品模型身份，由 `agent.model_policy.model_id` 引用。`name` 是供应商型号，`provider` 是协议（`openai-chat`、`openai-responses`、`anthropic-messages`）。不要把 `id` 当作供应商请求参数。主、子代理都保留 `model.id` 回显；缺失不按名称、协议、地址或顺序反查，目录已删除则提示重选。
- 在已选模型的目录项声明 `base_url`、`context_window_tokens`、`max_tokens`、`input_types`、思考档位及可选请求参数。`thinking_level` 必须匹配所选模型；切换模型时一起核对旧档位。子代理的 `automatic`、固定 `{model_id,...}`、`inheritFixed` 对首次派遣和续发的约束不同，见[子代理选模表](configuration-examples.md)。
- 后端用目标引擎的传输公钥 `sealValue(value, public_key_pem)`。模型 `api_key`、独立审查模型密钥、传给引擎的 HTTP/WS 设备 `token` 都要封存；自定义头、回调认证、MCP 业务元数据及设备环境中的敏感值也由产品显式封存。不要把明文、产品私钥或引擎内部持久密文写入请求示例。
- 固定头用 `extra_headers`；用 `response_header_forwarding` 显式映射本次模型响应头到后续请求头，不覆盖保留头或固定头，不跨执行复用。`extra_body` 不覆盖引擎管理的字段。协议细节见[工作模型](configuration-examples.md)。

## 4. 上下文和预算

上下文窗口取所选模型的 `context_window_tokens`。在 `agent.context` 或子代理 `context` 配置压缩比例、工具结果和消息限额；界面读取 `context_usage`，不按文字长度反推实际占用。每个主体的 `budget.max_steps / max_wall_s` 限制其一次执行的步数和秒数，不是整段会话共享的倒计时。配置默认值由引擎定义，产品不要补第二套。

## 5. `permission`：权限配置

产品要同时保存用户选择的模式和引擎实际执行的约束，不能用一方推断另一方。
`preset` 让产品选择一组引擎已定义的配置；`name` 让产品给自己的模式保留标识，两个用途不能混在一起。

根权限还可用 `device_paths` 为指定设备分别声明路径权限，不能把不同设备的路径合并成全局许可。完整字段见[权限配置](configuration-examples.md)。

| 字段 | 含义 | 保留与计算 |
|---|---|---|
| `preset` | 权限预设引用，查找引擎已定义的预设 | 完整展开路径、规则与说明后合并；引用保留回显，名称字符串不直接参与权限判定 |
| `name` | 权限显示名，产品自己的模式标识 | 原样透传回显，不查预设表，不参与权限合并、规则匹配、处置或 AI 审查 |

当前只有下面 8 个引擎预设，没有自定义预设注册入口。填写未知 `preset` 一律是 `INVALID_CONFIG`，即使同时给齐其他字段也不能静默把它当显示名。

**根权限的内置预设**（`preset` 引用定义，其余权限键按下方规则合并）：

| 组名 | presence | attitude | 写路径 | 含义 |
|---|---|---|---|---|
| `readonly` | attended | cautious | `{tmp}` | 临时目录外写入需确认 |
| `readonly_deny` | unattended | cautious | `{tmp}` | 临时目录外写入拒绝 |
| `workspace_default` | attended | cautious | `{workspace}` `{tmp}` | 工作区外写入或外发需确认 |
| `workspace_auto` | unattended | cautious | `{workspace}` `{tmp}` | 工作区外写入或外发拒绝 |
| `full_ask` | attended | cautious | `*` | 全盘直接执行，危险操作需确认 |
| `full_auto` | unattended | cautious | `*` | 全盘直接执行，危险操作直接拒 |
| `full_access` | attended | proceed | `*` | 全盘直接执行，只有点名要问的操作会问 |
| `full_access_auto` | unattended | proceed | `*` | 全盘直接执行，点名要问的操作直接拒 |

表中写路径列是预设范围，含 `{tmp}` 时临时目录也在范围内；实际操作仍要应用规则和父权限边界。完整 `config` 要显式给根 `permission`。`config_patch` 没写这一段表示保留已有选择。

有预设引用时，引擎负责展开完整定义，产品不能只镜像写路径而漏掉随预设声明的 `ask` 规则。
开关、路径等对应显式值按现有契约覆盖；`rules` 是例外：显式规则追加到预设规则后，保留原有 `ask`、`deny`，不能整体替换。
预设已有说明可直接使用；显式改变路径等权限含义时，提供自己的 `description`。
`name` 的新增或变化不改变权限含义，也不触发权限说明必填。

已知预设与产品显示名可以共存：

```json
{
  "permission": {
    "preset": "workspace_default",
    "name": "产品工作区模式"
  }
}
```

产品自组一个引擎没有定义的模式，用 `name` 标记，并给齐具体权限；不把产品标识放入 `preset`：

```json
{
  "permission": {
    "name": "产品自定义工作区模式",
    "presence": "attended",
    "attitude": "cautious",
    "paths": { "write": { "allow": ["{workspace}", "{tmp}"] } },
    "description": "产品声明的工作目录与临时目录权限"
  }
}
```

不引用预设的根配置仍须满足完整权限配置要求；`name` 不代替 `presence`、`attitude`、路径或说明。

**两个维度决定结论**：

- `presence`：`attended`（有人在场，拿不准就问人）/ `unattended`（无人值守，拿不准就拒）
- `attitude`：`cautious`（判据算危险就问/拒）/ `proceed`（放行，拿不准也直接做，只有点名要问的才问）/ `ai_review`（交给 AI 审查员判断）

**两轴路径**：`paths.write.{allow,deny}` 与 `paths.read.deny`（读只有拒绝清单，`paths.read.allow` 是未知字段）。

**`rules`**：每条含 `tools`、`decision`、`reason`，可指定 `agents`、`match`，`decision` 是 `allow` / `ask` / `deny`。
多条规则**任意排列结论一致**（取最严），所以排查"为什么被拒"要看 `allow_basis` / `deny_basis` 而不是猜顺序。

**子代理只能收紧**：子代理的 `permission` 可以声明 `preset`、`name` 和显式限制。
预设先完整展开，再与显式限制合并，并通过既有父权限上限校验；结果扩权时指出具体字段，不默默扩大或截断，也不能仅因出现 `preset` 就拒绝。
直接写子规则仍只允许 `deny` 或 `ask`。判定用有效权限，**处置用主代理的开关**，不由子预设改写父级 `presence`、`attitude`、`reviewer`。

下面是 `subagents[]` 中的权限片段，其他定义字段按主体字段提供：

```json
{
  "name": "reviewer",
  "permission": {
    "preset": "readonly",
    "name": "代码审查模式"
  }
}
```

不声明子权限限制时继承父级；子权限只填 `name` 也只是标记继承结果，不会产生新的授权或限制。
产品自组子模式可以写 `name + paths/rules + description`，仍由引擎执行相同的父权限上限收窄。
配置回显保留显式 `preset`、`name`，持久化与重新读取也不能丢掉；有效权限是计算结果，不能反写成另一份源预设选择。

## 6. 设备与工作空间

先区分两件事：**代理执行**从 `config` 读取资源，**产品文件面板**在用户授权后直接使用 Device。二者都必须在实际选中的设备上执行，不能退回产品或引擎宿主的文件系统。

以下是完整 `config` 里的两个字段，不是独立可提交的首发配置。`root` 是运行产物的数据根，不是限根；`root_uri` 是工作目录定位符。用 `deviceFileUri(deviceRef, absolutePath)` 生成 URI，避免手拼空格、Unicode 或 Windows 路径。

```json
{
  "devices": { "list": [{ "id": "local-a", "type": "local", "root": "/data/agent" }] },
  "workspaces": { "active": "project", "list": [
    { "id": "project", "root_uri": "file://local-a/work/project" }
  ] }
}
```

| `type` | 会话设备声明（都需唯一 `id` 和设备上的绝对 `root`） | 产品直接操作 |
|---|---|---|
| `local` | 依赖已绑定且允许的本机运行时，不带远端地址或令牌 | `connectLocalDevice`，传设备可执行文件、设备身份和数据根，结束时 `close()` |
| `http` | `base_url` 和封存 `token`，可核对 `device_id` 和专用 `tls_ca_pem` | `connectDevice`，由 SDK 直连并验证稳定身份；不得禁用证书校验 |
| `ws` | 引擎签发的不透明 `endpoint` 和封存 `token`；地址不是凭证 | 使用该会话绑定的 `client.wsDevice(workspace)`，不改走其他引擎 |

`workspaces.active` 引用空间编号，`root_uri` 中设备段引用 `devices.list[].id`；不要用设备稳定身份代替配置引用。无设备可对话，但不能运行需要设备的工具。`exec.env` 仅注入该会话在设备上启动的脚本命令，不自动注入交互终端、MCP 或文件操作。

经 `AnywhereClient` 直接做设备操作时，另在构造参数中给出产品明确授权的 `authorizationContextId`，不可从 JWT、会话或设备名推算。传入的是 `WorkspaceDefinition = { id, path, device }`，不是会话里的 `root_uri` 对象，也不能只传设备编号。下面的 `client` 必须已经绑定这份授权：

```ts
import type { AnywhereClient, WorkspaceDefinition } from '@anywhere-x/engine-sdk';

export async function inspect(client: AnywhereClient, workspace: WorkspaceDefinition) {
  const probe = await client.probeDevice(workspace);
  if (!probe.reachable) return { reachable: false as const };
  const { results } = await client.filesStat(workspace, [workspace.path]);
  return { reachable: true as const, results };
}
```

目录、文件、Git、Shell 和技能来源读取与安装都走所选 Device。业务路径权限与审批由调用方处理；设备能力不足时明确拒绝。`filesWrite(workspace, path, bytes)` 为普通覆盖，最后成功发布者生效；`{ createNew: true }` 为原子仅新建，同名冲突保留原文件。写入、搬运、执行回执不确定时按[副作用恢复规则](errors-and-reliability.md)处理。

## 7. 工具、技能与回调

| 位置 | 接入规则 |
|---|---|
| `agent.tools` / `subagents[].tools` | 内置工具选择：省略或 `"all"` 用该角色的内置全集，空数组不装载任何内置工具；纯 `!` 排除数组（如 `["!Bash"]`）是全集减排除项；纯正项数组是精确集合；正项与排除项混用或排除项写未知内置工具名，在格式校验阶段拒绝整份配置。MCP 工具不进这个数组。子代理另有 `mcps` 服务选择（服务名数组），整个服务进或不进，不按工具挑选；省略或 `"all"` 继承父代理全部生效服务，空数组一个服务都不继承。可见不代表已获授权 |
| `mcps[]` | 服务的 `tools` 省略时发现，非空数组提供明确定义，空数组跳过发现且不提供工具。配置名如 `docs.search`，不按模型侧转义名拼写。初始化、列举、调用各有独立超时 |
| 主体的 `skills[]` | 提供 `name`、`description`、`source_uri` 和可选 `version`。设备目录使用 `file://`，远程 ZIP 使用 HTTP(S) |
| `hooks[]` | 每项显式声明 `id / event / mode / url`。同步处理按事件声明 `timeout_s` 与 `on_failure`；`session_idle` 为异步通知，用成功状态应答，不能代替重新读会话事实 |

[执行配置、工具及回调实例](configuration-examples.md) · [完整输入字段](schemas/submit.schema.json) · [设备清单](schemas/devices.schema.json) · [MCP 服务](schemas/mcp.schema.json) · [钩子](schemas/hooks.schema.json)。

## 术语表

| 术语 | 含义 |
|---|---|
| 执行配置 | 输入读入后供引擎执行的资源与策略，不是部署配置 |
| `$enc` | 后端用目标引擎传输公钥封存的请求值 |
| 权限预设引用 / 权限显示名 | `preset` 查表展开 / `name` 只透传回显 |
| 设备引用 / 工作空间 | 当前配置中的设备编号 / 引用该设备的一处工作目录 |
