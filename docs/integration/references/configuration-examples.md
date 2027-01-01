# Anywhere Harness 执行配置实用例

[提交接口](api-inputs.md) · [配置解释](request-config.md) · [完整字段契约](schemas/submit.schema.json)。示例中的域名和密文都是占位符。目录定义来自产品，是否允许当前用户选择某模型、设备、工具或权限由产品后端核定，不能让浏览器提交任意 `config` 直通引擎。

## 配置样例：同一会话选模型、工作空间和工具

下面是提交体的 `config` **字段值**，不是完整请求。用真实模型端点、支持的协议和已授权设备替换示例。若不操作文件，可去掉 `devices / workspaces`，并在 `tools` 用纯排除数组去掉文件写入组（如 `["!Write"]`）。

```json
{
  "agent":{
    "name":"reviewer","system_prompt":"只读检查项目并报告风险。",
    "model_policy":{"model_id":"review"},"tools":["Read","Glob","Grep"],
    "budget":{"max_steps":12,"max_wall_s":300}
  },
  "models":[{
    "id":"review","name":"example-model","provider":"openai-responses",
    "base_url":"https://model.example.invalid/v1","api_key":{"$enc":"<封存模型密钥>"},
    "context_window_tokens":128000,"max_tokens":4096,"input_types":["text/plain"]
  }],
  "permission":{"preset":"readonly_deny","name":"无人值守检查"},
  "devices":{"list":[{"id":"build","type":"http","root":"/data/agent",
    "base_url":"https://device.example.invalid","token":{"$enc":"<封存设备令牌>"}}]},
  "workspaces":{"active":"code","list":[{"id":"code","root_uri":"file://build/work/project"}]}
}
```

- `models[].id / name / base_url` 必填。`id` 在当前目录唯一，`agent.model_policy.model_id` 引用它。提供方协议与型号分开声明。`extra_headers` 不得覆盖协议保留头。`timeout_s` 是单次调用超时，`output_idle_timeout_s` 是等待实际输出的空闲限时；不要用 HTTP 心跳重置业务计时。
- 有思考档位时，在模型中声明 `thinking_levels:[{"id":"high","extra_body":{"reasoning":{"effort":"high"}}}]`，`default_thinking_level` 和策略里的 `thinking_level` 都引用存在的 ID。示例参数仅在模型支持时使用。档位 `extra_body` 按顶层键覆盖模型值，不递归拼接同名对象。
- `workspaces.active` 指的是空间 `code`，不是设备 `build`。URI 中的设备引用大小写保持不变，路径逐段转义，盘符例 `file://build/C:/work/project`。`root` 是设备运行产物数据根，不等于会话工作根，也不是权限边界。[设备字段](schemas/devices.schema.json) · [空间字段](schemas/workspaces.schema.json)
- 程序可用 `config_patch` 切换为**同一目录中已经声明**的模型：`{"agent":{"model_policy":{"model_id":"fast"}},"remove":["/agent/model_policy/thinking_level"]}`。不要直接替换部分 `models[]` 或 `devices.list`，数组会整组替换。完整更新与补丁不能并存。

## 主体权限和子代理

根 `permission` 是会话权限边界；具体主体只能进一步收窄。`readonly_deny` 不等于操作系统禁写，模板中仍有临时目录规则。若要求真正没有写能力，产品还要控制提供的工具、凭据、设备和沙箱。主体的 `tools` 是内置工具选择：省略或写字面量 `"all"` 用该角色全集，空数组 `[]` 不装载任何内置工具，纯 `!` 排除数组是全集减排除项（如 `["!Write"]`），纯正项数组是精确集合；混用或排除项写未知内置工具名会在格式校验阶段拒绝整份配置。MCP 工具不进这个数组，子代理用 `mcps` 服务选择整台服务进或不进。权限规则独立判定，任何时候都不能只靠工具名称断言它是只读工具。

以下为要合并到完整 `config` 的片段，假设目录已含 `review`。主代理还需要允许 `DispatchSubagent` 等相关工具。

```json
{
  "subagent_model_ids":["review"],"max_running_subagents":2,
  "subagents":[{"name":"checker","description":"核对项目内容",
    "model_policy":{"model_id":"review"},"tools":["Read"],
    "permission":{"preset":"readonly_deny","name":"受限检查"}}]
}
```

| 子代理策略 | 首次派遣 | 续发 |
|---|---|---|
| `"automatic"` | 派遣工具从允许的模型目录显式选择模型与档位 | 可以选有效组合；不提供则沿用该子代理有效选择 |
| `{"model_id":"review"}` | 固定组合，派遣工具不能再传模型 | 该实例继续使用已锁定选择 |
| `"inheritFixed"` | 首次受理时锁定父代理生效的模型和档位 | 父代理后续改模型不跟随 |

## 背景消息和分叉的区别

只希望新会话知道一段背景、不复制可见历史时，优先在创建请求传 `messages`，例如 `[{"role":"user","content":"项目使用 Java 17"}]`。需要从已有会话继承背景时可传 `inherit_context`，由引擎复制完整工具对并为缺失的结果标记未知。严格回灌可使用经授权的上下文接口交付的 `background_messages`。工具调用 ID 要唯一，结果必须能配对，缺结果先补齐或移除整个未闭合批次。不要把时间线卡片直接作为背景。需要继承已提交历史和检查点时改用分叉。[背景格式](schemas/background-messages.schema.json)

## MCP 工具与技能来源

以下仅列资源片段。工具全名在主体清单里为 `docs.search`，服务内名为 `search`。服务定义的 `tools` 省略时进行发现、`[]` 表示该服务提供零个工具、提供定义时跳过发现。主体的 `tools` 只放内置工具名，MCP 工具不进这个数组；子代理定义用 `mcps` 服务名数组选择整台服务（不按工具挑），省略则继承父代理全部生效服务。只有获授权的服务才可加入目标配置，敏感请求头须封装完整头值。

```json
{
  "mcps":[{"name":"docs","transport":"http","url":"https://tools.example.invalid/mcp",
    "timeouts":{"initialize_s":10,"list_tools_s":15,"call_tool_s":60},
    "tools":[{"name":"search","description":"按关键字查询文档",
      "inputSchema":{"type":"object","properties":{"q":{"type":"string"}},"required":["q"]}}]}],
  "agent":{"tools":["Skill"],"skills":[{"name":"review","description":"检查代码",
    "source_uri":"file://build/resources/review","version":"v2"}]},
  "subagents":[{"name":"docs_helper","description":"查文档","mcps":["docs"]}]
}
```

HTTP 服务默认由引擎发起连接，`connect_from_device` 可指定有权访问它的运行设备。STDIO 服务需要运行设备，在实际执行设备上解析启动命令和目录；不要假定引擎宿主装有该命令。技能来源可以是另一个已声明的文件设备或 HTTP(S) ZIP。产品更新内容时必须更新 `version`；同名同版本可复用已有完整副本，不能靠文件修改时间触发同步。[MCP](schemas/mcp.schema.json) · [工具声明](schemas/tool-input.schema.json) · [工具结果](schemas/tool-result.schema.json) · [技能](schemas/skill.schema.json)

## HTTP 钩子：这次由引擎回调产品

`hooks[]` 的 `url` 是**产品提供**的受信 HTTP(S) 接收地址，不是新增引擎路由。产品为每个接收地址配置可验证的认证头，示例 `$enc` 封装包含认证方案的完整值。接收端验证凭据、事件种类和目标绑定，不能只凭 `session_id` 放行。

```json
{"hooks":[
  {"id":"review","event":"pre_tool","mode":"sync","url":"https://product.example.invalid/hooks/review",
   "headers":{"Authorization":{"$enc":"<完整认证头的封存值>"}},"timeout_s":5,"on_failure":"deny"},
  {"id":"notify","event":"session_idle","mode":"async","url":"https://product.example.invalid/hooks/idle",
   "headers":{"Authorization":{"$enc":"<完整认证头的封存值>"}}}
]}
```

每次回调含 `event / event_id / session_id / payload`。同步回调还有 `agent_id`，可带 `state`；异步回调有 `delivery_id`，重试按同一投递号去重，持久接收后以 2xx 确认。异步事件只表明该提交发生过，不等于收件时仍空闲。同步回调在执行路径上，超时或非法响应按 `on_failure` 处理，不能只回一个任意的成功 JSON。

| 事件 | 能做什么 | 失败策略 |
|---|---|---|
| `step_boundary` / `pre_compact` | 继续或注入上下文、摘要指令 | `pass / fail` |
| `pre_tool` | 继续、拒绝、替换完整参数 | `pass / deny` |
| `approval` | 继续原流程、明确允许或拒绝 | `pass / deny` |
| `stop` | 继续结束或要求续做 | `pass / fail` |
| `session_idle` | 接收已提交的空闲通知 | 异步，不在回执里修改运行 |

同步回调放行示例 `{"action":"pass"}`；`pre_tool` 拒绝示例 `{"action":"deny","reason":"目标不在本次允许范围"}`。改写时传 `{"action":"rewrite","arguments":{"path":"/work/project/report.txt"}}`，其中 `arguments` 必须是该次工具调用的完整合法参数，不能只返回差量。准确请求和答复字段按事件选择[回调 Schema](schemas/hook-callback.schema.json)的 `$defs`，订阅声明见[钩子配置](schemas/hooks.schema.json)。产品需要发起跟进工作时，按正常输入接口提交，另存请求意图。

## 术语表

- 主体：主代理 `agent` 或一项子代理定义；模型策略选用的是模型目录中的 ID。
- 同步钩子：引擎等待答复再继续；异步通知：产品收到的已提交事件，不是运行控制权。
