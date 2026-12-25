# @anywhere-x/mock-model

[English](README.md) | 中文

给引擎测试用的可编程 Mock 模型服务。它在回环地址上应答 OpenAI Responses 请求（`POST /v1/responses`，以 SSE 流式返回），按请求头选中的场景脚本逐轮回放。它只使用 Node 内置模块，要求 Node 22.16 或更新版本。

<a id="use-it-in-a-test"></a>

## 在测试中使用

`startMockModel()` 加载内置场景，监听一个随机回环端口，并返回 base URL 与 `close()` 函数：

```js
import { startMockModel } from "@anywhere-x/mock-model";

const mock = await startMockModel();
try {
  const response = await fetch(`${mock.baseUrl}/responses`, {
    method: "POST",
    headers: { "content-type": "application/json", "x-mock-scenario": "tool-loop" },
    body: JSON.stringify({ model: "fixture-model", stream: true, input: [] }),
  });
  await response.text();
} finally {
  await mock.close();
}
```

选项有 `delayMs`（0 到 10000 的整数：把响应分散到这么多毫秒内发出，而不是一次发完）和 `extraScenario`（`{ name, turns }`，按 JSON 脚本相同的轮格式注册一个场景）。

把模型的 `base_url` 设为返回的 base URL，`model.provider` 设为 `openai-responses`，并为模型配置以下内容：

```json
{
  "name": "fixture-model",
  "extra_headers": { "x-mock-scenario": "tool-loop" },
  "response_header_forwarding": { "x-mock-next-turn": "x-mock-turn" }
}
```

脚本的第一次请求不带 `x-mock-turn`。只要脚本还有下一轮，响应就在 `x-mock-next-turn` 头中带上下一轮的标记；后续请求把转发回来的标记放回 `x-mock-turn`，并以 `function_call_output` 条目附上前几轮的工具结果。重复同一个请求返回相同的脚本响应。未知场景、标记不匹配、缺少工具结果、工具结果没有字符串类型的 `output`，都会返回 HTTP 400，响应体为 JSON 错误并带 `code`（如 `MOCK_SCENARIO_UNKNOWN`、`MOCK_TURN_INVALID`）。

在 Node 24 下，可以从仓库根目录用固定的响应延迟启动同一个服务，它会打印自己的 base URL：

```sh
node packages/mock-model/src/server.mjs --delay-ms 20
```

<a id="scenario-files"></a>

## 场景脚本

场景脚本是 `scenarios/` 下的 JSON 文件，字段说明见 [scenarios/README.md](scenarios/README.md)。服务加载 `one-run-basic`、`tool-loop`、`benchmark-workflow-parent` 和 `benchmark-workflow-child`。本包以子路径导出该目录，因此脚本也可以通过 `@anywhere-x/mock-model/scenarios/one-run-basic.json` 读取。

<a id="run-the-tests"></a>

## 运行测试

```sh
npm test
```

<a id="terms"></a>

## 术语表

- **场景**：Mock 按序回放的轮列表，由请求头 `x-mock-scenario` 指定。
- **轮**：脚本中的一次模型响应。请求头 `x-mock-turn` 选中它；不带该请求头的请求取第一轮。
- **轮标记**：命名下一轮的 `x-mock-next-turn` 响应头值，它会被转发回来作为 `x-mock-turn`。
- **增量边界**：脚本文本或推理中的 `^` 字符，把流式输出拆成多个增量。
