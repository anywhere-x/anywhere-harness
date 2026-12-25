# @anywhere-x/mock-model

English | [中文](README.zh.md)

A programmable Mock model server for engine tests. It answers OpenAI Responses requests (`POST /v1/responses`, streamed as SSE) on the loopback address and replays the scenario script selected by the request headers, turn by turn. It uses only Node built-in modules. Node 22.16 or later is required.

## Use it in a test

`startMockModel()` loads the built-in scenarios, listens on a random loopback port, and returns the base URL and a `close()` function:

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

The options are `delayMs` (an integer from 0 to 10000: spread the response over that many milliseconds instead of sending it at once) and `extraScenario` (`{ name, turns }`, registered in the same turn shape as the JSON scripts).

Set the model's `base_url` to the returned base URL, `model.provider` to `openai-responses`, and give the model this configuration:

```json
{
  "name": "fixture-model",
  "extra_headers": { "x-mock-scenario": "tool-loop" },
  "response_header_forwarding": { "x-mock-next-turn": "x-mock-turn" }
}
```

Send the first request of a scripted exchange without `x-mock-turn`. Whenever the script has a next turn, the response carries its marker in the `x-mock-next-turn` header; the follow-up request sends the forwarded marker back as `x-mock-turn` together with the tool results of earlier turns as `function_call_output` items. Repeating the same request returns the same scripted response. An unknown scenario, a mismatched marker, a missing tool result, or a tool result without a string `output` returns HTTP 400 with a JSON error body and a `code` such as `MOCK_SCENARIO_UNKNOWN` or `MOCK_TURN_INVALID`.

With Node 24, the same server starts from the repository root with a fixed response delay and prints its base URL:

```sh
node packages/mock-model/src/server.mjs --delay-ms 20
```

## Scenario files

The scenario scripts are JSON files under `scenarios/`; [scenarios/README.md](scenarios/README.md) documents their fields. The server loads `one-run-basic`, `tool-loop`, `benchmark-workflow-parent` and `benchmark-workflow-child`. The package exports the directory as a subpath, so a script is also readable through `@anywhere-x/mock-model/scenarios/one-run-basic.json`.

## Run the tests

```sh
npm test
```

## Terms

- **Scenario**: an ordered list of turns the Mock replays; the `x-mock-scenario` request header names it.
- **Turn**: one scripted model response. The `x-mock-turn` request header selects it; a request without that header asks for the first turn.
- **Turn marker**: the `x-mock-next-turn` response header value that names the next turn and is forwarded back as `x-mock-turn`.
- **Delta boundary**: the `^` character in scripted text or reasoning that splits the streamed output into separate deltas.
