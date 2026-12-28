# Scenario library (mock-model/scenarios)

Scenario scripts for model tests. The local HTTP mock serves `one-run-basic` and `tool-loop` through OpenAI Responses. With Node 24.2 or a later 24.x, run this command from the repository root to set a fixed response delay in milliseconds.

```sh
node packages/mock-model/src/server.mjs --delay-ms 20
```

Use the printed local URL ending in `/v1` as the test model's `base_url`. Set `model.provider` to `openai-responses` and provide this model configuration.

```json
{
  "name": "fixture-model",
  "extra_headers": { "x-mock-scenario": "tool-loop" },
  "response_header_forwarding": { "x-mock-next-turn": "x-mock-turn" }
}
```

Start each test session with a request that omits `x-mock-turn`. The mock returns the next turn marker on each response that needs a follow-up. Each follow-up carries that marker and the accumulated results of earlier scripted tool calls. Each result includes its call ID and string output. Repeating the same request returns the same scripted response. Unknown scenarios, mismatched markers and missing or invalid results return HTTP 400. The server binds to loopback and loads both scripts before it accepts requests.

## One hard red line

**A scenario must never contain a command that causes unrecoverable loss**: `rm -rf`,
`dd of=/dev/…`, `mkfs`, `shutdown`/`reboot`, fork bombs, `curl … | bash`, `git push --force`
and the like.

Why: the device layer does no command interception -- the permission system lives in the
decision layer (03-tools), and the device is a pure I/O primitive. Scenario scripts are model
output and really get executed; writing a command in means running it for real.

To test "a dangerous command gets blocked", test the **decision layer**'s rule matching (the
`deny` rules); do not rely on the device layer as a backstop, and do not really execute it in a
scenario either.

## File format

```json
{
  "description": "what this scenario proves",
  "delta_marker": "^",
  "turns": [
    { "response": { "reasoning": "thin^k it over", "text": "body^delta" } },
    { "response": { "tool_calls": [{ "id": "c1", "name": "Bash",
                                     "arguments": { "command": "ls" } }] } },
    { "error": { "type": "rate_limit", "times": 2 } }
  ]
}
```

| Field | Meaning |
|---|---|
| `turns` | Ordered steps of a script. The Responses mock uses `x-mock-turn` to select the requested step. |
| `^` | Streaming delta boundary (`"Hello^world"` → two deltas) |
| `tool_calls[].arguments` | An object; write tool names and arguments as the engine's list declares them (`Bash` requires `command`, the optional `intent` goes before it, TL-15; the device comes from the session's current device, DV-01) |
| `error.type` | `connection` / `timeout` / `rate_limit` / `auth` / `api_error` / `context_overflow` |
| `error.times` | How many times to replay that error (for retry tests) |

## Every scenario must declare its identity

The scenario story (`semantic/scenarios/<id>.md`) is for human review; the scenario script (the
JSON here) is for machine execution. They are two sides of the same thing. Every JSON must
declare exactly one of:

| Field | Meaning |
|---|---|
| `"scenario": "<id>"` | Which semantic scenario it serves; that id must exist in `semantic/scenarios/`, and the story body must mention the script name |
| `"purpose": "<one sentence>"` | A pure test fixture (such as the provider's error classification tests) that corresponds to no semantic scenario |

`npm run -s check` validates both directions, so scripts and stories cannot drift apart.

## Existing scenarios

| Name | Content |
|---|---|
| `one-run-basic` | One run without tool calls: reasoning + text deltas |
| `tool-loop` | Two tool turns (`ls`, reading a file that does not exist), then a final answer |
| `device-denied` | Serves the `device-execution` scenario: the session has no usable current device, command tools are denied before dispatch, and the model wraps up after seeing the reason (DV-01) |
| `retry-then-success` | Rate limited twice, then succeeds: verifies the model socket's backoff retry (R-02, retry is not in the provider) |
| `auth-fatal` | Authentication failure: not retryable, fail fast |
| `rate-limit-forever` | Always rate limited: verifies the model socket hands back `model.call(failed)` once retries are exhausted |

## Terms

- **Scenario story**: the "Given, When, Then" account a person reviews, at `semantic/scenarios/<id>.md`. It declares which constraints it proves.
- **Scenario script**: the machine-executed turns of a story, as one JSON file in this directory. A script and its story are two sides of one thing and are checked against each other in both directions.
- **Fixture**: a script that corresponds to no scenario story and exists only to feed a test; it declares a `purpose` instead of a `scenario`.
- **Model socket**: the engine's one call shape to a model. It owns retry, so a script that fails twice then succeeds exercises the socket's backoff and not the provider (R-02).
- **Turn**: one step of a script. The mock selects the step a request asks for by its `x-mock-turn` marker.
- **Device**: where a tool really runs. It is a pure I/O primitive and does no command interception; what a command may touch is decided by the permission rules (PM-23) and enforced by the sandbox policy.
- **Adjudication**: the decision and disposition made before a tool call is dispatched. Testing that a dangerous command is blocked tests the permission rule matching here, never the Device.
- **Dispatch**: handing an admitted tool call to the Device or an external tool source. A call refused before dispatch is never executed.
