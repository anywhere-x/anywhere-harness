---
id: model-output-redaction
title: Model output is redacted uniformly per step on the ordinary-user display surfaces
proves: [CF-30, CF-29, PV-08, V-03, SA-04, SV-10, SV-01, SV-14, S-05]
edge: [地基：模型回答或可见思考里出现清单词或加密值, 地基：清单词横跨两个模型输出分段, 地基：模型调用工具的参数里含清单词, 地基：工具参数里某个数字值整体等于清单词, 地基：清单里的普通词出现在工具结果里, 地基：配置省略 `model_output_redaction` 或为 null, 地基：第 1 步配置遮蔽词甲后，第 2 步删掉词甲或新增词乙, 地基：对含多步不同脱敏清单的会话执行回退、分叉或归档恢复重建, 地基：子代理最终回答含清单词或加密值并正常结案, 地基：调用开发者上下文两接口读取含清单词模型回答的活跃上下文, 地基：跨节点停止正在输出或未落库的模型且拿不到私有缓冲]
---


# Model output is redacted uniformly per step on the ordinary-user display surfaces

English | [中文](model-output-redaction.zh.md)

## Given

The product declares the optional `model_output_redaction` list in the session configuration (a few words it wants masked); in the same configuration a device's script environment contains one `$enc` encrypted variable, and the engine deployment carries the master key ring. The session permissions allow command execution and dispatching subagents.

## When

1. The model generates an answer, a list word appears in the body and happens to straddle two output segments; the word also appears in the visible thinking and straddles segments there.
2. The model calls a tool with a list word in the arguments (say a file path named after that word); the arguments likewise arrive across segments and, in the extra-long-argument case, trigger the preview truncation; in another tool call one argument is not text but a number, and that number equals a word in the list as a whole.
3. A command prints the encrypted variable together with a list word; the model then repeats both in its answer.
4. Another answer ends normally after saying only a true prefix of a list word; in another session the list is omitted (or is null), and the model's answer contains the encrypted value.
5. In the same run, step 1 declares word A to mask and produces model output; step 2 intakes a new configuration that removes word A and masks word B instead, and produces model output again; step 3 switches to a list containing neither word.
6. Run rewind, fork and archive restore respectively on a session containing the multi-step different lists above; after rebuilding the views, read the ordinary timeline and the subagent directory again.
7. Dispatch a subagent which, in a step configured with list words and encrypted values, gives a final answer of more than 400 characters containing list words and encrypted values and closes normally; another time a follow-up produces a non-empty answer and then closes with an empty eligible answer. Read the main agent's subagent directory's `result_preview` and the subagent result the main agent receives.
8. Call the two developer context read interfaces (`POST /v1/sessions/context` and `POST /v1/sessions/context-entries`) to read the active context above containing the model answers and tool results with list words.
9. In a cross-node scenario, stop a model that is still outputting or whose answer is not yet persisted, where the stopping node cannot reach the advancing node's private pending-follow buffer and can only read the live visible progress; afterwards read the timeline and run a history rebuild on that session.

## Then

- In the ordinary-user live preview (`live`), list words and encrypted values in the body, the visible thinking and the tool-call argument display are all redacted first and then truncated to `[redacted]`, never showing half a word; a value straddling segments is replaced as a whole once it has arrived completely; when an answer ends normally after saying only a true prefix, the prefix is re-issued as-is and is not masked by mistake.
- In the settled timeline public projection (the opening screen, history paging, run detail, SSE updates and catch-up, and the call triplets relayed for approvals/waits), the body, visible thinking and tool-argument display are redacted first and then truncated to `[redacted]` per the configuration that produced that step, consistent with the display assembled live; when a numeric argument equals a list word as a whole, that value is the string `[redacted]` in the public card, the other numbers and object keys are unchanged, and all three stores come from the same source.
- Model messages in the journal, hook rewrites and approval-frozen actions keep the original text only, writing no public mirror and saving no second copy of the body; native continuation (PV-08) and actual tool execution both use the original text (the file named after the list word really exists).
- In tool results the encrypted value is `[redacted]` (CF-29), while the ordinary words in the list are kept as-is; an ordinary word is masked on the ordinary-user display surface only when the model repeats it in an answer. When the list is omitted or null, the ordinary-user display surface is still redacted by encrypted value, with no extra words.
- Bound per step: after step 2 removes word A, step 1's settled timeline card still masks word A (removing a word unlocks nothing old); word B newly added in step 2 does not retroactively rewrite step 1's settled cards (adding a word is not retroactive); step 2's card masks word B per the new list.
- History rebuild is equivalent: rewind, fork and archive restore replay each step's effective configuration at the time from the journal, and the rebuilt timeline public cards and subagent final-answer coordinates are completely identical to the online incremental commits.
- Subagent directory preview: for a subagent closing normally, `result_preview` takes that Run's redacted final-answer card body, redacted first and then truncated to 400 characters; an empty eligible final answer supersedes the earlier candidate so the preview is empty, falling back neither to the old candidate nor to the private original text; the private subagent result body delivered to the main agent's context still keeps the original text (SA-04).
- The two developer context interfaces do not apply CF-30: `POST /v1/sessions/context` (including `entries`, `wire`, `background_messages`) and `POST /v1/sessions/context-entries` return the original model output directly, applying no `model_output_redaction` (keeping only the CF-29 redaction applied before tool results are stored); no extra engine role or interface parameter is needed, and developer access authorisation is the product's own responsibility.
- A cross-node stop with no private buffer: the stop wind-down gathers the content already output in the current step from the live visible progress, keeping the visible body without claiming it is the model's original text, distinguished from the private model buffer by a non-text source declaration, and the journal saves no second copy of the body; the timeline projection and history rebuild apply no second replacement to it.

## Glossary

- **Model-output redaction**: after the `model_output_redaction` list is merged with the `$secret` values, only on the model-output display surfaces facing ordinary users (the live preview, the timeline public projection and the subagent directory's final-answer preview) it is redacted first and then truncated per step, replaced with `[redacted]` (CF-30).
- **List**: the string array the session configuration's `model_output_redaction` declares (CF-30).
- **Tool return boundary**: the unified exit before the text a tool hands back enters the journal and the model context (CF-29).
- **Sealed envelope**: the `$secret` inline value encrypted with the master key (CF-07).
