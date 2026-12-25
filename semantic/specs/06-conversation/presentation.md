# Conversation data layer and skeleton

English | [中文](presentation.zh.md)

## Data ownership

Expanding a run and receiving a new message can happen at the same time. A stale detail MUST NOT change a newer version that is already on screen, and the product does not need to adjudicate on its own which copy is newer.

- **CVD-01** The observation entry MUST reuse the browser SDK's whole-frame result. A history page and a run detail are valid only for the same observation target and the same opening generation; a detail MUST also match the run identity and the run version. The same in-flight catch-up read shares its result, and a stale result MUST NOT mark complete or advance the subscription cursor.
- **CVD-02** The conversation data layer MUST preserve the original order of formal entries, the stable identity of each entry and the supersession relation; pending input is handed over by arrival number, and MUST NOT be deduplicated by the reusable request id. The entry set of the live preview does not declare an order within the same step; the data layer displays by the declared category, with thinking (including the thinking placeholder) first, then the body, then tool calls, consistent with the formal entries ([message timeline](../01-foundation/views.md)). It MUST NOT hide a finished wait, promote an input or add a fold declaration because of a style.

## Styles and the core

Two tool calls may be merged into one group or shown one by one. Changing that decision does not require requesting the server again.

- **CVS-01** `classic` MUST declare grouping, folding, triggering-input promotion, finished-wait hiding and trailing-answer retention without rewriting the input. The rules are in the [current style](../../conversation-presentation/design.md#当前风格的可见行为).
- **CVS-02** The core MUST derive rows only from structural declarations; a complete snapshot delivered twice MUST NOT mount anything twice or advance the presentation version, and vanished nodes and fields MUST NOT linger. The presentation version MUST NOT be written back to the server version.

## 异常和边界场景

本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。

| 场景 | 结果 | 依据 |
|---|---|---|
| 详情在执行版本变化后返回 | 旧详情不生效，重新展开可以补读 | CVD-01 |
| 同号输入先后入箱 | 正式输入只接管相同到达序号的占位 | CVD-02 |
| 回答输出中重连 | 同一步的思考和回答在重连前后及正式条目接管时位置不互换 | CVD-02 |
| 同一组条目重复展示和改用平铺 | 分组和隐藏只影响当前风格，重复展示不重画 | CVS-01、CVS-02 |

## Key trade-offs

Styles are not put into the data package, otherwise a flat layout could not restore the entries that were hidden. The skeleton is not made to replay protocol events, otherwise there would be two places judging versions.

## Glossary

Project terms are in the [design glossary](../../conversation-presentation/design.md#术语表). The opening generation is the mark the SDK updates each time it rebuilds the observation snapshot; it is used to reject stale requests.
