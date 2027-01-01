# Anywhere Harness 前端集成：从首屏到可折叠的对话

本章是浏览器接入示例。产品可以只使用观察协议或数据层，不一定要挂载骨架。下面的完整示例需要安装 SDK、对话数据层和骨架三个包。

**会话列表来自产品，时间线来自引擎。** 产品返回当前主体可见的会话、产品维护的名称和获授权的操作。选择会话后，再按已校验的会话与代理编号打开时间线。改名只更新产品目录；不要用最新消息的标题覆盖会话名。`ConversationStore` 管理当前展示节点，不保存用户的会话目录。

多个成员可以打开同一会话。按当前成员的权限提供操作入口，后端每次重新鉴权。停止查看或退出共享时关闭自己的订阅，不自动停止整个 Run。详见[共享会话与设备授权](design-decisions.md)。

## 1. 挂载最小页面

完成[前端安装](../README.md)后，复制 [frontend.ts](../assets/frontend.ts) 到支持 TypeScript 和 CSS 导入的浏览器应用，接好[两条产品读路由](integration-checks.md)。样例只把 `text` 作为纯文本写入 DOM，其他卡片显示种类，适合先验证数据是否走通。不要把模型输出直接交给 `innerHTML`。

```ts
import { mountChat, RelayError } from './frontend.js';

// productFetch 附产品登录态及必要的防伪造请求头，透传 signal，保留流式响应体。
export function openPanel(panel: HTMLElement, session: { session_id: string; main_agent_id: string },
  productFetch: typeof fetch, showError: (source: string, failure: unknown) => void) {
  const chat = mountChat(panel, session.session_id, session.main_agent_id, productFetch,
    (failure, source) => {
      const denied = failure instanceof RelayError && [401, 403].includes(failure.status);
      if (denied || source === 'stream') chat.close();
      showError(source, failure);
    },
    () => { chat.close(); showError('history', new Error('历史已变化，请重新打开会话')); });
  return chat;
}
```

1. 页面挂载后调用 `openPanel`，`panel` 是专用空容器。首屏到达前显示加载态，空会话是正常状态。子代理面板用其明确的 `agent_id`，不能取数组第一项。
2. “更早消息”调用 `await chat.loadOlder()`；展开执行块由示例调用 `loadRun(runId)`。两者返回 `loaded / cancelled / failed`，取消不是报错。翻页错误保留已有内容。首屏 `before: null` 表示没有更早页。
3. 切换账号、引擎、会话或代理时，先 `chat.close()` 并等待 `chat.done`，再创建新实例。卸载也调用 `close()`。用当前页面实例隔离迟到回调。不要让同一目标的标题栏和正文各开一条流。
4. `showError` 只映射已知错误，不输出响应正文。撤权清除该作用域的缓存；历史接口返回 `reset` 时，示例让用户重新打开，也可以在关闭旧实例后受控重建首屏。SSE `reset` 则由 SDK 自动重读，勿同时再开第二条流。

## 2. 每一层接什么

| 层 | 输入 → 输出 | 不要做什么 |
|---|---|---|
| `@anywhere-x/engine-sdk/browser` | `observeSession({ readOpening, connect, onPreviewSnapshot }, sessionId, signal)` → `ObservationState`；`connectSessionUpdates` 发送 POST | 不导入 Node SDK 运行时代码，不给浏览器签产品 JWT，不使用只能发 GET 的原生 `EventSource` |
| `@anywhere-x/conversation-data/observation` | `startSessionObservation` 协调同一组 `states / readOlder / readRun`；`onState` 提供状态、完整 Run 集合、历史起点和更新来源 | 不把已合并状态再次作为原始事件输入；`onPreviewSnapshot` 要传给 `observeSession` |
| `@anywhere-x/conversation-data` | `sessionTimelineEntries(state.items.values())`、`projectSessionLive`、`projectInboxItem` 和 `completeRunIds` → `TimelineSync.setSessionState` → `ConversationEntry[]` | `TimelineSync` 只有 `setSessionState / reproject / reset`，每次交完整状态；不再有逐帧喂条目的 `docs / ingestPage / ingestRun / setLive / setInbox`，不要另写增量合并表，也不用正文匹配待发气泡。`projectSessionLive` 实际从 `/observation` 导入 |
| `@anywhere-x/conversation-skeleton/classic` | `classic.project(entries, extras?)` → `TimelineNode[]` | 不向风格传 JWT、SSE 帧或引擎对象 |
| `@anywhere-x/conversation-skeleton` | `store.reconcile(nodes)` → `ConversationView` 内部推导行并挂载产品卡片 | 不把 `deriveRows` 的结果交给 `reconcile`，不每帧重建整个视图 |

只要数据时可在 `TimelineSync` 回调取条目，不装骨架。已持有完整输入快照时可直接用 `projectConversation({ entries, live, inbox, completeRunIds }, previous)`。只要布局时用 `deriveRows(classic.project(entries))`，得到 `runBlock / single / fold`，由产品自己管理 DOM。使用 `ConversationView` 时不需要再手工推导一遍。

## 3. 首屏、更新、历史和预览的边界

| 来源 | 怎样应用 |
|---|---|
| 首屏 `snapshot + items + before + observation_cursor` | 同一个提交位置，整体建立观察。按 `session_id` 和 `agent_id` 校验目标；主代理可由 `main_agent_id` 明确给出。`complete_run_ids` 只保证相应版本详情完整 |
| `update` | 持久条目按 `item_id` 和更高 `rev` 更新，位置按 `seq, idx`。快照、子代理目录变化与条目分别合并。只有完整应用后才能推进 SSE `id`，不能只比较主代理 `rev` 就丢掉整帧 |
| `live_snapshot / live / live_remove` | 预览可以整体换代或增删；不推进持久游标。`replaces` 声明哪些预览被正式条目接管。预览缺口交 SDK 重连，不手动拼接两次文字 |
| `before` 历史、`run_id` 详情 | 历史只补更早条目，不覆盖快照和订阅位置。详情只补同一代理、同一代次、同一版本的已结束 Run。旧请求由数据层丢弃 |
| `reset / closed` | 前者废弃旧位置与预览，清理展示并重读；后者按 `reason` 决定停止或有限重连，见[恢复手册](errors-and-reliability.md) |

`snapshot.queued_inputs` 中的排队输入按 `arrival` 排序；时间只认 `received_at`。持久输入通过 `inbox_arrival` 接管占位，不按 `request_id` 做跨历史去重。`renderRevision` 是前端重绘计数，不能当作引擎 `rev` 或恢复游标。

**输入框和工具栏**在同一个 `onState` 读取 `snapshot.agents` 中目标代理的 `status / run_id / model / permission / context_usage`、`pending_blocks` 和 `subagents`。按 `status` 显示执行中或空闲；缺少用量就展示未知。审批只给当前开放且允许人答复的等待项；回复、撤回、停止走[后端动作](session-flow.md)，不直接改观察状态。

## 4. classic 风格具体做什么

| 场景 | 默认行为 |
|---|---|
| 执行归属 | 按 `runKey` 归属，不按最近一张执行卡。由 `triggerEntryKey` 指定的同轮触发输入移到执行块前；只压缩的轮次不显示普通起止边界 |
| 过程折叠 | 只合并连续、已结束、可折叠且分组兼容的条目。普通工具同类达到 2 项，思考同类达到 3 项，任一类别达标即可；1 工具 + 1 思考不能当成 2 工具。思考可跟随邻近分组 |
| 特殊交互 | 子代理交互以独立类别计数，门槛 2。AI 审查卡和 `extras.standalone` 指定的条目不参加过程分组；结束的等待交互不显示。相同 Run 的 MCP 准备提示合成一行 |
| 最终答复 | 只有已结束 Run 尾部的非流式 `answer` 默认标记 `pin`，收起过程仍可见；`extras.footers` 追加带 `runKey` 的产品尾卡 |

要改文案、图标、主题，保留 `classic`，替换 `RenderHost.renderItem / renderRun / renderFoldHead`。组件挂载返回清理函数供换卡和卸载调用。需要独立交互的条目传 `classic.project(entries, { standalone: new Set([entryKey]) })`。`DisplayMemory` 由产品按用户、连接、会话、代理隔离，仅保存折叠偏好。

要改**规则**，在条目到节点之间换掉 `classic.project`，例如直接保留不带 `cluster` 的条目以取消过程分组；保留稳定 `key / rev / runKey / replaces` 与显式终态。不要修改引擎事件，也不要虚构其他风格的 npm 子路径。`classic.css` 提供骨架动效，产品自己提供文字、布局和卡片样式。启用 `ConversationView` 的 `scroll` 时让挂载容器有约束高度和滚动空间，不再叠加另一套自动跟随逻辑。

## 术语表

| 术语 | 含义 |
|---|---|
| `epoch` | 一次观察首屏的代次，阻止重置前的旧页混入 |
| `before` / `observation_cursor` | 向过去翻页的位置 / 从当前状态向后续接更新的位置，二者不能互换 |
| `cluster` / `gate` / `pin` | 可合并的分组 / 达到折叠的计数门槛 / 收起执行块时仍保留的节点 |
| `RenderHost` | 产品交给骨架的一组渲染与交互回调，不是引擎客户端 |
