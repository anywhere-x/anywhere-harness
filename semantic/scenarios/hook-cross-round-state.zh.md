---
id: hook-cross-round-state
title: 同步钩子的跨轮状态：答复即提交，下次回调读得回，接手与重建走同一事实
proves: [HK-02, HK-08, HK-15, HK-10, V-19, C-09]
edge: [工具与权限：同步答复的状态更新超出 `state_writes` 声明, 工具与权限：同步答复返回 `null` 清除状态, 工具与权限：配置更新移除某个钩子, 工具与权限：崩在"答复已返回、`hook.applied` 未提交", 工具与权限：分叉或回退后同一钩子再被调用, 工具与权限：`step_boundary` 钩子想唤醒或写工具状态]
---

# 同步钩子的跨轮状态：答复即提交，下次回调读得回，接手与重建走同一事实

[English](hook-cross-round-state.md) | 中文

<a id="given"></a>

## 前提

会话 `s-77` 已建好，主代理 `m`。生效配置声明两个带状态的处理者：

- `tracker`（`step_boundary` 同步，`state_reads: {"tracker": ["project_revision", "seen_notes"]}`，
  `state_writes: ["project_revision", "seen_notes"]`）。产品端点记得自己每次答复的内容。
- `guard`（`pre_tool` 同步，`state_writes: ["denied_count"]`），只在改写参数时顺带计数。

另有一个同名工具 `tracker` 的 MCP 状态写入做对照——同名的工具和钩子各有一份状态，互不覆盖。
模型按脚本推进两轮，每轮一步。数据库为真实 SQLite 引擎。

<a id="when"></a>

## 经过

1. 第一轮执行开始（读入点 `exec_start`），引擎调 `tracker`：请求顶层没有 `state`
   （尚无已提交字段）。`tracker` 回
   `{"action":"pass","state":{"project_revision":"rev-12","seen_notes":1}}`。
2. 引擎校验：返回对象的键 `project_revision`、`seen_notes` 都在 `state_writes` 声明中，
   且此刻没有要被删除的旧键——采纳。`pass` 带状态更新，写一条 `hook.applied`
   （`hook_event: step_boundary`、`action: pass`、`state` 为该对象），与本次读入的
   `input.received` 同一事务提交，并投影到工具状态视图的 `hook:tracker` 键。
3. 同一步模型提议一次 `Read`，`guard` 回
   `{"action":"rewrite","arguments":{...},"state":{"denied_count":0}}`。改写行照 HK-04
   提交，`state` 随同一行携带，投影 `hook:guard`。
4. 第二轮执行（读入点 `exec_start`，新执行编号），引擎再调 `tracker`：请求顶层这次带
   `state: {"tracker": {"project_revision": "rev-12", "seen_notes": 1}}`——按
   `state_reads` 从已提交视图选出。`tracker` 比较项目版本，回
   `{"action":"inject","title":"项目提示","text":"项目已更新到 rev-13。","state":{"project_revision":"rev-13","seen_notes":2}}`。
   注入行走收件箱（HK-10 不变），状态行与注入同一事务、按处理者顺序在
   `input.received` 之后提交。
5. 对照与边界：
   - 产品另发一份配置，`tracker` 的答复带未声明的键 `rogue`：引擎按 `on_failure` 处理
     （该处理者声明 `pass`），原状态保留，`rogue` 不落任何地方。
   - 某轮 `tracker` 回 `{"action":"pass","state":null}`：整份自身状态清除，仍写
     `hook.applied`（`state: null`），下次回调请求不再带 `state`。
   - 崩溃注入：在"答复已返回、`hook.applied` 未提交"的窗口杀掉引擎。接手节点重新
     调用钩子（HK-07），产品按 `event_id` 识别重复，回同样内容；提交后状态与正常运行
     一致，`run_source_identity` 里同来源键只有一行。
   - 会话归档再恢复：恢复后的 `view_tool_state` 从流水重放，`hook:tracker` 的值与归档前
     已提交的一致。
   - 从检查点分叉：新会话读到与来源在检查点处相同的钩子状态；回退到更早检查点后，
     状态回到有效历史末尾的值。
   - 配置更新移除 `tracker`：移除生效后的读入点不再调用它，`hook:tracker` 的旧状态原地保留；
     同一 `id` 重新声明时，它的下一次回调读回这份状态。

<a id="then"></a>

## 应该看到

- 第二次回调请求顶层带 `state`，外层键为 `tracker`，值只含已提交字段；没有匹配字段时
  整个 `state` 省略（HK-02、HK-15）。
- 每条 `hook.applied` 的 `state` 与动作同事务提交；`pass` 无状态更新时没有这一行。
  三种数据库（SQLite、PostgreSQL、MySQL）同一输入重放，`view_tool_state.hook:tracker`
  与 `hook:guard` 的值、`updated_run`、`updated_step` 一致。
- 写入校验在采纳前完成：超范围答复不改状态、不写行，失败按 `on_failure`；已失效答复
  （超时，以及原执行环节已结束才到达的答复）同样保留原状态。移除某个钩子的配置更新
  从它被读入的那个读入点起生效：此前的答复按当时的生效配置采纳，此后的读入点不再
  调用该钩子，它的已提交状态不清除、不被改写。
- 接手、归档恢复、回退、分叉都只从已提交流水重建状态，不重新调用钩子（重放时
  `hook.applied` 是事实，不是再次回调的理由）。
- 同名工具 `tracker` 的 MCP 状态（键 `anywhere-mcp:tracker`）与钩子状态（键
  `hook:tracker`）互不影响。
- Runtime 推进中读状态走内存已提交视图，不逐次回读数据库（MB-05）。
