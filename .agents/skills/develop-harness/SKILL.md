---
name: develop-harness
description: 通用的团队开发 Harness：用"规范 → 场景 → 实现 → 验证"一条链管理项目的长期承诺与证据，所有环节挂在同一套约束编号上；语义地图现算落实进度并登记未解决问题。需求对齐与影响判断、新增或修改约束、写场景、实现、验收、定期扫描时使用；与具体项目无关，项目把语义材料放在 semantic/ 下接入。
---

# develop-harness

## 解决什么问题

团队里不是每个人都熟悉全部规则。本技能让 AI 在开发时能做到两件事：

1. **判断要求合不合理**：新需求和现有约束冲不冲突、是不是以前否掉过、影响区域里还有哪些没解决的问题。
   需求模糊或冲突时不猜意图，先让提需求的人过学习关卡，把相关设计装进脑子里。
2. **证明实现没有偏差**：每条约束都有能自动运行的证据；全局不变量和崩溃矩阵抓住写场景的人没想到的情况。

它管的是项目长期的事实与证据，跟项目一起持续维护。它是独立的：不依赖、也不调用其他工作流技能或
插件，不读它们的目录。

## 开发流程

```
需求 →（模糊或冲突时）学习关卡：读必读材料 → 用设计的话复述 → 核对通过
     → 影响判断（读规范索引、关键取舍、未解决问题，指出冲突）→ 人裁决
     → 改规范（约束 + 异常场景表的行）→ 写场景故事 → 人审场景
     → 写测试（@scenario）并确认先失败 → 实现 → 场景 + 全局不变量 + 崩溃矩阵 → 影响区域无阻塞 → 合并
```

修 bug 走同一条路：先写复现它的场景，再判断是规范缺口还是实现偏差。

| 环节 | 权威性 | 读 |
|---|---|---|
| 学习关卡 | 强制：需求模糊或冲突时必须先过，没过不改任何东西 | [学习关卡](references/learn.md) |
| 对齐与影响判断 | 不产出文件；结论写进规范，裁决不了的登记为问题 | [对齐](references/align.md) |
| 规范 | 唯一权威：约束原文，每条带唯一编号 | [规范](references/spec.md) |
| 场景 | 证据的依据：人能读懂的故事，声明证明哪些约束；测试用 `@scenario` 挂上来 | [场景](references/scenario.md) |
| 语义地图 | 落实进度现算；问题登记是存储的事实；`--json` 是给可视化的唯一契约 | [语义地图](references/map.md) |
| 验证 | 门禁：一致性检查 + 场景 + 影响区域无阻塞 | [验证](references/verify.md) |
| 定期扫描 | 只登记问题，不改任何东西 | [扫描](references/scan.md) |
| 用词 | 每个环节新起术语时都要遵守 | [用词](references/wording.md) |

实现环节没有单独说明：按[场景](references/scenario.md)先行、按[验证](references/verify.md)收口，
遵守项目 `AGENTS.md`。

## 项目怎么接入

语义材料全部放在仓库根目录的 `semantic/` 下，布局是固定约定（规范、场景故事、问题登记、用词表、
扩展检查各有固定子目录），见[语义地图](references/map.md)的"材料都放在 semantic/"。
约定之外的信息写在 `semantic/config.json`：

```json
{
  "$schema": "../.agents/skills/develop-harness/schemas/config.schema.json",
  "specs": [{ "name": "规范名", "dir": "01-xxx" }],
  "sources": ["packages/*/src/**"],
  "owners": { "归属模块": ["packages/xxx/src/yyy/**"] },
  "tests": ["packages/*/tests"],
  "results": ".harness/results.json",
  "extensions": [{ "module": "xxx.mjs", "options": {} }]
}
```

| 字段 | 含义 |
|---|---|
| `specs` | 规范名和 `semantic/specs/` 下的目录名，顺序即阅读顺序 |
| `sources` | 完整源码与机器契约路径；独立于归属维护，参与测试有效性判断，所有匹配文件必须有归属 |
| `owners` | 归属模块 → 代码路径（相对仓库根目录，`**` 匹配任意层目录）；有文件匹配即已开工 |
| `tests` | 查找 `@scenario`、`@proves` 标记的测试目录（相对仓库根目录） |
| `results` | 测试结果文件（相对仓库根目录），不提交 |
| `extensions` | `semantic/checks/` 下的项目专属检查：默认导出 `(ctx) => 摘要`，另可导出 `proves`（它守护的约束编号） |

各类材料和地图输出的格式都在 [`schemas/`](schemas/) 下，`check.mjs` 按它们校验。

## 命令

在仓库根目录运行：

```bash
node .agents/skills/develop-harness/scripts/check.mjs                 # 一致性检查
node .agents/skills/develop-harness/scripts/map.mjs --index           # 规范索引，影响判断先读它
node .agents/skills/develop-harness/scripts/map.mjs --changed <文件…> # 影响区域与阻塞项
node .agents/skills/develop-harness/scripts/map.mjs --json            # 整张地图，给可视化和工具用
node .agents/skills/develop-harness/scripts/map.mjs --digest <场景 id> # 该场景当前的绑定指纹
node .agents/skills/develop-harness/scripts/rebind-scenarios.mjs        # 列出指纹过期的绑定；加 --write 改回测试标记
node .agents/skills/develop-harness/scripts/serve.mjs                 # 可视化总览，打开 http://127.0.0.1:4173
```

其余用法见[语义地图](references/map.md)。

## 边界

- 不做 git 写操作；提交、推送需要用户明确授权。
- 规范不写"将来会"；没定的事登记为"待裁决"问题。
- 当前无法解决的问题保留 `未解决`，先提交证据、影响和可选处理方式。用户对该条目明确选择暂缓后，才转为 `待完善` 并记录取舍。用户决定暂缓评估的想法用 `kind: 改进想法` 与 `status: 待完善`。
- "接受风险"必须由人确认，AI 不得自行把问题标为接受风险。
- `check.mjs` 只检查结构一致性；语义是否讲对，靠人审场景和定期扫描。

## 术语表

- **约束编号**：规范里每条约束的唯一标识，形如 `前缀-两位数字`，永不复用。
- **约束登记表**：规范 `contracts/invariants.json`，列出每条约束的归属模块、检查方式和状态。
- **语义材料**：`semantic/` 下的规范、登记表、场景故事、问题登记、用词表和扩展检查。
- **场景**：一段证明若干约束的故事（前提、经过、应该看到）；测试用带绑定指纹的 `@scenario` 标记它验证哪个场景，指纹对不上就不算证据。
- **绑定指纹**：由场景排序后的 proves 加上「经过」「应该看到」算出的摘要；写在场景标记里，故事一改就失效。
- **证据**：能自动运行、声明了证明哪条约束、并在当前代码上给出结果的东西；人工核对类约束的证据是核对记录。
- **闭环**：一条约束的每种检查方式都有可用证据，且全部在当前代码上通过。
- **语义地图**：每条约束的落实进度（现算）加上问题登记（存储）。
- **学习关卡**：需求模糊或冲突时，提需求的人先读必读材料、用设计的话复述、经核对通过，才能继续。
- **影响区域**：一次改动直接改到的约束，加上改动代码所在模块下的全部约束。
- **阻塞项**：影响区域内未解决的问题，以及已开工模块下没有闭环的约束。
- **全局不变量**：每个场景跑完都自动检查、永远成立的性质。
- **崩溃矩阵**：在每个可中断点各中断一次再接手跑完，自动生成的一组崩溃用例。
