/* 把注册表的 `view` 段渲染成 views.md 里那张表（V-18 的机器形态）。
 *
 * 投影规则只有一份权威声明：`journal-types.json` 里每个类型的 `view` 段。
 * views.md 的表格是它的人读形态——由本模块渲染，`journal-types.mjs` 在
 * 一致性检查里逐字比对，手改表格会报错。这样"文档说的"与"注册表声明的"
 * 不可能漂移，也不会出现第三份期望值。
 *
 * 单独运行看渲染结果：node semantic/checks/view-table.mjs
 */

import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const CONTEXT = {
  messages: "按 `content.messages` 逐条展开（N 条）",
  message: "1 条消息（`content.message`）",
  summary: "1 条摘要（压缩成功时）",
  summary_and_notice: "1 条摘要 + 1 条压缩点提醒（压缩成功时）",
  none: "0",
};

const TIMELINE = {
  content_cards: "思考、正文、每个工具调用各 1 张，坐标按这个顺序排（模型先思考后作答）",
  tool_card: "1 张工具卡（按调用编号）",
  tool_card_patch: "并进对应工具卡，不新开卡",
  input_card: "1 张输入卡：`kind=user_message` 为用户消息卡，机器投递为收件箱消息卡（`kind=system_notice` 时 0）",
  compaction_card: "1 张压缩卡",
  mcp_source_warning: "有失败的 MCP 工具源时出 1 张通知卡",
  run_card: "1 张执行卡（按执行编号）",
  run_card_patch: "并进这次执行的执行卡，不新开卡",
  fork_card: "1 张分叉分割线（可跳转来源位置）",
  rejected_input_card: "1 张被拒输入卡（`input.rejected`：请求编号、输入类别、首次入箱时刻与安全错误 `INVALID_CONFIG`；不进模型上下文）",
  none: "0",
};

/** 表格的列头（views.md 的标记块里必须与它一致） */
export const HEADER = "| 流水行 | 模型上下文 | 消息时间线 | 代理状态 | 工具状态 |\n"
  + "|---|---|---|---|---|";

/** 一种类型在表格里的那一行 */
function rowOf(t) {
  const view = t.view || {};
  const agent = (view.agent || []).length
    ? (view.agent || []).map((c) => `\`${c}\``).join("、")
    : "不改";
  const toolState = view.tool_state ? "可写" : "—";
  return `| \`${t.type}\` | ${CONTEXT[view.context] ?? "?"} | `
    + `${TIMELINE[view.timeline] ?? "?"} | ${agent} | ${toolState} |`;
}

/** 整张表（表头 + 22 行），顺序按注册表的 order */
export function renderViewTable(registry) {
  const types = [...(registry.types || [])].sort((a, b) => a.order - b.order);
  return [HEADER, ...types.map(rowOf)].join("\n");
}

/** views.md 里标记块包住的那一段（没有标记返回 null） */
export function extractViewTable(markdown) {
  const m = markdown.match(/<!-- view-table:begin[^>]*-->\n([\s\S]*?)\n<!-- view-table:end -->/);
  return m ? m[1] : null;
}

if (process.argv[1] && process.argv[1].endsWith("view-table.mjs")) {
  const here = dirname(fileURLToPath(import.meta.url));
  const root = join(here, "..", "..");
  const registry = JSON.parse(readFileSync(
    join(root, "semantic/specs/01-foundation/contracts/journal-types.json"), "utf8"));
  process.stdout.write(renderViewTable(registry) + "\n");
}
