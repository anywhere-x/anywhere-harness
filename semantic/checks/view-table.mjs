/* 把注册表的 `view` 段渲染成 views.md 里那张表（V-18 的机器形态）。
 *
 * 投影规则只有一份权威声明：`journal-types.json` 里每个类型的 `view` 段。
 * views.md 的表格是它的人读形态——由本模块渲染，`journal-types.mjs` 在
 * 一致性检查里逐字比对，手改表格会报错。这样"文档说的"与"注册表声明的"
 * 不可能漂移，也不会出现第三份期望值。
 *
 * 表里的值全部取自注册表：取值域键名（context / timeline）来自 `vocab.view`，
 * 代理状态字段与工具状态来自每个类型的 `view` 段。下面的英文短语只是这些键的
 * 人读展开，不是另一份契约——改注册表的取值域时这里要跟着补一行。
 *
 * 单独运行看渲染结果：node semantic/checks/view-table.mjs
 */

import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const CONTEXT = {
  messages: "expanded one per entry of `content.messages` (N entries)",
  message: "1 message (`content.message`)",
  summary: "1 summary (when compaction succeeded)",
  summary_and_notice: "1 summary + 1 compaction-point reminder (when compaction succeeded)",
  none: "0",
};

const TIMELINE = {
  content_cards: "1 each for reasoning, body and every tool call, coordinates in that order (the model reasons before it answers)",
  tool_card: "1 tool card (by call number)",
  tool_card_patch: "merged into the tool card it belongs to; no new card",
  input_card: "1 input card: `kind=user_message` is a user-message card, a machine delivery is an inbox-message card (0 when `kind=system_notice`)",
  compaction_card: "1 compaction card",
  mcp_source_warning: "1 notice card when an MCP tool source failed",
  run_card: "1 run card (by run number)",
  run_card_patch: "merged into the run card of this run; no new card",
  fork_card: "1 fork divider (jumps to the source position)",
  rejected_input_card: "1 rejected-input card (`input.rejected`: request id, input kind, first-arrival time and the safety error `INVALID_CONFIG`; never enters the model context)",
  none: "0",
};

/** 表格的列头（views.md 的英文标记块里必须与它一致） */
export const HEADER = "| Journal row | Model context | Message timeline | Agent state | Tool state |\n"
  + "|---|---|---|---|---|---|";

/** 一种类型在表格里的那一行 */
function rowOf(t) {
  const view = t.view || {};
  const agent = (view.agent || []).length
    ? (view.agent || []).map((c) => `\`${c}\``).join(", ")
    : "unchanged";
  const toolState = view.tool_state ? "writable" : "—";
  return `| \`${t.type}\` | ${CONTEXT[view.context] ?? "?"} | `
    + `${TIMELINE[view.timeline] ?? "?"} | ${agent} | ${toolState} |`;
}

/** 整张表（表头 + 每个注册类型一行），顺序按注册表的 order */
export function renderViewTable(registry) {
  const types = [...(registry.types || [])].sort((a, b) => a.order - b.order);
  return [HEADER, ...types.map(rowOf)].join("\n");
}

/** views.md（英文权威）里标记块包住的那一段（没有标记返回 null） */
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
