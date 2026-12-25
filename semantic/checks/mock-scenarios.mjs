/* mock 场景库 ↔ 语义场景 的一致性检查（develop-harness 扩展）。
 *
 * 场景故事必须是 Markdown（给人审），mock 脚本是机器执行的 turns——两者是
 * 同一件事的两面。这个检查钉住它们的关系，防止各说各的：
 *   1. mock 场景声明了 scenario 时，该 id 必须在 semantic/scenarios/ 里存在；
 *   2. 反向：那个故事里必须提到这个 mock 场景名（读者能顺着找到脚本）；
 *   3. 每个 mock 场景要么声明 scenario，要么声明 purpose（纯夹具），不许都没有；
 *   4. 至少要有场景真的服务于语义场景，否则说明两边已经脱节。
 */
import { readdirSync, statSync } from "node:fs";
import { basename, join } from "node:path";

export const proves = [];

const MOCK_REL = "packages/mock-model/scenarios";

function walk(dir, suffix) {
  const out = [];
  let entries;
  try {
    entries = readdirSync(dir);
  } catch {
    return out;
  }
  for (const entry of entries) {
    const full = join(dir, entry);
    if (statSync(full).isDirectory()) out.push(...walk(full, suffix));
    else if (entry.endsWith(suffix)) out.push(full);
  }
  return out;
}

export default function checkMockScenarios({ root, read, sem, fail }) {
  const stories = new Map();
  for (const file of walk(join(sem, "scenarios"), ".md")) {
    if (basename(file) === "README.md") continue;
    const text = read(file);
    const id = text.match(/^---[\s\S]*?\nid:\s*(\S+)/)?.[1];
    if (id) stories.set(id, { file, text });
  }

  const mocks = [];
  for (const file of walk(join(root, MOCK_REL), ".json")) {
    const name = basename(file, ".json");
    let data;
    try {
      data = JSON.parse(read(file));
    } catch (exc) {
      fail("mock 场景", `${name}.json 不是合法 JSON：${exc.message}`);
      continue;
    }
    if (!Array.isArray(data.turns)) {
      fail("mock 场景", `${name}.json 缺少 turns 数组`);
      continue;
    }
    if (!data.scenario && !data.purpose) {
      fail("mock 场景", `${name}.json 既没声明 scenario（服务的语义场景）也没声明 purpose（纯测试夹具）`);
    }
    if (data.scenario && data.purpose) {
      fail("mock 场景", `${name}.json 同时声明了 scenario 与 purpose，二选一`);
    }
    mocks.push({ name, data });
  }

  for (const mock of mocks) {
    if (!mock.data.scenario) continue;
    const story = stories.get(mock.data.scenario);
    if (!story) {
      fail("mock↔场景",
        `${mock.name}.json 声明服务于场景 ${mock.data.scenario}，但 semantic/scenarios 里没有这个 id`);
      continue;
    }
    if (!story.text.includes(mock.name)) {
      fail("mock↔场景",
        `场景 ${mock.data.scenario} 没有提到它的 mock 脚本 ${mock.name}（故事里应写清用哪个脚本）`);
    }
  }

  if (mocks.length && !mocks.some((m) => m.data.scenario)) {
    fail("mock↔场景", "没有任何 mock 场景服务于语义场景：场景库和故事已经脱节");
  }

  return `mock 场景 ${mocks.length} 个（服务于语义场景 ${mocks.filter((m) => m.data.scenario).length} 个）`;
}
