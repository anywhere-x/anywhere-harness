import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { test } from "node:test";
import checkFacilities from "./rust-facilities.mjs";
import { checkMessageContracts } from "./journal-types.mjs";

const root = resolve(import.meta.dirname, "../..");
const registry = join(root, "semantic/specs/01-foundation/contracts/journal-types.json");

function contractFailures(change) {
  const types = JSON.parse(readFileSync(registry, "utf8")).types;
  const byType = new Map(types.map(item => [item.type, item]));
  change(byType);
  const failures = [];
  checkMessageContracts(byType, id => failures.push(id));
  return failures;
}

test("the journal declares delivery kinds and keeps credentials and source-specific fields out", () => {
  assert.deepEqual(contractFailures(() => {}), []);
  for (const [id, change] of [
    ["DC-05", types => { types.get("input.received").content.kind.required = false; }],
    ["DC-05", types => { delete types.get("input.received").content.title; }],
    ["M-02", types => { types.get("model.call").content.message.type = "object"; }],
    ["TS-04", types => { types.get("tools.resolved").content.sources.items.mcp_url = {}; }],
    ["L-07", types => { types.get("run.ended").content.lease_token = {}; }],
  ]) assert.deepEqual(contractFailures(change), [id]);
});

test("the boundary checks reject production regressions in each guarded path", () => {
  const mutations = [
    ["D-01", "server/src/sessions", "store.claim_delivery_candidate(&candidate)"],
    ["L-07", "store/src/providers/mysql/lease", "0", /RANDOM_BYTES\(16\)/gi],
    ["M-02", "runtime/src/message_codec", '"developer" => "developer",', /"system" => "system",/],
    ["M-04", "runtime/src/model_http/request", "context", /reorder_tool_results\(context\)/],
    ["TS-04", "core/src/messages", "struct McpEndpoint;"],
    ["TL-06", "core/src/steps", "struct ToolManifest;"],
    ["TL-03", "server/src/subagent_tools/send_parent", "(main &&", /\(!main &&/],
    ["DC-05", "store/src/store/observe/projection", 'match text(&content, "source")', /match text\(&content, "kind"\)/],
    ["DC-06", "store/src/store/observe/timeline", "match tool_name {}"],
  ];
  const failures = new Set();
  checkFacilities({
    root,
    read(path) {
      let text = readFileSync(path, "utf8");
      for (const [, file, replacement, pattern] of mutations) {
        if (path !== join(root, "packages/engine/crates/engine-" + file + ".rs")) continue;
        text = pattern ? text.replace(pattern, replacement) : text + "\n" + replacement;
      }
      return text;
    },
    fail: id => failures.add(id),
  });
  assert.deepEqual(failures, new Set(mutations.map(([id]) => id)));
});
