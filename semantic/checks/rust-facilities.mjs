import { join } from "node:path";
import { allFiles } from "../../.agents/skills/develop-harness/scripts/lib.mjs";

import { checkMessageBoundaries, messageRules } from "./rust-message-boundaries.mjs";

export const proves = [...messageRules, "D-01", "L-07", "H-01", "P-05", "N-04", "N-06", "O-01", "MB-01", "MB-04"];

const crates = "packages/engine/crates";
const server = crates + "/engine-server/src/";
const store = crates + "/engine-store/src/";
const providers = ["sqlite", "postgres", "mysql"];
const deliveryKinds = new Set(["create_subagent", "resume", "subagent_message", "return_result", "stop_subagent"]);
const testPath = /(?:^|\/)tests\/|(?:^|\/)(?:tests|[^/]+_tests|test_compat)\.rs$/;
const sqlBoundary = /\b(?:sqlx|rusqlite|providers)\s*::/;
const directStatement = /\b(?:INSERT\s+(?:OR\s+\w+\s+|IGNORE\s+)?INTO|REPLACE\s+INTO|UPDATE|DELETE\s+FROM)\s+["\x60]?(?:[a-z_]+["\x60]?\s*\.\s*["\x60]?)?(?:journal|view_[a-z_]+)\b/i;
const outboxInsert = /\b(?:INSERT\s+(?:OR\s+\w+\s+|IGNORE\s+)?INTO|REPLACE\s+INTO)\s+["\x60]?(?:[a-z_]+["\x60]?\s*\.\s*["\x60]?)?delivery_outbox\b/gi;
const idleCall = /\.\s*session_became_idle\s*\(/g;
const hostWallClock = /\b(?:SystemTime|UNIX_EPOCH)\b|\b(?:Utc|Local)\s*::\s*now\s*\(|\bnow_utc\s*\(/;
const callerClock = /\b(?:_?now(?:_s)?|current_time(?:_s)?|clock_offset_s)\s*:/;
const comparisonPorts = {
  "lease.rs": ["acquire_lease", "renew_lease", "lease_status"],
  "run.rs": ["claim_lease", "claim_and_open_run_guarded", "claim_run_with_boundary"],
  "blocking.rs": ["resolve_inbox_wait", "patrol_blocks"],
  "delivery.rs": ["delivery_scan_boundary", "due_deliveries", "claim_delivery", "claim_delivery_candidate", "retry_delivery"],
  "wake.rs": ["wake_targets", "runnable_page", "runnable_agents"],
};

// Inline test modules in these sources begin and end at module indentation.
function production(text) {
  return text
    .replace(/^#\[cfg\((?:test|all\(test,[^\r\n]+\))\)\]\s*\n(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{[\s\S]*?^}/gm, "")
    .replace(/^[ \t]*\/\/[^\r\n]*|\/\*[\s\S]*?\*\//gm, "");
}

export default function checkRustFacilities({ root, read, fail }) {
  const sources = new Map(allFiles(root)
    .filter(path => path.startsWith(crates + "/") && /\/src\/.*\.(?:rs|sql)$/.test(path) && !testPath.test(path))
    .map(path => [path, production(read(join(root, path)))]));
  const at = path => sources.get(path) ?? "";
  const require = (id, path, pattern, reason) => {
    if (!pattern.test(at(path))) fail(id, path + " " + reason);
  };
  const only = (id, match, allowed) => {
    for (const [path, source] of sources) {
      if (match.test(source) && !allowed.includes(path)) fail(id, path + " 超出已声明的写入或通知入口");
    }
  };

  checkMessageBoundaries(sources, fail);

  // Together with the insert and kind checks below, keep the delivery pump the
  // sole consumer. Read-only probes from WaitMailbox do not claim a delivery.
  const pump = server + "maintenance/delivery.rs";
  for (const [path, source] of sources) {
    if (!path.startsWith(store) && path !== pump && /\.\s*(?:apply_delivery(?:_with_partial)?|claim_delivery(?:_candidate)?)\s*\(/.test(source)) {
      fail("D-01", path + " consumes deliveries outside the delivery pump");
    }
  }
  require("D-01", pump, /\.claim_delivery_candidate\s*\([\s\S]*\.apply_delivery_with_partial\s*\(/, "missing claim or delivery effect");
  const randomToken = {
    sqlite: /hex\(randomblob\(16\)\)/i,
    postgres: /gen_random_uuid\(\)/i,
    mysql: /hex\(random_bytes\(16\)\)/i,
  };
  for (const provider of providers) {
    const directory = store + "providers/" + provider + "/";
    require("L-07", directory + "lease.rs", randomToken[provider], "missing random lease credential");
    const journal = at(directory + "schema.sql").match(/CREATE TABLE (?:IF NOT EXISTS )?journal\s*\(([^;]*)/i)?.[1];
    if (!journal || /\b(?:lease_token|lease_credential|token)\b/i.test(journal)) {
      fail("L-07", provider + " journal must be independent of lease credentials");
    }
  }

  const idle = [
    [server + "observed_store.rs", /if\s+delta\.is_some_and\(\|delta\|\s*delta\.session_became_idle\)\s*\{[^{}]*\{[^{}]*\}[^{}]*\.session_became_idle\s*\(/],
    [server + "sessions.rs", /if\s+session_became_idle\s*\{\s*state\.publications\.session_became_idle\s*\(/],
    [server + "maintenance/delivery.rs", /if\s+stopped\.session_became_idle\s*\{\s*bus\.session_became_idle\s*\(/],
  ];
  for (const [path, committedReceipt] of idle) {
    require("H-01", path, committedReceipt, "应从提交回执的空闲转换交付通知");
    if ([...at(path).matchAll(idleCall)].length > 1) fail("H-01", path + " 新增未经检查的空闲通知入口");
  }
  only("H-01", new RegExp(idleCall.source), idle.map(([path]) => path));
  only("P-05", /\bnotify\s*::\s*start_session_idle\s*\(/, [server + "main.rs"]);
  require("H-01", server + "bus_publication.rs", /sender\s*\.\s*try_send\s*\(event\)/, "应将空闲转换交给后台发送队列");

  const patrols = [...sources.keys()].filter(path => path === server + "scheduler.rs"
    || path === server + "maintenance.rs" || path.startsWith(server + "maintenance/"));
  for (const path of patrols) {
    if (sqlBoundary.test(at(path)) || directStatement.test(at(path))) fail("P-05", path + " 巡检应通过 Store 端口推进");
  }
  require("P-05", server + "scheduler.rs", /\.\s*runnable_page\s*\(/, "应通过 Store 读取可推进代理");
  require("P-05", server + "maintenance/blocking.rs", /\.\s*patrol_blocks\s*\(/, "应通过 Store 处理过期阻塞");
  require("P-05", server + "maintenance/delivery.rs", /\.\s*apply_delivery_with_partial\s*\(/, "应通过正常投递入口处理待投递项");

  for (const [path, source] of sources) {
    if (path.startsWith(store) && path.endsWith(".rs") && hostWallClock.test(source)) {
      fail("N-04", path + " 应使用数据库时间，进程单调计时可用于资源期限");
    }
  }
  for (const [file, methods] of Object.entries(comparisonPorts)) {
    const path = store + "store/" + file;
    for (const method of methods) {
      const parameters = at(path).match(new RegExp(`\\bfn\\s+${method}\\s*\\(([^)]*)\\)`))?.[1];
      if (parameters === undefined || callerClock.test(parameters)) {
        fail("N-04", path + " 应声明不接收调用方当前时间的 " + method + " 端口");
      }
    }
  }

  const publisher = server + "bus_publication.rs";
  const scheduler = server + "scheduler.rs";
  only("N-06", /\.\s*publish_hint\s*\(/, [publisher]);
  only("N-06", /\.\s*subscribe_hints\s*\(/, [scheduler]);
  require("N-06", publisher, /\bSharedMessageBus\b[\s\S]*\bbus\s*\.\s*publish_hint\s*\(/, "应经 MessageBus 端口发送提示");
  require("N-06", scheduler, /\bSharedMessageBus\b[\s\S]*\bbus\s*\.\s*subscribe_hints\s*\(/, "应经 MessageBus 端口读取提示");
  for (const path of [scheduler, ...patrols.filter(path => path !== scheduler), publisher]) {
    if (/\b(?:redis|redis_observation)\s*::/.test(at(path))) fail("N-06", path + " 业务路径应依赖消息总线端口");
  }

  const bus = server + "message_bus/";
  const redis = server + "redis_observation/";
  const hint = at(bus + "mod.rs").match(/\benum\s+Hint\s*\{([\s\S]*?)^}/m)?.[1] ?? "";
  const targetKey = at(scheduler).match(/\bstruct\s+TargetKey\s*\{([^{}]*)}/)?.[1] ?? "";
  for (const field of ["product_id", "session_id", "agent_id"]) {
    const declaration = new RegExp(`\\b${field}\\s*:\\s*String\\b`);
    for (const variant of ["Wake", "Stopped"]) {
      const fields = hint.match(new RegExp(`\\b${variant}\\s*\\{([^{}]*)}`))?.[1] ?? "";
      if (!declaration.test(fields) || /\bdefault\b/.test(fields)) {
        fail("MB-01", `${variant} 必须显式携带 ${field}`);
      }
    }
    if (!declaration.test(targetKey)) fail("MB-01", `调度键缺少 ${field}`);
  }
  require("MB-01", scheduler, /\bstore\s*\.\s*wake_targets\s*\(/, "收到唤醒提示后应通过 Store 读取可推进代理");
  require("MB-01", scheduler, /\bfn\s+launch\s*\([^)]*target\s*:\s*WakeTarget\b/, "推进入口应接收 Store 返回的目标");

  const volatileAuthority = /\b(?:EngineStore|LeaseStore|LeaseToken|RunClaimStore|RunCommitStore|AdmissionStore|CrossAgentDeliveryStore|claim_run_with_boundary|claim_lease|renew_lease|claim_delivery_candidate|wake_targets)\b/;
  for (const [path, source] of sources) {
    if (path.startsWith(bus) || path.startsWith(redis)) {
      if (volatileAuthority.test(source) || sqlBoundary.test(source)) {
        fail("MB-04", `${path} 的总线实现不得参与执行权、受理或投递裁决`);
      }
    } else if (path !== server + "assembly.rs" && /\b(?:redis|redis_observation)\s*::/.test(source)) {
      fail("MB-04", `${path} 应通过消息总线端口访问 Redis`);
    }
  }

  only("O-01", /\.\s*enqueue_subagent_stop\s*\(/, [server + "sessions.rs"]);
  require("O-01", server + "sessions.rs", /\.\s*enqueue_subagent_stop\s*\(/, "缺少产品显式停止入口");
  const writers = new Set(providers.map(provider => store + "providers/" + provider + "/delivery.rs"));
  for (const [path, source] of sources) {
    const inserts = [...source.matchAll(outboxInsert)].length;
    if (inserts !== Number(writers.has(path))) fail("O-01", path + " 的投递表插入点与声明不符");
  }
  for (const provider of providers) {
    const directory = store + "providers/" + provider + "/";
    const table = at(directory + "schema.sql")
      .match(/\bCREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?delivery_outbox\s*\(([^;]*);/i);
    const kinds = table?.[1].match(/\bCHECK\s*\(\s*kind\s+IN\s*\(([^)]*)\)\s*\)/i);
    const declared = [...(kinds?.[1] ?? "").matchAll(/'([a-z_]+)'/g)].map(([, kind]) => kind);
    if (declared.length !== deliveryKinds.size || !deliveryKinds.isSubsetOf(new Set(declared))) {
      fail("O-01", provider + " 投递种类与五种声明不符");
    }
    const dispatch = provider === "mysql" ? "prepare_dispatch" : "record_dispatch";
    const result = { sqlite: "record_result", postgres: "child_answer_write", mysql: "prepare_result" }[provider];
    require("O-01", directory + "commit.rs", new RegExp("\\b" + dispatch + "\\s*\\("), "缺少提交内的派发入口");
    require("O-01", directory + "commit.rs", new RegExp("\\b" + result + "\\s*\\("), "缺少提交内的回信入口");
    require("O-01", directory + "delivery.rs", /AcceptedDelivery::StopSubagent\s*\{[\s\S]*?stopped_by:\s*StopSubagentBy::User/, "缺少产品显式停止投递");
  }
  return "H-01 / P-05 / N-04 / N-06 / O-01 / MB-01 / MB-04 检查空闲回执、巡检、数据库时钟、消息总线和跨代理投递边界";
}
