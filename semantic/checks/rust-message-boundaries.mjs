// Use the same production-only source inventory as the facilities checks.
// The checks pin the typed boundaries. Behaviour inside them is exercised by
// the protocol, delivery and role-specific integration tests.
export const messageRules = ["M-02", "M-04", "DC-05", "DC-06", "TS-04", "TL-03", "TL-06"];
const prefix = "packages/engine/crates/engine-";
const roles = ["system", "user", "system-reminder", "summary-info", "assistant", "tool"];

export function checkMessageBoundaries(sources, fail) {
  const source = name => sources.get(prefix + name + ".rs") ?? "";
  const core = [...sources].filter(([path]) => path.startsWith(prefix + "core/src/"))
    .map(([, text]) => text).join("\n");
  if (/\b(?:Mcp\w*|ToolSource\w*|BuiltinTool\w*)\b/i.test(core)) fail("TS-04", "kernel depends on a tool source");
  if (/\b(?:ToolManifest|ToolDefinition|ResponsesTool|manifest|tool_manifest)\b/.test(core)
      || !/self\.model\.call\(\s*self\.messages\.context\s*\)/.test(source("core/src/steps"))) {
    fail("TL-06", "kernel must request a model step through the port without storing the manifest");
  }

  const codec = source("runtime/src/message_codec");
  const decoded = codec.match(/record\.name\s*=\s*match\s+role\.as_str\(\)\s*\{([^}]*)}/)?.[1] ?? "";
  const names = Array.from(decoded.matchAll(/"([^"]+)"\s*=>/g), m => m[1]);
  if (names.length !== roles.length || !roles.every(role => names.includes(role))
      || !/_\s*=>\s*return Err/.test(decoded) || /\b(?:OpenAi\w*|Anthropic\w*|ProviderRole)\b/i.test(core)
      || !/redaction::decode_message_field\(/.test(source("store/src/store/observe/context"))) {
    fail("M-02", "message codec and views must use the closed set of kernel roles");
  }

  const request = source("runtime/src/model_http/request");
  for (const name of ["chat_history", "anthropic_history", "input_items"]) {
    const body = request.match(new RegExp("\\bfn\\s+" + name + "\\s*\\([^]*?\\n}"))?.[0] ?? "";
    if (!/for\s+message\s+in\s+reorder_tool_results\(\s*context\s*\)/.test(body)
        || /\.(?:sort(?:_unstable)?(?:_by(?:_key)?)?|reverse)\s*\(/.test(body)) {
      fail("M-04", name + " must use the kernel's common tool-result order");
    }
  }
  const projection = source("store/src/store/observe/projection");
  if (!/"input\.received"\s*=>\s*\{\s*let card_kind\s*=\s*match text\(&content,\s*"kind"\)/.test(projection)) {
    fail("DC-05", "input cards must be selected by the declared kind");
  }
  for (const file of ["projection", "timeline"]) {
    const text = source("store/src/store/observe/" + file);
    if (!text || /"(?:color|style|icon|css_class|className)"\s*(?:=>|:|\.into\()/.test(text)
        || /\b(?:if|match)\s+[^\n{]*(?:\btool_name\b|\btool\.name\b|"(?:tool_name|result)")/.test(text)) {
      fail("DC-06", file + " must not select presentation by tool name or result");
    }
  }

  const tools = source("server/src/device_tools/mod");
  const manifest = tools.match(/fn\s+builtin_declarations\b[^]*?\n    }/)?.[0] ?? "";
  if (!/wait_mailbox::declaration\(config\)/.test(manifest)) fail("TL-03", "both roles need WaitMailbox");
  const declarations = [
    ["", "DispatchSubagent", "crate::subagent_tools"],
    ["resume", "SendSubagentMessage", "crate::subagent_tools::resume"],
    ["stop", "StopSubagent", "crate::subagent_tools::stop"],
    ["list", "ListSubagents", "crate::subagent_tools::list"],
    ["status", "SubagentStatus", "status"],
    ["send_parent", "SendParentMessage", "send_parent"],
  ];
  for (const [file, name, module] of declarations) {
    const text = source("server/src/subagent_tools" + (file ? "/" + file : ""));
    const declaration = text.match(/fn declaration\b[^]*?\n}/)?.[0] ?? "";
    const guard = !file ? /\bif\s+!confirmed_main\s*\|\|/ :
      file === "send_parent" ? /\(!main\s*&&/ : /\(main\s*&&/;
    if (!text.includes('"' + name + '"') || !guard.test(declaration)
        || !manifest.includes(module + "::declaration(config, is_main)")) {
      fail("TL-03", name + " must be included only for its declared agent role");
    }
  }
}
