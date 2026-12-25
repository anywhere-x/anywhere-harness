import type { AgentPermission } from "./types.js";

/** Current execution facts sent by the engine in tools/call.params._meta. */
export interface McpCallMeta {
  session_id: string;
  agent_id: string;
  run_id: string | null;
  call_id: string;
  role: "main" | "subagent";
  /** Effective policy summary; rules, paths and reviewer credentials are excluded. */
  permission: AgentPermission | null;
  workspace: { id: string; device: string | null; cwd: string; cwd_uri?: string } | null;
  /** Present for sources declaring the supported anywhere-v2 wire protocol. */
  state?: unknown;
  /** Product metadata survives except for the engine-owned fields above. */
  [key: string]: unknown;
}
