// GENERATED from the request config and session Hook Schemas. Do not edit.
// Structural wire types; numeric/string bounds, conditional requirements and key restrictions are enforced by the schema.
export type EncryptedConfigValue = (({ "$enc": ((string)); }));

export type ConfigString = (((EncryptedConfigValue)) | (((string))));

export type ConfigNonEmptyString = (((EncryptedConfigValue)) | (((string))));

export type ConfigNonBlankString = (((EncryptedConfigValue)) | (((string))));

export type ConfigNullableString = (((ConfigString)) | (((null))));

/** Optional asset version identifier: one path segment (1-255 bytes, no / \ : or control characters, not . or ..). Omitted or null means v-default. The producer guarantees identical content per version (SW-01, TL-34). */
export type AssetVersion = (((EncryptedConfigValue)) | (((null))) | (((string))));

export type ConfigNumber = (((EncryptedConfigValue)) | (((number))));

export type ConfigNullableNumber = (((ConfigNumber)) | (((null))));

export type ConfigPositiveNumber = (((EncryptedConfigValue)) | (((number))));

export type ConfigBoolean = (((EncryptedConfigValue)) | (((boolean))));

export type ConfigStringList = (((EncryptedConfigValue)) | (((Array<(ConfigString)>))));

export type ConfigJsonValue = (((EncryptedConfigValue)) | (((string) | (number) | (boolean) | (null))) | (((Array<(ConfigJsonValue)>))) | ((ConfigJsonObject)));

export type ConfigJsonObject = (({ [key: string]: ((ConfigJsonValue)); }));

export type ConfigStringMap = (((EncryptedConfigValue)) | ((({ [key: string]: ((ConfigString)); }))));

export type ConfigHttpUrl = (((EncryptedConfigValue)) | (((string))));

/** Protocol names remain strings: registry membership is engine validation, and subagent model fragments do not currently enforce the main-model registry. No identity inference. api_key, when present, must be encrypted (config-secrets.json). */
export type ModelConfig = (((EncryptedConfigValue)) | ((({ "id"?: (ConfigString); "name"?: (ConfigString); "base_url"?: (ConfigHttpUrl); "api_key"?: (EncryptedConfigValue); "provider"?: (ConfigNullableString); "temperature"?: (ConfigNullableNumber); "max_tokens"?: (((EncryptedConfigValue)) | (((number))) | (((null)))); "max_retries"?: (((EncryptedConfigValue)) | (((number)))); "timeout_s"?: (ConfigNullableNumber); "output_idle_timeout_s"?: (ConfigPositiveNumber); "supports_custom_tools"?: ((boolean)); "input_types"?: (((EncryptedConfigValue)) | (((Array<(ConfigNonEmptyString)>))) | (((null)))); "extra_body"?: (((EncryptedConfigValue)) | ((ModelExtraBody)) | (((null)))); "extra_headers"?: (ModelExtraHeaders); "response_header_forwarding"?: (ModelHeaderForwarding); "thinking_level"?: (ConfigNullableString); }))));

export type ModelExtraBody = (({ [key: string]: ((ConfigJsonValue)); }));

export type ModelExtraHeaders = (((EncryptedConfigValue)) | ((({ [key: string]: ((((EncryptedConfigValue)) | (((string))))); }))));

export type ModelHeaderForwarding = (((EncryptedConfigValue)) | ((({ [key: string]: ((((EncryptedConfigValue)) | (((string))))); }))));

export type ContextConfig = (((EncryptedConfigValue)) | ((({ "window"?: (((EncryptedConfigValue)) | (((number)))); "trigger_ratio"?: (ContextRatio); "reserve_ratio"?: (ContextRatio); "tool_result_limit"?: (ContextTextLimit); "tool_result_batch_limit"?: (ContextTextLimit); "user_message_limit"?: (ContextTextLimit); "compaction_archive_limit"?: (((EncryptedConfigValue)) | (((number)))); }))));

export type ContextRatio = (((EncryptedConfigValue)) | (((number))));

export type ContextTextLimit = (((EncryptedConfigValue)) | (((number))) | (((string))));

export type BudgetConfig = (((EncryptedConfigValue)) | ((({ "max_steps"?: (ConfigNullableNumber); "max_wall_s"?: (ConfigNullableNumber); }))));

export type McpConfig = (((EncryptedConfigValue)) | ((({ "name": (ConfigNonEmptyString); "transport": (((EncryptedConfigValue)) | ((("http") | ("stdio")))); "device"?: (ConfigNonBlankString); "url"?: (ConfigHttpUrl); "command"?: (((ConfigNonEmptyString)) | (((Array<(ConfigString)>)))); "headers"?: (McpHeaders); "meta"?: (((EncryptedConfigValue)) | ((ConfigJsonObject))); "env"?: (ConfigStringMap); "cwd"?: (ConfigNonEmptyString); "stateful"?: (ConfigBoolean); "timeout_s"?: (McpHttpTimeout); "package"?: (((EncryptedConfigValue)) | ((({ "name": (AssetVersion); "device": (ConfigNonBlankString); "path": (((EncryptedConfigValue)) | (((string)))); "version"?: (AssetVersion); })))); })) & ((unknown) & (unknown))));

/** HTTP MCP request deadline in seconds, including response reads: finite, greater than zero and at most 300. Engine default is 30 seconds; independent of startup/handshake budgets. STDIO retains device-owned deadlines. */
export type McpHttpTimeout = (((EncryptedConfigValue)) | (((number))));

export type McpHeaders = (((EncryptedConfigValue)) | ((({ [key: string]: ((((EncryptedConfigValue)) | (((string))))); }))));

export type SkillConfig = (((EncryptedConfigValue)) | ((({ "name": (ConfigNonBlankString); "description": (ConfigNonBlankString); "device": (ConfigNonBlankString); "path": (((EncryptedConfigValue)) | (((string)))); "version"?: (AssetVersion); }))));

/** Optional public CA bundle for a type http device with an HTTPS base_url. One or more X.509 CA certificates as concatenated ASCII CERTIFICATE PEM blocks, at most 65536 bytes. No private keys, other PEM objects or secret envelope. The configured CAs replace system roots for this device only. TLS validates the peer name and certificate lifetime, with no redirect or plaintext fallback. */
export type HttpDeviceTlsCaPem = ((string));

/** Product-supplied expected Device v11 device_id for this HTTP declaration. The client compares it exactly against anonymous identity discovery before sending the Device bearer. The product manages the stable identity. The request-local id and runtime_instance_id serve separate purposes. */
export type HttpDeviceExpectedId = ((string));

export type DeviceConfig = (((EncryptedConfigValue)) | ((({ "id": (ConfigNonBlankString); "device_id"?: (HttpDeviceExpectedId); "type": (((EncryptedConfigValue)) | ((("local") | ("http") | ("ws")))); "root": (ConfigNonBlankString); "base_url"?: (ConfigHttpUrl); "tls_ca_pem"?: (HttpDeviceTlsCaPem); "endpoint"?: (ConfigNonBlankString); "token"?: (EncryptedConfigValue); "name"?: (ConfigString); "description"?: (ConfigString); "os"?: (ConfigString); "shell"?: (ConfigString); "shell_syntax"?: (ConfigString); "exec"?: (DeviceExecConfig); })) & ((unknown) & (unknown) & (unknown) & (unknown) & (unknown))));

export type DeviceExecConfig = (((EncryptedConfigValue)) | ((({ "env"?: (DeviceExecEnvironment); }))));

/** The env table itself is not an envelope: receive_config reserves $enc/$secret variable names. Individual values may be encrypted. Platform-dependent name collisions remain engine validation. */
export type DeviceExecEnvironment = (({ [key: string]: ((((EncryptedConfigValue)) | (((string))))); }));

export type DevicesConfig = (((EncryptedConfigValue)) | ((({ "list"?: (((EncryptedConfigValue)) | (((Array<(DeviceConfig)>))) | (((null)))); }))));

export type WorkspaceConfig = (((EncryptedConfigValue)) | ((({ "id": (ConfigNonEmptyString); "name"?: (ConfigString); "path": (ConfigNonBlankString); "device": (ConfigNonBlankString); }))));

export type WorkspacesConfig = (((EncryptedConfigValue)) | ((({ "active"?: (ConfigNullableString); "list"?: (((EncryptedConfigValue)) | (((Array<(WorkspaceConfig)>))) | (((null)))); }))));

export type PermissionWritePathsConfig = (((EncryptedConfigValue)) | ((({ "allow"?: (ConfigStringList); "deny"?: (ConfigStringList); }))));

export type PermissionReadPathsConfig = (((EncryptedConfigValue)) | ((({ "deny"?: (ConfigStringList); }))));

export type PermissionPathsConfig = (((EncryptedConfigValue)) | ((({ "write"?: (PermissionWritePathsConfig); "read"?: (PermissionReadPathsConfig); }))));

export type PermissionCompletePathsConfig = (((EncryptedConfigValue)) | ((({ "write": (((EncryptedConfigValue)) | ((({ "allow": (ConfigStringList); "deny": (ConfigStringList); })))); "read": (((EncryptedConfigValue)) | ((({ "deny": (ConfigStringList); })))); }))));

export type PermissionToolPattern = (((EncryptedConfigValue)) | (((string))));

export type PermissionRuleConfig = (((EncryptedConfigValue)) | ((({ "tools": (PermissionToolPattern); "agents"?: (PermissionToolPattern); "decision": (((EncryptedConfigValue)) | ((("allow") | ("ask") | ("deny")))); "reason"?: (ConfigString); "match"?: (((ConfigStringMap)) | (((null)))); }))));

export type SubagentPermissionRuleConfig = (((PermissionRuleConfig)) & (({ "decision"?: (((EncryptedConfigValue)) | ((("ask") | ("deny")))); [key: string]: unknown; })));

export type ReviewerConfig = (((EncryptedConfigValue)) | ((({ "model": (((ModelConfig)) & ((((EncryptedConfigValue)) | (({ "name": unknown; [key: string]: unknown; }))))); "timeout_s": (ConfigPositiveNumber); }))));

export type PermissionConfig = (((EncryptedConfigValue)) | ((({ "preset"?: (ConfigString); "name"?: (ConfigString); "description"?: (ConfigNonEmptyString); "presence"?: (((EncryptedConfigValue)) | ((("attended") | ("unattended")))); "attitude"?: (((EncryptedConfigValue)) | ((("cautious") | ("proceed") | ("ai_review")))); "paths"?: (PermissionPathsConfig); "device_paths"?: (((EncryptedConfigValue)) | ((({ [key: string]: ((PermissionCompletePathsConfig)); })))); "rules"?: (((EncryptedConfigValue)) | (((Array<(PermissionRuleConfig)>)))); "reviewer"?: (((ReviewerConfig)) | (((null)))); }))));

export type SubagentPermissionConfig = (((EncryptedConfigValue)) | ((({ "preset"?: (ConfigString); "name"?: (ConfigString); "description"?: (ConfigNonEmptyString); "paths"?: (PermissionPathsConfig); "rules"?: (((EncryptedConfigValue)) | (((Array<(SubagentPermissionRuleConfig)>)))); }))));

/** The wire schema validates envelope shape. Engine admission requires the definition and its model-visible name, description and optional label to be readable configuration fields. A sealed value cannot supply one of these fields. Nested credentials such as model.api_key still follow CF-17. */
export type SubagentConfig = (((EncryptedConfigValue)) | ((({ "name": (ConfigString); "label"?: (ConfigString); "description": (ConfigNonBlankString); "model"?: (ModelConfig); "tools"?: (ToolSelection); "system_prompt"?: (ConfigString); "context"?: (((ContextConfig)) | (((null)))); "skills"?: (((EncryptedConfigValue)) | (("all")) | (((Array<(SkillConfig)>))) | (((null)))); "budget"?: (((BudgetConfig)) | (((null)))); "permission"?: (((SubagentPermissionConfig)) | (((null)))); "mcps"?: (((EncryptedConfigValue)) | (("all")) | (((Array<(ConfigNonBlankString)>)))); }))));

/** 每个 Hook 的 id 在数组内唯一，由引擎检查。 */
export type HooksConfig = ((Array<(HookConfig)>));

export type RequestConfig = (((EncryptedConfigValue)) | ((({ "agent_name"?: (ConfigString); "agent_label"?: (ConfigString); "system_prompt"?: (ConfigString); "model"?: (((ModelConfig)) | (((null)))); "context"?: (((ContextConfig)) | (((null)))); "tools"?: (ToolSelection); "mcps"?: (((EncryptedConfigValue)) | (((Array<(McpConfig)>))) | (((null)))); "skills"?: (((EncryptedConfigValue)) | (((Array<(SkillConfig)>))) | (((null)))); "budget"?: (((BudgetConfig)) | (((null)))); "max_running_subagents"?: (((EncryptedConfigValue)) | (((number))) | (((null)))); "subagents"?: (((EncryptedConfigValue)) | (((Array<(SubagentConfig)>))) | (((null)))); "devices"?: (((DevicesConfig)) | (((null)))); "workspaces"?: (((WorkspacesConfig)) | (((null)))); "hooks"?: (HooksConfig); "permission"?: (((PermissionConfig)) | (((null)))); "model_output_redaction"?: (((EncryptedConfigValue)) | (((Array<(ConfigString)>))) | (((null)))); }))));

/** TL-37: exact built-in tool selection for this agent. The literal "all" and omission both mean the role's full built-in set. Empty array: no built-in tools at all. A pure-exclusion array (every element prefixed '!') selects that set minus the named tools. A plain array lists exactly the included tools. Mixing both forms in one array is rejected (TL-37): the engine refuses mixed arrays at admission; the static schema keeps the wire shape. Other string values are rejected. MCP tool names do not appear here. */
export type ToolSelection = (((EncryptedConfigValue)) | (("all")) | (((Array<(ToolSelectionItem)>))));

/** A built-in tool name, or an exclusion prefixed with '!'. Exclusion entries must name built-in tools the engine recognizes; plain entries may name experimental tools, which still never load (TL-05). */
export type ToolSelectionItem = (((EncryptedConfigValue)) | (((string))));

export type HookConfig = (({ "id": ((string)); "event": ((string)); "mode": (("sync") | ("async")); "url": ((string)); "headers"?: (({ [key: string]: (((((string))) | ((HookEncryptedValue)))); })); "timeout_s"?: ((number)); "max_retries"?: ((number)); "on_failure"?: ((string)); "state_reads"?: (HookStateReads); "state_writes"?: (HookStateFields); })) & ((({ "mode"?: ("sync"); "event"?: (("pre_tool") | ("approval")); "timeout_s": unknown; "max_retries"?: never; "on_failure": (("pass") | ("deny")); [key: string]: unknown; })) | (({ "mode"?: ("sync"); "event"?: (("step_boundary") | ("pre_compact") | ("stop")); "timeout_s": unknown; "max_retries"?: never; "on_failure": (("pass") | ("fail")); [key: string]: unknown; })) | (({ "mode"?: ("async"); "event"?: ("session_idle"); "timeout_s"?: unknown; "max_retries"?: unknown; "on_failure"?: never; "state_reads"?: never; "state_writes"?: never; [key: string]: unknown; })));

export type HookEncryptedValue = (({ "$enc": (HookNonBlankString); }));

export type HookNonBlankString = ((string));

export type HookStateReads = (({ [key: string]: ((HookStateFields)); }));

export type HookStateFieldName = ((string));

export type HookStateFields = ((Array<(HookStateFieldName)>));
