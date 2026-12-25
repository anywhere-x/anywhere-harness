import type { RequestConfig, ModelConfig, ContextConfig, PermissionConfig, SubagentConfig } from '../dist/index.js';
import { assertValidRequestConfig } from '../dist/index.js';

const model: ModelConfig = { id: '', name: 'chosen-model', provider: 'openai-responses',
  api_key: { $enc: 'test-envelope' }, max_retries: 0, temperature: null,
  timeout_s: 120, output_idle_timeout_s: 180,
  extra_body: { reasoning_effort: 'high', vendor_option: { enabled: true } },
  extra_headers: { 'X-Product': 'test' }, response_header_forwarding: { 'X-Trace': 'X-Previous-Trace' },
};
const context: ContextConfig = { window: 128000, tool_result_batch_limit: '10%' };
const permission: PermissionConfig = { preset: 'readonly', name: 'Product mode',
  reviewer: { model: { name: 'reviewer', api_key: { $enc: 'test-envelope' } }, timeout_s: 10 },
};
const subagent: SubagentConfig = { name: 'review', description: 'Review the result', model,
  permission: { preset: 'readonly', name: 'Review mode', rules: [{ tools: 'Bash', decision: 'deny' }] },
};
const config: RequestConfig = { model, context, permission, subagents: [subagent], max_running_subagents: 10,
  mcps: [{ name: 'tools', transport: 'stdio', command: ['server', '--stdio'], stateful: true },
    { name: 'browser', transport: 'http', url: 'https://browser.invalid/mcp', timeout_s: 150 }],
  devices: { list: [{ id: 'device', type: 'http', root: '/data', base_url: 'https://device.invalid', token: { $enc: 'test-envelope' } }] },
  workspaces: { active: 'project', list: [{ id: 'project', path: '/work', device: 'device' }] },
  skills: [{ name: 'skill', description: 'Use this skill', device: 'device', path: '/skills/example', version: 'v1' }],
  hooks: [
    { id: 'stop', event: 'stop', mode: 'sync', url: 'https://hook.invalid',
      headers: { Authorization: { $enc: 'test-envelope' } }, timeout_s: 10, on_failure: 'pass' },
    { id: 'idle', event: 'session_idle', mode: 'async', url: 'https://hook.invalid' },
  ],
};
// @ts-expect-error Hook declarations use an array.
const groupedHooks: RequestConfig = { hooks: { stop: [] } };
const typedEncryptedField: RequestConfig = { system_prompt: { $enc: 'test-envelope' }, max_running_subagents: { $enc: 'test-envelope' } };
const unlimited: RequestConfig = { max_running_subagents: null };
// @ts-expect-error Running subagent limits cannot be strings.
const invalidRunningLimit: RequestConfig = { max_running_subagents: '10' };
// @ts-expect-error Unknown top-level configuration keys are not silently accepted.
const unknown: RequestConfig = { model_typo: {} };
// @ts-expect-error Retry counts are numeric, not arbitrary strings.
const retry: ModelConfig = { max_retries: 'many' };
// @ts-expect-error Output idle timeout seconds cannot be arbitrary strings.
const idleTimeout: ModelConfig = { output_idle_timeout_s: '180' };
// @ts-expect-error HTTP MCP timeout seconds must be numeric or encrypted.
const mcpTimeout: RequestConfig = { mcps: [{ name: 'browser', transport: 'http', url: 'https://mcp.invalid', timeout_s: '150' }] };
// @ts-expect-error Closed sensitive fields require transport envelopes.
const plaintext: ModelConfig = { api_key: 'plaintext-test-value' };
// @ts-expect-error Model identity is a product string, not a number.
const identity: ModelConfig = { id: 42 };
// @ts-expect-error Permission handling is a declared closed vocabulary.
const attitude: PermissionConfig = { attitude: 'guess' };
// @ts-expect-error A child cannot declare allow rules to bypass the parent ceiling.
const child: SubagentConfig = { name: 'child', description: 'Child task', permission: { rules: [{ tools: 'Bash', decision: 'allow' }] } };
// @ts-expect-error Skills declare the description together with their location.
const skill: RequestConfig = { skills: [{ name: 'skill', device: 'device', path: '/skills/example' }] };
let dynamic: unknown = JSON.parse('{}');
assertValidRequestConfig(dynamic);
const narrowed: RequestConfig = dynamic;
void [config, groupedHooks, typedEncryptedField, unlimited, invalidRunningLimit, unknown, retry, idleTimeout, plaintext, identity, attitude, child, skill, narrowed];
