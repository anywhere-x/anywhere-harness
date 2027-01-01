import { test } from 'node:test';
import assert from 'node:assert/strict';
import { AnywhereClient, noAuth, validateRequestConfig, assertValidRequestConfig, RequestConfigValidationError } from '../dist/index.js';

// @proves SK-14 SK-03 CF-17 CF-23 PM-28 SA-16 TL-09
// @scenario subagent-running-limit@78a2e29d1017c48b
// @scenario mcp-http-request-cancellation@edb3581b152180ed
// @scenario model-output-idle-timeout@ad3cfd9b757a1748
// @scenario sdk-request-config-validation@1ebed793479ad1c6
const submission = {
  session_id: 'session', request_id: 'config-fixture',
  input: { kind: 'message' as const, text: 'hello' },
};
function fixture() {
  const requests: Record<string, unknown>[] = [];
  const client = new AnywhereClient({ baseUrl: 'https://engine.invalid', auth: noAuth(),
    fetch: async (_url, init) => {
      requests.push(JSON.parse(String(init?.body)));
      return Response.json({ status: 'accepted', request_id: submission.request_id });
    },
  });
  return { client, requests };
}
const enc = { $enc: 'test-envelope-not-a-real-credential' };
function completeConfig() {
  return {
    agent_name: 'main', agent_label: 'Main', system_prompt: 'Answer clearly',
    model: { id: '', name: 'test-model', provider: 'openai-responses', api_key: enc,
      max_retries: 0, max_tokens: null, temperature: null, input_types: ['text/plain'],
      extra_body: { reasoning_effort: 'high', vendor_option: { enabled: true, nested: [null, 1, 'x'] } },
      extra_headers: { 'X-Test': enc }, response_header_forwarding: { 'X-Session': 'X-Prior-Session' },
    },
    context: { window: 128000, trigger_ratio: 0.8, reserve_ratio: 0.1, tool_result_limit: '10%', tool_result_batch_limit: 1000 },
    tools: ['Read', 'Bash'],
    mcps: [
      { name: 'http', transport: 'http', url: 'https://mcp.invalid', timeout_s: 150, headers: { Authorization: enc }, meta: { context: enc, nested: [1, null] } },
      { name: 'stdio', transport: 'stdio', command: ['test-server', '--stdio'], cwd: '/work', env: { TOKEN: enc }, stateful: true },
    ],
    skills: [{ name: 'skill', description: 'Use the skill', device: 'device', path: '/skills/example', version: 'v1' }],
    budget: { max_steps: 10, max_wall_s: 60 },
    subagents: [{ name: 'review', label: 'Review', description: 'Review the output', model: { id: 'review-model', name: 'test-model', api_key: enc },
      context: { window: 64000 }, tools: ['Read'], skills: [], budget: { max_steps: 5 },
      permission: { preset: 'readonly', name: 'Product review mode', rules: [{ tools: 'Bash', decision: 'deny' }] } }],
    devices: { list: [{ id: 'device', type: 'http', root: '/data', base_url: 'https://device.invalid', token: enc, os: 'linux', shell: '/bin/sh', exec: { env: { EMPTY: '', LITERAL: 'value', SECRET: enc } } }] },
    workspaces: { active: 'project', list: [{ id: 'project', name: 'Project', device: 'device', path: '/work' }] },
    permission: { preset: 'workspace_default', name: 'Product mode', description: 'Declared product policy', presence: 'attended', attitude: 'cautious',
      paths: { write: { allow: ['/work'], deny: [] }, read: { deny: [] } },
      device_paths: { device: { write: { allow: ['/work'], deny: [] }, read: { deny: [] } } },
      rules: [{ tools: 'Bash', decision: 'ask', reason: 'Ask first', match: { command: 'git *' } }],
      reviewer: { model: { name: 'reviewer', api_key: enc }, timeout_s: 10 },
    },
    hooks: [
      { id: 'stop', event: 'stop', mode: 'sync', url: 'https://hook.invalid',
        headers: { Authorization: enc }, timeout_s: 5, on_failure: 'pass' },
      { id: 'tool', event: 'pre_tool', mode: 'sync', url: 'https://hook.invalid',
        headers: { 'X-Test-Credential': enc }, timeout_s: 5, on_failure: 'deny' },
      { id: 'notify', event: 'session_idle', mode: 'async', url: 'https://hook.invalid',
        headers: { 'X-Product': 'fixture' } },
    ],
  };
}

test('invalid configuration is rejected before any network request', async () => {
  for (const config of [
    { model: { max_retries: 'many' } }, { model: { max_retries: -1 } },
    { context: { window: 'large' } }, { context: { trigger_ratio: 1 } },
    { permission: { attitude: 'guess' } }, { model: { api_key: 'test-plaintext-must-not-be-echoed' } },
    { subagents: [{ name: 'review', description: 'Review', model: { api_key: 'test-plaintext' } }] },
    { permission: { reviewer: { model: { name: 'review', api_key: 'test-plaintext' }, timeout_s: 1 } } },
    { devices: { list: [{ id: 'd', type: 'http', root: '/data', base_url: 'https://device.invalid', token: 'test-plaintext' }] } },
    { hooks: [{ id: 'idle', event: 'session_idle', mode: 'async', url: 'https://hook.invalid',
      headers: { Authorization: 'test-plaintext' } }] },
    { model: { extra_body: { messages: [] } } },
    { unexpected_config_key: true }, { model: { unexpected_model_key: true } },
    { skills: [{ name: 'skill', device: 'd', path: '/skills/test' }] },
    { mcps: [{ name: 'stdio', transport: 'stdio', command: 'test-server', stateful: false }] },
    { model: { api_key: { $enc: '' } } }, { model: { api_key: { $enc: enc.$enc, extra: true } } },
    { model: { api_key: { $secret: { kid: 'test', nonce: 'test', ct: 'test' } } } },
  ]) {
    const result = validateRequestConfig(config);
    assert.equal(result.valid, false);
    assert.throws(() => assertValidRequestConfig(config), RequestConfigValidationError);
  }
});

// @scenario http-endpoint-schemes@fb8a5d438bc7617a
// @proves CF-26
test('model and HTTP device endpoints reject non-HTTP protocols before sending', async () => {
  const configurations = (base_url: unknown) => [
    { model: { name: 'main', base_url } },
    { subagents: [{ name: 'child', description: 'Child task', model: { base_url } }] },
    { permission: { reviewer: { model: { name: 'reviewer', base_url }, timeout_s: 10 } } },
    { devices: { list: [{ id: 'remote', type: 'http', root: '/data', base_url, token: enc }] } },
  ];
  for (const url of ['file:///private/endpoint.json', 'ftp://host/endpoint', 'data:application/json,{}',
    '/private/endpoint.json', '//host/endpoint', 'https://host/endpoint\n']) {
    for (const config of configurations(url)) {
      assert.equal(validateRequestConfig(config).valid, false);
      assert.throws(() => assertValidRequestConfig(config), RequestConfigValidationError);
    }
  }
  for (const url of ['http://localhost:12345/v1', 'http://unused/v1', 'http://192.0.2.1/api',
    'https://example.invalid/v1?option=value', 'HTTP://localhost:12345/v1',
    'HtTpS://example.invalid/v1', enc]) {
    for (const config of configurations(url)) {
      const before = structuredClone(config);
      assertValidRequestConfig(config);
      assert.deepEqual(config, before);
    }
  }
});

test('HTTP MCP timeout bounds are strict and never defaulted by the SDK', async () => {
  const declaration = { name: 'browser', transport: 'http', url: 'https://mcp.invalid' };
  for (const timeout_s of [0, -1, 300.1, NaN, Infinity, -Infinity, true, false, '150', null]) {
    const config = { mcps: [{ ...declaration, timeout_s }] };
    assert.equal(validateRequestConfig(config).valid, false);
    assert.throws(() => assertValidRequestConfig(config), RequestConfigValidationError);
  }
  assert.equal(validateRequestConfig({ mcps: [{ name: 'stdio', transport: 'stdio', command: ['server'], timeout_s: 150 }] }).valid, false);
  for (const timeout_s of [0.01, 30, 150, 300, enc]) {
    const config = { mcps: [{ ...declaration, timeout_s }] };
    const before = structuredClone(config);
    assertValidRequestConfig(config);
    assert.deepEqual(config, before);
  }
  assertValidRequestConfig({ mcps: [declaration] });
});

test('the packaged schema validates full configuration without mutation or local defaults', async () => {
  const config = completeConfig();
  const original = structuredClone(config);
  assert.deepEqual(validateRequestConfig(config), { valid: true });
  assert.doesNotThrow(() => assertValidRequestConfig(config));

  assert.deepEqual(config, original);
  const minimal = { model: { id: 'product-model', name: 'test-model', api_key: enc }, permission: { preset: 'product-selected-preset', name: 'Product mode' } };
  assertValidRequestConfig(minimal);
});

test('encrypted declarations remain opaque at ordinary fields, sections and dynamic extensions', async () => {
  for (const config of [
    { system_prompt: enc }, { model: enc }, { context: enc }, { tools: enc },
    { model: { extra_body: { vendor: enc } } },
    { mcps: [{ name: 'http', transport: 'http', url: 'https://mcp.invalid', meta: { payload: enc } }] },
    { devices: { list: [{ id: 'd', type: 'local', root: '/data', exec: { env: { TOKEN: enc } } }] } },
  ]) {
    assert.deepEqual(validateRequestConfig(config), { valid: true });
    assertValidRequestConfig(config);
  }
});

test('submission preserves an absent configuration and rejects null or incomplete replacements', async () => {
  const { client, requests } = fixture();
  await client.submitSessionInput(submission);
  assert.equal(Object.hasOwn(requests[0], 'config'), false);
  for (const config of [null, {}]) {
    await assert.rejects(client.submitSessionInput({ ...submission, config: config as never }), RequestConfigValidationError);
  }
  const unresolved = { permission: { preset: 'readonly' }, workspaces: {
    active: 'unknown', list: [{ id: 'space', root_uri: 'file://not-yet-resolved/work' }],
  } };
  await client.submitSessionInput({ ...submission, config: unresolved });
  assert.deepEqual(requests[1].config, unresolved);
  assert.equal(requests.length, 2);
});

test('submission forwards an unfamiliar MCP input version for tool-level handling', async () => {
  const { client, requests } = fixture();
  const config = {
    permission: { preset: 'readonly' },
    mcps: [{
      name: 'fixture', transport: 'http' as const, url: 'https://mcp.invalid',
      tools: [{
        name: 'future_tool', inputSchema: { type: 'object' },
        _meta: { 'anywhere/input': { protocol: 'anywhere-v99', future_field: true } },
      }],
    }],
  };
  await client.submitSessionInput({ ...submission, config });
  assert.deepEqual(requests[0].config, config);
  config.mcps[0].tools[0]._meta['anywhere/input'].protocol = 'anywhere-v1';
  await assert.rejects(client.submitSessionInput({ ...submission, config }), RequestConfigValidationError);
  assert.equal(requests.length, 1);
});

test('non-JSON inputs cannot be silently dropped, converted or invoked by serialization', async () => {
  const circular: Record<string, unknown> = {}; circular.self = circular;
  let invoked = false;
  const accessor = Object.defineProperty({}, 'payload', { enumerable: true, get() { invoked = true; return 'hidden'; } });
  for (const payload of [undefined, NaN, Infinity, 1n, () => 'hidden', Symbol('hidden'),
    new Date(), new Map(), new Array(1), circular, accessor,
    { [Symbol('hidden')]: true }, { toJSON() { invoked = true; return {}; } }]) {
    const config = { model: { extra_body: { vendor: payload } } };
    assert.equal(validateRequestConfig(config).valid, false);
    assert.throws(() => assertValidRequestConfig(config), RequestConfigValidationError);
  }
  assert.equal(invoked, false);
});

test('validation errors never contain configuration values or dynamic object keys', () => {
  const secret = 'test-sensitive-value-not-for-errors';
  for (const config of [
    { model: { api_key: secret } },
    { [secret]: true },
    { model: { extra_headers: { [secret]: 42 } } },
    { devices: { list: [{ id: 'd', type: 'local', root: '/data', exec: { env: { [secret]: 42 } } }] } },
    { model: { extra_body: { [secret]: undefined } } },
  ]) {
    const result = validateRequestConfig(config);
    assert.equal(result.valid, false);
    assert.equal(JSON.stringify(result).includes(secret), false);
    assert.throws(() => assertValidRequestConfig(config), error => {
      assert.ok(error instanceof RequestConfigValidationError);
      assert.equal(error.message.includes(secret), false);
      assert.equal(JSON.stringify(error).includes(secret), false);
      assert.ok(error.issues.length > 0);
      return true;
    });
  }
});

test('dynamic map keys are masked even when they match a declared field or look like an index', () => {
  for (const key of ['id', 'model', '0', '123456789']) {
    for (const config of [
      { model: { extra_headers: { [key]: 42 } } },
      { model: { extra_body: { vendor: { [key]: undefined } } } },
    ]) {
      const result = validateRequestConfig(config);
      assert.equal(result.valid, false);
      if (!result.valid) {
        assert.ok(result.issues.some(issue => issue.path.endsWith('/*')));
        assert.ok(result.issues.every(issue => !issue.path.endsWith('/' + key)));
      }
    }
  }
  const array = validateRequestConfig({ model: { extra_body: { vendor: [undefined] } } });
  assert.equal(array.valid, false);
  if (!array.valid) assert.ok(array.issues.some(issue => issue.path.endsWith('/0')));
});

test('Responses custom tool support passes through as a per-model boolean, including false', async () => {
  const { client, requests } = fixture();
  const models = [false, true].map((supports_custom_tools, i) => ({
    id: `model-${i}`, name: 'fixture', provider: 'openai-responses' as const,
    base_url: 'https://model.invalid', supports_custom_tools,
  }));
  const config = { models, agent: { model_policy: { model_id: 'model-0' } }, permission: { preset: 'readonly' } };
  await client.submitSessionInput({ ...submission, config });
  assert.deepEqual(requests[0].config, config);
  assert.equal(validateRequestConfig({ model: models[0] }).valid, true);
  assert.equal(validateRequestConfig({ model: { ...models[0], supports_custom_tools: 'false' } }).valid, false);
});

test('submission sends the current catalogue, permission and declarations unchanged', async () => {
  const config = {
    models: [{ id: 'main', name: 'test-model', base_url: 'https://model.invalid', api_key: enc }],
    agent: { model_policy: { model_id: 'main' }, context: { reserve_ratio: 0.1 } },
    permission: { preset: 'product-selected-preset', name: 'Product mode' },
    subagents: [{ name: 'review', description: 'Review the output', permission: { preset: 'readonly', name: 'Review mode' } }],
  };
  const original = structuredClone(config);
  const { client, requests } = fixture();
  await client.submitSessionInput({ ...submission, config });
  assert.deepEqual(requests[0].config, original);
  assert.deepEqual(config, original);
  config.models[0].base_url = 'file:///fixture';
  await assert.rejects(client.submitSessionInput({ ...submission, config }), RequestConfigValidationError);
  assert.equal(requests.length, 1);
});

test('session submission accepts three model policies for subagents and only objects for the main agent', async () => {
  const { client, requests } = fixture();
  const agent = { model_policy: { model_id: 'main' } };
  const subagents = [
    { name: 'auto', description: 'Pick per task', model_policy: 'automatic' },
    { name: 'fixed', description: 'Fixed choice', model_policy: { model_id: 'main', thinking_level: 'low' } },
    { name: 'inherit', description: 'Use the parent model', model_policy: 'inheritFixed' },
  ];
  const config = { agent, permission: {}, subagents };
  await client.submitSessionInput({ ...submission, config });
  await client.submitSessionInput({ ...submission, config_patch: { subagents } });
  assert.deepEqual(requests[0].config, config);
  assert.deepEqual(requests[1].config_patch, { subagents });

  for (const definition of [
    { model_policy: 'fixed' },
    { model_policy: { thinking_level: 'low' } },
    { model_policy: { model_id: 'main', mode: 'automatic' } },
    { model_policy: null },
    { model_policy: 'autoselect' },
    { model_selection: 'automatic' },
  ]) {
    const bad = { subagents: [{ name: 'child', description: 'Child task', ...definition }] };
    await assert.rejects(client.submitSessionInput({ ...submission, config_patch: bad }), RequestConfigValidationError);
  }
  for (const model_policy of ['automatic', 'inheritFixed']) {
    await assert.rejects(client.submitSessionInput({ ...submission, config_patch: {
      agent: { model_policy },
    } }), RequestConfigValidationError);
  }
  assert.equal(requests.length, 2);
});

test('output idle timeout is independently validated and forwarded in every model position', async () => {
  const modelFragments = (value: unknown) => [
    { model: { timeout_s: 25, output_idle_timeout_s: value } },
    { subagents: [{ name: 'child', description: 'Child task', model: { output_idle_timeout_s: value } }] },
    { permission: { reviewer: { model: { name: 'reviewer', output_idle_timeout_s: value }, timeout_s: 10 } } },
  ];
  for (const value of [180, 0.25, enc]) {
    for (const config of modelFragments(value)) {
      assert.deepEqual(validateRequestConfig(config), { valid: true });
      assertValidRequestConfig(config);
    }
  }
  for (const value of [0, -1, null, true, '180', Infinity, NaN]) {
    for (const config of modelFragments(value)) {
      assert.equal(validateRequestConfig(config).valid, false);
      assert.throws(() => assertValidRequestConfig(config), RequestConfigValidationError);
    }
  }
});

test('the packaged schema preserves null timeout and disabled budget declarations', () => {
  const config = { model: { name: 'test-model', timeout_s: null }, budget: { max_steps: null, max_wall_s: null } };
  assert.deepEqual(validateRequestConfig(config), { valid: true });
  assertValidRequestConfig(config);
});

test('strict wire patterns reject trailing newlines consistently', () => {
  for (const config of [
    { model: { extra_headers: { 'X-Test': 'value\n' } } },
    { model: { extra_headers: { 'X-Test\n': 'value' } } },
    { context: { tool_result_limit: '10%\n' } },
    { mcps: [{ name: 'http', transport: 'http', url: 'https://mcp.invalid\n' }] },
  ]) assert.equal(validateRequestConfig(config).valid, false);
});

test('running subagent limit preserves unlimited and positive safe integers and rejects invalid values before send', async () => {
  for (const value of [null, 1, 10, Number.MAX_SAFE_INTEGER, enc]) {
    const config = { model: { name: 'test-model' }, max_running_subagents: value };
    assert.deepEqual(validateRequestConfig(config), { valid: true });
    assertValidRequestConfig(config);
  }
  for (const value of [0, -1, 1.5, Number.MAX_SAFE_INTEGER + 1, true, false, '10', {}, []]) {
    const config = { max_running_subagents: value };
    assert.equal(validateRequestConfig(config).valid, false);
    assert.throws(() => assertValidRequestConfig(config), RequestConfigValidationError);
  }
  assert.deepEqual(validateRequestConfig({}), { valid: true });
  assert.equal(validateRequestConfig({ subagents: [{ name: 'worker', description: 'task', max_running_subagents: 1 }] }).valid, false);
});

test('standalone validation and submission agree on Hook declarations', async () => {
  const { client, requests } = fixture();
  const hooks = completeConfig().hooks;
  assertValidRequestConfig({ hooks });
  await client.submitSessionInput({ ...submission, config_patch: { hooks } });
  assert.deepEqual(requests[0].config_patch, { hooks });
  for (const invalid of [
    [{ ...hooks[0], auth_secret: enc }],
    [{ ...hooks[2], headers: { cOoKiE: 'test-plaintext' } }],
    { stop: [{ hooks: [hooks[0]] }] },
  ]) {
    assert.throws(() => assertValidRequestConfig({ hooks: invalid }), RequestConfigValidationError);
    await assert.rejects(client.submitSessionInput({ ...submission, config_patch: { hooks: invalid } }),
      RequestConfigValidationError);
  }
  assert.equal(requests.length, 1);
});


test('skill catalogs send device-absolute paths unchanged for the main agent and subagents', async () => {
  const skill = { name: 'fixture', description: 'Read the fixture', device: 'd' };
  const declaration = (path: string) => ({
    skills: [{ ...skill, path }],
    subagents: [{ name: 'child', description: 'Child fixture', skills: [{ ...skill, path }] }],
  });
  for (const path of ['/opt/skills/fixture', '/opt/skills/fixture\n', String.raw`C:\Users\fixture\技能`, 'D:/skills/fixture', String.raw`\\server\share\skills\fixture`]) {
    const config = declaration(path);
    assertValidRequestConfig(config);
  }
  for (const path of ['skills/fixture', 'C:relative', String.raw`\root-relative`, String.raw`\\server`, '/skill\0suffix', 'C:/skill\n']) {
    assert.throws(() => assertValidRequestConfig(declaration(path)), RequestConfigValidationError);
  }
});

// @scenario sdk-request-config-validation@1ebed793479ad1c6
// @proves SK-14
test('submission errors name the static field position, the same masking as standalone validation', async () => {
  const { client, requests } = fixture();
  const permission = { preset: 'product-selected-preset', name: 'Product mode' };
  const enc2 = { $enc: 'test-envelope' };
  const rejected = async (request: unknown, ...paths: string[]) => {
    await assert.rejects(client.submitSessionInput(request as never), error => {
      assert.ok(error instanceof RequestConfigValidationError);
      for (const path of paths) assert.ok(error.issues.some(issue => issue.path === path), `${path} in ${JSON.stringify(error.issues)}`);
      return true;
    });
  };
  await rejected({ ...submission, config: { models: [{ id: 'm', name: 'n', base_url: 'ftp://model.invalid' }], permission } },
    'config/models/0/base_url');
  await rejected({ ...submission, config: { models: [{ id: 'm', name: 'n', base_url: 'https://model.invalid', api_key: 'test-plaintext' }], permission } },
    'config/models/0/api_key');
  await rejected({ ...submission, config: { subagents: [{ name: 'review', description: 'Review', budget: { max_steps: -1 } }], permission } },
    'config/subagents/0/budget/max_steps');
  await rejected({ ...submission, config: { subagents: [{ name: 'review', description: 'Review', model_policy: { model_id: 'm' }, budget: { max_wall_s: 0 } }], permission } },
    'config/subagents/0/budget/max_wall_s');
  await rejected({ ...submission, config_patch: { subagents: [{ name: 'a', description: 'A' }, { name: 'b', description: 'B', budget: { max_steps: 0 } }] } },
    'config_patch/subagents/1/budget/max_steps');
  await rejected({ ...submission, input: { kind: 'bogus', text: 'hello' } }, 'input/kind');
  // A cross-document reference still yields the declared position, and dynamic keys stay masked.
  await rejected({ ...submission, config: { permission: { ...permission, attitude: 'ai_review', reviewer: { model: { name: 'reviewer', base_url: 'https://reviewer.invalid', api_key: 'test-plaintext' }, timeout_s: 10 } } } },
    'config/permission/reviewer/model/api_key');
  await rejected({ ...submission, config: { devices: { list: [{ id: 'device', type: 'http', root: '/data', base_url: 'https://device.invalid', token: 'test-plaintext' }] }, permission } },
    'config/devices/list/0/token');
  await rejected({ ...submission, config: { devices: { list: [{ id: 'device', type: 'local', root: '/data', exec: { env: { 'test-dynamic-secret': 1 } } }] }, permission } },
    'config/devices/list/0/exec/env/*');
  assert.equal(requests.length, 0);
  // The accepted shape of every position above still passes unchanged.
  const valid = {
    models: [{ id: 'm', name: 'n', base_url: 'https://model.invalid', api_key: enc2 }],
    subagents: [{ name: 'review', description: 'Review', model_policy: { model_id: 'm' }, budget: { max_steps: 5 } }],
    permission,
  };
  await client.submitSessionInput({ ...submission, config: valid });
  assert.deepEqual(requests[0].config, valid);
});
