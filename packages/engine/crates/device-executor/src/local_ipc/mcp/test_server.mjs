// Fixed test-only STDIO server. It exchanges synthetic messages and owns no external resources.
import { createInterface } from 'node:readline';

const held = new Map();
const seen = new Map();
const cancelled = [];
let initialized = false;
const mode = process.argv[2] ?? 'normal';
const response = (message, fields) => {
  process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id: message.id, ...fields }) + '\n');
};
const reply = (message, value) => response(message, { result: {
  value, wire_id: message.id, pid: process.pid, cwd: process.cwd(), initialized,
} });

createInterface({ input: process.stdin }).on('line', line => {
  const message = JSON.parse(line);
  const value = message.params?.value;
  switch (message.method) {
    case 'initialize':
      if (mode === 'bad-initialize') {
        response(message, { result: { capabilities: [] } });
        return;
      }
      if (mode === 'hold-initialize') return;
      response(message, { result: { protocolVersion: '2025-06-18',
        serverInfo: { name: 'stdio-fixture', version: '1' }, capabilities: { tools: {} } } });
      return;
    case 'notifications/initialized': initialized = true; return;
    case 'notifications/cancelled':
      cancelled.push(message.params.requestId);
      // Leave a late reply to test that it cannot match a different request.
      if (held.has(message.params.requestId)) {
        const pending = held.get(message.params.requestId);
        held.delete(message.params.requestId);
        reply(pending, pending.params?.value);
      }
      return;
    case 'hold': held.set(message.id, message); seen.set(value, message.id); return;
    case 'inspect': response(message, { result: { held: [...held.values()].map(item => item.params.value),
      seen: Object.fromEntries(seen), cancelled: [...cancelled] } }); return;
    case 'release':
      for (const pending of [...held.values()].reverse()) reply(pending, pending.params.value);
      held.clear();
      reply(message, value);
      return;
    case 'rpc-error': response(message, { error: { code: -32000, message: 'Fixture error' } }); return;
    case 'invalid-response': response(message, { result: {}, error: { code: -32000, message: 'Fixture error' } }); return;
    case 'leave': process.exit(0);
    default:
      if (Object.hasOwn(message, 'id')) reply(message, value);
  }
});
