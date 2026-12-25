// Synthetic HTTP MCP upstream for the Device connection-pool tests.
// Prints one startup line with its port, then counts protocol initializations.
import { createServer } from 'node:http';

let initializes = 0;
const closed = [];
const server = createServer((request, response) => {
  if (request.method === 'DELETE') {
    closed.push(request.headers['mcp-session-id']);
    response.writeHead(405).end();
    return;
  }
  let data = '';
  request.setEncoding('utf8');
  request.on('data', chunk => { data += chunk; });
  request.on('end', async () => {
    const message = JSON.parse(data);
    const slowHandshake = new URL(request.url, 'http://localhost').searchParams.has('slow-handshake');
    if (slowHandshake && ['initialize', 'notifications/initialized'].includes(message.method)) {
      await new Promise(resolve => setTimeout(resolve, 750));
    }
    if (!Object.hasOwn(message, 'id')) {
      response.writeHead(202).end();
      return;
    }
    const reply = result => JSON.stringify({ jsonrpc: '2.0', id: message.id, result });
    if (message.method === 'initialize') {
      initializes += 1;
      response.writeHead(200, {
        'content-type': 'application/json',
        'mcp-session-id': `fixture-session-${initializes}`,
      });
      response.end(reply({ protocolVersion: '2025-06-18', capabilities: { tools: {} } }));
      return;
    }
    response.writeHead(200, { 'content-type': 'application/json' });
    const result = message.method === 'fixture/inspect'
      ? { initializes, closed }
      : { label: message.params?.label ?? null };
    response.end(reply(result));
  });
});
server.listen(0, '127.0.0.1', () => {
  process.stdout.write(`${JSON.stringify({ port: server.address().port })}\n`);
});
