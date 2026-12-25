import assert from 'node:assert/strict';
import { createServer, request } from 'node:http';

const targets = process.argv.slice(2).map(address => new URL('http://' + address));
assert.equal(targets.length, 2);
for (const target of targets) {
  assert.equal(target.hostname, '127.0.0.1');
  assert.ok(Number(target.port) > 0);
}
assert.notEqual(targets[0].port, targets[1].port);

let next = 0;
const counts = {};
const server = createServer((incoming, outgoing) => {
  if (incoming.method === 'GET' && incoming.url === '/fixture/counts') {
    outgoing.writeHead(200, { 'content-type': 'application/json' });
    outgoing.end(JSON.stringify(counts));
    return;
  }
  const node = next++ % targets.length;
  const target = targets[node];
  const path = incoming.url.split('?')[0];
  const hits = counts[path] ??= [0, 0];
  hits[node]++;
  const upstream = request(target, {
    path: incoming.url,
    method: incoming.method,
    agent: false,
    headers: { ...incoming.headers, host: target.host, connection: 'close' },
  }, response => {
    const { connection, 'transfer-encoding': transferEncoding, ...headers } = response.headers;
    outgoing.writeHead(response.statusCode, headers);
    response.on('error', () => outgoing.destroy());
    response.pipe(outgoing);
  });
  incoming.on('error', () => upstream.destroy());
  outgoing.on('close', () => {
    if (!outgoing.writableFinished) upstream.destroy();
  });
  upstream.on('error', () => {
    if (!outgoing.headersSent) {
      outgoing.writeHead(502, { 'content-type': 'application/json' });
      outgoing.end('{}');
    } else {
      outgoing.destroy();
    }
  });
  incoming.pipe(upstream);
});
await new Promise((resolve, reject) => {
  server.once('error', reject);
  server.listen(0, '127.0.0.1', resolve);
});
process.stdout.write(`Proxy started: http://127.0.0.1:${server.address().port}\n`);
