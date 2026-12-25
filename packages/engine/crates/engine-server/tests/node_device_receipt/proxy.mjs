// Test-only HTTP proxy. The Rust Device behind it produces every receipt.
import { createServer, request } from 'node:http';

const [mode, address] = process.argv.slice(2);
if (!['drop', 'corrupt'].includes(mode) || !/^127\.0\.0\.1:\d{1,5}$/.test(address ?? '')) {
  throw new Error('Expected drop or corrupt and a loopback Device address');
}
const upstream = new URL(`http://${address}`);
const corruptBody = Buffer.from('{"device_id":"x","state":');

const server = createServer(async (incoming, outgoing) => {
  try {
    const chunks = [];
    let size = 0;
    for await (const chunk of incoming) {
      size += chunk.length;
      if (size > 1024 * 1024) throw new Error('Fixture request exceeded 1 MiB');
      chunks.push(chunk);
    }
    const body = Buffer.concat(chunks);
    const exec = incoming.method === 'POST' && incoming.url === '/v1/device'
      && JSON.parse(body.toString('utf8')).operation === 'exec';
    const headers = { ...incoming.headers, connection: 'close' };
    delete headers['transfer-encoding'];
    if (incoming.method === 'POST') headers['content-length'] = String(body.length);
    const origin = request(upstream, { method: incoming.method, path: incoming.url, headers }, reply => {
      reply.on('error', () => outgoing.destroy());
      if (exec) {
        // Hyper writes the response only after the Device produces the operation receipt.
        reply.resume();
        if (mode === 'drop') {
          outgoing.destroy();
          return;
        }
        outgoing.writeHead(reply.statusCode, {
          'content-type': 'application/json', 'content-length': corruptBody.length, connection: 'close',
        });
        outgoing.end(corruptBody);
        return;
      }
      outgoing.writeHead(reply.statusCode, { ...reply.headers, connection: 'close' });
      reply.pipe(outgoing);
    });
    origin.on('error', () => outgoing.destroy());
    origin.end(body);
  } catch {
    outgoing.destroy();
  }
});

server.listen(0, '127.0.0.1', () => {
  process.stdout.write(JSON.stringify({ base_url: `http://127.0.0.1:${server.address().port}` }) + '\n');
});

process.stdin.on('end', () => { server.close(); process.exit(0); });
process.stdin.resume();
