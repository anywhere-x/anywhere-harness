// Gate the real Mock response and report what happened to the original HTTP socket.
import { createServer } from 'node:http';
import { pathToFileURL } from 'node:url';

const { startMockModel } = await import(pathToFileURL(process.argv[2]));
const completeAuth = process.argv[3];
const completeKey = process.env.CLUSTER_FIXTURE_MODEL_KEY;
if (completeAuth !== 'anonymous' && (completeAuth !== 'bearer' || !completeKey)) {
  throw new Error('fixture requires an explicit model authentication mode and a key for bearer mode');
}
const upstream = await startMockModel();
const calls = [];

function json(response, status, data) {
  const bytes = Buffer.from(JSON.stringify(data));
  response.writeHead(status, { 'content-type': 'application/json', 'content-length': bytes.length });
  response.end(bytes);
}

function splitAfterFirstTextDelta(stream) {
  const delta = stream.indexOf('event: response.output_text.delta\n');
  const end = stream.indexOf('\n\n', delta);
  const terminal = stream.indexOf('event: response.completed\n');
  if (delta === -1 || end === -1 || terminal <= end) {
    throw new Error('Mock must emit text before its terminal event');
  }
  return [stream.slice(0, end + 2), stream.slice(end + 2)];
}

function backgroundReply(call, response, turn) {
  const completed = { type: 'response.completed', response: { status: 'completed' } };
  const item = turn === 0 ? {
    type: 'response.output_item.done', output_index: 0,
    item: {
      type: 'function_call', call_id: 'cluster-http-bash', name: 'Bash',
      arguments: JSON.stringify({
        intent: 'Wait for the isolated Device fixture', timeout_ms: 1000,
        command: 'printf "%s" "$$" > started; ' +
          'i=0; while [ ! -f release ] && [ "$i" -lt 1200 ]; do /bin/sleep .05; i=$((i+1)); done; ' +
          'test -f release || exit 15; printf cluster-device-result; printf "%s" "$$" > finished',
      }),
    },
  } : {
    type: 'response.output_text.delta', delta: turn === 1 ? 'Process is registered' : 'Process outcome received',
  };
  const send = () => {
    call.state = 'released';
    response.writeHead(200, { 'content-type': 'text/event-stream' });
    response.end(`data: ${JSON.stringify(item)}\n\ndata: ${JSON.stringify(completed)}\n\n`);
  };
  if (turn === 2) send();
  else {
    call.state = 'held';
    call.release = send;
  }
}

async function handle(request, response) {
  if (request.method === 'GET' && request.url === '/fixture/calls') {
    json(response, 200, calls.map(({ name, state, followUp }) => ({ name, state, followUp: Boolean(followUp) })));
    return;
  }
  const control = request.url.match(/^\/fixture\/(delta|release)\/(\d+)$/);
  if (request.method === 'POST' && control) {
    const [, action, index] = control;
    const call = calls[Number(index)];
    const advance = call?.[action];
    if (!advance) return json(response, 409, {});
    call[action] = undefined;
    advance();
    return json(response, 200, {});
  }
  if (request.method !== 'POST' || request.url !== '/v1/responses') {
    return json(response, 404, {});
  }

  const chunks = [];
  let size = 0;
  for await (const chunk of request) {
    size += chunk.length;
    if (size > 64 * 1024) throw new Error('fixture input too large');
    chunks.push(chunk);
  }
  const body = Buffer.concat(chunks);
  const name = JSON.parse(body).model;
  if (!['complete', 'stop', 'crash', 'quick', 'shutdown', 'background-device', 'dispatch-mark', 'wait-inbox'].includes(name)) {
    throw new Error('unexpected model');
  }
  const call = { name, state: 'forwarding' };
  calls.push(call);
  response.once('close', () => {
    if (!response.writableFinished && call.state !== 'failed') call.state = 'cancelled';
    call.delta = undefined;
    call.release = undefined;
  });
  try {
    const completeAuthorization = completeAuth === 'bearer' ? `Bearer ${completeKey}` : undefined;
    if (name === 'complete' && request.headers.authorization !== completeAuthorization) {
      throw new Error('complete model authentication did not match the fixture mode');
    }
    if (name === 'dispatch-mark' || name === 'wait-inbox') {
      const asked = JSON.parse(body);
      const prior = JSON.stringify(asked.input ?? asked);
      const followUp = prior.includes('function_call_output') || prior.includes('"type":"tool"')
        || prior.includes('tool_call_id');
      call.followUp = followUp;
      const item = followUp
        ? { type: 'response.output_text.delta', delta: 'continued' }
        : name === 'wait-inbox'
          ? {
              type: 'response.output_item.done', output_index: 0,
              item: {
                type: 'function_call', call_id: 'wait-1', name: 'WaitMailbox',
                arguments: JSON.stringify({ wait_for: 'the next message', timeout_ms: 60000 }),
              },
            }
          : {
              type: 'response.output_item.done', output_index: 0,
              item: {
                type: 'function_call', call_id: 'mark-1', name: 'Bash',
                arguments: JSON.stringify({
                  intent: 'record that the external command ran',
                  command: 'printf x >> ran-marker',
                  timeout_ms: 5000,
                }),
              },
            };
      const completed = { type: 'response.completed', response: { status: 'completed' } };
      call.state = 'held';
      call.release = () => {
        call.state = 'released';
        response.writeHead(200, { 'content-type': 'text/event-stream' });
        response.end(`data: ${JSON.stringify(item)}\n\ndata: ${JSON.stringify(completed)}\n\n`);
      };
      return;
    }
    if (name === 'background-device') {
      const turn = calls.filter(call => call.name === name).length - 1;
      if (turn > 2) throw new Error('unexpected background Device model turn');
      backgroundReply(call, response, turn);
      return;
    }
    const result = await fetch(`${upstream.baseUrl}/responses`, {
      method: 'POST',
      body,
      headers: { 'content-type': 'application/json', 'x-mock-scenario': request.headers['x-mock-scenario'] },
      signal: AbortSignal.timeout(5000),
    });
    const stream = await result.text();
    if (!result.ok) throw new Error('Mock rejected fixture request');
    if (response.destroyed) return;
    const start = () => response.writeHead(result.status, { 'content-type': result.headers.get('content-type') });
    const finish = (tail) => {
      call.state = 'released';
      response.end(tail);
    };
    if (name === 'quick') {
      start();
      finish(stream);
      return;
    }
    call.state = 'held';
    if (name === 'crash' || name === 'shutdown') {
      call.release = () => {
        start();
        finish(stream);
      };
    } else {
      // The test opens a remote SSE subscriber before sending the first text delta.
      // Hold the remaining upstream bytes and leave the original socket open.
      const [prefix, tail] = splitAfterFirstTextDelta(stream);
      call.delta = () => {
        start();
        response.write(prefix);
        call.state = 'delta_held';
        if (name === 'complete') call.release = () => finish(tail);
      };
    }
  } catch {
    if (response.destroyed) return;
    call.state = 'failed';
    json(response, 502, {});
  }
}

const server = createServer((request, response) => {
  handle(request, response).catch(() => response.destroy());
});
await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
process.stdout.write(`Mock started: http://127.0.0.1:${server.address().port}\n`);
