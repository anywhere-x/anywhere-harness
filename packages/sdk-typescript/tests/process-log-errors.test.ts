/* @proves DO-13 SV-03 DI-04 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { connectProcessLog } from '../dist/stream.js';

for (const callId of ['old-call', undefined]) {
  test(`process-log startup call is forwarded as a separate optional field: ${callId}`, async () => {
    let body: unknown;
    const http = { url: () => 'https://fixture.invalid/process-log', authHeaders: {},
      fetchFn: async (_url: unknown, init: RequestInit) => {
        body = JSON.parse(String(init.body));
        return new Response('event: end\ndata: {"reason":"exited"}\n\n',
          { headers: { 'Content-Type': 'text/event-stream' } });
      },
    };
    const connection = await connectProcessLog(http as never, 's', 'a', 'same-pid', 9, { callId });
    await connection.close();
    assert.deepEqual(body, { session_id: 's', agent_id: 'a', process_id: 'same-pid', offset: 9,
      ...(callId === undefined ? {} : { call_id: callId }) });
  });
}

for (const code of ['UNAUTHORIZED', 'FORBIDDEN']) {
  test(`process-log ${code} error frame is explicit, never silently ignored or fabricated as end`, async () => {
    const http = { url: () => 'https://fixture.invalid/process-log', authHeaders: {},
      fetchFn: async () => new Response(`event: error\ndata: ${JSON.stringify({ code })}\n\n`,
        { headers: { 'Content-Type': 'text/event-stream' } }),
    };
    const connection = await connectProcessLog(http as never, 'fixture-session', 'fixture-agent', 'fixture-process');
    const received = [];
    try { for await (const event of connection.events) received.push(event); }
    finally { await connection.close(); }
    assert.deepEqual(received, [{ type: 'error', code }]);
  });
}
