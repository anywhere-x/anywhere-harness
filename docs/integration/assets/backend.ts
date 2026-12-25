// Node ESM。仅在产品后端导入；这些参数来自受信任的连接、密钥库和授权结果，不是 req.body。
import { once } from 'node:events';
import type { ServerResponse } from 'node:http';
import { AnywhereClient, jwtAuth, probeProductIdentity, ProtocolError, sealValue, TransportError } from '@anywhere-x/engine-sdk';

export async function connectProduct(baseUrl: string, productId: string, privateKeyPem: string) {
  const { identity } = await probeProductIdentity({ baseUrl, productId, privateKeyPem });
  return new AnywhereClient({
    baseUrl,
    auth: jwtAuth(privateKeyPem, productId, {
      productAuthVersion: identity.product_auth_version,
      productKeyVersion: identity.product_key_version,
    }),
  });
}

// 调用前保存输入意图及 requestId；首次提交，纯文本对话。tools 省略即该角色的内置全集。
export async function sendFirst(client: AnywhereClient, sessionId: string, requestId: string,
  text: string, model: { id: string; name: string; baseUrl: string; apiKey: string }) {
  const key = await client.transportKey();
  return client.submitSessionInput({
    session_id: sessionId, request_id: requestId, input: { kind: 'message', text },
    config: {
      agent: { model_policy: { model_id: model.id } },
      models: [{ id: model.id, name: model.name, provider: 'openai-responses',
        base_url: model.baseUrl, api_key: sealValue(model.apiKey, key.public_key_pem) }],
      permission: { preset: 'readonly' },
    },
  });
}

// 最小产品使用引擎会话编号。路由逐次校验用户、会话、代理与连接后才构造 Target。
type Target = { client: AnywhereClient; sessionId: string; agentId: string };
type Read = { kind: 'opening' } | { kind: 'history'; before: string } | { kind: 'detail'; runId: string };

export function readTimeline({ client, sessionId, agentId }: Target, read: Read, signal: AbortSignal) {
  const target = { agent_id: agentId, signal };
  switch (read.kind) {
    case 'opening': return client.readSessionTimeline(sessionId, { ...target, limit: 20, expand_recent: 1 });
    case 'history': return client.readSessionTimeline(sessionId, { ...target, limit: 20, before: read.before });
    case 'detail': return client.readSessionTimeline(sessionId, { ...target, run_id: read.runId });
  }
}

// revoked 由产品授权层触发。上游尚未打开时的异常交给路由映射成脱敏 HTTP 错误。
export async function relayUpdates({ client, sessionId, agentId }: Target, cursor: string,
  res: ServerResponse, revoked: AbortSignal) {
  const disconnected = new AbortController();
  const stop = () => disconnected.abort();
  res.once('close', stop);
  const signal = AbortSignal.any([disconnected.signal, revoked]);
  let stream: Awaited<ReturnType<AnywhereClient['streamSessionUpdates']>> | undefined;
  try {
    if (res.destroyed || res.writableEnded) return;
    signal.throwIfAborted();
    stream = await client.streamSessionUpdates(sessionId, cursor, { agent_id: agentId, signal });
    signal.throwIfAborted();
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store, no-transform',
      'X-Accel-Buffering': 'no' });
    res.flushHeaders();
    for await (const frame of stream.events) {
      if (signal.aborted || res.destroyed || res.writableEnded) break;
      const id = frame.event === 'update' ? frame.id : undefined;
      if (frame.event === 'update' && (!id || /[\r\n\0]/.test(id))) throw new ProtocolError('Invalid cursor');
      const chunk = `event: ${frame.event}\n${id ? `id: ${id}\n` : ''}data: ${JSON.stringify(frame.data)}\n\n`;
      if (!res.write(chunk)) await once(res, 'drain', { signal });
      if (signal.aborted || res.destroyed || res.writableEnded) break;
      stream.acknowledge(frame);
      if (frame.event === 'closed') break;
    }
  } catch (error) {
    if (!signal.aborted) {
      if (!res.headersSent) throw error;
      // 开流后不写 JSON 错误页，也不把协议错误误报成可重试的传输中断。
      if (error instanceof ProtocolError || error instanceof TransportError) {
        const reason = error instanceof ProtocolError ? 'protocol_error' : 'stream_unavailable';
        if (!res.destroyed && !res.writableEnded) res.end(`event: closed\ndata: ${JSON.stringify({ reason })}\n\n`);
      } else throw error;
    }
  } finally {
    res.off('close', stop);
    if (!res.destroyed && !res.writableEnded) {
      if (revoked.aborted) {
        if (!res.headersSent) res.writeHead(403).end();
        else res.end('event: closed\ndata: {"reason":"access_revoked"}\n\n');
      } else if (res.headersSent) res.end();
    }
    await stream?.close();
  }
}
