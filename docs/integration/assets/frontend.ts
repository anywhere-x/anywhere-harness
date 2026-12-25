// 浏览器 ESM，使用支持 CSS 导入的构建器。产品认证由同源的 productFetch 提供。
import {
  connectSessionUpdates, observeSession, openingShape, pageShape, historyResetShape,
  runDetailShape, TransportError, type InboxItem,
} from '@anywhere-x/engine-sdk/browser';
import { projectInboxItem, sessionTimelineEntries, TimelineSync } from '@anywhere-x/conversation-data';
import { startSessionObservation, projectSessionLive, type ObservationCallbacks } from '@anywhere-x/conversation-data/observation';
import { ConversationStore, ConversationView } from '@anywhere-x/conversation-skeleton';
import { classic } from '@anywhere-x/conversation-skeleton/classic';
import '@anywhere-x/conversation-skeleton/classic.css';

const readPath = '/api/sessions/timeline/read';
const streamPath = '/api/sessions/updates/subscribe';

export class RelayError extends Error {
  readonly status: number;
  constructor(status: number) { super(`Session relay: HTTP ${status}`); this.status = status; }
}

// 撤权、其他明确拒绝不是网络断线。不要把错误正文当成会话内容展示。
async function reject(response: Response): Promise<never> {
  throw new RelayError(response.status);
}

function inboxRow(row: Record<string, unknown>): row is Record<string, unknown> & InboxItem {
  return Number.isSafeInteger(row.arrival) && typeof row.kind === 'string'
    && typeof row.title === 'string' && typeof row.content === 'string';
}

export function mountChat(parent: HTMLElement, sessionId: string, agentId: string,
  productFetch: typeof fetch, onFailure: ObservationCallbacks['onFailure'], onHistoryReset: () => void) {
  const store = new ConversationStore(JSON.stringify([sessionId, agentId]));
  let complete: ReadonlySet<string> = new Set();
  let renderRevision = 0;
  const sync = new TimelineSync((entries, origin) => {
    store.reconcile(classic.project(entries), {
      presentation: origin.kind === 'incremental' ? 'live' : 'restore',
    });
  });
  const view = new ConversationView({
    store,
    runNeedsDetail: id => !complete.has(id),
    host: {
      showRunBoundaries: classic.showRunBoundaries,
      entryMotion: classic.entryMotion,
      onExpandRun(id) { void observer.loadRun(id); },
      renderRun(run, el, part) {
        el.textContent = part === 'end' ? '本轮结束' : run.terminal ? '展开 / 收起本轮' : '执行中';
      },
      renderFoldHead({ items, expanded }, el) {
        el.textContent = `${expanded ? '收起' : '展开'} ${items.length} 项`;
      },
      renderItem(node, el) {
        // 纯文本演示。实际产品在这里挂载卡片，并返回卸载函数。
        el.textContent = typeof node.text === 'string' ? node.text : `[${node.kind}]`;
      },
    },
  });
  const unmount = view.mount(parent);
  const observer = startSessionObservation({ sessionId, agentId }, (signal, onPreviewSnapshot) => {
    async function read(extra: Record<string, string> = {}): Promise<unknown> {
      let response: Response;
      try {
        response = await productFetch(readPath, {
          method: 'POST', signal, headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ session_id: sessionId, agent_id: agentId, ...extra }),
        });
      } catch (cause) {
        if (signal.aborted) throw cause;
        throw new TransportError('Timeline read failed', cause, 'safe');
      }
      if (!response.ok) return reject(response);
      return response.json();
    }
    return {
      states: observeSession({
        onPreviewSnapshot,
        async readOpening() {
          const page = await read();
          if (!openingShape(page) || page.snapshot.session_id !== sessionId ||
              (page.snapshot.agent_id ?? page.snapshot.main_agent_id) !== agentId) throw new Error('Invalid opening');
          return page;
        },
        connect: cursor => connectSessionUpdates({
          url: path => path, authHeaders: {}, fetchFn: (url, init) => productFetch(url, init), parse: reject,
        }, streamPath, sessionId, cursor, signal, agentId),
      }, sessionId, signal),
      async readOlder(before) {
        const page = await read({ before });
        if (historyResetShape(page)) return page;
        if (!pageShape(page) || 'snapshot' in page || 'observation_cursor' in page) throw new Error('Invalid page');
        return page;
      },
      async readRun(runId) {
        const detail = await read({ run_id: runId });
        if (!runDetailShape(detail, runId)) throw new Error('Invalid detail');
        return detail;
      },
    };
  }, {
    onHistoryReset, onFailure,
    onState(state, completeRunIds, _historyStartSeq, origin) {
      complete = completeRunIds;
      if (!state.snapshot) { sync.reset(); store.reconcile([]); return; }
      sync.setSessionState(sessionTimelineEntries(state.items.values()),
        projectSessionLive(state, agentId, ++renderRevision),
        state.snapshot.queued_inputs.filter(inboxRow).map(projectInboxItem), completeRunIds, origin);
    },
  });
  let closed = false;
  return {
    loadOlder: observer.loadOlder, loadRun: observer.loadRun, done: observer.done,
    close() {
      if (closed) return;
      closed = true;
      observer.close();
      unmount();
    },
  };
}
