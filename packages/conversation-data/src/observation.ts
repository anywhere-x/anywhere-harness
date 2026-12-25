import {
  applyObservationFrame,
  applyObservationHistoryPage,
  emptyObservation,
  observationHistoryRequest,
  observationPreviews,
  type LiveDocument, type LiveItem, type ObservationRunDetail, type ObservationHistoryReset,
  type ObservationHistoryPage,
  type ObservationItem,
  type ObservationState,
} from "@anywhere-x/engine-sdk/browser";

import type { TimelineReadOrigin } from "./index.js";

export interface ObservationSource {
  states: AsyncIterable<ObservationState>;
  readOlder(before: string): Promise<ObservationHistoryPage | ObservationHistoryReset>;
  readRun(runId: string): Promise<ObservationRunDetail>;
}

export interface ObservationCallbacks {
  onHistoryReset?(): void;
  onState(
    state: ObservationState, completeRunIds: ReadonlySet<string>, historyStartSeq: number | null, origin: TimelineReadOrigin,
  ): void;
  onFailure(failure: unknown, source: "stream" | "history" | "run"): void;
}

type ReadResult = "loaded" | "failed" | "cancelled";

function terminalRun(item: ObservationItem | undefined, runId: string): item is ObservationItem {
  return item?.kind === "run" && item.run_id === runId
    && (item.outcome === "completed" || item.outcome === "failed" || item.outcome === "interrupted");
}

export class InvalidObservationError extends Error {
  constructor(readonly scope: "target" | "detail") { super("Mismatched observation " + scope); }
}

/** The host binds a single authorized transport. Never open a second subscription here. */
export function startSessionObservation(
  target: { sessionId: string; agentId?: string },
  source: (signal: AbortSignal, onPreviewSnapshot: () => void) => ObservationSource,
  options: ObservationCallbacks,
) {
  const { sessionId } = target;
  const abort = new AbortController();
  let previewSnapshot = false;
  const transport = source(abort.signal, () => { previewSnapshot = true; });
  let state = emptyObservation(sessionId);
  let streamedItems = state.items;
  let pages: ObservationHistoryPage[] = [];
  let historyStartSeq: number | null = null;
  let pending: Promise<ReadResult> | undefined;
  const runDetails = new Map<string, { rev: number; items: readonly ObservationItem[] }>();
  const pendingRuns = new Map<string, Promise<ReadResult>>();

  function clearReads(): void {
    pages = [];
    historyStartSeq = null;
    pending = undefined;
    runDetails.clear();
    pendingRuns.clear();
  }

  function close(): void {
    if (abort.signal.aborted) return;
    abort.abort();
    clearReads();
    state = emptyObservation(sessionId);
    streamedItems = state.items;
  }

  function recordHistoryCoverage(items: Iterable<ObservationItem>): void {
    for (const { seq } of items) {
      if (seq === undefined || !Number.isSafeInteger(seq) || seq <= 0) continue;
      historyStartSeq = historyStartSeq === null ? seq : Math.min(historyStartSeq, seq);
    }
  }

  function publish(next: ObservationState, origin: TimelineReadOrigin): void {
    state = next;
    const completeRuns = new Set<string>();
    for (const [runId, rev] of state.openingRunRevisions ?? []) {
      if (state.items.get(runId)?.rev === rev) completeRuns.add(runId);
    }
    for (const [runId, detail] of runDetails) {
      if (state.items.get(runId)?.rev === detail.rev) completeRuns.add(runId);
    }
    options.onState(state, completeRuns, historyStartSeq, origin);
  }

  function mergeRunDetails(current: ObservationState): ObservationState {
    const items: ObservationItem[] = [];
    for (const [runId, detail] of runDetails) {
      if (current.items.get(runId)?.rev === detail.rev) items.push(...detail.items);
    }
    // Reuse the committed-item reducer. This read carries no observation cursor.
    return items.length > 0
      ? applyObservationFrame(current, { event: "update", data: { upsert_items: items } }).state
      : current;
  }

  const done = (async () => {
    try {
      for await (const incoming of transport.states) {
        if (abort.signal.aborted) break;
        const selected = incoming.snapshot?.agent_id ?? incoming.snapshot?.main_agent_id;
        if (incoming.sessionId !== sessionId || (incoming.snapshot && target.agentId && selected !== target.agentId)) {
          throw new InvalidObservationError("target");
        }
        const newEpoch = incoming.epoch !== state.epoch;
        const origin: TimelineReadOrigin = { kind: newEpoch || previewSnapshot ? "summary" : "incremental" };
        previewSnapshot = false;
        if (newEpoch) clearReads();
        if ((newEpoch || !state.snapshot) && incoming.snapshot) recordHistoryCoverage(incoming.items.values());
        let merged = incoming;
        if (pages.length > 0 || runDetails.size > 0) {
          // Preview and snapshot-only frames share the committed item map. Keep the
          // merged reads for those frames and replay them only after a committed item changes.
          merged = streamedItems === incoming.items
            ? { ...incoming, items: state.items, replaced: state.replaced, before: state.before }
            : mergeRunDetails(pages.reduce((current, page) =>
              applyObservationHistoryPage(current, page, incoming.epoch).state, incoming));
        }
        streamedItems = incoming.items;
        publish(merged, origin);
      }
    } catch (error) {
      if (!abort.signal.aborted) options.onFailure(error, "stream");
    } finally {
      close();
    }
  })();

  function loadOlder(): Promise<ReadResult> {
    if (pending) return pending;
    const request = observationHistoryRequest(state);
    if (abort.signal.aborted || !request) return Promise.resolve("cancelled");

    const current = () => !abort.signal.aborted && request.epoch === state.epoch;
    const read = transport.readOlder(request.before).then((page): ReadResult => {
      if (!current()) return "cancelled";
      if ("reset" in page) {
        options.onHistoryReset?.();
        return "cancelled";
      }
      const result = applyObservationHistoryPage(state, page, request.epoch);
      if (!result.applied) return "cancelled";
      pages.push(page);
      recordHistoryCoverage(page.items);
      publish(result.state, { kind: "summary" });
      return "loaded";
    }, (error: unknown): ReadResult => {
      if (!current()) return "cancelled";
      options.onFailure(error, "history");
      return "failed";
    }).finally(() => {
      if (pending === read) pending = undefined;
    });
    pending = read;
    return read;
  }

  function loadRun(runId: string): Promise<ReadResult> {
    const inFlight = pendingRuns.get(runId);
    if (inFlight) return inFlight;
    const run = state.items.get(runId);
    const agentId = state.snapshot?.agent_id ?? state.snapshot?.main_agent_id;
    if (abort.signal.aborted || !agentId || !terminalRun(run, runId)) return Promise.resolve("cancelled");
    if (state.openingRunRevisions?.get(runId) === run.rev || runDetails.get(runId)?.rev === run.rev) {
      return Promise.resolve("loaded");
    }

    const epoch = state.epoch;
    const current = () => !abort.signal.aborted && state.epoch === epoch && state.items.get(runId)?.rev === run.rev;
    const read = transport.readRun(runId).then(({ run: returnedRun, items }): ReadResult => {
      if (!current()) return "cancelled";
      if (returnedRun.item_id !== runId || returnedRun.agent_id !== agentId || !terminalRun(returnedRun, runId)) {
        throw new InvalidObservationError("detail");
      }
      if (returnedRun.rev !== run.rev) return "cancelled";
      if (items.some(item => item.kind === "run" || item.item_id === runId)) throw new InvalidObservationError("detail");
      const result = applyObservationFrame(state, { event: "update", data: { upsert_items: items } });
      if (!result.applied) throw new InvalidObservationError("detail");
      runDetails.set(runId, { rev: run.rev, items });
      publish(result.state, { kind: "detail", runId, runRev: run.rev });
      return "loaded";
    }).catch((error: unknown): ReadResult => {
      if (!current()) return "cancelled";
      options.onFailure(error, "run");
      return "failed";
    }).finally(() => {
      if (pendingRuns.get(runId) === read) pendingRuns.delete(runId);
    });
    pendingRuns.set(runId, read);
    return read;
  }

  return { close, done, loadOlder, loadRun };
}

/** renderRevision is the renderer's repaint counter and stays independent of committed revisions. */
export function projectSessionLive(state: ObservationState, agentId: string, renderRevision: number): LiveDocument {
  const items: Record<string, LiveItem> = Object.create(null);
  for (const item of observationPreviews(state)) {
    const { item_id, agent_id, kind, ...fields } = item;
    const runId = fields.run_id;
    if (agent_id !== agentId || typeof kind !== "string" || typeof runId !== "string" || !runId
      || !Number.isSafeInteger(fields.step) || !Number.isFinite(fields.started_at)) continue;
    // The durable Run outcome can arrive before the separate preview removal.
    const run = state.items.get(runId);
    if (run?.kind === "run" && typeof run.outcome === "string" && run.outcome) continue;
    items[item_id] = { ...fields, kind: kind === "assistant_text" ? "text" : kind, key: item_id } as LiveItem;
  }
  return { rev: renderRevision, items };
}
