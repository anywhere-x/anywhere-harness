import { ProtocolError, TransportError } from "./errors.js";
import {
  applyObservationFrame, applyObservationOpening, emptyObservation, observationCursor,
  type ObservationFrame, type ObservationOpening, type ObservationState,
} from "./observation.js";
import { sessionObservationCloseReason, type SessionObservationCloseReason, type SseConnection } from "./stream.js";

const MAX_RECONNECTS = 3;
const INITIAL_DELAY_MS = 250;
const HEALTHY_CONNECTION_MS = 10_000;

interface SessionObservationSource {
  readOpening(): Promise<ObservationOpening>;
  connect(cursor: string): Promise<SseConnection<ObservationFrame>>;
  onPreviewSnapshot?(): void;
}

export class SessionObservationClosedError extends Error {
  readonly retryable = false;

  constructor(readonly reason: Exclude<SessionObservationCloseReason, "stream_unavailable">) {
    super(`session observation closed: ${reason}`);
    this.name = "SessionObservationClosedError";
  }
}

/** Apply frames in delivery order. Notify onReconnect when scheduling another attempt. */
export async function* observeSession(
  source: SessionObservationSource,
  sessionId: string,
  signal?: AbortSignal,
  onReady?: () => void,
  onReconnect?: () => void,
): AsyncGenerator<ObservationState, void> {
  let state = emptyObservation(sessionId);
  let reconnects = 0;
  while (!signal?.aborted) {
    let connection: SseConnection<ObservationFrame> | undefined;
    let interruption = new TransportError("session observation disconnected", undefined, "safe");
    let reset = false;
    let readyAt: number | undefined;
    try {
      if (!state.snapshot) {
        const opening = await source.readOpening();
        if (signal?.aborted) return;
        const result = applyObservationOpening(state, opening);
        if (!result.applied) throw new ProtocolError("invalid session observation opening");
        state = result.state;
        yield state;
        if (signal?.aborted) return;
      }
      const cursor = observationCursor(state);
      if (cursor === undefined) throw new ProtocolError("session observation has no cursor");
      connection = await source.connect(cursor);
      if (signal?.aborted) return;
      for await (const frame of connection.events) {
        if (signal?.aborted) return;
        if (frame.event === "closed") {
          const reason = sessionObservationCloseReason(frame.data);
          if (reason === undefined) throw new ProtocolError("invalid session SSE close reason");
          if (reason !== "stream_unavailable") throw new SessionObservationClosedError(reason);
          interruption = new TransportError("session observation temporarily unavailable", undefined, "safe");
          break;
        }
        // A new connection opens a fresh preview document. Its revisions may
        // come from a different instance of the ephemeral store.
        const baseline = frame.event === "live_snapshot" && readyAt === undefined
          ? { ...state, preview: { rev: 0, items: {} } }
          : state;
        const result = applyObservationFrame(baseline, frame);
        if (result.reason === "superseded" || result.reason === "duplicate_event") continue;
        if (result.reason === "preview_gap") {
          interruption = new TransportError("session observation preview needs a fresh snapshot", undefined, "safe");
          break;
        }
        if (!result.applied) throw new ProtocolError(`invalid session observation frame: ${frame.event}`);

        if (frame.event === "reset") {
          state = result.state;
          reset = true;
          // Release the obsolete connection before exposing the reset to the caller.
          await connection.close();
          yield state;
          break;
        }
        if (frame.event === "live_snapshot" && readyAt === undefined) {
          readyAt = performance.now();
          onReady?.();
        }
        if (frame.event === "live_snapshot") source.onPreviewSnapshot?.();
        if (signal?.aborted) return;
        yield result.state;
        if (signal?.aborted) return;
        if (frame.event === "update") {
          connection.acknowledge(frame);
          if (state.cursor !== result.state.cursor) reconnects = 0;
        }
        state = result.state;
      }
    } catch (error) {
      if (signal?.aborted) return;
      if (!(error instanceof TransportError)) throw error;
      interruption = error;
    } finally {
      await connection?.close();
    }
    if (signal?.aborted) return;
    if (readyAt !== undefined && performance.now() - readyAt >= HEALTHY_CONNECTION_MS) reconnects = 0;
    if (reconnects >= MAX_RECONNECTS) throw interruption;
    const attempts = reconnects++;
    onReconnect?.();
    if (!reset || attempts !== 0) await retryDelay(INITIAL_DELAY_MS * 2 ** attempts, signal);
  }
}

function retryDelay(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.resolve();
  return new Promise(resolve => {
    const finish = () => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", finish);
      resolve();
    };
    const timer = setTimeout(finish, ms);
    signal?.addEventListener("abort", finish, { once: true });
  });
}
