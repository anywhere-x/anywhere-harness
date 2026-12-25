import type { LiveDocument, TimelineItem } from "@anywhere-x/engine-sdk";
import {
  projectConversation, pageEntries, runEntries, type ConversationEntry, type PendingInboxRow,
  type TimelinePage, type TimelineRunResponse, type TimelineReadOrigin,
} from "./index.js";

/** A snapshot has already passed SDK revision checks. Only incremental replay needs an entry table. */
export class TimelineSync {
  private readonly entries = new Map<string, TimelineItem>();
  private readonly complete = new Map<string, number>();
  private live: LiveDocument = { rev: 0, items: {} };
  private inboxItems: readonly PendingInboxRow[] = [];
  private projected: ConversationEntry[] = [];
  rev = -1;

  constructor(private readonly publish: (entries: readonly ConversationEntry[], origin: TimelineReadOrigin) => void) {}

  setSessionState(entries: TimelineItem[], live: LiveDocument, inbox: readonly PendingInboxRow[],
    completeRunIds: ReadonlySet<string>, origin: TimelineReadOrigin): void {
    this.projected = projectConversation({ entries, live, inbox, completeRunIds }, this.projected);
    this.publish(this.projected, origin);
  }

  reproject(): void { this.publish(this.projected, { kind: "summary" }); }

  ingestPage(page: TimelinePage): void {
    this.ingest(pageEntries(page), false, { kind: "summary" });
  }

  ingestRun(run: TimelineRunResponse): void {
    this.docs({ timeline: runEntries(run) }, {
      kind: "detail", runId: run.run.entry_key, runRev: run.run.rev,
    });
  }

  /** The same merge exit, but the coverage range is passed in explicitly by the load producer. */
  docs(payload: Record<string, unknown>, origin: TimelineReadOrigin): void {
    const replace = origin.kind === "summary" && origin.replaceTimeline === true;
    if (replace) this.reset();
    if (origin.kind !== "detail" && typeof payload.rev === "number" && payload.rev > this.rev) this.rev = payload.rev;
    let coverageChanged = false;
    if (origin.kind === "detail") {
      const previous = this.complete.get(origin.runId);
      if (previous === undefined || origin.runRev > previous) {
        this.complete.set(origin.runId, origin.runRev);
        coverageChanged = true;
      }
    }
    const timeline = Array.isArray(payload.timeline) ? (payload.timeline as TimelineItem[]) : [];
    if (replace) {
      for (const item of timeline) {
        const outcome = item.payload.outcome;
        if (item.kind === "run" && typeof outcome === "string" && outcome) this.complete.set(item.entry_key, item.rev);
      }
    }
    this.ingest(timeline, coverageChanged || replace, origin);
  }

  /** The live document in full (from `onLive`): stored only, used during projection. */
  setLive(doc: LiveDocument, origin: TimelineReadOrigin = { kind: "incremental" }): void {
    this.live = doc;
    this.render(origin);
  }

  /**
   * Clear the entry table (without repainting): called after the engine rewrote history (view
   * recomputed by a rollback/fork) and before the first screen is refetched. Entries dropped by the
   * rollback never appear in any docs frame again — deletion is implicit, and a merge table that only
   * ever grows would keep them in the projection forever. After clearing, the next ingest rebuilds
   * them, store.reconcile computes removed in one pass, and the skeleton drops rows by node key.
   */
  reset(): void {
    this.projected = [];
    this.live = { rev: 0, items: {} };
    this.inboxItems = [];
    this.entries.clear();
    this.complete.clear();
    this.rev = -1;
  }

  private ingest(entries: TimelineItem[], coverageChanged: boolean, origin: TimelineReadOrigin): void {
    let changed = false;
    for (const entry of entries) {
      const current = this.entries.get(entry.entry_key);
      if (current && current.rev >= entry.rev) continue;
      this.entries.set(entry.entry_key, entry);
      changed = true;
    }
    if (changed || coverageChanged) this.render(origin);
  }

  /**
   * The inbox snapshot changed: swap it and reproject once.
   *
   * Only placeholder nodes (unread user messages) are affected; consumed messages have their row
   * deleted by the engine and disappear naturally in the next `docs` frame.
   */
  setInbox(items: ReadonlyArray<PendingInboxRow>, origin: TimelineReadOrigin = { kind: "incremental" }): void {
    this.inboxItems = items;
    this.render(origin);
  }

  private render(origin: TimelineReadOrigin): void {
    const complete = new Set<string>();
    for (const [id, rev] of this.complete) if (this.entries.get(id)?.rev === rev) complete.add(id);
    this.setSessionState([...this.entries.values()], this.live, this.inboxItems, complete, origin);
  }
}
