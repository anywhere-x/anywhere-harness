import type { LiveDocument, TimelineItem } from "@anywhere-x/engine-sdk";
import { projectConversation, type ConversationEntry, type PendingInboxRow, type TimelineReadOrigin } from "./index.js";

/**
 * Projects committed timeline entries, the live document and the inbox into conversation entries.
 *
 * Every producer hands the complete state in through `setSessionState` (the observation path and
 * the history loader both do); this class keeps only the previous projection so unchanged state is
 * not repainted. Revisions are owned by the SDK observation path, so there is no incremental
 * entry table here.
 */
export class TimelineSync {
  private live: LiveDocument = { rev: 0, items: {} };
  private inboxItems: readonly PendingInboxRow[] = [];
  private projected: ConversationEntry[] = [];
  rev = -1;

  constructor(private readonly publish: (entries: readonly ConversationEntry[], origin: TimelineReadOrigin) => void) {}

  setSessionState(entries: TimelineItem[], live: LiveDocument, inbox: readonly PendingInboxRow[],
    completeRunIds: ReadonlySet<string>, origin: TimelineReadOrigin): void {
    this.live = live;
    this.inboxItems = inbox;
    this.projected = projectConversation({ entries, live, inbox, completeRunIds }, this.projected);
    this.publish(this.projected, origin);
  }

  reproject(): void { this.publish(this.projected, { kind: "summary" }); }

  /**
   * Clear the projection (without repainting): called after the engine rewrote history (view
   * recomputed by a rollback/fork) and before the first screen is refetched. Entries dropped by the
   * rollback never appear in any frame again — deletion is implicit, and a projection that only
   * ever grew would keep them forever. After clearing, the next setSessionState rebuilds the
   * projection, store.reconcile computes removed in one pass, and the skeleton drops rows by node key.
   */
  reset(): void {
    this.projected = [];
    this.live = { rev: 0, items: {} };
    this.inboxItems = [];
    this.rev = -1;
  }
}
