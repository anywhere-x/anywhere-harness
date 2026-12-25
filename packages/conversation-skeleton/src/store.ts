/** The single store of opaque node snapshots; fact merging and streaming interpretation are handled upstream. */
import type { Conversation, TimelineNode } from "./model.js";

export interface ConversationChange {
  appends?: string[];
  updates?: string[];
  removed?: string[];
  /** Identities in this batch that come from a history restore; not written into domain nodes or display revisions. */
  restored?: string[];
  /** This batch includes a restore operation, so updates or reorders of existing rows should also land in place. */
  restoring?: boolean;
}
export interface ConversationUpdate {
  presentation?: "restore" | "live";
}
type Listener = (conversation: Conversation, change: ConversationChange) => void;

export class ConversationStore {
  private conversation: Conversation;
  private index = new Map<string, number>();
  private listeners = new Set<Listener>();
  private pending: ConversationChange | null = null;

  constructor(key: string) { this.conversation = { key, nodes: [] }; }
  get state(): Conversation { return this.conversation; }
  subscribe(listener: Listener): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  /**
   * Full alignment (used by the projection layer): the node set and order become
   * `nodes` in a single notification.
   *
   * Every node is compared by full content: unchanged content keeps the original object
   * (`rev` untouched), changed content advances `rev`; nodes absent from `nodes` are
   * removed.
   *
   * @returns whether anything actually changed
   */
  reconcile(nodes: TimelineNode[], update: ConversationUpdate = {}): boolean {
    const appends: string[] = [];
    const updates: string[] = [];
    const next = nodes.map((item) => {
      const at = this.index.get(item.key);
      if (at === undefined) { appends.push(item.key); return item; }
      const current = this.conversation.nodes[at];
      const { rev: _currentRev, ...currentBody } = current;
      const { rev: incomingRev, ...incomingBody } = item;
      if (JSON.stringify(currentBody) === JSON.stringify(incomingBody)) return current;
      updates.push(item.key);
      return { ...item, rev: Math.max(incomingRev, current.rev + 1) };
    });
    const kept = new Set(next.map((item) => item.key));
    const removed = this.conversation.nodes.filter((item) => !kept.has(item.key)).map((item) => item.key);
    const reordered = next.some((item, at) => this.conversation.nodes[at]?.key !== item.key);
    if (!appends.length && !updates.length && !removed.length && !reordered) return false;
    this.conversation.nodes = next;
    this.reindex();
    this.mark({ appends, updates, removed, restored: update.presentation === "restore" ? appends : [], restoring: update.presentation === "restore" });
    return true;
  }

  private reindex(): void {
    this.index.clear();
    this.conversation.nodes.forEach((item, at) => this.index.set(item.key, at));
  }

  /** Wake up once per commit (several entries in the same batch are merged into one microtask). */
  private mark(change: ConversationChange): void {
    this.pending = this.pending
      ? {
          appends: [...(this.pending.appends ?? []), ...(change.appends ?? [])],
          updates: [...(this.pending.updates ?? []), ...(change.updates ?? [])],
          removed: [...(this.pending.removed ?? []), ...(change.removed ?? [])],
          restored: [...(this.pending.restored ?? []), ...(change.restored ?? [])],
          restoring: this.pending.restoring || change.restoring,
        }
      : change;
    if (this.scheduled) return;
    this.scheduled = true;
    queueMicrotask(() => {
      this.scheduled = false;
      const payload = this.pending ?? {};
      this.pending = null;
      for (const listener of this.listeners) listener(this.conversation, payload);
    });
  }

  private scheduled = false;
}
