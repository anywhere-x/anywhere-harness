/**
 * EntryRegistry: **entry lifecycle is managed here and nowhere else**.
 *
 * An entry's full lifecycle inside the skeleton has four stages, and no other place may add or remove
 * on its own:
 *
 *   create createHost → render render (the host may return a disposer)
 *        → update update (same key: refresh in place when the data changes, the node is not rebuilt)
 *        → destroy destroy (**the disposer must be called**: framework instances, subscriptions, and
 *          timers are all released here)
 *
 * Three things done deliberately right:
 * 1. **One instance per key**: when the same thing is updated many times (a model answer from partial to
 *    complete, a tool card from dispatch to result) the same host node is always reused — framework
 *    instances are never destroyed and rebuilt repeatedly, so scroll position, expanded state, and input
 *    focus are never lost.
 * 2. **Collapsing = suspending, not destroying**: collapsing an exploration group stops rendering (saving
 *    CPU) while nodes and instances are kept; expanding does one full pass to catch up. Only really leaving
 *    the list destroys them.
 * 3. **Destruction is a contract, not a convention**: the host renderer returns a disposer and the skeleton
 *    always calls it on removal — mounting a Vue component means `render(null, host)`, mounting a Web
 *    Component means `el.remove()` plus cleanup.
 *
 * This class knows no DOM (generic N + `NodeOps`): in the browser N=HTMLElement, in tests N can be a fake
 * node with logging, so "how many were created, how often updated, how many destroyed" can be asserted.
 */

/** The operation set on host nodes (DOM dependency reduced to three actions, easy to replace and test). */
export interface NodeOps<N> {
  /** Create the host node of this entry. */
  createHost(key: string): N;
  /** Lay child nodes out under a parent in the given order (reusing nodes, only adjusting positions). */
  place(parent: N, children: N[]): void;
  /** Detach the host node from its parent (not instance destruction; the registry does that). */
  detach(parent: N, node: N): void;
  /**
   * Move a node under another parent (**without destroying its instance**).
   *
   * Used for "cross-slot migration": when thinking merges from a standalone block into a fold group, a
   * destroy-and-rebuild would make it flash.
   */
  move?(from: N, to: N, node: N): void;
}

/** Host renderer: paints one data item into a host node; a returned disposer is destroyed automatically. */
export type EntryRender<E, N> = (entry: E, host: N) => void | (() => void);

interface Mounted<E, N> {
  key: string;
  host: N;
  render: EntryRender<E, N>;
  dispose?: () => void;
  /** Data revision used for the last render (the same revision is not rendered again). */
  stamp: string;
}

export interface EntryRegistryOptions<E, N> {
  parent: N;
  ops: NodeOps<N>;
  /** Renderers may dispatch by entry kind (one component per kind). */
  render: EntryRender<E, N>;
  /** Data revision stamp (the lightest option short of JSON: the caller supplies key@rev). */
  stampOf?: (entry: E) => string;
  /** Observation hook fired when an entry is destroyed (for tests). */
  onDispose?: (key: string) => void;
  /**
   * Enter/leave durations (ms). When provided, state markers drive the animation:
   *   - create: `data-hv-state="entering"` → `idle` on the next frame (the host plays the enter animation
   *     from that);
   *   - removal: `data-hv-state="leaving"` → wait `exitMs` → **then call the disposer and detach the node**
   *     (CSS cannot hold back node removal, so the delay is the skeleton's responsibility).
   */
  motion?: { enterMs?: number; exitMs?: number };
  /** In a shared pool, the session decides entry animation by the origin of the addition; manually expanding history does not replay it. */
  shouldAnimateEntry?: (key: string) => boolean;
  /** Timer (injectable for tests; defaults to the global setTimeout). */
  scheduler?: { set: (fn: () => void, ms: number) => unknown; clear: (handle: unknown) => void };
}

export class EntryRegistry<E extends { key: string; rev?: number }, N> {
  private readonly mounted = new Map<string, Mounted<E, N>>();
  private order: string[] = [];
  private disposed = false;

  constructor(private readonly options: EntryRegistryOptions<E, N>) {}

  /**
   * Get an entry's host node (create and render it when missing).
   *
   * Difference from `sync`: `sync` is "here is a whole batch, align it as a list"; `ensure` is "I want this
   * one, give me its node" — used so that **out-of-block rows and fold groups share one node pool**, which
   * makes an entry moving from outside a block into a group the same instance, neither destroyed nor rebuilt.
   */
  ensure(entry: E): N {
    const key = entry.key;
    let item = this.mounted.get(key);
    if (!item) {
      const host = this.options.ops.createHost(key);
      item = { key, host, render: this.options.render, stamp: this.stampOf(entry) };
      this.mounted.set(key, item);
      this.rerender(item, entry);
      return host;
    }
    const stamp = this.stampOf(entry);
    if (item.stamp !== stamp) {
      item.stamp = stamp;
      this.rerender(item, entry);
    }
    return item.host;
  }

  /** Attach an entry's host node to the given container (the node moves, the instance is not rebuilt). */
  attach(key: string, parent: N): boolean {
    const item = this.mounted.get(key);
    if (!item) return false;
    const host = item.host as unknown as { parentNode?: unknown };
    if (host.parentNode === (parent as unknown)) return true;
    if (this.options.ops.move) {
      // Move it directly (node identity preserved; the browser detaches it from the old parent automatically)
      this.options.ops.move(parent, parent, item.host);
    }
    this.order = this.order.includes(key) ? this.order : [...this.order, key];
    return true;
  }

  /** The already mounted host node (undefined when there is none). */
  hostOf(key: string): N | undefined {
    return this.mounted.get(key)?.host;
  }

  /** Destroy a single entry (used when its leave animation ends). */
  release(key: string): void {
    const item = this.mounted.get(key);
    if (!item) return;
    this.destroy(key, item);
    this.order = this.order.filter((each) => each !== key);
  }

  /**
   * Key handover: the entry under `fromKey` is re-attached under `toKey` (neither the node nor the framework
   * instance is rebuilt).
   *
   * Used when a persisted entry replaces a live one (`replaces`): release-then-ensure would destroy the old
   * node and build a new one, with both DOM nodes coexisting for one frame (the UI flashes); re-keying keeps
   * it as is — that is what "the same row takes over in place" means.
   */
  transfer(fromKey: string, toKey: string): boolean {
    if (fromKey === toKey) return true;
    const item = this.mounted.get(fromKey);
    if (!item || this.mounted.has(toKey)) return false;
    this.mounted.delete(fromKey);
    item.key = toKey;
    item.stamp = "";                    // repaint the content from the new entry
    this.mounted.set(toKey, item);
    this.order = this.order.map((each) => (each === fromKey ? toKey : each));
    return true;
  }

  /** Current number of live instances (for tests). */
  get size(): number {
    return this.mounted.size;
  }

  /**
   * Align entries in the given order: create new ones, update those with the same key, destroy those no longer
   * in the list.
   *
   * An update happens only when **the revision changed**: callers usually commit a batch of entries at once and
   * unchanged ones must not be repainted.
   */
  sync(entries: E[], parentOverride?: N, scopeKeys?: Iterable<string>): void {
    if (this.disposed) return;
    const wanted = new Set(entries.map((entry) => entry.key));

    // 1) Destroy what is no longer needed (destroy before arranging, so no orphaned framework instance is left
    //    behind in the middle).
    //
    // **The key point of a shared pool**: never walk the whole pool to destroy — the pool still holds entries
    // used by other containers (out-of-block answers/thinking). Only the `scopeKeys` batch "owned by me" is
    // processed. Without a scope it degrades to "the whole pool is mine" (the old behavior of a standalone
    // registry).
    const scope = scopeKeys ? new Set(scopeKeys) : null;
    for (const [key, item] of this.mounted) {
      if (scope && !scope.has(key)) continue;
      if (wanted.has(key)) continue;
      this.destroy(key, item);
    }

    // 2) Record the order governed by this pass (the outer layer arranges nodes from it)
    this.order = entries.map((entry) => entry.key);

    // 3) Create and update
    for (const entry of entries) {
      const key = entry.key;
      const stamp = this.stampOf(entry);
      let item = this.mounted.get(key);
      if (!item) {
        const host = this.options.ops.createHost(key);
        item = { key, host, render: this.options.render, stamp };
        this.mounted.set(key, item);
        this.rerender(item, entry);
        if (this.options.shouldAnimateEntry?.(key) !== false) this.markEntering(host);
        continue;
      }
      if (item.stamp === stamp) continue;
      // Same key: repaint in place (neither the host node nor the framework instance is rebuilt)
      item.stamp = stamp;
      this.rerender(item, entry);
    }

    // 4) Arrange the order in one pass (reusing nodes, only moving positions)
    //    A shared pool is used by several containers (out-of-block rows / fold groups), so the parent container
    //    may be given per call; place moves nodes with insertBefore, so node identity is unchanged (that is
    //    "moving house", not rebuilding).
    this.options.ops.place(
      parentOverride ?? this.options.parent,
      this.order.map((key) => this.mounted.get(key)!.host),
    );
  }

  /**
   * Destroy a batch of entries: **call their disposers**, remove them from the document, delete them from the
   * pool.
   *
   * Used when a fold collapses. The former `ExplorationGroup` also unmounted its body on collapse — invisible
   * content should not keep occupying DOM and memory, nor keep running animations and subscriptions. On expand,
   * `sync` rebuilds from the data; rebuilding is far cheaper than keeping the history of an entire conversation
   * resident in memory.
   *
   * `keys` is required: a shared node pool still holds out-of-block entries, so only the batch governed by this
   * container may be destroyed.
   */
  destroyMany(keys: Iterable<string>): void {
    for (const key of [...keys]) this.release(key);
  }


  /** Destroy every instance (called when the container unmounts; the registry is unusable afterwards). */
  disposeAll(): void {
    for (const [key, item] of this.mounted) this.destroy(key, item);
    this.disposed = true;
  }

  /**
   * Repaint one entry: **unmount the previous instance first, then paint the new one**.
   *
   * The order cannot be reversed: a plain `replaceChildren()` wipes the framework instance's DOM while the
   * instance lives on, so disposing afterwards leaves the framework unable to find its own node
   * (`nextSibling of null`), and the exception bubbles up and breaks rendering of the whole block.
   */
  private rerender(item: Mounted<E, N>, entry: E): void {
    if (item.dispose && (item.dispose as { patchable?: boolean }).patchable) {
      // The renderer declares it can update in place on the same host (the framework patches itself): no unmount, instance state kept
      const disposer = this.options.render(entry, item.host);
      if (typeof disposer === "function") item.dispose = disposer;
      return;
    }
    if (item.dispose) {
      const dispose = item.dispose;
      item.dispose = undefined;
      try {
        dispose();
      } catch (err) {
        console.warn(`[skeleton] 条目 ${item.key} 卸载失败:`, err);
      }
    } else {
      // No disposer (a plain DOM renderer): clear it here, honoring the "paint into an empty container" contract
      (item.host as unknown as { replaceChildren?: () => void }).replaceChildren?.();
    }
    const disposer = this.options.render(entry, item.host);
    if (typeof disposer === "function") item.dispose = disposer;
  }

  private stampOf(entry: E): string {
    if (this.options.stampOf) return this.options.stampOf(entry);
    return `${entry.key}@${entry.rev ?? 0}`;
  }

  /**
   * Enter marker: `entering` first, then `idle` on the next frame.
   *
   * Two frames are needed because CSS transitions/keyframes require a "start value → end value" change; setting
   * it twice within the same frame is no change at all.
   */
  private markEntering(host: N): void {
    const element = host as unknown as HTMLElement | undefined;
    if (!element?.dataset) return;
    // Write entering only and never flip back to idle: the host CSS plays it once with animation + both and rests at the end state
    element.dataset.hvState = "entering";
  }

  /**
   * Destroy: **play the leave animation first, then actually remove**.
   *
   * The order is deliberate: mark leaving → wait `exitMs` → call the disposer (unmount the framework instance) →
   * detach the node → delete the record. Without `exitMs` it degrades to synchronous destruction.
   */
  private destroy(key: string, item: Mounted<E, N>): void {
    const exitMs = this.options.motion?.exitMs ?? 0;
    const element = item.host as unknown as HTMLElement | undefined;

    const finalize = (): void => {
      try {
        item.dispose?.();
      } catch (err) {
        // A failed destroy must not take down the cleanup of the whole tree: log it and continue.
        console.warn(`[skeleton] 条目 ${key} 销毁失败:`, err);
      }
      this.options.ops.detach(this.options.parent, item.host);
      this.mounted.delete(key);
      this.options.onDispose?.(key);
    };

    if (exitMs > 0 && element?.dataset) {
      element.dataset.hvState = "leaving";
      const set = this.options.scheduler?.set
        ?? ((fn: () => void, ms: number) => setTimeout(fn, ms) as unknown);
      set(finalize, exitMs);
      return;
    }
    finalize();
  }

  /**
   * Cross-slot migration: move an already mounted entry to a new parent node (**no destroy, no rebuild**).
   *
   * When to use: a grouping change moves the entry's parent container (for example thinking merging from a
   * standalone block into a fold group). Going this way, the user's scroll position, expanded state, and input
   * focus are all preserved.
   */
  move(key: string, newParent: N): boolean {
    const item = this.mounted.get(key);
    if (!item) return false;
    if (!this.options.ops.move) return false;
    this.options.ops.move(this.options.parent, newParent, item.host);
    return true;
  }
}
