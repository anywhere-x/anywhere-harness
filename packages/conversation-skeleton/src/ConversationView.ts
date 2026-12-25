/**
 * Conversation view: **a thin shell**.
 *
 * It does exactly three things: subscribe to the store, call `deriveRows`, and hand the result to
 * `RenderList`. Node reuse, leaving, and in-block increments all live in `RenderList` /
 * `RunBlockView`; there is no "rebuild the nodes" code here any more — that was the root cause of
 * the full remount on every data change.
 */

import { browserOps, el } from "./dom.js";
import { EntryRegistry } from "./EntryRegistry.js";
import { deriveRows } from "./derive.js";
import type { RenderHost } from "./FoldPanel.js";
import type { DisplayMemory, TimelineNode } from "./model.js";
import { RenderList } from "./RenderList.js";
import { ScrollView, type ScrollViewCallbacks } from "./scrollView.js";
import type { ConversationChange, ConversationStore } from "./store.js";

/** Render hooks the host must provide (the skeleton does not interpret kind values). */
export type ConversationViewHost = RenderHost;

/** The skeleton's built-in scrolling: the behavior lives in `ScrollView`, this only exposes the optional callbacks and thresholds. */
export type ConversationScrollOptions = ScrollViewCallbacks & {
  bottomThreshold?: number;
  topThreshold?: number;
};

export interface ConversationViewOptions {
  store: ConversationStore;
  host: ConversationViewHost;
  displayMemory?: DisplayMemory;
  /** Whether expanding a round still needs process data from the host (the lazy-load predicate is supplied by the host). */
  runNeedsDetail?: (runId: string) => boolean;
  /**
   * Scroll control handed to the skeleton (optional).
   *
   * When provided, it takes over the scroll of the mount container in `mount`: follow the bottom,
   * release on scroll-up, `onReachTop` to request an earlier page, `onStickChange` to tell the
   * outside whether to show or hide the jump-to-bottom button. When omitted, the skeleton does not
   * touch scrolling at all (the host manages it).
   */
  scroll?: ConversationScrollOptions;
}

export class ConversationView {
  readonly root: HTMLElement;
  private readonly list: RenderList;
  private readonly pool: EntryRegistry<TimelineNode, HTMLElement>;
  private readonly scroll: ScrollView | null;
  private unsubscribe: (() => void) | null = null;
  /** Allow these newly added identities to play their enter animation only during the current render commit. */
  private readonly entering = new Set<string>();
  private animateLayout = false;

  constructor(private readonly options: ConversationViewOptions) {
    this.root = el("div", { data: { hv: "conversation", "hv-key": options.store.state.key } });
    const host = options.host;
    this.scroll = options.scroll ? new ScrollView(options.scroll) : null;

    // **Session-level node pool**: out-of-block entries and entries inside fold groups share one
    // registry. That is the precondition for "an entry moving from outside a block into a group =
    // the same node moving" (otherwise the migration would rebuild the node and flash).
    // The pool is passed to `RenderList` explicitly as a constructor argument (which then passes it
    // to `FoldPanel`); no fields are attached to the host object — the skeleton depends only on
    // explicit contracts, and the host need not become a writable container.
    // pins are not wrapped inside the pool's render: render does not distinguish row kinds (indent
    // rows carry no pin, in-group rows get one from FoldPanel.syncEntries), so the attach points
    // are managed by paintSingle / syncEntries individually.
    const pool = new EntryRegistry<TimelineNode, HTMLElement>({
      parent: this.root,
      ops: browserOps,
      // RenderList / FoldMotion own exit timing; registry cleanup is immediate
      // once those transitions finish (including whole-view unmount).
      motion: { enterMs: host.entryMotion?.enterMs },
      shouldAnimateEntry: (key) => this.entering.has(key),
      render: (node, hostEl) => host.renderItem?.(node, hostEl),
    });
    this.pool = pool;

    this.list = new RenderList(this.root, {
      host,
      pool,
      displayMemory: options.displayMemory,
      runNeedsDetail: options.runNeedsDetail,
      shouldAnimateEntry: (key) => this.entering.has(key),
      shouldAnimateLayout: () => this.animateLayout,
      // The host only controls "how fast" (duration) and takes no part in "how slow" decisions — the dwell window is computed by the skeleton from the remaining content
      exitMs: host.entryMotion?.exitMs,
      exitBudget: { maxDwellMs: host.entryMotion?.exitDwellMs },
      // Repaint once with the latest revision from the store before leaving ("finished" must be seen first)
      latestItem: (key) => options.store.state.nodes.find((node) => node.key === key),
      rowTaken: (rowId, key) => options.store.state.nodes.some(
        (node) => node.replaces?.includes(rowId) === true && node.key !== key),
    });
  }

  mount(parent: HTMLElement): () => void {
    parent.append(this.root);
    // Scrolling is taken over by the skeleton: the container is the **mount parent node** (the content itself carries no overflow)
    this.scroll?.attach(parent);
    this.unsubscribe = this.options.store.subscribe((_conversation, change) => this.render(change));
    this.render();
    return () => {
      this.unsubscribe?.();
      this.unsubscribe = null;
      this.scroll?.dispose();
      this.list.dispose();
      this.pool.disposeAll();
      this.root.remove();
    };
  }

  /** Explicit repaint (the host may call it after a batched write instead of relying on microtask timing). */
  refresh(): void {
    this.render();
  }

  /** Jump to the bottom (called by the external button or after sending). A no-op when scrolling is not taken over. */
  scrollToBottom(immediate = false): void {
    this.scroll?.scrollToBottom(immediate);
  }

  /** External scrollbar gestures share this view's single follow controller. */
  beginUserScroll(): void {
    this.scroll?.beginUserScroll();
  }

  endUserScroll(allowFollow = true): void {
    this.scroll?.endUserScroll(allowFollow);
  }

  scrollToRange(range: Range): void {
    if (!this.scroll?.attached) return;
    this.scroll.scrollToElement(range, "center", "instant");
  }

  /** Locate by a known node identity; release bottom-following first so the next frame does not pull back to the bottom. */
  scrollToKey(key: string, edge: "start" | "end" = "start", block: "center" | "start" = "center", behavior: ScrollBehavior = "instant"): boolean {
    const row = [...this.root.querySelectorAll<HTMLElement>("[data-hv-key]")]
      .find((element) => element.dataset.hvKey === key);
    if (!row) return false;
    const target = edge === "end"
      ? row.closest("[data-hv='run-block']")?.querySelector<HTMLElement>("[data-hv='run-block-foot']") ?? row
      : row;
    this.scroll?.releaseFollow();
    if (this.scroll?.attached) {
      this.scroll.scrollToElement(target, block, behavior);
    } else {
      // Hosts without managed scrolling retain immediate positioning, never native variable-duration smoothing.
      target.scrollIntoView({ block, behavior: "instant" });
    }
    target.tabIndex = -1;
    target.focus({ preventScroll: true });
    return true;
  }

  /**
   * For inserting content at the front: `markHeight()` → insert → `restoreHeight()`, and the
   * viewport does not jump. Returns 0 when scrolling is not taken over, leaving `restoreHeight`
   * with nothing to do.
   */
  markHeight(): number {
    return this.scroll?.markHeight() ?? 0;
  }

  restoreHeight(previousScrollHeight: number): void {
    this.scroll?.restoreHeight(previousScrollHeight);
  }

  private render(change: ConversationChange = {}): void {
    // The store is the only source of nodes: the placeholder for an unread user message is already
    // composed at the data layer (`TimelineSync.render` → `store.reconcile`), and the view layer
    // does no second composition.
    const nodes = this.options.store.state.nodes;
    const wanted = new Set(nodes.map((node) => node.key));
    // Transfer shared content before deriving slots: the old row may be inside
    // a fold or move to the pinned area, beyond any one RenderList's scope.
    for (const node of nodes) {
      if (this.pool.hostOf(node.key)) continue;
      for (const replaced of node.replaces ?? []) {
        if (wanted.has(replaced) || !this.pool.transfer(replaced, node.key)) continue;
        this.pool.hostOf(node.key)!.dataset.hvKey = node.key;
        break;
      }
    }
    const restored = new Set(change.restored);
    for (const key of change.appends ?? []) if (!restored.has(key)) this.entering.add(key);
    this.animateLayout = !change.restoring;
    try {
      this.list.update(deriveRows(nodes));
      // Shared entries can move between outer rows, runs and pinned slots in this pass.
      // Remove their old shells before the follow loop can observe a duplicate reserve.
      this.list.pruneTransferredRows();
    } finally {
      this.entering.clear();
      this.animateLayout = false;
    }
    // An entry moved into a never-opened group can remain pooled in a detached
    // former row. Actual deletion must release it too. Connected leaving rows
    // retain their renderer until RenderList completes their exit transition.
    for (const key of change.removed ?? []) {
      if (wanted.has(key)) continue;
      const host = this.pool.hostOf(key);
      if (host && !host.isConnected) this.pool.release(key);
    }
  }
}
