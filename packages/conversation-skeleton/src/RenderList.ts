/**
 * The render-row list: **the single node-reuse implementation**, shared by content outside a block
 * and by the interior of a run block.
 *
 * Three hard rules (violating them caused a full remount on every data change):
 *   1. Row containers are reused by key: one key owns exactly one DOM node for its whole life;
 *   2. Content is repainted only when the **version changed** (single looks at rev, fold at the
 *      group's rev summary, runBlock at the run rev plus the inner-row summary);
 *   3. The run block's head/body/foot are **created once**; afterwards only content is updated or
 *      display is toggled.
 *
 * Node hierarchy (stable, never rebuilt):
 *   row[data-hv=run-block]
 *     ├─ head[data-hv=run-block-head]      ← created once
 *     ├─ body[data-hv=run-block-body]      ← created once (collapsing only toggles display)
 *     │    └─ inner[data-hv=run-block-inner]
 *     │         └─ (inner rows, managed recursively by this class)
 *     └─ foot[data-hv=run-block-foot]      ← appended once when it ends
 */

import { el, reconcile, updateRenderer } from "./dom.js";
import { EntryRegistry } from "./EntryRegistry.js";
import { FoldPanel, type RenderHost } from "./FoldPanel.js";
import { createPin, ensurePin, removePin } from "./pin.js";
import type { ContentRow, Row } from "./derive.js";
import type { DisplayMemory, TimelineNode, TimelineRun } from "./model.js";
import { planExitTimings, type ExitBudget } from "./motionBudget.js";

interface MountedBase {
  node: HTMLElement;
  stamp: string;
}

interface MountedSingle extends MountedBase {
  kind: "single";
  entry: HTMLElement;
  /** Visual motion is clipped here; geometry pins remain siblings outside this subtree. */
  motion: HTMLElement;
  clip: HTMLElement;
  pin?: HTMLElement;
  dispose?: () => void;
  /** Row id (see the hand-over rules of `TimelineNode.replaces`). */
  rowId?: string;
}

interface MountedFold extends MountedBase {
  kind: "fold";
  fold: FoldPanel;
  keys: string[];
}

interface MountedRun extends MountedBase {
  kind: "runBlock";
  block: RunBlockView;
}

type Mounted = MountedSingle | MountedFold | MountedRun;

/**
 * Whether this row is a `pin` row (still visible when collapsed, and it **never leaves**).
 *
 * Module-level on purpose: the outer list (deciding whether to play an entry animation) and the
 * run block's interior (splitting the collapsible area from the pin area) must apply the same
 * rule, otherwise the two copies drift apart.
 */
function isPinnedRow(row: ContentRow): boolean {
  return row.kind === "single" && Boolean((row.item as { pin?: boolean }).pin);
}

/**
 * The "last glimpse": after an entry reaches a terminal state ("done", say), it stays at least
 * this long before it starts leaving.
 *
 * Faster and the user cannot register the state change; slower and it feels stuck again — 130ms
 * is roughly the floor for "one blink is enough to recognise the text", and with the fade-out
 * the whole sequence is about 250ms.
 */
const STATE_GLIMPSE_MS = 130;

/** Fallback duration of the reflow slide (ms): when the host configures `enterMs`, both animations finish together. */
const FALLBACK_FLIP_MS = 150;

/** Easing of the reflow slide: shared with the entry animation (quick start, gentle landing). */
const FLIP_EASING = "cubic-bezier(0.33, 1, 0.68, 1)";

/**
 * Displacements below this value are not animated.
 *
 * The line sits at 3px: one update is a synchronous block, during which a leaving row's
 * `margin-bottom` transition already advances it a few pixels. That movement was not caused by
 * this change (the row is sliding up smoothly by itself), and stacking another slide on top makes
 * it jitter. A real "pushed out" displacement is tens of pixels, an order of magnitude larger.
 */
const FLIP_MIN_PX = 3;

export interface RenderListOptions {
  host: RenderHost;
  /** Shared node pool (also used by fold groups): with it nodes can really "move house" instead of being rebuilt. */
  pool?: EntryRegistry<TimelineNode, HTMLElement>;
  displayMemory?: DisplayMemory;
  /** Exit pacing budget (dwell/fade durations); defaults are used when omitted. */
  exitBudget?: ExitBudget;
  /** Exit fade duration (ms); overrides the budget value when given. */
  exitMs?: number;
  /** Do not play entry animations for the whole list (used by always-visible areas such as pin rows). */
  noEnterAnimation?: boolean;
  /** Do not animate entries when mounting or restoring existing content; when omitted, a standalone list keeps its default behaviour. */
  shouldAnimateEntry?: (key: string) => boolean;
  /** Backfilling history does not play reflow animations for existing neighbours. */
  shouldAnimateLayout?: () => boolean;
  /**
   * The **latest version** of the entry for a key.
   *
   * Used by the "last glimpse": when one commit both moves an entry to a terminal state and folds
   * it into a group, the row has already disappeared from the derived result while the DOM still
   * shows the old content ("in progress", say). The skeleton repaints it once before it leaves, so
   * the user sees "done" first and only then sees it collected.
   */
  latestItem?: (key: string) => TimelineNode | undefined;
  /** Whether a row id has been taken over by another key (a replaced row is removed outright without playing the exit animation). */
  rowTaken?: (rowId: string, key: string) => boolean;
  /**
   * Whether expanding this round **requires asking the host for process data** (lazy loading).
   *
   * The decision belongs to the host: the engine's paging rule ("a finished execution only shows
   * the input and answer cards") is a product/protocol fact, and the skeleton does not know the
   * possible `loadState` values. Leaving it unimplemented means "expansion is complete, nothing to
   * fetch".
   */
  runNeedsDetail?: (runId: string) => boolean;
}

export class RenderList {
  private readonly mounted = new Map<string, Mounted>();
  /** Rows currently leaving: the delay timer plus the animation timer. */
  private readonly leaving = new Map<string, { delay: number; end: number; item: Mounted }>();
  /** Nodes reconcile just created that no paintX has claimed yet (guaranteeing one node per key). */
  private readonly fresh = new Map<string, HTMLElement>();
  /**
   * The running reflow slide (FLIP): each node keeps only its newest animation frame.
   *
   * A WeakMap instead of a per-key map: leaving or rebuilding swaps the node out, so keying by key
   * would leak; once a node is removed its animation dies with it, with no extra cleanup.
   */
  private readonly flips = new WeakMap<HTMLElement, Animation>();

  constructor(
    private readonly parent: HTMLElement,
    private readonly options: RenderListOptions,
  ) {}

  /** Incrementally align with the derived result. */
  update(rows: Row[]): void {
    // The position snapshot must be taken **before any DOM change**: only then is there an "old position → new position" slide to compute
    const beforeTops = this.snapshotTops();
    const keys = rows.map((row) => row.key);
    const wanted = new Set(keys);

    this.transferRows(rows, wanted);
    for (const key of wanted) this.cancelLeaving(key);
    const leavingKeys = [...this.mounted.keys()].filter((key) => {
      if (wanted.has(key)) return false;
      const item = this.mounted.get(key);
      const rowId = item?.kind === "single" ? item.rowId : undefined;
      if (!rowId || !this.options.rowTaken?.(rowId, key)) return true;
      // This content slot has already been taken over by a new node elsewhere (it moved into the pin area, say): playing another exit would show the same content twice
      this.cancelLeaving(key);
      this.teardown(key, item as Mounted);
      if (!this.options.latestItem?.(key)) this.options.pool?.release(key);
      return false;
    });
    // "How much content is left after this" uses the rows **still kept in this pass** (not the total):
    // with nothing left below, the exit should be slow and dwell; with content below taking over it
    // is removed outright.
    if (leavingKeys.length) this.scheduleLeaving(leavingKeys, rows.length);

    // Create containers only for keys that have no node yet; existing ones are kept untouched
    reconcile(this.parent, keys, this.nodeMap(wanted), (key) => {
      const node = el("div", { data: { hv: "row", "hv-key": key } });
      this.fresh.set(key, node);
      return node;
    });

    for (const row of rows) {
      const stamp = this.stampOf(row);
      const mounted = this.mounted.get(row.key);
      if (row.kind === "runBlock") {
        // Run blocks are **not skipped by stamp**: the block contains another list layer that decides
        // row by row itself. (Skipping here used to mean "new answers/thinking inside a block never
        // rendered".)
        this.paintRun(row, stamp);
        continue;
      }
      if (mounted && mounted.stamp === stamp && (
        row.kind !== "single" || Boolean(row.indent) === (mounted.node.dataset.hvIndent === "1")
      )) continue;
      if (row.kind === "fold") this.paintFold(row, stamp);
      else this.paintSingle(row, stamp);
    }

    // Once every DOM change has settled, slide the rows that were pushed down / pulled up back to their new positions
    this.playFlip(beforeTops);
  }

  /** Retire empty shells only after every destination has claimed its shared content. */
  pruneTransferredRows(): void {
    const pool = this.options.pool;
    if (!pool) return;
    for (const [key, item] of this.mounted) {
      if (item.kind === "runBlock") {
        item.block.pruneTransferredRows();
        continue;
      }
      if (item.kind !== "single") continue;
      const host = pool.hostOf(key);
      if (!host?.isConnected || item.node.contains(host)) continue;
      // A cross-list move is not a deletion. Its destination now owns both content and
      // scroll reserve; keeping the old geometry pin until exit would count it twice.
      this.cancelLeaving(key);
      this.teardown(key, item);
    }
  }

  dispose(): void {
    for (const pending of this.leaving.values()) {
      window.clearTimeout(pending.delay);
      if (pending.end) window.clearTimeout(pending.end);
    }
    this.leaving.clear();
    for (const [key, item] of this.mounted) this.teardown(key, item, true);
    this.mounted.clear();
  }

  // ---------------------------------------------------------------- row level

  /**
   * Row hand-over (plan_04): the new node's `replaces` contains the id of an existing row (a live
   * key) and that row is gone from this derived result — the row node is handed to the new key
   * directly (no exit, no entry) and its content is repainted from the new node. When the new entry
   * has already been grouped, the old row is inherited first and then leaves normally, so rowTaken
   * does not delete it as duplicate content. When one node replaces several rows only the first is
   * reused.
   */
  private transferRows(rows: Row[], wanted: Set<string>): void {
    const byRowId = new Map<string, string>();
    for (const [key, item] of this.mounted) {
      if (item.kind === "single" && item.rowId && !wanted.has(key)) byRowId.set(item.rowId, key);
    }
    if (!byRowId.size) return;
    const entries = rows.flatMap((row) => row.kind === "single" ? [row.item]
      : row.kind === "fold" ? row.items : []);
    for (const entry of entries) {
      if (this.mounted.has(entry.key)) continue;
      const replaces = entry.replaces;
      if (!replaces?.length) continue;
      let from: string | undefined;
      for (const rowId of replaces) {
        from = byRowId.get(rowId);
        if (from) { byRowId.delete(rowId); break; }
      }
      if (!from) continue;
      const item = this.mounted.get(from) as MountedSingle;
      this.cancelLeaving(from);
      this.mounted.delete(from);
      // Pooled nodes are re-keyed together with the render instance: releasing and then ensuring
      // would destroy the old node and create a new one, leaving two DOM nodes alive for a frame
      // (which looks like a flash).
      if (this.options.pool) this.options.pool.transfer(from, entry.key);
      item.stamp = "";
      item.rowId = entry.key;
      item.node.dataset.hvKey = entry.key;
      item.entry.dataset.hvKey = entry.key;
      this.mounted.set(entry.key, item);
    }
  }

  /**
   * Hands reconcile only the row nodes it needs this time.
   *
   * Handing over every mounted node would be wrong: nodes absent from wanted are playing their
   * exit animation, and reconcile would call remove() immediately and kill it. A leaving node is
   * left to finish on its own and is then detached.
   */
  private nodeMap(wanted: Set<string>): Map<string, HTMLElement> {
    const map = new Map<string, HTMLElement>();
    for (const [key, item] of this.mounted) {
      if (wanted.has(key)) map.set(key, item.node);
    }
    return map;
  }

  private stampOf(row: Row): string {
    if (row.kind === "single") return `s:${row.item.rev}`;
    if (row.kind === "fold") return `f:${row.cluster}:${row.items.map((item: TimelineNode) => `${item.key}@${item.rev}`).join("|")}`;
    // runBlock: the run's own version plus the inner-row summary (updated only when one of the inner rows changed)
    const run = row.run;
    const inner = row.rows.map((r: ContentRow) =>
      r.kind === "fold"
        ? r.items.map((item) => `${item.key}@${item.rev}`).join("|")
        : `${r.item.key}@${r.item.rev}`).join(",");
    return `r:${run.rev}|${inner}`;
  }

  private paintSingle(row: Extract<Row, { kind: "single" }>, stamp: string): void {
    let item = this.mounted.get(row.key) as MountedSingle | undefined;
    if (!item) {
      // Claim the node reconcile has already inserted into the DOM; create one only when there is none (keeping nodes unique)
      const node = this.fresh.get(row.key) ?? el("div", { data: { hv: "entry-row", "hv-key": row.key } });
      this.fresh.delete(row.key);
      node.dataset.hv = "entry-row";
      const entry = el("div", { data: { hv: "entry", "hv-key": row.key } });
      const clip = el("div", { data: { hv: "motion-clip" } });
      const motion = el("div", { data: { hv: "motion" } });
      motion.append(entry);
      clip.append(motion);
      node.append(clip);
      item = { kind: "single", node, entry, clip, motion, stamp };
      this.mounted.set(row.key, item);
      // Pin rows are always visible (they never leave) → no entry animation, so it does not "slide in and then nothing happens"
      if (!isPinnedRow(row)) this.markEntering(node, [row.item.key]);
    }
    item.stamp = stamp;
    item.rowId = row.item.key;
    item.node.dataset.hvKind = String(row.item.kind);
    // Indentation is decided by the data (a fold group exists above and this row joins it) — never guessed from CSS position
    if (row.indent) item.node.dataset.hvIndent = "1";
    else delete item.node.dataset.hvIndent;

    const pool = this.options.pool;
    if (pool) {
      // Shared pool: the host node is owned by the pool and simply attached to this row's container
      // here (moving house means changing the parent). The entry container placed at row creation is
      // retired here — it **must be replaceChildren**: appending would leave the empty entry inside
      // the row, and the [data-hv="entry"] padding would add 12px per row (visually "wider entry
      // spacing plus an extra empty thinking block"). replaceChildren only touches the **row
      // container's** children; pins live inside the pooled node and are unaffected. Already-attached
      // nodes are left alone (so Vue's mount point is not wiped).
      const hostEl = pool.ensure(row.item) as HTMLElement;
      if (hostEl.parentElement !== item.motion) item.motion.replaceChildren(hostEl);
      // Preserve renderer-owned pins, but clip them with the visual content. A stable sibling
      // carries the same reserve outside the animated subtree.
      if (row.indent) removePin(hostEl);
      else ensurePin(hostEl, { owner: "entry", height: this.options.host.pinHeight });
      this.syncGeometryPin(item, hostEl, Boolean(row.indent));
      return;
    }

    // Unmount first (the framework instance clears its own nodes) and only then ensure the container is empty — the other order makes unmount fail
    if (item.dispose) {
      const dispose = item.dispose;
      item.dispose = undefined;
      try {
        dispose();
      } catch (err) {
        console.warn(`[skeleton] 条目 ${row.key} 卸载失败:`, err);
      }
    }
    item.entry.replaceChildren();
    const disposer = this.options.host.renderItem?.(row.item, item.entry);
    item.dispose = typeof disposer === "function" ? disposer : undefined;
    /**
     * Spacer-bar rules (rows outside a block):
     *   - Ordinary rows attach one — the scroll range is max(content bottom, pin bottom of the tail
     *     rows), so the trailing rows hold a constant surplus, and a leaving row's surplus is taken
     *     over by the previous row's pin in the same frame without flicker.
     *   - **Indent rows do not attach one**: above them sits the fold group and they are active
     *     entries that get absorbed once finished, so they churn in and out frequently. With their
     *     own pins the envelope would swing by the pin height on every pass; anchoring on the **group
     *     pin** (extending 350px from the group top) keeps the churn area inside that pin's coverage
     *     and scrollHeight constant.
     *   - Idempotent: host renderers that carry their own pin (userMessage's .user-msg-pin) do not get
     *     a second one.
     */
    if (!row.indent) ensurePin(item.entry, { owner: "entry", height: this.options.host.pinHeight });
    this.syncGeometryPin(item, item.entry, Boolean(row.indent));
  }

  /** The pin's anchor never participates in paint-only transforms or a row's collapsing height. */
  private syncGeometryPin(item: MountedSingle, host: HTMLElement, indent: boolean): void {
    if (indent) {
      item.pin?.remove();
      item.pin = undefined;
      return;
    }
    if (!item.pin) {
      item.pin = createPin({ owner: "entry" }, el("div"));
      item.node.append(item.pin);
      item.node.style.position = "relative";
    }
    const source = host.querySelector<HTMLElement>('[data-hv="pin"]');
    item.pin.style.height = source?.style.height || this.options.host.pinHeight || "var(--hv-pin-h, 180px)";
  }

  private paintFold(row: Extract<Row, { kind: "fold" }>, stamp: string): void {
    let item = this.mounted.get(row.key) as MountedFold | undefined;
    if (!item) {
      const node = this.fresh.get(row.key) ?? el("div", { data: { hv: "row", "hv-key": row.key } });
      this.fresh.delete(row.key);
      const runId = String(row.items[0]?.runKey ?? "");
      const fold = new FoldPanel(this.options.host, row.key, {
        runKey: runId,
        hasEntry: this.options.latestItem ? (key) => Boolean(this.options.latestItem!(key)) : undefined,
      }, this.options.pool);
      node.append(fold.root);
      item = { kind: "fold", node, fold, stamp, keys: [] };
      this.mounted.set(row.key, item);
      this.markEntering(node, row.items.map((entry) => entry.key));
    }
    item.stamp = stamp;
    item.keys = row.items.map((entry) => entry.key);
    item.fold.update(row.items, row.cluster);
  }

  private paintRun(row: Extract<Row, { kind: "runBlock" }>, stamp: string): void {
    let item = this.mounted.get(row.key) as MountedRun | undefined;
    if (!item) {
      // Claim the node reconcile already inserted (otherwise the DOM holds an empty shell and the content hangs on a detached node)
      const node = this.fresh.get(row.key) ?? el("div", { data: { hv: "run-block", "hv-key": row.key } });
      this.fresh.delete(row.key);
      node.dataset.hv = "run-block";
      const block = new RunBlockView(this.options, row.run, node);
      item = { kind: "runBlock", node, block, stamp };
      this.mounted.set(row.key, item);
      this.markEntering(node, [row.run.key]);
    }
    item.stamp = stamp;
    try {
      item.block.update(row.run, row.rows);
    } catch (err) {
      // One failed render must not make the whole conversation disappear: leave a diagnosable trace and carry on with the rest
      console.error(`[skeleton] 执行块 ${row.key} 渲染失败:`, err);
      item.node.dataset.hvError = "true";
    }
  }

  /**
   * Entry: a newly inserted node is marked `entering` and unmarked once the animation finishes.
   *
   * **Only entries that can leave get an entry animation**: entry and exit are a pair (slide in ↔
   * get absorbed). `pin` rows are always visible (they never leave), so animating their entry only
   * looks like "slides in out of nowhere and then nothing". Only **newly created** rows are marked
   * (reused nodes are left alone), otherwise every data change would replay it.
   */
  private markEntering(node: HTMLElement, keys: string[]): void {
    if (this.options.noEnterAnimation) return;
    if (this.options.shouldAnimateEntry && !keys.some(this.options.shouldAnimateEntry)) return;
    const enterMs = this.options.host.entryMotion?.enterMs ?? 0;
    if (enterMs <= 0) return;
    /**
     * The duration is written into a CSS variable that the stylesheet only reads — **one source of
     * truth**. The stylesheet used to hardcode 200ms while this flipped `idle` at 160ms, so the
     * animation was cut off at 80% and every new entry came to a sudden stop (easeOut hid most of it,
     * but the jump remained).
     */
    node.style.setProperty("--hv-enter-ms", `${enterMs}ms`);
    node.dataset.hvState = "entering";
    if (typeof window !== "undefined" && (window as { __liveDebug?: boolean }).__liveDebug === true) {
      console.debug(`[motion] entering key=${node.dataset.hvKey} ms=${enterMs}`);
    }
    window.setTimeout(() => {
      if (node.dataset.hvState === "entering") node.dataset.hvState = "idle";
    }, enterMs + 20);   // One frame of slack: a state flip right on the boundary could otherwise cancel the animation on its last frame
  }

  // ---------------------------------------------------------------- reflow (FLIP)

  /**
   * Records each row's **offset relative to the top of the list** at this instant.
   *
   * Relative to the parent container rather than the viewport: scrolling the container shifts every
   * viewport coordinate, while relative coordinates stay put (otherwise scrolling itself would be
   * mistaken for content movement).
   */
  private snapshotTops(): Map<string, number> {
    const tops = new Map<string, number>();
    if (!this.mounted.size || !this.canAnimateLayout()) return tops;
    const base = this.parent.getBoundingClientRect().top;
    for (const [key, item] of this.mounted) {
      // A leaving row is collapsing its own height and an entering row's animation is changing its
      // transform: neither should take part in the reflow slide, or three animations overwrite each
      // other and it gets messier instead of smoother
      if (this.leaving.has(key)) continue;
      const state = item.node.dataset.hvState;
      if (state === "entering" || state === "leaving") continue;
      if (item.kind !== "single") continue;
      tops.set(key, item.motion.getBoundingClientRect().top - base);
    }
    return tops;
  }

  /**
   * The reflow slide: **this step is what makes rows feel continuous**.
   *
   * Without it, inserting a piece of content, growing a row or letting a fold group replace a batch
   * of entries teleports every row below within one frame — each animation is smooth, but every
   * seam is a hard jump, which is where the perceived discontinuity comes from.
   *
   * WAAPI instead of CSS transitions: entries use a CSS animation on transform and exits a CSS
   * transition on transform, so a third CSS rule would override both; WAAPI outranks both and can be
   * cancelled per node without conflict.
   */
  private playFlip(beforeTops: Map<string, number>): void {
    if (!beforeTops.size) return;
    if (this.options.shouldAnimateLayout?.() === false) return;
    if (this.options.noEnterAnimation) return;   // Always-visible areas (pins) play no animation
    // The exit is itself collapsing height and pushing later rows, so no second repositioning animation is layered on top meanwhile.
    if (this.leaving.size) return;

    const base = this.parent.getBoundingClientRect().top;
    const duration = this.flipDurationMs();
    const moved: Array<{ node: HTMLElement; delta: number }> = [];

    for (const [key, item] of this.mounted) {
      const before = beforeTops.get(key);
      if (before === undefined) continue;
      const node = item.node;
      // Rows created in this pass are absent from the snapshot (skipped automatically); rows entering or leaving are left alone
      const state = node.dataset.hvState;
      if (state === "entering" || state === "leaving") continue;
      if (this.leaving.has(key)) continue;
      // Snapshot the current visual position, then remove the old transform before measuring
      // layout. Subtracting two transformed rects would lose the remaining old displacement.
      if (item.kind !== "single") continue;
      this.cancelFlip(node);
      const delta = before - (item.motion.getBoundingClientRect().top - base);
      if (Math.abs(delta) < FLIP_MIN_PX) continue;
      moved.push({ node: item.motion, delta });
    }
    if (!moved.length) return;

    for (const { node, delta } of moved) {
      // The previous slide has not finished and the position changed again: cancel it first.
      // The new animation's first frame starts from the current visual position, and cancelling plus
      // starting happen in the same frame, so no jump is visible.
      this.flips.get(node)?.cancel();
      const animation = node.animate(
        [{ transform: `translateY(${delta}px)` }, { transform: "translateY(0)" }],
        { duration, easing: FLIP_EASING },
      );
      this.flips.set(node, animation);
      void animation.finished.then(() => {
        if (this.flips.get(node) === animation) this.flips.delete(node);
      }).catch(() => { /* 被下一次滑动打断：正常路径，不是错误 */ });
    }

    if (typeof window !== "undefined" && (window as { __liveDebug?: boolean }).__liveDebug === true) {
      console.debug(`[motion] flip rows=${moved.length} ms=${duration}`);
    }
  }

  /** Reflow slide duration: shares its source with the entry animation, so both end like one event. */
  private flipDurationMs(): number {
    const enterMs = this.options.host.entryMotion?.enterMs;
    return enterMs && enterMs > 0 ? enterMs : FALLBACK_FLIP_MS;
  }

  /** Cancels an unfinished reflow slide on a node (an exit must get out of the way: both change transform). */
  private cancelFlip(node: HTMLElement): void {
    const target = node.querySelector<HTMLElement>('[data-hv="motion"]') ?? node;
    const animation = this.flips.get(target);
    if (!animation) return;
    this.flips.delete(target);
    animation.cancel();
  }

  /** Whether the current environment can run the reflow slide (server-side rendering and the fake DOM in tests cannot). */
  private canAnimateLayout(): boolean {
    if (typeof Element === "undefined") return false;
    const proto = Element.prototype as { animate?: unknown };
    if (typeof proto.animate !== "function") return false;
    return typeof this.parent.getBoundingClientRect === "function";
  }

  // ---------------------------------------------------------------- exit

  /**
   * Batch exit: **planned in one pass**, then walked in visual order.
   *
   * Target feel: rows being drawn up one after another by the group above them, not vanishing all
   * at once. Timing and order come from `planExitTimings` (budget + distance + remaining amount);
   * this method only sets the two timers per the plan:
   *   delay   → set the `leaving` flag (CSS starts playing)
   *   duration→ actually tear the row down once the animation is over
   */
  private scheduleLeaving(keys: string[], remainingAfter: number): void {
    // Distance is the node's offset relative to the top of its parent container: the higher up, the earlier it is drawn away, matching visual order
    const parentTop = this.parent.getBoundingClientRect().top;
    const candidates = keys.map((key) => {
      // Streaming commits keep re-reporting the same absent rows; exits are planned once so no uncancellable timers pile up.
      if (this.leaving.has(key)) return null;
      const item = this.mounted.get(key);
      if (!item) return null;
      const rect = item.node.getBoundingClientRect();
      return { key, distance: Math.max(0, rect.top - parentTop) };
    }).filter((candidate): candidate is { key: string; distance: number } => candidate !== null);
    if (!candidates.length) return;

    /**
     * ① The "last glimpse" first: when the data already holds a newer version (it just became
     * "done", say), repaint before leaving.
     *
     * This must happen **before the pacing is planned** — in the same commit "becomes terminal"
     * and "gets folded into the group" arrive together, and without the repaint the user sees the
     * row collected before it could say it finished.
     */
    const stateChanged = new Set<string>();
    for (const candidate of candidates) {
      const item = this.mounted.get(candidate.key);
      if (!item || item.kind !== "single") continue;
      const latest = this.options.latestItem?.(candidate.key);
      if (!latest || `s:${latest.rev}` === item.stamp) continue;
      item.stamp = `s:${latest.rev}`;
      item.node.dataset.hvKind = String(latest.kind);
      if (this.options.pool) {
        // Shared pool: the real content host is the pooled node, so the pool must compare rev and repaint
        this.options.pool.ensure(latest);
      } else {
        item.dispose = updateRenderer(item.entry, item.dispose,
          () => this.options.host.renderItem?.(latest, item.entry));
      }
      stateChanged.add(candidate.key);
    }

    // ② Plan the pacing: a state that just landed must dwell (at least STATE_GLIMPSE_MS) so it can
    //    be read before it goes. The host-configured `exitMs` **takes effect here** (it used to be
    //    wired but never read, so the product's 120ms was overridden by the skeleton default of
    //    160ms and every row waited 40ms longer than asked).
    const configuredExitMs = this.options.exitMs;
    const timings = planExitTimings(candidates, {
      ...this.options.exitBudget,
      durationMs: configuredExitMs && configuredExitMs > 0
        ? configuredExitMs
        : this.options.exitBudget?.durationMs,
      remainingAfter,
      minDwellMs: stateChanged.size
        ? Math.max(STATE_GLIMPSE_MS, this.options.exitBudget?.minDwellMs ?? 0)
        : (this.options.exitBudget?.minDwellMs ?? 0),
    });

    // ③ Set the two timers per the plan: set leaving after the delay, tear down after the duration
    for (const timing of timings) {
      const item = this.mounted.get(timing.key);
      if (!item) continue;

      const finalize = (): void => {
        this.leaving.delete(timing.key);
        if (this.mounted.get(timing.key) !== item) return;   // same key has already been re-rendered
        this.teardown(timing.key, item);
      };

      // The animation duration is written into a CSS variable per node: pacing is decided here and the stylesheet only reads the variable
      item.node.style.setProperty("--hv-exit-ms", `${timing.durationMs}ms`);

      const delay = window.setTimeout(() => {
        if (this.mounted.get(timing.key) !== item) return;
        // Sample the moving visual before cancelling an unfinished FLIP/entrance. The row
        // itself has no transform, so sampling it would snap an interrupted entrance to rest.
        const visual = item.kind === "single" ? window.getComputedStyle(item.motion) : null;
        item.node.style.setProperty("--hv-exit-content-opacity", visual?.opacity ?? "1");
        item.node.style.setProperty("--hv-exit-content-transform", visual?.transform ?? "none");
        this.cancelFlip(item.node);
        const current = window.getComputedStyle(item.node);
        item.node.style.setProperty("--hv-exit-from-opacity", current.opacity);
        item.node.style.setProperty("--hv-exit-from-transform", current.transform);
        item.node.style.setProperty("--hv-exit-from-margin", current.marginBottom);
        // The outer node collapses by its measured height while the content shifts slightly inside a fixed clipping boundary; later rows reflow with normal layout.
        item.node.style.setProperty("--hv-exit-h", `${item.node.offsetHeight}px`);
        item.node.dataset.hvState = "leaving";
        if (typeof window !== "undefined" && (window as { __liveDebug?: boolean }).__liveDebug === true) {
          console.debug(`[motion] leaving key=${item.node.dataset.hvKey} delay=${timing.delayMs} dur=${timing.durationMs}`);
        }
        const end = window.setTimeout(finalize, timing.durationMs);
        const pending = this.leaving.get(timing.key);
        if (pending) pending.end = end;
      }, timing.delayMs);

      this.leaving.set(timing.key, { delay, end: 0, item });
    }
  }

  private cancelLeaving(key: string): void {
    const pending = this.leaving.get(key);
    if (!pending) return;
    window.clearTimeout(pending.delay);
    if (pending.end) window.clearTimeout(pending.end);
    this.leaving.delete(key);
    pending.item.node.dataset.hvState = "idle";
    for (const name of ["--hv-exit-ms", "--hv-exit-h", "--hv-exit-from-opacity", "--hv-exit-from-transform", "--hv-exit-from-margin", "--hv-exit-content-opacity", "--hv-exit-content-transform"]) {
      pending.item.node.style.removeProperty(name);
    }
  }

  private teardown(key: string, item: Mounted, releaseContent = false): void {
    this.cancelFlip(item.node);
    try {
      // A shared entry may already have moved to another slot. Only release
      // content still owned by this row, on removal or explicit teardown.
      const keys = item.kind === "single" ? [key] : item.kind === "fold" ? item.keys : [];
      for (const entryKey of keys) {
        const entryHost = this.options.pool?.hostOf(entryKey);
        if (entryHost && item.node.contains(entryHost)
            && (releaseContent || (this.options.latestItem && !this.options.latestItem(entryKey)))) {
          this.options.pool!.release(entryKey);
        }
      }
      if (item.kind === "single") item.dispose?.();
      else if (item.kind === "fold") item.fold.dispose();
      else item.block.dispose();
    } catch (err) {
      console.warn(`[skeleton] 行 ${key} 销毁失败:`, err);
    }
    item.node.remove();
    this.mounted.delete(key);
  }
}

/**
 * Block view of one execution: head / body / foot are **created once** and only their content is
 * updated afterwards.
 *
 * This is also where "no collapsing while not terminal" lives: `update` forces expansion while
 * `ended === false`, and remembered display state cannot collapse it either.
 */
class RunBlockView {
  readonly root: HTMLElement;
  private readonly head: HTMLElement;
  private readonly body: HTMLElement;
  /** Collapsible process area (height 0 when collapsed). */
  private readonly foldHost: HTMLElement;
  /** Always-visible `pin` row area. */
  private readonly pinHost: HTMLElement;
  private readonly inner: HTMLElement;
  private foot: HTMLElement | null = null;
  private headStamp = "";
  private headDispose: (() => void) | undefined;
  private footStamp = "";
  private footDispose: (() => void) | undefined;
  private collapsed = false;
  /** The most recent process rows (nodes are destroyed on collapse but the data is kept, and expansion rebuilds from it). */
  private lastRows: ContentRow[] = [];
  /** Destroy timer used once the collapse animation ends. */
  private teardownTimer = 0;
  /** Timer that releases inner's overflow once the expand animation ends. */
  private settleTimer = 0;
  /** Collapsible process rows. */
  private readonly content: RenderList;
  /** `pin` rows (still visible while collapsed). */
  private readonly pinContent: RenderList;
  private readonly runId: string;

  constructor(
    private readonly options: RenderListOptions,
    run: TimelineRun,
    /** The row node (created and owned by the list; the block only attaches head/body/foot to it). */
    root: HTMLElement,
  ) {
    this.runId = run.runId;
    this.root = root;
    this.head = el("div", { data: { hv: "run-block-head", "hv-key": run.key } });
    /**
     * The body has two parts:
     *   - `run-block-fold`: the process (thinking/tools/intermediate content), **height 0 when
     *     collapsed**, animated through height;
     *   - `run-block-pin` : `pin` rows (this round's final conclusion, say), always visible.
     *
     * So collapsing is one height transition instead of every inner row fading out by itself — the
     * content no longer animates individually and the whole block grows/shrinks like a FoldPanel.
     */
    this.body = el("div", { data: { hv: "run-block-body" } });
    this.foldHost = el("div", { data: { hv: "run-block-fold" } });
    this.inner = el("div", { data: { hv: "run-block-inner" } });
    this.pinHost = el("div", { data: { hv: "run-block-pin" } });
    /**
     * Run blocks **carry no block-level spacer bar**: inner entries have their own pins (the ordinary
     * row rule in paintSingle), and in the expanded state they provide the surplus and the hand-over;
     * when the block collapses the process rows are destroyed and the pin row (final answer) stays
     * visible with its own pin, so the surplus never drops to zero. (A block-level pin with
     * owner=run used to be attached here; `top:100%` reached 350px below the block and left a large
     * empty area at the end of a conversation, so it was removed.)
     */
    this.foldHost.append(this.inner);
    this.body.append(this.foldHost, this.pinHost);
    this.root.append(this.head, this.body);

    this.pinContent = new RenderList(this.pinHost, {
      ...options,
      pool: options.pool,
      // The pin area holds only always-visible entries: the whole sub-list plays no entry animation
      noEnterAnimation: true,
    });

    this.content = new RenderList(this.inner, {
      ...options,
      pool: options.pool,
    });

    this.head.addEventListener("click", () => {
      // Not terminal: clicking does not collapse (the whole segment must stay visible)
      if (!this.ended) return;
      this.setCollapsed(!this.collapsed);
      this.options.displayMemory?.set(run.runId, !this.collapsed);
      // Process data may still be missing on expand: **the host decides whether to fetch it** (the
      // skeleton knows neither the paging rule nor the possible `loadState` values)
      if (!this.collapsed && this.options.runNeedsDetail?.(run.runId) === true) {
        this.options.host.onExpandRun?.(run.runId);
      }
    });
  }

  private ended = false;

  update(run: TimelineRun, rows: ContentRow[]): void {
    const ended = run.terminal === true;
    const showBoundaries = this.options.host.showRunBoundaries?.(run) ?? true;
    this.ended = ended && showBoundaries;

    if (showBoundaries) {
      if (!this.head.parentElement) this.root.prepend(this.head);
      const headStamp = `${run.rev}:${ended}`;
      if (headStamp !== this.headStamp) {
        this.headStamp = headStamp;
        this.headDispose = updateRenderer(this.head, this.headDispose,
          () => this.options.host.renderRun?.(run, this.head, "start"));
      }
    } else if (this.head.parentElement) {
      this.headDispose?.();
      this.headDispose = undefined;
      this.headStamp = "";
      this.head.replaceChildren();
      this.head.remove();
    }

    // Body: split in two by `pin` — process rows into the collapsible area, pin rows stay in the always-visible area
    const pinned = rows.filter((row) => isPinnedRow(row));
    const rest = rows.filter((row) => !isPinnedRow(row));
    // Process rows are built only in the expanded state (collapsed they would be destroyed immediately, wasting a render)
    this.lastRows = rest;
    this.pinContent.update(pinned);

    // Foot: appears when the run ends and boundaries are enabled.
    if (ended && showBoundaries) {
      if (!this.foot) {
        this.foot = el("div", { data: { hv: "run-block-foot" } });
        this.root.append(this.foot);
        this.footStamp = "";
      }
      const footStamp = `${run.rev}:${run.terminal}`;
      if (footStamp !== this.footStamp) {
        this.footStamp = footStamp;
        // Structural slots follow the same patch-or-dispose contract as entries.
        this.footDispose = updateRenderer(this.foot, this.footDispose,
          () => this.options.host.renderRun?.(run, this.foot!, "end"));
      }
    } else if (this.foot) {
      this.footDispose?.();
      this.footDispose = undefined;
      this.foot.remove();
      this.foot = null;
      this.footStamp = "";
    }

    /**
     * Collapsed state:
     *   - **not terminal forces expansion** (a running round must stay fully visible);
     *   - **terminal collapses by default** (down to head + final answer + foot);
     *   - once the user changed it by hand, that memory wins (`displayMemory`).
     */
    const remembered = this.options.displayMemory?.get(run.runId);
    const collapse = showBoundaries && ended && !(remembered ?? false);
    this.setCollapsed(collapse);

    this.root.dataset.hvRun = run.runId;
    this.root.dataset.hvEnded = ended ? "true" : "false";
    // The process load state is an opaque host-defined value: the skeleton only passes it through to the DOM for the host's CSS to hook
    this.root.dataset.hvLoad = run.loadState ?? "";
  }


  private setCollapsed(collapsed: boolean): void {
    const changed = this.collapsed !== collapsed;
    this.collapsed = collapsed;
    this.head.setAttribute("aria-expanded", collapsed ? "false" : "true");
    // Collapse = the collapsible area's height goes to zero (CSS transitions grid 0fr/1fr); the pin area is unaffected
    this.root.dataset.hvCollapsed = collapsed ? "true" : "false";

    if (collapsed) {
      // Keep the content during the animation ("vanishing while shrinking" looks bad) and destroy it
      // afterwards. inner's overflow is clipped to hidden right away: the 0fr collapse needs it for
      // clipping.
      this.inner.style.overflow = "hidden";
      if (changed) this.scheduleContentTeardown();
      return;
    }
    // Expand: cancel the pending destroy and rebuild the process rows from the latest data (same keys; the pin area was never touched)
    // Only an actual expand transition needs clipping and a settle timer. Streaming updates
    // of an already expanded run must neither restart that timer nor defer its pin geometry.
    if (changed) this.cancelContentTeardown();
    this.content.update(this.lastRows);
    if (!changed && !this.settleTimer) {
      this.inner.style.overflow = "visible";
      return;
    }
    /**
     * After the expand animation ends, release inner's overflow (visible) — only then can the block's
     * entry pins (absolute) reach outside inner and enlarge the scroll container. During the
     * animation it must stay hidden (0fr→1fr relies on it for clipping). Idempotent: when a timer is
     * already waiting it is not rescheduled (streaming updates are frequent).
     */
    if (!this.settleTimer) {
      const duration = this.options.host.foldDurationMs ?? 200;
      this.settleTimer = window.setTimeout(() => {
        this.settleTimer = 0;
        if (!this.collapsed) this.inner.style.overflow = "visible";
      }, duration + 30);
    }
  }

  /**
   * **Destroy the process rows** once the collapse animation ends.
   *
   * Same rule as fold groups: content that is not visible should stop occupying the DOM, memory,
   * animations and subscriptions. `lastRows` (the data) is kept so expansion can rebuild from it;
   * `pin` rows are never destroyed.
   */
  private scheduleContentTeardown(): void {
    this.cancelContentTeardown();
    const duration = this.options.host.foldDurationMs ?? 200;
    this.teardownTimer = window.setTimeout(() => {
      this.teardownTimer = 0;
      if (!this.collapsed) return;
      this.disposeContent();
    }, duration + 30);
  }

  private cancelContentTeardown(): void {
    if (this.teardownTimer) {
      window.clearTimeout(this.teardownTimer);
      this.teardownTimer = 0;
    }
    if (this.settleTimer) {
      window.clearTimeout(this.settleTimer);
      this.settleTimer = 0;
    }
  }

  /** Releases this execution's process content, including shared instances parked in detached old rows. */
  private disposeContent(): void {
    this.content.dispose();
    const pool = this.options.pool;
    if (!pool) return;
    for (const row of this.lastRows) {
      const entries = row.kind === "single" ? [row.item] : row.items;
      for (const entry of entries) {
        const host = pool.hostOf(entry.key);
        if (!host || host.isConnected) continue;
        const current = this.options.latestItem?.(entry.key);
        // A staging host already migrated to another execution belongs to its new owner; visible slots are out of scope for this release.
        if (current && current.runKey !== this.runId) continue;
        pool.release(entry.key);
      }
    }
  }


  pruneTransferredRows(): void {
    this.content.pruneTransferredRows();
    this.pinContent.pruneTransferredRows();
  }

  dispose(): void {
    this.cancelContentTeardown();
    this.headDispose?.();
    this.headDispose = undefined;
    this.footDispose?.();
    this.footDispose = undefined;
    this.disposeContent();
    this.pinContent.dispose();
  }
}

export { RunBlockView };
