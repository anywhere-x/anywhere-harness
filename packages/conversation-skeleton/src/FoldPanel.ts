/**
 * FoldPanel: an exploration group (folding the **consecutive work entries** of one run into a group).
 *
 * Why it exists: most entries of a run are "process" — thinking, tool calls, tool output. The user
 * cares about "what this round did and what came out of it", so the process should be collapsible.
 * The old UI called it an exploration group; here it is a fold panel, same semantics.
 *
 * The skeleton is responsible only for: which entries belong to the group, which numbers the group's
 * summary row shows, and which slot is swapped on expand/collapse. **What the group looks like, how
 * the summary row is laid out, and how child entries are painted are all decided by the renderers the
 * host injects.**
 */

import { browserOps, el, setData, setText, updateRenderer } from "./dom.js";
import { EntryRegistry } from "./EntryRegistry.js";
import { FoldMotion } from "./foldMotion.js";
import { createPin, ensurePin, ensureRelative, removePin } from "./pin.js";
import type { SkeletonAction, TimelineNode, TimelineRun } from "./model.js";

/** Rendering capabilities the host gives the skeleton (the skeleton holds no styles and no card implementations). */
export interface RenderHost {
  /** Render one entry into the given container (the host decides bubble/card DOM and styles). */
  renderItem(entry: TimelineNode, host: HTMLElement): void | (() => void);
  /** Choose whether a run has a collapsible head and a footer. Without them, its content stays visible. */
  showRunBoundaries?(item: TimelineRun): boolean;
  /** Render a run boundary: `part` says whether to paint the head or the tail (of the same run card). */
  renderRun?(item: TimelineRun, host: HTMLElement, part: "start" | "end"): void | (() => void);
  /** Notify the host to fetch process data when it is needed (lazy loading). */
  onExpandRun?(runId: string): void;
  /**
   * Render the fold head (optional). What it gets is the **raw entry plus the expanded state**; the
   * summary text and visuals are computed by the host. The skeleton only guarantees when to notify
   * and when to swap slots.
   */
  renderFoldHead?(ctx: { items: TimelineNode[]; cluster?: string; expanded: boolean; key: string; onToggle?: () => void }, host: HTMLElement): void | (() => void);
  /** User actions (resend / undo / fork / answer…); the skeleton only dispatches them and never executes them. */
  onAction?(action: SkeletonAction): void;
  /**
   * Memory of fold choices (implemented by the host).
   *
   * The skeleton owns "when to read and when to write", the host owns "where to store it" — neither
   * the engine nor the data layer takes part, because "which group the user folded" is a UI
   * preference, not a fact of the conversation.
   */
  foldMemory?: import("./model.js").DisplayMemory;
  /**
   * Duration of entry enter/leave animations (ms). The skeleton uses it to mark `entering`/`leaving`
   * and to delay removal.
   *
   * `exitDwellMs` is the **dwell cap before leaving** (the longest pause when nothing follows): it is
   * a feel knob — larger values make entries pause before going (perceived as slower), smaller values
   * are crisper. Omit it to use the skeleton default.
   */
  /** Fold animation duration (ms, default 180). */
  foldDurationMs?: number;
  entryMotion?: { enterMs?: number; exitMs?: number; exitDwellMs?: number };
  /** Class hooks used by the skeleton (empty by default — no injection means no classes). */
  classes?: {
    runBody?: string;
    fold?: string;
    foldHead?: string;
    foldBody?: string;
    /** Pin bar (not interactive; no class unless injected; the height is already inline, the class only extends styling). */
    pin?: string;
  };
  /**
   * Pin bar height (a CSS length such as `"150px"`).
   *
   * Ordinary entries default to `var(--hv-pin-h, 180px)` (product policy: 150px).
   * Fold groups independently default to `var(--hv-fold-pin-h, 250px)`.
   * An explicit value overrides both defaults.
   */
  pinHeight?: string;
}

/** Fold group: one head (summary/toggle) + one body (child entry slot) + one pin (pin bar). */
export class FoldPanel {
  readonly root: HTMLElement;
  private readonly head: HTMLElement;
  private readonly body: HTMLElement;
  private readonly inner: HTMLElement;
  /**
   * Pin bar: absolute, out of the document flow, non-interactive (`pointer-events: none` is enforced by
   * host CSS; the skeleton only guarantees it has no child content and never enters the Tab order). When
   * the group is collapsed it still holds the ancestor scroll container's range open — entries entering
   * and leaving the group, and the group's own expand/collapse, no longer make the scrollbar stretch and
   * shrink constantly.
   */
  private readonly pin: HTMLElement;
  /** The whole lifecycle of child entries (create/update/suspend/destroy) is delegated to the registry. */
  private readonly registry: EntryRegistry<TimelineNode, HTMLElement>;
  /** Key of the expanded-state memory (the user's choice has the highest priority). */
  private memoryKey = "";
  /** The fold animation state machine (phase + duration; the content policy drives the registry directly). */
  private readonly motion: FoldMotion;
  private entriesData: TimelineNode[] = [];
  private cluster?: string;
  /** Entry keys owned by this group (explicit under a shared pool, otherwise out-of-block entries get hit). */
  private managedKeys = new Set<string>();
  private signature = "";
  private headDispose: (() => void) | undefined;
  /** Own pool or shared pool: only a self-created pool is cleaned up when this group is destroyed. */
  private readonly ownsRegistry: boolean;

  constructor(
    private readonly host: RenderHost,
    private readonly groupKey: string,
    /** Structural scope of the fold memory. */
    private readonly facts: { runKey: string; hasEntry?: (key: string) => boolean },
    /**
     * Shared node pool (optional): when given, it shares one registry with out-of-block entries — "an
     * entry moving from outside a block into a group" is then **the same DOM node moving**; when
     * omitted, this group creates, manages, and destroys its own.
     *
     * It is a parameter rather than something read off the host object so that the skeleton depends only
     * on **explicit contracts**: the host need not turn into a writable container just to support this.
     */
    sharedRegistry?: EntryRegistry<TimelineNode, HTMLElement>,
  ) {
    this.ownsRegistry = !sharedRegistry;
    this.root = el("div", {
      data: { hv: "fold", "hv-key": groupKey, "hv-expanded": "false", "hv-phase": "closed" },
      className: host.classes?.fold,
    });
    this.head = el("button", {
      data: { hv: "fold-head" },
      className: host.classes?.foldHead,
      attrs: { type: "button", "aria-expanded": "false" },
    });
    this.body = el("div", {
      data: { hv: "fold-body" },
      className: host.classes?.foldBody,
    });
    this.inner = el("div", { data: { hv: "fold-inner" } });
    this.body.append(this.inner);
    // Pin bar: **mounted below the head, not inside the collapsible body** — collapsing/expanding the
    // group does not affect its existence. Anchor `top:100%` (extending from the group's bottom): against
    // the summary row's bottom when collapsed and against the content's bottom when expanded, so entries
    // entering and leaving the group (churn) are always covered — which is why in-group entries need no
    // pin of their own (and inner's overflow:hidden cannot clip it either, since the pin is outside body).
    this.pin = createPin(
      { owner: "fold", height: host.pinHeight ?? "var(--hv-fold-pin-h, 250px)", className: host.classes?.pin, anchorTop: "100%" },
      el("div"),
    );
    ensureRelative(this.root);

    // In-group entries and outer entries share **one node pool** (passed explicitly): that way "moving
    // from outside a block into a group" moves the same DOM node (no destroy, no rebuild). Without
    // injection it falls back to its own pool.
    this.registry = sharedRegistry ?? new EntryRegistry<TimelineNode, HTMLElement>({
      parent: this.inner,
      ops: browserOps,
      // Enter/leave durations come from the host: in-group and outer entries use the same values
      motion: host.entryMotion,
      // In-group entries use **the same** host render hooks as outer entries; the return value is handed
      // to the registry as a disposer. pins are not wrapped here: render does not distinguish row kinds
      // (an indent row must drop its pin before being moved in, see update).
      render: (entry, entryHost) => this.host.renderItem(entry, entryHost),
    });
    this.motion = new FoldMotion(
      {
        // Expand: attach content into the empty shell first (content does not wait for the animation) — the registry resumes from the suspended state
        onOpenedByUser: () => {
          // While collapsed the inner nodes are already destroyed, so rebuild them from the data here (a one-off cost in exchange for zero occupancy while collapsed)
          this.syncEntries();
        },
        // Collapse: content is kept during the animation (otherwise "content vanishes instantly while the shell is still collapsing")
        onWillClose: () => {},
        /**
         * Animation finished: **destroy the inner entries** (call their disposers, remove them from the
         * document).
         *
         * Only its own batch is destroyed (the shared pool still holds out-of-block entries); on expand,
         * `sync` rebuilds them from the data. Content is kept during the animation, so "disappearing while
         * collapsing" never happens here.
         */
        onClosedFinally: () => {
          // Closing may overlap a move to another slot. Only destroy the
          // entries still physically owned by this group.
          this.registry.destroyMany([...this.managedKeys].filter((key) => {
            const entryHost = this.registry.hostOf(key);
            return entryHost !== undefined && this.inner.contains(entryHost);
          }));
          this.managedKeys = new Set();
        },
      },
      {
        durationMs: host.foldDurationMs ?? 180,
        /**
         * A phase change only touches **data attributes** and never repaints the head.
         *
         * The expanded state drives styles (arrow rotation, etc.) through `data-hv-expanded`. Repainting the
         * head here would mean `replaceChildren()` plus remounting the host content on every click — clicking
         * repeatedly unmounts and rebuilds repeatedly, and a host (Vue component) unmounting after its
         * container was emptied throws `nextSibling of null`; the exception bubbles up and aborts rendering of
         * the whole page ("a few clicks and all the content is gone").
         */
        onPhase: (phase, expanded) => {
          setData(this.root, "hv-phase", phase);
          setData(this.root, "hv-expanded", expanded ? "true" : "false");
          this.head.setAttribute("aria-expanded", expanded ? "true" : "false");
          /**
           * inner's overflow switches by phase: `hidden` is the clipping condition for the 0fr→1fr fold
           * animation and is needed only **during the animation** (opening/closing); the stable `open` state
           * lets it through as `visible` — only then can an in-group entry's pin (absolute) escape inner and
           * prop the scroll container open. In the stable collapsed state (closed) the entries are already
           * destroyed, so hidden or not does not matter; keeping it hidden puts the clipping condition for the
           * next expand animation in place immediately.
           */
          this.inner.style.overflow = phase === "open" ? "visible" : "hidden";
        },
      },
    );

    // Initially expanded = memory first → policy; the memory key includes the run id so rounds do not bleed into each other
    this.memoryKey = `${facts.runKey}:${groupKey}`;
    // Whether expanded = the user's memory wins, otherwise collapsed by default (only one summary row).
    //
    // "In progress" entries never appear inside a group: `derive.ts` accumulates only **final** entries into
    // a segment, while non-final tools/thinking get their own rows. So no exception for "visible progress"
    // is needed here.
    const startExpanded = host.foldMemory?.get(this.memoryKey) ?? false;

    this.head.addEventListener("click", (event) => {
      /**
       * The host may have mounted a whole block of its own interaction into the head (for example the former
       * `ExplorationGroup`, whose inner button emits toggle itself). In that case **only its own emission
       * counts** — otherwise one click takes two paths, toggling twice amounts to no click, and the next
       * click would clear the content because the state and the DOM are out of sync.
       */
      const fromHostControl = (event.target as HTMLElement | null)
        ?.closest?.("[data-fold-own-toggle]");
      if (fromHostControl) return;
      this.toggleOnce();
    });
    this.root.append(this.head, this.pin, this.body);
    if (startExpanded) {
      // The first render is already the expanded state: no animation (there is no "collapsed → expanded" event)
      this.motion.open();
    }
  }

  /** Repaint the summary and child entries (entries with the same key reuse their nodes). */
  update(entries: TimelineNode[], cluster?: string): void {
    this.entriesData = entries;
    const signature = entries.map((entry) => `${entry.key}@${entry.rev}`).join("|");
    if (signature !== this.signature || cluster !== this.cluster) {
      this.signature = signature;
      this.cluster = cluster;
      // **Move nodes only in the expanded state**: stuffing them into a hidden container while collapsed looks
      // like "the card vanished into thin air". While collapsed the nodes stay in the pool and are attached at
      // the moment of expansion (same instance, content not repainted).
      if (this.motion.expanded) this.syncEntries();
      this.paintHead();
    }
  }

  /**
   * Align in-group entries and top up their pins.
   *
   * An entry may have carried a pin before entering the group (the regular row rule); on the way in it is
   * removed uniformly and re-attached by the group rules: in-group entries **do** need a pin (when an expanded
   * group is very long, the group pin only extends from the group's top and the tail entries fall outside its
   * coverage, so they continue it with their own); but when the group is collapsed the entries are destroyed
   * and their pins disappear with them, leaving the pinning to the group pin (owner=fold, always present) —
   * each of the two states is stable in its own way.
   */
  /**
   * Align in-group entries and top up their pins.
   *
   * An entry may have carried a pin before entering the group (the regular row rule); on the way in it is
   * removed uniformly and re-attached by the group rules: **in-group entries need their own pin** — the group
   * pin (top:100%) only hugs the group's bottom, so in a long expanded group the middle/tail entries would hug
   * the viewport bottom when scrolled down, which looks bad; an entry's own pin keeps slack at every position
   * inside the group. The clipping problem is solved by the phase switch: in the stable open state inner's
   * overflow lets through visible (see onPhase), so the pin can escape.
   */
  private syncEntries(): void {
    // A shared group's former member can still belong to the conversation and
    // be moving to another row. Only retire keys absent from the whole source.
    const retired = this.ownsRegistry ? this.managedKeys
      : [...this.managedKeys].filter((key) => !this.facts.hasEntry?.(key));
    this.registry.sync(this.entriesData, this.inner, retired);
    this.managedKeys = new Set(this.entriesData.map((entry) => entry.key));
    for (const entry of this.entriesData) {
      const hostEl = this.registry.hostOf(entry.key);
      if (!hostEl) continue;
      removePin(hostEl);
      ensurePin(hostEl, { owner: "entry", height: this.host.pinHeight });
    }
  }

  /**
   * Toggle once: **the single entry point for a click**.
   *
   * The host handed the whole head to the original component (the `ExplorationGroup` button emits toggle
   * itself), so the skeleton's head listener must stand down — toggling on both paths cancels out.
   */
  private toggleOnce(): void {
    this.motion.toggle();
    this.host.foldMemory?.set(this.memoryKey, this.motion.expanded);
  }

  setExpanded(expanded: boolean): void {
    if (expanded) this.motion.open();
    else this.motion.close();
  }

  get isExpanded(): boolean {
    return this.motion.expanded;
  }

  /** Unmount: stop the phase machine. **Instances in the shared pool are not destroyed here** (that would take out-of-block entries with them). */
  dispose(): void {
    this.motion.cancel();
    this.headDispose?.();
    this.headDispose = undefined;
    if (this.ownsRegistry) this.registry.disposeAll();
  }

  private paintHead(): void {
    /**
     * **Do not empty the head container**: the host is either plain DOM (which clears itself) or a Vue component
     * (updated by patching). Emptying it here would wipe Vue's mount point, and unmounting then throws
     * `nextSibling of null`, whose exception bubbles up and aborts rendering of the whole page.
     */
    if (this.host.renderFoldHead) {
      this.headDispose = updateRenderer(this.head, this.headDispose, () => this.host.renderFoldHead!(
        {
          items: this.entriesData,
          cluster: this.cluster,
          expanded: this.motion.expanded,
          key: this.groupKey,
          // The original component's head button emits toggle itself: mark it as "handled by itself" so the skeleton does not process it again
          onToggle: () => this.toggleOnce(),
        },
        this.head,
      ));
    } else {
      // A language-neutral count; the host supplies localized fold headings.
      setText(this.head, `${this.motion.expanded ? "▾" : "▸"} ${this.entriesData.length}`);
    }
    setData(this.head, "hv-count", String(this.entriesData.length));
    setData(this.head, "hv-expanded", this.motion.expanded ? "true" : "false");
  }
}
