/**
 * FoldPanel's motion state machine (pure logic, no CSS numbers).
 *
 * The skeleton only decides "when to open, when content may be destroyed, when opening is
 * really finished"; **duration and easing belong to the host's CSS** (the skeleton reads
 * the duration into JS only to decide "when it has finished").
 *
 * Expand/collapse is not binary but four phases — because the presence of content must
 * line up with what is visible during the motion:
 *
 *   closed ──open()──▶ opening ──(duration elapsed)──▶ open
 *     ▲                                                   │
 *     └──(duration elapsed)── closing ◀────close()────────┘
 *
 * Which yields two content policies (implemented by the skeleton, see FoldPanel):
 *   - **on expand, build content before animating**: content exists as soon as `opening`
 *     starts, otherwise the animation would run on an empty shell;
 *   - **on collapse, animate before destroying**: content is kept during `closing` and
 *     destroyed only after the duration elapses, otherwise you see "content vanishes
 *     instantly while the shell is still slowly collapsing".
 *
 * Interruption: a collapse during `opening` goes straight to `closing` (never through
 * open); an expand during `closing` goes to `opening` (no waiting inside closing). Both
 * continue from the currently visible height, so the visuals do not jump.
 */

export type FoldPhase = "closed" | "opening" | "open" | "closing";

export interface FoldMotionOptions {
  /** Expand/collapse duration in milliseconds. Defaults to 180ms: short enough not to get in the way, long enough to be seen. */
  durationMs?: number;
  /** Whether to respect `prefers-reduced-motion` (default true: when motion is off, jump straight to the end state). */
  respectReducedMotion?: boolean;
  /** Media query reader (injectable for tests; defaults to window.matchMedia). */
  prefersReducedMotion?: () => boolean;
  /** Timer (injectable for tests). */
  setTimeoutFn?: (fn: () => void, ms: number) => number;
  clearTimeoutFn?: (handle: number) => void;
  /** Phase change notification (the host can use it to sync aria, pause animations, and so on). */
  onPhase?: (phase: FoldPhase, expanded: boolean) => void;
}

/** The expand/collapse **content policy**: when to attach content, when to destroy it. */
export interface FoldContentPolicy {
  onOpenedByUser(): void;
  onWillClose(): void;
  onClosedFinally(): void;
}

export class FoldMotion {
  private phase: FoldPhase = "closed";
  private timer: number | null = null;
  private readonly duration: number;

  constructor(
    private readonly content: FoldContentPolicy,
    private readonly options: FoldMotionOptions = {},
  ) {
    this.duration = Math.max(0, options.durationMs ?? 180);
  }

  get current(): FoldPhase {
    return this.phase;
  }

  get expanded(): boolean {
    return this.phase === "opening" || this.phase === "open";
  }

  /** The user toggled the switch: the current phase decides which direction to go. */
  toggle(): void {
    if (this.expanded) this.close();
    else this.open();
  }

  open(): void {
    if (this.phase === "opening" || this.phase === "open") return;
    this.enter("opening");
    // Attach content first when expanding: the content must be visible growing during the animation
    this.content.onOpenedByUser();
    if (this.skipAnimation()) {
      this.enter("open");
      return;
    }
    this.after(this.duration, () => this.enter("open"));
  }

  close(): void {
    if (this.phase === "closing" || this.phase === "closed") return;
    this.enter("closing");
    // Keep content while collapsing and destroy it after the motion ends (otherwise "content vanishes, shell still collapsing")
    this.content.onWillClose();
    if (this.skipAnimation()) {
      this.finishClose();
      return;
    }
    this.after(this.duration, () => this.finishClose());
  }

  /** Jump straight to the end state (called on unmount or route change; does not trigger the destroy policy). */
  cancel(): void {
    this.clearTimer();
    this.phase = this.expanded ? "open" : "closed";
  }

  private finishClose(): void {
    this.enter("closed");
    this.content.onClosedFinally();
  }

  private enter(phase: FoldPhase): void {
    if (this.phase === phase) return;
    this.phase = phase;
    this.options.onPhase?.(phase, this.expanded);
  }

  private after(ms: number, fn: () => void): void {
    this.clearTimer();
    const schedule = this.options.setTimeoutFn
      ?? ((cb: () => void, delay: number) => setTimeout(cb, delay) as unknown as number);
    this.timer = schedule(fn, ms);
  }

  private clearTimer(): void {
    if (this.timer === null) return;
    const clear = this.options.clearTimeoutFn
      ?? ((handle: number) => clearTimeout(handle as unknown as ReturnType<typeof setTimeout>));
    clear(this.timer);
    this.timer = null;
  }

  private skipAnimation(): boolean {
    if (this.duration === 0) return true;
    if ((this.options.respectReducedMotion ?? true) && this.reducedMotion()) return true;
    return false;
  }

  private reducedMotion(): boolean {
    if (this.options.prefersReducedMotion) return this.options.prefersReducedMotion();
    if (typeof window === "undefined" || typeof window.matchMedia !== "function") return false;
    return window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  }
}

/**
 * FoldPanel's **visual contract** (the skeleton fixes only structure and hooks, never colors
 * or fonts):
 *
 * ```html
 * <div data-hv="fold" data-hv-phase="closed|opening|open|closing" data-hv-expanded="true|false">
 *   <button data-hv="fold-head" aria-expanded="true|false">
 *     …numbers in the summary are written by the skeleton as CSS variables (which ones is up to the host)…
 *   </button>
 *   <div data-hv="pin" data-owner="fold" aria-hidden="true"></div>  <!-- pin bar: below the title, fixed, absolute -->
 *   <div data-hv="fold-body" style="--hv-fold-ms: 180ms">
 *     …entries…
 *   </div>
 * </div>
 * ```
 *
 * The host needs only two CSS rules for the motion (the skeleton already exposes phase and
 * duration as data attributes / custom properties):
 *
 * ```css
 * [data-hv="fold-body"]{
 *   display:grid; grid-template-rows:0fr;
 *   transition:grid-template-rows var(--hv-fold-ms,180ms) ease;
 * }
 * [data-hv="fold"][data-hv-expanded="true"] [data-hv="fold-body"]{ grid-template-rows:1fr; }
 * [data-hv="fold-body"] > * { overflow:hidden; }   // required for the 0fr→1fr motion
 * @media (prefers-reduced-motion: reduce){
 *   [data-hv="fold-body"]{ transition:none; }
 * }
 * ```
 *
 * Why `grid-template-rows: 0fr → 1fr` instead of `max-height`: with an unknown content
 * height, `max-height` only allows guessing an upper bound, which yields a laggy "fast then
 * flat" feel while collapsing; `0fr→1fr` is interpolated by the browser against the real
 * height, so expand and collapse are both even, and no JS height measurement is needed (no
 * ResizeObserver, hence no extra logic to recompute height when content changes).
 */
