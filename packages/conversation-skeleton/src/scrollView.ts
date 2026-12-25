/**
 * The skeleton's built-in scroll controller (**pure JS: no framework dependency, no product
 * vocabulary, drawing no UI of its own**).
 *
 * It solves exactly three problems:
 *
 *   1. **Follow lock (stick)**: while pinned to the bottom, content growth is followed; as soon as
 *      the user scrolls up the lock is released immediately and later content changes no longer
 *      move the viewport (this is the root fix for "scrolling back through history and being
 *      dragged to the bottom"). **While the lock is on, a resident rAF loop aligns the bottom every
 *      frame** and stops as soon as the lock turns off — it observes no DOM at all, so content
 *      growth, container resizes, and estimate-to-real late layout need no notification.
 *   2. **Position callbacks**: reaching the top → `onReachTop` (the outside fetches an earlier
 *      page); lock or button-visibility changes → `onStickChange` / `onStateChange` (the outside
 *      decides whether to show the jump-to-bottom button).
 *   3. **Programmatic scrolling**: fixed-duration entry navigation, `scrollToBottom()`, plus
 *      `markHeight() / restoreHeight()` to preserve the reading position when inserting earlier content.
 *
 * Explicitly not done: no buttons, no styles, not a single string of copy, no knowledge of entries,
 * no knowledge of conversations. What the jump-to-bottom button looks like, where it sits, and what
 * it says all belong to the host.
 *
 * Dependencies are taken only from `container.ownerDocument.defaultView` (never the global
 * `window`), so it also runs outside a browser (test doubles).
 */

/** One scroll snapshot: for the host to render the jump-to-bottom button / progress. */
export interface ScrollViewState {
  /** Follow lock: an **intent**, not a pixel distance (true when pinned to the bottom). */
  stuck: boolean;
  /** Distance to the bottom in px (>= 0). */
  distanceToBottom: number;
  /** Whether within the top threshold. */
  atTop: boolean;
  /** Suggested jump-to-bottom button visibility: follow released and already off the bottom. */
  showScrollButton: boolean;
}

/** Callbacks the host may attach (all optional; the skeleton depends on none of them). */
export interface ScrollViewCallbacks {
  /** Full state change. */
  onStateChange?(state: ScrollViewState): void;
  /** Follow lock change: `false` = the user left the bottom (which can drive the jump-to-bottom button). */
  onStickChange?(stuck: boolean): void;
  /** Reached the top: the outside fetches an earlier page here (the skeleton does not care whether a next page exists). */
  onReachTop?(): void;
}

export interface ScrollViewOptions extends ScrollViewCallbacks {
  /** Within how many px of the bottom counts as pinned (default 80). */
  bottomThreshold?: number;
  /** Within how many px of the top counts as the top (default 64). */
  topThreshold?: number;
  /** Turn off smooth scrolling (`prefers-reduced-motion` or tests). */
  reducedMotion?: boolean;
}

const DEFAULT_BOTTOM_THRESHOLD = 80;
const DEFAULT_TOP_THRESHOLD = 64;
const SETTLE_DELAY_MS = 200;
/** Keys that scroll upward — equivalent to a wheel scroll up, releasing the follow lock. */
const SCROLL_UP_KEYS = new Set(["PageUp", "Home", "ArrowUp"]);
/** Keys that scroll downward — once the scroll settles, position decides whether the follow lock is restored. */
const SCROLL_DOWN_KEYS = new Set(["PageDown", "End", "ArrowDown"]);

type ScrollHost = HTMLElement & { ownerDocument?: Document | null };

/** Get the window the container belongs to (a test double may have no ownerDocument; falls back to the global window). */
function viewOf(container: HTMLElement): (Window & typeof globalThis) | null {
  const docView = (container as ScrollHost).ownerDocument?.defaultView;
  if (docView) return docView as (Window & typeof globalThis);
  const globalView = (globalThis as { window?: unknown }).window;
  return (globalView as (Window & typeof globalThis) | undefined) ?? null;
}

function rafOf(view: (Window & typeof globalThis) | null): (fn: FrameRequestCallback) => number {
  const raf = view?.requestAnimationFrame ?? (globalThis as { requestAnimationFrame?: typeof requestAnimationFrame }).requestAnimationFrame;
  return raf ? raf.bind(view ?? globalThis) : ((fn) => setTimeout(() => fn(Date.now()), 16) as unknown as number);
}

function cafOf(view: (Window & typeof globalThis) | null): (id: number) => void {
  const caf = view?.cancelAnimationFrame ?? (globalThis as { cancelAnimationFrame?: typeof cancelAnimationFrame }).cancelAnimationFrame;
  return caf ? caf.bind(view ?? globalThis) : ((id) => clearTimeout(id));
}

function normalizeWheelDeltaY(event: WheelEvent, container: HTMLElement): number {
  const deltaMode = event.deltaMode;
  if (deltaMode === 1) return event.deltaY * 16;               // DOM_DELTA_LINE
  if (deltaMode === 2) return event.deltaY * container.clientHeight; // DOM_DELTA_PAGE
  return event.deltaY;
}

function isViewportScrollbarMouseDown(event: MouseEvent, container: HTMLElement): boolean {
  if (event.target !== container) return false;
  const { right } = container.getBoundingClientRect();
  return event.clientX >= right - (container.offsetWidth - container.clientWidth);
}

function resolveOverflowY(node: HTMLElement): string {
  const view = node.ownerDocument?.defaultView;
  if (view && typeof view.getComputedStyle === "function") {
    return view.getComputedStyle(node).overflowY;
  }
  return node.style?.overflowY || "visible";
}

/**
 * Whether a nested scroll container under the event target can consume this scroll (there is still
 * slack in that direction). If it can, this wheel belongs to the inner element (thinking box, code
 * block, overlay list), and the outer viewport neither scrolls nor changes its follow state.
 */
function canNestedScrollConsume(event: WheelEvent, container: HTMLElement): boolean {
  if (event.deltaY === 0) return false;
  let node: Element | null = event.target instanceof Element ? event.target : null;
  while (node && node !== container) {
    if (node instanceof HTMLElement && node.scrollHeight > node.clientHeight + 1) {
      const overflowY = resolveOverflowY(node);
      if (overflowY === "auto" || overflowY === "scroll" || overflowY === "overlay") {
        const room = event.deltaY < 0
          ? node.scrollTop > 0
          : node.scrollTop + node.clientHeight < node.scrollHeight - 1;
        if (room) return true;
      }
    }
    node = node.parentElement;
  }
  return false;
}

/**
 * Scroll controller: one instance manages one scroll container.
 *
 * The entire relationship with the host is the callbacks given at construction plus three methods
 * (`scrollToBottom` / `releaseFollow` / `markHeight` + `restoreHeight`). The skeleton's
 * `ConversationView` uses it; a host that wants to manage scrolling itself simply does not pass it.
 */
export class ScrollView {
  private readonly options: ScrollViewOptions;
  private container: HTMLElement | null = null;
  private view: (Window & typeof globalThis) | null = null;
  private raf: (fn: FrameRequestCallback) => number = rafOf(null);
  private caf: (id: number) => void = cafOf(null);

  /**
   * The **resident frame loop** for bottom following: it runs while the lock is on and stops when
   * the lock turns off; it is the only loop that writes scrollTop. Each frame reads the real
   * geometry before deciding whether to write, so it observes no DOM changes at all — content
   * growth, container growing or shrinking (window resize / split panes), estimate-to-real, and late
   * layout are all absorbed on the next frame.
   */
  private followRafId: number | null = null;
  /** Easing belongs only to an explicit jump, never to initial history or later layout growth. */
  private easeToBottom = false;
  /** Explicit navigation has a fixed duration independent of the distance. */
  private navigationRafId: number | null = null;
  /** Prefix insertions translate the entire active path without changing its clock. */
  private navigationPath: { offset: number } | null = null;
  /** Whether "pinned" has already been reported to the host (so the resident loop does not refresh state every frame). */
  private reachedBottomReported = false;
  private downWheelResetTimeout: ReturnType<typeof setTimeout> | null = null;
  private downWheelStartScrollTop: number | null = null;
  private downWheelDeltaY = 0;
  private scrollbarDragActive = false;
  private touchActive = false;
  private touchReleased = false;
  private touchLastY = 0;

  private currentState: ScrollViewState = {
    stuck: true,
    distanceToBottom: 0,
    atTop: false,
    showScrollButton: false,
  };

  /** Reconciliation frame after a keyboard scroll settles — key-driven scrolling fires no wheel event, so the next frame must read the real position. */
  private keyScrollRaf: number | null = null;
  /** Position-sampling frame for scroll events (only for top detection and state reporting, never for the follow lock). */
  private scrollProbeRaf: number | null = null;
  /** Whether it was at the top last time: `onReachTop` fires only once, when entering the top. */
  private atTop = false;
  /** Paging cooldown: after `onReachTop` fires, the controller must leave the top before it can fire again. */
  private reachTopArmed = true;

  constructor(options: ScrollViewOptions = {}) {
    this.options = {
      bottomThreshold: DEFAULT_BOTTOM_THRESHOLD,
      topThreshold: DEFAULT_TOP_THRESHOLD,
      ...options,
    };
  }

  get attached(): boolean {
    return this.container !== null;
  }

  get state(): ScrollViewState {
    return { ...this.currentState };
  }

  attach(container: HTMLElement): void {
    if (this.container === container) return;
    this.detach();
    this.container = container;
    this.view = viewOf(container);
    this.raf = rafOf(this.view);
    this.caf = cafOf(this.view);

    container.addEventListener("mousedown", this.handleMouseDown);
    container.addEventListener("wheel", this.handleWheel, { passive: true });
    container.addEventListener("keydown", this.handleKeyDown);
    container.addEventListener("scroll", this.handleScroll, { passive: true });
    container.addEventListener("touchstart", this.handleTouchStart, { passive: true });
    container.addEventListener("touchmove", this.handleTouchMove, { passive: true });
    container.addEventListener("touchend", this.handleTouchEnd, { passive: true });
    container.addEventListener("touchcancel", this.handleTouchEnd, { passive: true });
    this.view?.addEventListener("mouseup", this.handleMouseUp);

    this.atTop = false;
    this.reachTopArmed = true;
    this.updateStick(true, false);
    // On first mount, pin to the bottom directly: write one frame synchronously, then let the resident follow loop absorb late layout frame by frame.
    this.pinToBottom();
  }

  detach(): void {
    if (this.container) {
      this.container.removeEventListener("mousedown", this.handleMouseDown);
      this.container.removeEventListener("wheel", this.handleWheel);
      this.container.removeEventListener("keydown", this.handleKeyDown);
      this.container.removeEventListener("scroll", this.handleScroll);
      this.container.removeEventListener("touchstart", this.handleTouchStart);
      this.container.removeEventListener("touchmove", this.handleTouchMove);
      this.container.removeEventListener("touchend", this.handleTouchEnd);
      this.container.removeEventListener("touchcancel", this.handleTouchEnd);
      this.container = null;
    }
    this.view?.removeEventListener("mouseup", this.handleMouseUp);
    this.cancelNavigation();
    this.stopFollowLoop();
    this.cancelKeyScrollFrame();
    this.cancelScrollProbe();
    this.resetDownWheelDelta();
    this.scrollbarDragActive = false;
    this.touchActive = false;
    this.touchReleased = false;
    this.atTop = false;
    this.reachTopArmed = true;
  }

  /** Release means destroy (called on host unmount). */
  dispose(): void {
    this.detach();
  }

  checkIsAtBottom(): boolean {
    const c = this.container;
    if (!c) return true;
    const threshold = this.options.bottomThreshold ?? DEFAULT_BOTTOM_THRESHOLD;
    return c.scrollHeight - c.scrollTop - c.clientHeight <= threshold;
  }

  /** Distance to the bottom in px. */
  distanceToBottom(): number {
    const c = this.container;
    if (!c) return 0;
    return Math.max(0, c.scrollHeight - c.scrollTop - c.clientHeight);
  }

  /**
   * Scroll to the bottom: `immediate` is for the first screen, conversation switches, and after
   * loading history (no easing wait). Calling it is equivalent to "restore following".
   */
  scrollToBottom(immediate = false): void {
    this.cancelNavigation();
    this.updateStick(true, false);
    if (immediate || this.options.reducedMotion) {
      this.pinToBottom();
      return;
    }
    this.easeToBottom = true;
    this.startFollowLoop();
  }

  /** Locate within this viewport only; navigation never scrolls ancestor panes. */
  scrollToElement(target: HTMLElement | Range, block: "center" | "start", behavior: ScrollBehavior): void {
    const c = this.container;
    if (!c) return;
    const targetRect = target.getBoundingClientRect();
    const containerRect = c.getBoundingClientRect();
    const style = "startContainer" in target ? undefined : this.view?.getComputedStyle?.(target);
    const containerStyle = this.view?.getComputedStyle?.(c);
    const px = (value: string | undefined): number => Number.parseFloat(value ?? "") || 0;
    const marginTop = px(style?.scrollMarginTop);
    const marginBottom = px(style?.scrollMarginBottom);
    const paddingTop = px(containerStyle?.scrollPaddingTop);
    const paddingBottom = px(containerStyle?.scrollPaddingBottom);
    const top = c.scrollTop + targetRect.top - containerRect.top - (c.clientTop || 0) - marginTop;
    const offset = block === "start"
      ? top - paddingTop
      : top + (targetRect.height + marginTop + marginBottom) / 2
        - (c.clientHeight + paddingTop - paddingBottom) / 2;
    this.scrollToPosition(offset, behavior);
  }

  /** Fixed 300ms easing: long jumps move faster, while new targets restart at the current position. */
  scrollToPosition(top: number, behavior: ScrollBehavior = "instant"): void {
    this.releaseFollow();
    this.resetDownWheelDelta();
    const c = this.container;
    if (!c) return;
    const target = Math.max(0, Math.min(top, c.scrollHeight - c.clientHeight));
    const reducedMotion = this.options.reducedMotion
      || this.view?.matchMedia?.("(prefers-reduced-motion: reduce)").matches;
    if (behavior !== "smooth" || reducedMotion || Math.abs(target - c.scrollTop) < 1) {
      this.writeScrollTop(target);
      this.reportPosition();
      return;
    }
    const start = c.scrollTop;
    const startedAt = this.view?.performance?.now() ?? performance.now();
    const path = { offset: 0 };
    this.navigationPath = path;
    const frame = (timestamp: number) => {
      this.navigationRafId = null;
      if (this.container !== c || this.navigationPath !== path) return;
      const progress = Math.min(1, Math.max(0, (timestamp - startedAt) / 300));
      // Ease in/out, with zero endpoint velocity; elapsed time, never remaining distance, controls completion.
      const eased = progress < 0.5 ? 4 * progress ** 3 : 1 - (-2 * progress + 2) ** 3 / 2;
      this.writeScrollTop(start + (target - start) * eased + path.offset);
      if (progress === 1) this.navigationPath = null;
      this.reportPosition();
      if (progress < 1 && this.navigationPath === path) this.navigationRafId = this.raf(frame);
    };
    this.navigationRafId = this.raf(frame);
  }

  private cancelNavigation(): void {
    this.navigationPath = null;
    if (this.navigationRafId === null) return;
    this.caf(this.navigationRafId);
    this.navigationRafId = null;
  }

  /** Custom scrollbars use the same follow policy as native scrollbar gestures. */
  beginUserScroll(): void {
    this.resetDownWheelDelta();
    this.releaseForUserScroll();
  }

  /**
   * Reconcile after an external gesture finishes, never during a drag. Upward keys/wheels pass
   * false so an intentional small step away from the bottom is not undone by the bottom threshold.
   */
  endUserScroll(allowFollow = true): void {
    if (!this.container) return;
    if (allowFollow) this.finishExplicitUserScroll();
    else this.reportPosition();
  }

  /** Release following explicitly (used for programmatic jumps and when opening a history entry). */
  releaseFollow(): void {
    this.cancelNavigation();
    this.releaseForUserScroll();
  }

  /**
   * Call when content is about to be **inserted at the front** (paging up); records the current
   * height. Hand the return value to `restoreHeight` after the insert and the viewport will not jump.
   */
  markHeight(): number {
    return this.container?.scrollHeight ?? 0;
  }

  /** Called after an insertion at the front: shifts the viewport back by the height difference. */
  restoreHeight(previousScrollHeight: number): void {
    const c = this.container;
    if (!c) return;
    const delta = c.scrollHeight - previousScrollHeight;
    if (delta === 0) return;
    if (this.navigationPath) this.navigationPath.offset += delta;
    this.writeScrollTop(c.scrollTop + delta);
  }

  // ---------------------------------------------------------------- state

  private updateStick(stuck: boolean, showScrollButton: boolean): void {
    // Turning the lock off stops the loop: this is the only entry point that allows "no longer pinned" (later content changes no longer move the viewport).
    if (!stuck) this.stopFollowLoop();
    const state = this.currentState;
    const next: ScrollViewState = {
      stuck,
      showScrollButton,
      distanceToBottom: this.distanceToBottom(),
      atTop: this.atTop,
    };
    if (state.stuck === next.stuck
        && state.showScrollButton === next.showScrollButton
        && state.atTop === next.atTop
        && Math.abs(state.distanceToBottom - next.distanceToBottom) < 1) {
      return;
    }
    this.currentState = next;
    this.options.onStateChange?.(this.state);
    if (state.stuck !== stuck) this.options.onStickChange?.(stuck);
  }

  private reportPosition(): void {
    const next: ScrollViewState = {
      ...this.currentState,
      distanceToBottom: this.distanceToBottom(),
      atTop: this.atTop,
    };
    if (Math.abs(next.distanceToBottom - this.currentState.distanceToBottom) < 1
        && next.atTop === this.currentState.atTop) {
      return;
    }
    this.currentState = next;
    this.options.onStateChange?.(this.state);
  }

  // ---------------------------------------------------------------- bottom follow (resident rAF)

  /**
   * The **bottom-follow loop**: it runs while the lock is on and stops when it turns off.
   *
   * It observes no DOM changes — each frame reads the real geometry before deciding whether to write.
   * Initial history, container resizes and late markdown layout align immediately. Only an explicit
   * scrollToBottom request eases by 35% of the remainder (at least 8px), until it first reaches the
   * bottom. Already pinned means no write (no resetting the scroll target or breaking inertia).
   */
  private startFollowLoop(): void {
    if (this.followRafId !== null) return;
    const frame = () => {
      const c = this.container;
      if (!c || !this.currentState.stuck) {
        this.followRafId = null;
        return;
      }
      const target = Math.max(c.scrollHeight - c.clientHeight, 0);
      const distance = target - c.scrollTop;
      if (distance > 0) {
        const stepPx = this.easeToBottom && !this.options.reducedMotion && distance > 1
          ? Math.min(distance, Math.max(8, distance * 0.35))
          : distance;
        this.writeScrollTop(c.scrollTop + stepPx);
        if (stepPx === distance) this.easeToBottom = false;
        this.reachedBottomReported = false;
      } else {
        this.easeToBottom = false;
        if (!this.reachedBottomReported) {
          this.reachedBottomReported = true;
          this.reportPosition();
        }
      }
      this.followRafId = this.raf(frame);
    };
    this.followRafId = this.raf(frame);
  }

  private stopFollowLoop(): void {
    this.easeToBottom = false;
    if (this.followRafId === null) return;
    this.caf(this.followRafId);
    this.followRafId = null;
    this.reachedBottomReported = false;
  }

  // ---------------------------------------------------------------- pin immediately

  /**
   * Pin immediately: write one frame synchronously (no easing wait, avoiding a visible jump), then
   * start the resident follow loop.
   *
   * No more "pin for N frames and stop" — the `MAX_PIN_FRAMES` / `PIN_STABLE_FRAMES` heuristics were
   * needed because pinning had an endpoint; now the loop follows the lock and absorbs late layout
   * frame by frame.
   */
  private pinToBottom(): void {
    const container = this.container;
    if (!container) return;
    this.stopFollowLoop();
    this.writeScrollTop(Math.max(container.scrollHeight - container.clientHeight, 0));
    this.reachedBottomReported = false;
    this.startFollowLoop();
  }

  /** The single programmatic scrollTop write entry (shared by the follow loop and imperative scrolling). */
  private writeScrollTop(value: number): void {
    const c = this.container;
    if (!c) return;
    c.scrollTop = value;
  }

  private releaseForUserScroll(): void {
    this.cancelNavigation();
    this.stopFollowLoop();
    this.cancelKeyScrollFrame();
    this.updateStick(false, true);
  }

  // ---------------------------------------------------------------- wheel / touch / keyboard

  private resetDownWheelDelta(): void {
    if (this.downWheelResetTimeout) {
      clearTimeout(this.downWheelResetTimeout);
      this.downWheelResetTimeout = null;
    }
    this.downWheelStartScrollTop = null;
    this.downWheelDeltaY = 0;
  }

  private scheduleDownWheelDeltaReset(): void {
    if (this.downWheelResetTimeout) clearTimeout(this.downWheelResetTimeout);
    this.downWheelResetTimeout = setTimeout(() => this.resetDownWheelDelta(), SETTLE_DELAY_MS);
  }

  private finishExplicitUserScroll(): void {
    // Consistent with the threshold: dragging to near the bottom (no pixel-exact precision needed)
    // restores following, otherwise the user drags all the way down while following stays off and the
    // button is still lit, forcing another click.
    if (this.checkIsAtBottom()) {
      this.updateStick(true, false);
      this.startFollowLoop();
      return;
    }
    this.updateStick(false, true);
  }

  private cancelKeyScrollFrame(): void {
    if (this.keyScrollRaf === null) return;
    this.caf(this.keyScrollRaf);
    this.keyScrollRaf = null;
  }

  private cancelScrollProbe(): void {
    if (this.scrollProbeRaf === null) return;
    this.caf(this.scrollProbeRaf);
    this.scrollProbeRaf = null;
  }

  private readonly handleScroll = (): void => {
    if (this.scrollProbeRaf !== null) return;
    this.scrollProbeRaf = this.raf(() => {
      this.scrollProbeRaf = null;
      const c = this.container;
      if (!c) return;
      const topThreshold = this.options.topThreshold ?? DEFAULT_TOP_THRESHOLD;
      const atTop = c.scrollTop <= topThreshold;
      if (atTop && !this.atTop) {
        this.atTop = true;
        if (this.reachTopArmed) {
          this.reachTopArmed = false;
          this.options.onReachTop?.();
        }
      } else if (!atTop) {
        this.atTop = false;
        // Leaving the top zone: re-arm, so only the next arrival at the top fires again
        this.reachTopArmed = true;
      }
      this.reportPosition();
    });
  };

  /**
   * Keyboard scrolling: PageUp/PageDown/Home/End/arrow keys/space fire no wheel/touch events, and
   * without handling them "the follow state survives a scroll up (the button stays hidden and the
   * next chunk drags the user back to the bottom)".
   */
  private readonly handleKeyDown = (event: KeyboardEvent): void => {
    if (!this.container || event.defaultPrevented) return;
    if (event.metaKey || event.ctrlKey || event.altKey) return;
    const key = event.key;
    const isSpace = key === " " || key === "Spacebar";
    const up = SCROLL_UP_KEYS.has(key) || (isSpace && event.shiftKey);
    const down = SCROLL_DOWN_KEYS.has(key) || (isSpace && !event.shiftKey);
    if (!up && !down) return;
    this.cancelNavigation();
    if (up) {
      this.releaseForUserScroll();
      return;
    }
    // Downward: let native scrolling apply first, and the next frame decides from the real position whether to restore following.
    this.stopFollowLoop();
    this.cancelKeyScrollFrame();
    this.keyScrollRaf = this.raf(() => {
      this.keyScrollRaf = null;
      this.finishExplicitUserScroll();
    });
  };

  private readonly handleWheel = (event: WheelEvent): void => {
    const c = this.container;
    if (!c) return;
    // An inner scroll container (thinking box / code block / overlay) can still consume this scroll — it is not a viewport scroll.
    if (canNestedScrollConsume(event, c)) return;
    if (event.deltaY !== 0) this.cancelNavigation();
    if (event.deltaY > 0) {
      // Scrolling down — predict whether it will reach the bottom; if so, follow directly.
      if (this.downWheelStartScrollTop === null) this.downWheelStartScrollTop = c.scrollTop;
      const deltaY = normalizeWheelDeltaY(event, c);
      this.downWheelDeltaY += deltaY;
      this.scheduleDownWheelDeltaReset();
      const predictedScrollTop = Math.max(c.scrollTop + deltaY, this.downWheelStartScrollTop + this.downWheelDeltaY);
      const predictedBottomDistance = c.scrollHeight - predictedScrollTop - c.clientHeight;
      if (predictedBottomDistance <= (this.options.bottomThreshold ?? DEFAULT_BOTTOM_THRESHOLD)) {
        this.resetDownWheelDelta();
        this.scrollToBottom();
      }
      return;
    }
    this.resetDownWheelDelta();
    if (event.deltaY === 0) return;
    // After scrolling up it stays released; following returns only after an explicit downward scroll into the threshold.
    this.releaseForUserScroll();
  };

  private readonly handleMouseDown = (event: MouseEvent): void => {
    const c = this.container;
    if (!c || !isViewportScrollbarMouseDown(event, c)) return;
    this.scrollbarDragActive = true;
    this.releaseForUserScroll();
  };

  private readonly handleMouseUp = (): void => {
    if (!this.scrollbarDragActive) return;
    this.scrollbarDragActive = false;
    this.finishExplicitUserScroll();
  };

  private readonly handleTouchStart = (event: TouchEvent): void => {
    if (!this.container) return;
    this.cancelNavigation();
    if (event.touches.length !== 1) {
      this.touchActive = false;
      return;
    }
    this.touchActive = true;
    this.touchReleased = false;
    const touch = event.touches[0];
    this.touchLastY = touch ? touch.clientY : 0;
  };

  private readonly handleTouchMove = (event: TouchEvent): void => {
    if (!this.touchActive || !this.container) return;
    const touch = event.touches[0];
    if (!touch) return;
    const deltaY = touch.clientY - this.touchLastY;
    this.touchLastY = touch.clientY;
    if (deltaY >= 0) return; // finger down — handled by native scrolling.
    // Finger sliding up (reading earlier messages) — release following.
    if (!this.touchReleased) {
      this.touchReleased = true;
      this.releaseForUserScroll();
    }
  };

  private readonly handleTouchEnd = (): void => {
    if (!this.touchActive) return;
    this.touchActive = false;
    if (this.touchReleased) this.finishExplicitUserScroll();
  };
}
