/**
 * Pin bar (pin): a fixed placeholder element that **every render unit may carry**.
 *
 * Why every entry needs one: the root cause of a jittery scrollbar is "content height is
 * changing" — an entry leaving (its height reclaimed), a fold group collapsing (0fr
 * collapse), a run block collapsing all make the ancestor scroll container's scrollHeight
 * jump. With an absolute pin attached to every entry, **when any row disappears its own pin
 * still holds the scroll range open**, so the scrollbar stays stable throughout.
 *
 * Unified contract (the host writes no CSS at all — the structural semantics are inlined):
 *
 * ```html
 * <div data-hv="pin" data-owner="entry|fold|run" aria-hidden="true"></div>
 * ```
 *
 * - `position:absolute; left:0; right:0; top:0; pointer-events:none` — off the document
 *   flow and non-interactive, it only props the scroll container open;
 * - height `var(--hv-pin-h, 180px)`: the skeleton guarantees 180px, the host overrides the
 *   value globally by setting `--hv-pin-h` on the scroll container (product policy: 150px);
 * - the containing block is guaranteed by the mounting side (the parent container must be
 *   positioned, see `ensureRelative`).
 *
 * Whether an entry sits inside a fold group or outside, the selector is the same
 * `[data-hv="pin"]` — the host needs no per-level rule sets.
 */

/** Minimum pin height: there is still a floor when the host sets no variable and passes no option (one value shared by all owners). */
export const DEFAULT_PIN_HEIGHT = "var(--hv-pin-h, 180px)";

/** Pin ownership (`data-owner`): entry / fold group / run block, so the host can style them separately. */
export type PinOwner = "entry" | "fold" | "run";

export interface PinOptions {
  /** Ownership marker (rendered as `data-owner`). */
  owner: PinOwner;
  /** Height (a CSS length); defaults to `var(--hv-pin-h, 180px)`. */
  height?: string;
  /** Host-injected class (optional). */
  className?: string;
  /**
   * Anchor (the `top` value, default `0`):
   *   - `0` — extend from the host's top (entry rows: small row height, so from the top is
   *     about the same as from the bottom);
   *   - `"100%"` — extend from the host's **bottom** (fold groups / run blocks: their
   *     content height varies, and only extending from the bottom keeps the pin against the
   *     real content in both the collapsed (summary row bottom) and expanded (content
   *     bottom) states, so the churn area stays covered).
   */
  anchorTop?: string;
}

/**
 * Create a pin bar. All structural semantics (absolute positioning, no pointer handling,
 * a11y-hidden) are inlined — a host that forgets every CSS rule still gets no
 * layout-breaking placeholder block.
 */
export function createPin(options: PinOptions, el: HTMLElement): HTMLElement {
  el.setAttribute("data-hv", "pin");
  el.setAttribute("data-owner", options.owner);
  el.setAttribute("aria-hidden", "true");
  if (options.className) el.classList.add(options.className);
  el.style.cssText = `position:absolute;left:0;right:0;top:${options.anchorTop ?? "0"};pointer-events:none;height:${
    options.height ?? DEFAULT_PIN_HEIGHT
  }`;
  return el;
}

/**
 * Idempotent attach: ensure the entry's host node carries one pin (create and attach it
 * when missing).
 *
 * Used **after an entry renderer returns** — whether the entry renders outside the block
 * (paintSingle), inside a fold group (registry.render), or with a pin supplied by the host
 * renderer itself (`userMessage`'s `.user-msg-pin`), this single entry point covers it.
 * Idempotent: an existing pin (at any depth, including one from a host renderer) is not
 * attached again.
 */
export function ensurePin(host: HTMLElement, options: PinOptions): void {
  if (host.querySelector('[data-hv="pin"]')) return;
  ensureRelative(host);
  host.append(createPin(options, document.createElement("div")));
}

/**
 * Remove the **skeleton pin** from an entry's host node (any pin whose `data-owner` is not user).
 *
 * Two situations:
 *   - indent rows (the active entry below a group) carry no pin — their enter/leave is
 *     covered by the group pin, and their own pin would make the envelope swing on
 *     entry and exit;
 *   - before an entry moves from outside a block into a fold group, drop the outer pin
 *     (it is re-attached by the group rules inside).
 *
 * Only skeleton-made pins are removed: pins from host renderers (userMessage) stay.
 */
export function removePin(host: HTMLElement): void {
  const pins = host.querySelectorAll('[data-hv="pin"]:not([data-owner="user"])');
  pins.forEach((pin) => pin.remove());
}

/**
 * Guarantee the pin's containing block: the parent container must be positioned, otherwise
 * `absolute` resolves against an outer element (or the viewport) and lands in the wrong
 * place. Only filled in when the host wrote no inline positioning.
 */
export function ensureRelative(host: HTMLElement): void {
  if (!host.style.position) host.style.position = "relative";
}
