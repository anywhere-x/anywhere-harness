/**
 * Minimal DOM helpers: the skeleton assembles structure with just these functions, importing
 * neither templates nor a virtual DOM.
 *
 * Convention: **the skeleton writes no styles.** Nodes carry only `data-*` semantic markers and
 * (optionally) an externally supplied class name, and appearance is entirely up to the host CSS
 * — which is what lets the same skeleton be extracted into an SDK and let different products
 * wear different skins.
 */

export interface ElOptions {
  /** Semantic markers, rendered as `data-<name>="<value>"` (so the host can attach styles with CSS selectors). */
  data?: Record<string, string | undefined>;
  /** Host-supplied class (the skeleton ships no built-in classes). */
  className?: string;
  text?: string;
  /** Native attributes (title/aria-*, etc.). */
  attrs?: Record<string, string | undefined>;
}

/** Create an element; `undefined` data/attrs entries are skipped (no empty attributes are written). */
export function el(tag: string, options: ElOptions = {}): HTMLElement {
  const node = document.createElement(tag);
  if (options.className) node.className = options.className;
  if (options.text !== undefined) node.textContent = options.text;
  for (const [name, value] of Object.entries(options.data ?? {})) {
    // Use setAttribute rather than dataset: `dataset` keys cannot contain hyphens
    // (`dataset["hv-key"]` throws a SyntaxError), while `data-hv-key` is a legal attribute.
    if (value !== undefined) node.setAttribute(`data-${name}`, value);
  }
  for (const [name, value] of Object.entries(options.attrs ?? {})) {
    if (value !== undefined) node.setAttribute(name, value);
  }
  return node;
}

/** Set the text (no-op when identical, avoiding needless layout and selection churn). */
export function setText(node: HTMLElement, text: string): void {
  if (node.textContent !== text) node.textContent = text;
}

/** Set one data marker (not written when identical). */
export function setData(node: HTMLElement, name: string, value: string | undefined): void {
  const attr = `data-${name}`;
  if (value === undefined) {
    if (node.hasAttribute(attr)) node.removeAttribute(attr);
    return;
  }
  if (node.getAttribute(attr) !== value) node.setAttribute(attr, value);
}

/**
 * Align `children` under `host` by key order (reusing nodes, adding and removing only what is
 * necessary).
 *
 * This is how the skeleton keeps "node identity stable": a node with the same key is always
 * reused, it can only change position and is never destroyed and rebuilt — so typewriter
 * effects, expanded state, and scroll position are never reset.
 */
export function reconcile(
  host: HTMLElement,
  keys: string[],
  existing: Map<string, HTMLElement>,
  create: (key: string) => HTMLElement,
  /**
   * Cleanup hook invoked before a node is removed.
   *
   * Why it is mandatory: an entry host may carry a framework instance (a Vue component, a Web
   * Component, …), and detaching the node from the DOM does not destroy that instance by
   * itself — skipping an explicit unmount means a memory leak plus leftover subscriptions.
   * Whoever mounts it destroys it: the disposer returned by a host renderer is called by the
   * skeleton at the moment of removal.
   */
  dispose?: (key: string, node: HTMLElement) => void,
): void {
  const wanted = new Set(keys);
  for (const [key, node] of existing) {
    if (!wanted.has(key)) {
      dispose?.(key, node);
      node.remove();
      existing.delete(key);
    }
  }
  // Nodes of this result: used to tell whether some sibling in the DOM belongs to it
  const settled = new Set<HTMLElement>(existing.values());
  let cursor: ChildNode | null = host.firstChild;
  for (const key of keys) {
    let node = existing.get(key);
    if (!node) {
      node = create(key);
      existing.set(key, node);
      settled.add(node);
    }
    // **Skip siblings that are not part of this result**: a row that is leaving still occupies
    // a visual position, and new rows must come after it. Otherwise insertBefore would place the
    // new row ahead of the leaving row, which looks like "it grabbed the first slot" instead of
    // piling up from below and then moving up with the rest.
    while (cursor && cursor !== node && !settled.has(cursor as HTMLElement)) {
      cursor = cursor.nextSibling;
    }
    if (node === cursor) {
      cursor = cursor.nextSibling;
      continue;
    }
    host.insertBefore(node, cursor);
  }
}

/**
 * Entry renderer: paints one entry into a host element.
 *
 * The return value is optional: **a returned disposer is called by the skeleton when the node is
 * removed**. A renderer that mounts a framework instance must return one (`render(null, host)` /
 * `app.unmount()`), otherwise the instance leaks.
 */
export type EntryRenderer<E> = (entry: E, host: HTMLElement) => void | (() => void);

/** Use the same patchable disposer contract as EntryRegistry for structural slots. */
export function updateRenderer(
  host: HTMLElement,
  previous: (() => void) | undefined,
  paint: () => void | (() => void),
): (() => void) | undefined {
  const patchable = (previous as { patchable?: boolean } | undefined)?.patchable;
  if (!patchable) {
    previous?.();
    host.replaceChildren();
  }
  return paint() || (patchable ? previous : undefined);
}


/**
 * Browser implementation of `NodeOps` (EntryRegistry uses it to manage DOM nodes).
 *
 * It reduces "create / arrange / detach nodes" to three actions, so the lifecycle logic itself
 * does not depend on the DOM (tests can assert create/destroy counts with fake nodes).
 */
export const browserOps = {
  createHost(key: string): HTMLElement {
    return el("div", { data: { hv: "entry", "hv-key": key } });
  },
  place(parent: HTMLElement, children: HTMLElement[]): void {
    let cursor: ChildNode | null = parent.firstChild;
    for (const child of children) {
      if (child === cursor) {
        cursor = cursor.nextSibling;
        continue;
      }
      parent.insertBefore(child, cursor);
    }
    // Drop nodes that are not in the list (normally the registry has detached them already; this is a fallback)
    while (cursor) {
      const next = cursor.nextSibling;
      (cursor as ChildNode).remove?.();
      cursor = next;
    }
  },
  detach(_parent: HTMLElement, node: HTMLElement): void {
    node.remove();
  },
  /** Move across slots: reparent directly (node identity is preserved, instances are not rebuilt). */
  move(_from: HTMLElement, to: HTMLElement, node: HTMLElement): void {
    to.append(node);
  },
};
