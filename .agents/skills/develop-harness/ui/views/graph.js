/* 关系图：有效约束按归属模块汇总成带权有向图，固定种子的力导向布局。界面文字取自 ctx.t。 */
import { esc, href } from "../lib.js";

const SEED = 20261024;
const ITERS = 360;
const BOX_W = 1000;
/* 图上只画引用至少这么多条的依赖；只有 1 条引用的细线留在计数和表里 */
const MIN_W = 2;

const OK = [0x2f, 0x9e, 0x6b];
const NONE = [0xc9, 0xcc, 0xd1];

const cmp = (a, b) => (a < b ? -1 : a > b ? 1 : 0);

export function render({ map, t, names }) {
  const graph = buildGraph(map, names);
  if (!graph.nodes.length) {
    return `<section class="v-graph"><h2>${esc(t.moduleGraph)}</h2><p class="empty">${esc(t.noModulesWithConstraints)}</p></section>`;
  }
  const shown = graph.edges.filter((e) => e.w >= MIN_W);
  layout(graph.nodes, shown, graph.specs);
  /* label / specLabel：给人看的模块名和规范名；节点身份、排序和分区仍用契约名。 */
  return view({ nodes: graph.nodes, edges: shown, all: graph.edges, specs: graph.specs, label: names.module, specLabel: names.spec }, t);
}

export function mount(el) {
  const svg = el?.querySelector?.(".v-graph svg.graph");
  const stage = el?.querySelector?.(".v-graph .stage");
  const tip = el?.querySelector?.(".v-graph .tip");
  if (!svg || !stage || !tip) return;
  const nodeEls = [...svg.querySelectorAll(".node")];
  const edgeEls = [...svg.querySelectorAll(".edge")];
  const near = new Map();
  const link = (a, b) => {
    let set = near.get(a);
    if (!set) near.set(a, (set = new Set()));
    set.add(b);
  };
  for (const e of edgeEls) {
    link(e.dataset.from, e.dataset.to);
    link(e.dataset.to, e.dataset.from);
  }
  let current = null;
  const clear = () => {
    current = null;
    svg.classList.remove("is-focus");
    for (const n of nodeEls) n.classList.remove("is-on");
    for (const e of edgeEls) e.classList.remove("is-on");
    tip.classList.remove("is-on");
  };
  const placeTip = (ev) => {
    const host = stage.getBoundingClientRect();
    tip.style.left = "0px";
    tip.style.top = "0px";
    let x = ev.clientX - host.left + 14;
    let y = ev.clientY - host.top + 14;
    const tw = tip.offsetWidth;
    const th = tip.offsetHeight;
    if (x + tw > host.width - 4) x = ev.clientX - host.left - tw - 12;
    if (y + th > host.height - 4) y = ev.clientY - host.top - th - 12;
    tip.style.left = `${Math.max(4, x)}px`;
    tip.style.top = `${Math.max(4, y)}px`;
  };
  const show = (node, ev) => {
    const name = node.dataset.name;
    const rel = near.get(name) || new Set();
    svg.classList.add("is-focus");
    for (const n of nodeEls) n.classList.toggle("is-on", n === node || rel.has(n.dataset.name));
    for (const e of edgeEls) e.classList.toggle("is-on", e.dataset.from === name || e.dataset.to === name);
    tip.innerHTML = `<b>${esc(node.dataset.label || name)}</b><span>${esc(t.constraints)} ${esc(node.dataset.count)} · ${esc(t.closed)} ${esc(node.dataset.closed)}</span><span>→ ${esc(node.dataset.out)} · ← ${esc(node.dataset.in)}</span>`;
    tip.classList.add("is-on");
    placeTip(ev);
  };
  svg.addEventListener("pointerover", (ev) => {
    const node = ev.target.closest?.(".node");
    if (!node) return;
    if (node === current) return;
    current = node;
    show(node, ev);
  });
  svg.addEventListener("pointermove", (ev) => {
    if (current) placeTip(ev);
  });
  svg.addEventListener("pointerout", (ev) => {
    if (!current) return;
    const next = ev.relatedTarget?.closest?.(".node");
    if (next && svg.contains(next)) return;
    clear();
  });
}

function buildGraph(map, names) {
  const modules = (map.modules || []).filter((m) => m.constraints > 0);
  const valid = (map.constraints || []).filter((c) => c.status === "有效");
  const byId = new Map(valid.map((c) => [c.id, c]));
  const moduleNames = new Set(modules.map((m) => m.name));
  const weight = new Map();
  for (const c of valid) {
    if (!moduleNames.has(c.owner)) continue;
    for (const r of c.refs || []) {
      const target = byId.get(r);
      if (!target || target.status !== "有效" || !moduleNames.has(target.owner) || target.owner === c.owner) continue;
      const key = `${c.owner}\0${target.owner}`;
      weight.set(key, (weight.get(key) || 0) + 1);
    }
  }
  const edges = [...weight.entries()].map(([key, w]) => {
    const [from, to] = key.split("\0");
    return { from, to, w };
  });
  edges.sort((a, b) => cmp(a.from, b.from) || cmp(a.to, b.to));
  const incoming = new Map(modules.map((m) => [m.name, 0]));
  const outgoing = new Map(modules.map((m) => [m.name, 0]));
  for (const e of edges) {
    outgoing.set(e.from, (outgoing.get(e.from) || 0) + 1);
    incoming.set(e.to, (incoming.get(e.to) || 0) + 1);
  }
  const specs = (map.specs || []).map((s) => s.name);
  const specOf = (name) => {
    const tally = new Map();
    for (const c of valid) if (c.owner === name) tally.set(c.spec, (tally.get(c.spec) || 0) + 1);
    return specs.reduce((best, s) => ((tally.get(s) || 0) > (tally.get(best) || 0) ? s : best), specs[0]);
  };
  const nodes = modules.map((m) => ({
    name: m.name,
    spec: specOf(m.name),
    count: m.constraints,
    closed: m.states["闭环"],
    failed: m.states["有证据未通过"],
    r: 6 + Math.sqrt(m.constraints) * 2,
    label: names.module(m.name),
    labelW: textWidth(names.module(m.name)),
    in: incoming.get(m.name) || 0,
    out: outgoing.get(m.name) || 0,
    x: 0,
    y: 0,
    vx: 0,
    vy: 0,
    lx: 0,
    ly: 0,
    anchor: "start",
  }));
  nodes.sort((a, b) => cmp(a.name, b.name));
  return { nodes, edges, specs };
}

/* 每篇规范一个矩形分区，面积按模块数分配：沿长边二分，两侧模块数尽量相等。 */
function partition(items, rect, out = new Map()) {
  if (items.length === 1) return out.set(items[0].s, rect);
  const total = items.reduce((n, x) => n + x.count, 0);
  let cut = 1;
  let acc = items[0].count;
  while (cut < items.length - 1 && Math.abs(total / 2 - (acc + items[cut].count)) < Math.abs(total / 2 - acc)) acc += items[cut++].count;
  const share = acc / total;
  const [a, b] =
    rect.w >= rect.h
      ? [{ ...rect, w: rect.w * share }, { ...rect, x: rect.x + rect.w * share, w: rect.w * (1 - share) }]
      : [{ ...rect, h: rect.h * share }, { ...rect, y: rect.y + rect.h * share, h: rect.h * (1 - share) }];
  partition(items.slice(0, cut), a, out);
  return partition(items.slice(cut), b, out);
}

function layout(nodes, edges, specs) {
  const boxH = Math.max(560, Math.min(980, Math.round(Math.sqrt(nodes.length) * 130)));
  if (nodes.length === 1) {
    const n = nodes[0];
    n.x = 36;
    n.y = 36;
    n.lx = n.x + n.r + 4;
    n.ly = n.y;
    n.anchor = "start";
    return;
  }
  const rand = mulberry32(SEED);
  const items = specs
    .map((s) => ({ s, count: nodes.filter((n) => n.spec === s).length }))
    .filter((x) => x.count)
    .sort((a, b) => b.count - a.count || specs.indexOf(a.s) - specs.indexOf(b.s));
  const whole = { x: 0, y: 0, w: BOX_W, h: boxH };
  const regions = items.length ? partition(items, whole) : new Map();
  for (const n of nodes) {
    n.region = whole;
    n.home = { x: BOX_W / 2, y: boxH / 2 };
    n.k = Math.sqrt((BOX_W * boxH) / nodes.length);
  }
  for (const s of specs) {
    const region = regions.get(s);
    if (!region) continue;
    const group = nodes.filter((n) => n.spec === s).sort((a, b) => b.in + b.out - (a.in + a.out) || cmp(a.name, b.name));
    const home = { x: region.x + region.w / 2, y: region.y + region.h / 2 + 10 };
    group.forEach((n, i) => {
      const ang = i * Math.PI * (3 - Math.sqrt(5));
      const rad = Math.sqrt((i + 0.5) / group.length);
      n.region = region;
      n.home = home;
      n.k = Math.sqrt((region.w * region.h) / group.length) * 0.6;
      n.x = home.x + Math.cos(ang) * rad * region.w * 0.4 + (rand() - 0.5) * 10;
      n.y = home.y + Math.sin(ang) * rad * region.h * 0.4 + (rand() - 0.5) * 10;
      n.vx = 0;
      n.vy = 0;
    });
  }
  clamp(nodes);
  const byName = new Map(nodes.map((n) => [n.name, n]));
  const k = Math.sqrt((BOX_W * boxH) / nodes.length);
  for (let iter = 0; iter < ITERS; iter++) {
    forces(nodes, edges, byName, k, boxH, iter / ITERS);
    clamp(nodes);
  }
  settle(nodes, boxH);
  clamp(nodes);
  placeLabels(nodes, edges);
}

function forces(nodes, edges, byName, k, boxH, t) {
  for (const n of nodes) {
    n.fx = 0;
    n.fy = 0;
  }
  for (let i = 0; i < nodes.length; i++) {
    for (let j = i + 1; j < nodes.length; j++) {
      const a = nodes[i];
      const b = nodes[j];
      if (a.region !== b.region) continue;
      let dx = a.x - b.x;
      let dy = a.y - b.y;
      let d2 = dx * dx + dy * dy;
      if (d2 < 1) {
        dx = i - j || 1;
        dy = 0.37;
        d2 = dx * dx + dy * dy;
      }
      const d = Math.sqrt(d2);
      const f = (a.k * a.k) / d;
      const ux = dx / d;
      const uy = dy / d;
      a.fx += ux * f;
      a.fy += uy * f;
      b.fx -= ux * f;
      b.fy -= uy * f;
      const ba = inflate(a);
      const bb = inflate(b);
      const ox = Math.min(ba.r, bb.r) - Math.max(ba.l, bb.l);
      const oy = Math.min(ba.b, bb.b) - Math.max(ba.t, bb.t);
      if (ox > 0 && oy > 0) {
        const push = Math.min(ox, oy) * 10;
        if (ox < oy) {
          if (a.x < b.x || (a.x === b.x && i < j)) {
            a.fx -= push;
            b.fx += push;
          } else {
            a.fx += push;
            b.fx -= push;
          }
        } else if (a.y < b.y || (a.y === b.y && i < j)) {
          a.fy -= push;
          b.fy += push;
        } else {
          a.fy += push;
          b.fy -= push;
        }
      }
    }
  }
  const rest = k * 0.82;
  for (const e of edges) {
    const a = byName.get(e.from);
    const b = byName.get(e.to);
    let dx = b.x - a.x;
    let dy = b.y - a.y;
    let d = Math.hypot(dx, dy);
    if (d < 1) {
      dx = 1;
      dy = 0;
      d = 1;
    }
    const pull = (d - rest) * 0.015;
    const ux = dx / d;
    const uy = dy / d;
    a.fx += ux * pull;
    a.fy += uy * pull;
    b.fx -= ux * pull;
    b.fy -= uy * pull;
  }
  const temp = Math.max(1, k * 0.38 * (1 - t));
  for (const n of nodes) {
    n.fx += (n.home.x - n.x) * 0.05;
    n.fy += (n.home.y - n.y) * 0.05;
    n.vx = (n.vx + n.fx * 0.012) * 0.5;
    n.vy = (n.vy + n.fy * 0.012) * 0.5;
    const sp = Math.hypot(n.vx, n.vy);
    if (sp > temp) {
      n.vx = (n.vx / sp) * temp;
      n.vy = (n.vy / sp) * temp;
    }
    n.x += n.vx;
    n.y += n.vy;
  }
}

function inflate(n) {
  const hh = n.r + 16;
  return { l: n.x - n.r - 5, r: n.x + n.r + 8 + n.labelW, t: n.y - hh, b: n.y + hh };
}

function hitBox(a, b) {
  const ba = inflate(a);
  const bb = inflate(b);
  const ox = Math.min(ba.r, bb.r) - Math.max(ba.l, bb.l);
  const oy = Math.min(ba.b, bb.b) - Math.max(ba.t, bb.t);
  return ox > 0 && oy > 0 ? { ox, oy } : null;
}

function inBand(n) {
  return n.x >= n.r + 8 && n.x <= BOX_W - n.r - 10 - n.labelW;
}

function shiftX(left, right, dl, dr, nodes) {
  const oldL = left.x;
  const oldR = right.x;
  left.x += dl;
  right.x += dr;
  const clash = !inBand(left) || !inBand(right) || hitBox(left, right) || nodes.some((n) => n !== left && n !== right && (hitBox(n, left) || hitBox(n, right)));
  if (clash) {
    left.x = oldL;
    right.x = oldR;
    return false;
  }
  return true;
}

function settle(nodes, boxH) {
  const yMin = -60;
  const yMax = boxH + 200;
  for (let pass = 0; pass < 70; pass++) {
    let moved = false;
    for (let i = 0; i < nodes.length; i++) {
      for (let j = i + 1; j < nodes.length; j++) {
        const hit = hitBox(nodes[i], nodes[j]);
        if (!hit) continue;
        const a = nodes[i];
        const b = nodes[j];
        const left = a.x <= b.x ? a : b;
        const right = left === a ? b : a;
        const push = hit.ox + 3;
        if (shiftX(left, right, -push / 2, push / 2, nodes) || shiftX(left, right, 0, push, nodes) || shiftX(left, right, -push, 0, nodes)) {
          moved = true;
          continue;
        }
        const lower = a.y >= b.y ? a : b;
        const upper = lower === a ? b : a;
        if (lower.y + hit.oy + 3 <= yMax) {
          lower.y += hit.oy + 3;
          moved = true;
        } else if (upper.y - hit.oy - 3 >= yMin) {
          upper.y -= hit.oy + 3;
          moved = true;
        }
      }
    }
    if (!moved) break;
  }
}

function clamp(nodes) {
  for (const n of nodes) {
    const g = n.region;
    const minX = g.x + n.r + 10;
    const maxX = Math.max(minX, g.x + g.w - n.r - 12 - n.labelW);
    if (n.x < minX) {
      n.x = minX;
      n.vx = 0;
    } else if (n.x > maxX) {
      n.x = maxX;
      n.vx = 0;
    }
    const minY = g.y + n.r + 30;
    const maxY = Math.max(minY, g.y + g.h - n.r - 14);
    if (n.y < minY) {
      n.y = minY;
      n.vy = 0;
    } else if (n.y > maxY) {
      n.y = maxY;
      n.vy = 0;
    }
  }
}

function placeLabels(nodes, edges) {
  const byName = new Map(nodes.map((n) => [n.name, n]));
  for (const n of nodes) {
    n.anchor = "start";
    n.lx = n.x + n.r + 4;
    n.ly = n.y;
  }
  const polys = [];
  for (const e of edges) {
    const a = byName.get(e.from);
    const b = byName.get(e.to);
    if (a && b) polys.push(segments(geom(a, b)));
  }
  const order = [...nodes].sort((a, b) => b.in + b.out - (a.in + a.out) || cmp(a.name, b.name));
  for (const n of order) {
    let best = null;
    let bestScore = Infinity;
    for (const place of candidates(n)) {
      const rect = rectOf(place, n.labelW);
      if (rect.l < 0 || rect.r > BOX_W) continue;
      if (blocked(rect, nodes, n)) continue;
      let score = place.bias;
      for (const segs of polys) {
        for (let i = 0; i < segs.length; i++) if (segHits(segs[i], rect)) score += 1;
      }
      if (score < bestScore) {
        bestScore = score;
        best = place;
      }
    }
    if (best) {
      n.anchor = best.anchor;
      n.lx = best.x;
      n.ly = best.y;
    }
  }
}

function candidates(n) {
  const gap = 4;
  return [
    { x: n.x + n.r + gap, y: n.y, anchor: "start", bias: 0 },
    { x: n.x + n.r + gap, y: n.y - 8, anchor: "start", bias: 0.4 },
    { x: n.x + n.r + gap, y: n.y + 8, anchor: "start", bias: 0.4 },
    { x: n.x + n.r + gap, y: n.y - 14, anchor: "start", bias: 0.8 },
    { x: n.x + n.r + gap, y: n.y + 14, anchor: "start", bias: 0.8 },
    { x: n.x - n.r - gap, y: n.y, anchor: "end", bias: 1 },
    { x: n.x - n.r - gap, y: n.y - 8, anchor: "end", bias: 1.3 },
    { x: n.x - n.r - gap, y: n.y + 8, anchor: "end", bias: 1.3 },
    { x: n.x, y: n.y + n.r + 12, anchor: "middle", bias: 1.6 },
    { x: n.x, y: n.y - n.r - 4, anchor: "middle", bias: 1.8 },
  ];
}

function blocked(rect, nodes, self) {
  const box = { l: rect.l - 3, r: rect.r + 3, t: rect.t - 3, b: rect.b + 3 };
  for (const o of nodes) {
    if (rectHitsCircle(box, o)) return true;
    if (o !== self && overlapArea(box, occupied(o)) > 0) return true;
  }
  return false;
}

function occupied(n) {
  const rect = placedRect(n);
  return { l: rect.l - 3, r: rect.r + 3, t: rect.t - 3, b: rect.b + 3 };
}

function rectHitsCircle(rect, o) {
  const x = Math.max(rect.l, Math.min(o.x, rect.r));
  const y = Math.max(rect.t, Math.min(o.y, rect.b));
  const dx = x - o.x;
  const dy = y - o.y;
  return dx * dx + dy * dy < (o.r + 3) * (o.r + 3);
}

function overlapArea(a, b) {
  const ox = Math.min(a.r, b.r) - Math.max(a.l, b.l);
  const oy = Math.min(a.b, b.b) - Math.max(a.t, b.t);
  return ox > 0 && oy > 0 ? ox * oy : 0;
}

function placedRect(n) {
  return rectOf({ x: n.lx, y: n.ly, anchor: n.anchor }, n.labelW);
}

function rectOf(place, labelW) {
  const h = 8;
  if (place.anchor === "end") return { l: place.x - labelW, r: place.x, t: place.y - h, b: place.y + h };
  if (place.anchor === "middle") return { l: place.x - labelW / 2, r: place.x + labelW / 2, t: place.y - h, b: place.y + h };
  return { l: place.x, r: place.x + labelW, t: place.y - h, b: place.y + h };
}

function textWidth(name) {
  let w = 0;
  for (const ch of name) {
    const c = ch.codePointAt(0);
    if (c <= 32) w += 4;
    else if (c < 128) w += 7.4;
    else w += 12;
  }
  return Math.ceil(w + 3);
}

function geom(a, b) {
  const dx = b.x - a.x;
  const dy = b.y - a.y;
  const len = Math.hypot(dx, dy) || 1;
  const ux = dx / len;
  const uy = dy / len;
  const trimS = Math.min(a.r + 2, len * 0.28);
  const trimE = Math.min(b.r + 3, len * 0.28);
  const x1 = a.x + ux * trimS;
  const y1 = a.y + uy * trimS;
  const x2 = b.x - ux * trimE;
  const y2 = b.y - uy * trimE;
  const span = Math.hypot(x2 - x1, y2 - y1) || 1;
  const bend = Math.min(34, Math.max(12, span * 0.18));
  const px = -(y2 - y1) / span;
  const py = (x2 - x1) / span;
  const cx = (x1 + x2) / 2 + px * bend;
  const cy = (y1 + y2) / 2 + py * bend;
  let tx = x2 - cx;
  let ty = y2 - cy;
  const tl = Math.hypot(tx, ty) || 1;
  tx /= tl;
  ty /= tl;
  return { x1, y1, x2, y2, cx, cy, tx, ty };
}

function segments(g) {
  const steps = 7;
  const pts = [];
  for (let s = 0; s <= steps; s++) {
    const t = s / steps;
    const u = 1 - t;
    pts.push([u * u * g.x1 + 2 * u * t * g.cx + t * t * g.x2, u * u * g.y1 + 2 * u * t * g.cy + t * t * g.y2]);
  }
  const segs = [];
  for (let i = 0; i < pts.length - 1; i++) segs.push([pts[i][0], pts[i][1], pts[i + 1][0], pts[i + 1][1]]);
  return segs;
}

function segHits(seg, rect) {
  const [x1, y1, x2, y2] = seg;
  if (x1 >= rect.l && x1 <= rect.r && y1 >= rect.t && y1 <= rect.b) return true;
  if (x2 >= rect.l && x2 <= rect.r && y2 >= rect.t && y2 <= rect.b) return true;
  return (
    segCross(x1, y1, x2, y2, rect.l, rect.t, rect.r, rect.t) ||
    segCross(x1, y1, x2, y2, rect.r, rect.t, rect.r, rect.b) ||
    segCross(x1, y1, x2, y2, rect.r, rect.b, rect.l, rect.b) ||
    segCross(x1, y1, x2, y2, rect.l, rect.b, rect.l, rect.t)
  );
}

function segCross(ax, ay, bx, by, cx, cy, dx, dy) {
  const abx = bx - ax;
  const aby = by - ay;
  const cdx = dx - cx;
  const cdy = dy - cy;
  const denom = abx * cdy - aby * cdx;
  if (denom === 0) return false;
  const t = ((cx - ax) * cdy - (cy - ay) * cdx) / denom;
  const u = ((cx - ax) * aby - (cy - ay) * abx) / denom;
  return t >= 0 && t <= 1 && u >= 0 && u <= 1;
}

function arrow(g, w) {
  const size = 6.5 + Math.min(3, w * 0.35);
  const bx = g.x2 - g.tx * size;
  const by = g.y2 - g.ty * size;
  const wx = -g.ty * size * 0.46;
  const wy = g.tx * size * 0.46;
  return `M ${f(g.x2)} ${f(g.y2)} L ${f(bx + wx)} ${f(by + wy)} L ${f(bx - wx)} ${f(by - wy)} Z`;
}

function line(g) {
  return `M ${f(g.x1)} ${f(g.y1)} Q ${f(g.cx)} ${f(g.cy)} ${f(g.x2)} ${f(g.y2)}`;
}

function mix(t) {
  const u = Math.max(0, Math.min(1, Number.isFinite(t) ? t : 0));
  const c = OK.map((v, i) => Math.round(NONE[i] + (v - NONE[i]) * u));
  return `rgb(${c[0]},${c[1]},${c[2]})`;
}

function f(n) {
  if (!Number.isFinite(n)) return "0";
  const v = Math.round(n * 10) / 10;
  return Object.is(v, -0) ? "0" : String(v);
}

function mulberry32(seed) {
  let a = seed >>> 0;
  return () => {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function view({ nodes, edges, all, specs, label, specLabel }, t) {
  const byName = new Map(nodes.map((n) => [n.name, n]));
  const drawn = [...edges].sort((a, b) => a.w - b.w || cmp(a.from, b.from) || cmp(a.to, b.to));
  let minX = Infinity;
  let minY = Infinity;
  let maxX = -Infinity;
  let maxY = -Infinity;
  const add = (x, y) => {
    if (x < minX) minX = x;
    if (y < minY) minY = y;
    if (x > maxX) maxX = x;
    if (y > maxY) maxY = y;
  };
  const geoms = drawn.map((e) => {
    const g = geom(byName.get(e.from), byName.get(e.to));
    add(g.x1, g.y1);
    add(g.x2, g.y2);
    add(g.cx, g.cy);
    return g;
  });
  for (const n of nodes) {
    add(n.x - n.r - 4, n.y - n.r - 4);
    add(n.x + n.r + 4, n.y + n.r + 4);
    const rect = placedRect(n);
    add(rect.l - 3, rect.t - 3);
    add(rect.r + 3, rect.b + 3);
  }
  const groups = specs
    .map((s) => {
      const region = nodes.find((n) => n.spec === s)?.region;
      if (!region) return null;
      add(region.x, region.y);
      add(region.x + region.w, region.y + region.h);
      return { s, region };
    })
    .filter(Boolean);
  const pad = 16;
  const vx = minX - pad;
  const vy = minY - pad;
  const vw = Math.max(40, maxX - minX + pad * 2);
  const vh = Math.max(40, maxY - minY + pad * 2);
  const edgeHtml = drawn
    .map((e, i) => {
      const g = geoms[i];
      return `<g class="edge" data-from="${esc(e.from)}" data-to="${esc(e.to)}"><path class="line" d="${line(g)}" stroke-width="${f(0.8 + e.w * 0.42)}"/><path class="head" d="${arrow(g, e.w)}"/></g>`;
    })
    .join("");
  const nodeHtml = [...nodes]
    .sort((a, b) => a.count - b.count || cmp(a.name, b.name))
    .map((n) => {
      const rect = placedRect(n);
      const ratio = n.count > 0 ? n.closed / n.count : 0;
      const bad = n.failed > 0 ? " bad" : "";
      return `<a class="node" href="${esc(href.module(n.name))}" data-name="${esc(n.name)}" data-label="${esc(n.label)}" data-count="${n.count}" data-closed="${n.closed}" data-out="${n.out}" data-in="${n.in}"><rect class="hit" x="${f(Math.min(rect.l, n.x - n.r))}" y="${f(Math.min(rect.t, n.y - n.r))}" width="${f(Math.max(rect.r, n.x + n.r) - Math.min(rect.l, n.x - n.r))}" height="${f(Math.max(rect.b, n.y + n.r) - Math.min(rect.t, n.y - n.r))}" fill="transparent"/><circle cx="${f(n.x)}" cy="${f(n.y)}" r="${f(n.r)}" fill="${mix(ratio)}" class="${bad.trim()}"/><rect class="chip" x="${f(rect.l - 2)}" y="${f(rect.t - 1)}" width="${f(rect.r - rect.l + 4)}" height="${f(rect.b - rect.t + 2)}" rx="3"/><text x="${f(n.lx)}" y="${f(n.ly)}" text-anchor="${n.anchor}" dominant-baseline="central" font-size="12" paint-order="stroke fill" stroke="#fff" stroke-width="3">${esc(n.label)}</text></a>`;
    })
    .join("");
  const groupHtml = groups
    .map(({ s, region: g }) => `<rect class="region" x="${f(g.x + 3)}" y="${f(g.y + 3)}" width="${f(g.w - 6)}" height="${f(g.h - 6)}" rx="10"/><text class="group" x="${f(g.x + 14)}" y="${f(g.y + 22)}" font-size="13">${esc(specLabel(s))}</text>`)
    .join("");
  const top = [...all].sort((a, b) => b.w - a.w || cmp(a.from, b.from) || cmp(a.to, b.to)).slice(0, 10);
  const table = top.length
    ? `<table><tr><th>${t.from}</th><th>${t.to}</th><th>${t.count}</th></tr>${top.map((e) => `<tr><td><a href="${href.module(e.from)}">${esc(label(e.from))}</a></td><td><a href="${href.module(e.to)}">${esc(label(e.to))}</a></td><td>${e.w}</td></tr>`).join("")}</table>`
    : `<p class="empty">${t.noCrossModuleRefs}</p>`;
  return `<style>
.v-graph .meta { margin: -6px 0 12px; color: var(--mute); font-size: 12px; }
.v-graph .stage { position: relative; }
.v-graph svg.graph { width: 100%; height: auto; display: block; aspect-ratio: ${f(vw)} / ${f(vh)}; user-select: none; }
.v-graph .edge { color: #8b949e; opacity: 0.62; }
.v-graph .edge .line { fill: none; stroke: currentColor; stroke-linecap: round; }
.v-graph .edge .head { fill: currentColor; stroke: none; }
.v-graph .node { cursor: pointer; text-decoration: none; }
.v-graph .node circle { stroke: #fff; stroke-width: 1.5; }
.v-graph .node circle.bad { stroke: var(--bad); stroke-width: 2.5; }
.v-graph .node .chip { fill: #fff; }
.v-graph .group { fill: var(--mute); font-weight: 600; letter-spacing: 1px; }
.v-graph .region { fill: #f7f8fa; stroke: var(--line); }
.v-graph .node text { font-family: -apple-system, "PingFang SC", "Microsoft YaHei", sans-serif; fill: var(--ink); }
.v-graph .edge, .v-graph .node { transition: opacity .12s linear; }
.v-graph svg.graph.is-focus .edge { opacity: 0.08; }
.v-graph svg.graph.is-focus .node { opacity: 0.2; }
.v-graph svg.graph.is-focus .edge.is-on { opacity: 1; color: var(--ink); }
.v-graph svg.graph.is-focus .node.is-on { opacity: 1; }
.v-graph .tip { position: absolute; display: none; z-index: 2; pointer-events: none; min-width: 9em; padding: 8px 10px; border: 1px solid var(--line); border-radius: 8px; background: #fff; box-shadow: 0 6px 20px rgba(31, 35, 40, .08); font-size: 12px; line-height: 1.55; }
.v-graph .tip.is-on { display: block; }
.v-graph .tip b { display: block; font-size: 13px; }
.v-graph .tip span { display: block; color: var(--mute); }
.v-graph .key { display: flex; flex-wrap: wrap; gap: 8px 18px; align-items: center; margin-top: 12px; color: var(--mute); font-size: 12px; }
.v-graph .key i { display: inline-block; margin-right: 6px; vertical-align: -1px; }
.v-graph .swatch { width: 56px; height: 8px; border-radius: 4px; background: linear-gradient(90deg, var(--none), var(--ok)); }
.v-graph .ring { width: 10px; height: 10px; border-radius: 50%; box-shadow: inset 0 0 0 2px var(--bad); }
.v-graph svg.sample { width: 44px; height: 12px; display: inline-block; vertical-align: -2px; margin-right: 6px; }
</style>
<section class="v-graph">
  <h2>${esc(t.moduleGraph)}</h2>
  <p class="meta">${esc(t.graphMeta.replace("{modules}", nodes.length).replace("{all}", all.length).replace("{min}", MIN_W).replace("{shown}", edges.length))}</p>
  <div class="stage">
    <svg class="graph" viewBox="${f(vx)} ${f(vy)} ${f(vw)} ${f(vh)}" width="100%" role="img" aria-label="${esc(t.moduleGraph)}">
      ${groupHtml}
      ${edgeHtml}
      ${nodeHtml}
    </svg>
    <div class="tip"></div>
  </div>
  <div class="key">
    <span><i class="swatch"></i>${esc(t.colorClosedRatio)}</span>
    <span><i class="ring"></i>${esc(t.ringFailed)}</span>
    <span>${esc(t.biggerMoreConstraints)}</span>
    <span><svg class="sample" viewBox="0 0 44 12" width="44" height="12" aria-hidden="true"><path d="M1 6 H34" fill="none" stroke="#8b949e" stroke-width="1.6"/><path d="M34 6 l-7 -3.2 v6.4 z" fill="#8b949e"/></svg>${esc(t.thickerMoreRefs)}</span>
    <span>${esc(t.arrowDirection)}</span>
  </div>
</section>
<section class="v-graph">
  <h2>${esc(t.strongestDeps)}</h2>
  ${table}
</section>`;
}
