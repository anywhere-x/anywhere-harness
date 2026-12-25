/* The live document applier: the single implementation of the protocol's consumption rules (the live view protocol of SV-03).
 *
 * Why it lives in the SDK: live is no longer "a stream of events" but one versioned document per agent -- what is
 * still streaming right now is decided by the engine, and transport is only idempotent operations on that
 * document. If every product wrote its own folding, inference would creep back in (filtering by step number,
 * collapsing on the first fragment, dropping state when the run ends), so there is exactly one pure function here:
 *
 *   const { doc, applied, error } = applyLiveOp(hand, event)
 *
 * Rules (one to one with the protocol shared with the engine):
 * - An operation whose `rev` is not greater than the `rev` of the document in hand is dropped: duplicates, replays and
 *   overlaps at the boundary between a snapshot and a resume are all harmless;
 * - `put` creates or replaces an entry whole; `append` verifies that `offset` equals the absolute length in hand, then appends and trims;
 * - `patch` merges scalar fields only; `remove` deletes by key;
 * - After applying, `doc.rev` is set to the event's `rev`, a new object is returned, and the input is never mutated.
 *
 * This function never throws for any input: an unknown operation or a missing field counts as not applied and the
 * original document is returned; an unknown `kind` is stored as usual (the projection layer just does not draw it).
 * The only error code is `offset_mismatch` -- the event does not match the document in hand and the only recovery is
 * to take a fresh snapshot. */
import type { LiveDocument, LiveEvent, LiveItem } from "./types.js";

/**
 * The number of trailing characters kept for a `tool_output` entry.
 * It must equal the engine's trimming constant: both sides trim by the same rule, so `offset` matches by absolute
 * position; the complete result is the tool card after the tool ends.
 */
export const TOOL_OUTPUT_TAIL = 65536;

/** The result of `applyLiveOp`. When `applied` is false the returned document is the original one (the same object). */
export interface LiveApplyResult {
  doc: LiveDocument;
  applied: boolean;
  /** `offset_mismatch`: the event does not match the document in hand, and the caller should take a fresh snapshot. */
  error?: "offset_mismatch";
}

/** An empty live document: `rev` starts at 0, and the first change makes it 1. */
export function emptyLiveDocument(): LiveDocument {
  return { rev: 0, items: {} };
}

/** Apply one live operation to the document; never mutates the input and never throws for any input. */
export function applyLiveOp(doc: LiveDocument, event: LiveEvent): LiveApplyResult {
  try {
    return apply(doc, event);
  } catch {
    // Last resort: the applier must not blow up the caller's connection loop over malformed input (the checks above already cover the known shapes).
    return { doc, applied: false };
  }
}

function apply(doc: LiveDocument, event: LiveEvent): LiveApplyResult {
  if (!isRecord(doc) || !isRecord(event)) return notApplied(doc);
  const rev = event["rev"];
  if (!isCount(rev)) return notApplied(doc);
  const currentRev = isCount(doc.rev) ? doc.rev : 0;
  if (rev <= currentRev) return notApplied(doc); // duplicate or stale: dropped, the document is unchanged
  const items = isRecord(doc.items) ? doc.items : {};

  switch (event["op"]) {
    case "put":
      return applyPut(doc, rev, items, event);
    case "append":
      return applyAppend(doc, rev, items, event);
    case "patch":
      return applyPatch(doc, rev, items, event);
    case "remove":
      return applyRemove(doc, rev, items, event);
    default:
      return notApplied(doc); // unknown operation: not applied
  }
}

function applyPut(
  doc: LiveDocument,
  rev: number,
  items: Record<string, LiveItem>,
  event: Record<string, unknown>,
): LiveApplyResult {
  const item = event["item"];
  if (!isRecord(item) || !hasIdentity(item)) return notApplied(doc);
  const next: Record<string, unknown> = { ...item }; // a copy: the caller mutating its own instance does not affect the document
  if (next["kind"] === "tool_output") trimToolOutput(next);
  return changed(rev, items, item["key"] as string, next);
}

function applyAppend(
  doc: LiveDocument,
  rev: number,
  items: Record<string, LiveItem>,
  event: Record<string, unknown>,
): LiveApplyResult {
  const key = event["key"];
  // Without this entry in hand there is nothing to append to (most likely it was already removed): not applied, no error.
  if (typeof key !== "string" || !Object.hasOwn(items, key)) return notApplied(doc);
  const item = items[key] as unknown as Record<string, unknown>;
  const field = event["field"];
  if (field !== "text" && field !== "arguments") return notApplied(doc);
  const text = event["text"];
  const offset = event["offset"];
  if (typeof text !== "string" || !isCount(offset)) return notApplied(doc);
  const existing = item[field];
  if (typeof existing !== "string") return notApplied(doc);

  // `tool_output`'s offset counts absolute positions: already dropped leading characters still count toward the length.
  const dropped = item["kind"] === "tool_output" && isCount(item["dropped"]) ? (item["dropped"] as number) : 0;
  const absolute = dropped + codePointLength(existing);

  if (offset > absolute) return mismatch(doc);
  if (offset < absolute) {
    // The new text is already covered by what we hold: a duplicate fragment, so not applied and no error.
    if (covers(existing, dropped, offset, text, absolute)) return notApplied(doc);
    return mismatch(doc);
  }

  const next: Record<string, unknown> = { ...item, [field]: existing + text };
  const stats = event["stats"];
  if (isRecord(stats)) next["stats"] = stats; // when stats is present it replaces the field whole (the estimated speed is refreshed with each fragment)
  if (item["kind"] === "tool_output" && field === "text") trimToolOutput(next);
  return changed(rev, items, key, next);
}

/** Fields `set` may not contain: identity and text may only travel through put / append. */
const PATCH_FORBIDDEN = ["key", "kind", "text", "arguments"];

function applyPatch(
  doc: LiveDocument,
  rev: number,
  items: Record<string, LiveItem>,
  event: Record<string, unknown>,
): LiveApplyResult {
  const key = event["key"];
  if (typeof key !== "string" || !Object.hasOwn(items, key)) return notApplied(doc);
  const set = event["set"];
  if (!isRecord(set)) return notApplied(doc);
  if (PATCH_FORBIDDEN.some((field) => Object.hasOwn(set, field))) return notApplied(doc);
  const next: Record<string, unknown> = { ...(items[key] as unknown as Record<string, unknown>) };
  for (const [field, value] of Object.entries(set)) {
    if (field === "__proto__") continue; // only blocks prototype pollution; every other field is merged as usual
    next[field] = value;
  }
  return changed(rev, items, key, next);
}

function applyRemove(
  doc: LiveDocument,
  rev: number,
  items: Record<string, LiveItem>,
  event: Record<string, unknown>,
): LiveApplyResult {
  const keys = event["keys"];
  if (!Array.isArray(keys) || keys.some((key) => typeof key !== "string")) return notApplied(doc);
  const next: Record<string, LiveItem> = { ...items };
  for (const key of keys as string[]) {
    if (Object.hasOwn(next, key)) delete next[key];
  }
  return { doc: { rev, items: next }, applied: true };
}

/** Protocol positions count Unicode code points, as Python len and Redis's UTF-8 character count do. */
function codePointLength(text: string): number {
  let length = 0;
  for (const _point of text) length += 1;
  return length;
}

/** Whether the new text lies entirely inside the content already in hand (including the trimmed leading part). */
function covers(existing: string, dropped: number, offset: number, text: string, absolute: number): boolean {
  const points = Array.from(text);
  const end = offset + points.length;
  if (end > absolute) return false; // reaches into the range not received yet: not a pure duplicate
  const from = Math.max(offset, dropped);
  if (from >= end) return true; // the whole span lies in the dropped leading part: certainly applied before
  const length = end - from;
  const local = from - dropped;
  return Array.from(existing).slice(local, local + length).join("") === points.slice(from - offset, from - offset + length).join("");
}

/** Trim to `TOOL_OUTPUT_TAIL`: only the tail is kept, and the count of dropped leading characters is recorded in `dropped`. */
function trimToolOutput(item: Record<string, unknown>): void {
  const text = item["text"];
  if (typeof text !== "string" || text.length <= TOOL_OUTPUT_TAIL) return;
  const points = Array.from(text);
  const excess = points.length - TOOL_OUTPUT_TAIL;
  if (excess <= 0) return;
  const dropped = isCount(item["dropped"]) ? (item["dropped"] as number) : 0;
  item["text"] = points.slice(excess).join("");
  item["dropped"] = dropped + excess;
}

/** The common identity fields of an entry: missing any one of them counts as malformed input (not applied). */
function hasIdentity(item: Record<string, unknown>): boolean {
  return (
    typeof item["key"] === "string" &&
    item["key"] !== "" &&
    typeof item["kind"] === "string" &&
    item["kind"] !== "" &&
    typeof item["run_id"] === "string" &&
    isCount(item["step"]) &&
    typeof item["started_at"] === "number" &&
    Number.isFinite(item["started_at"])
  );
}

function changed(
  rev: number,
  items: Record<string, LiveItem>,
  key: string,
  item: Record<string, unknown>,
): LiveApplyResult {
  return { doc: { rev, items: { ...items, [key]: item as unknown as LiveItem } }, applied: true };
}

function notApplied(doc: LiveDocument): LiveApplyResult {
  return { doc, applied: false };
}

function mismatch(doc: LiveDocument): LiveApplyResult {
  return { doc, applied: false, error: "offset_mismatch" };
}

/** A non-negative integer (used for version numbers, lengths and counts). */
function isCount(value: unknown): value is number {
  return typeof value === "number" && Number.isInteger(value) && value >= 0;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
