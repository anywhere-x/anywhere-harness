import type { InboxItem } from "@anywhere-x/engine-sdk/browser";
/** Project the current inbox into unread user messages. A committed card
 * can take over the matching row using the producer-declared arrival number. */
import type { ConversationEntry } from "./entries.js";
import { inboxNodeKey } from "./nodeKeys.js";

/**
 * The fields of an inbox row that the projection needs (a subset of `InboxItemView`).
 *
 * The projection reads message identity, body, attachments, opaque metadata and the explicit compaction declaration.
 * Attachments and metadata remain available before consumption, matching the persisted timeline node.
 */
export interface PendingInboxRow {
  /** Arrival instant (engine `arrival`): several rows of the same batch are ordered by it. */
  arrival: number;
  /** Authoritative receipt instant; arrival is only an ordering sequence. */
  receivedAt?: number;
  /** Delivery category: only `user_message` counts. */
  kind: string;
  /** Message body. */
  content: string;
  /** Trusted inbox declaration; not inferred from the body or metadata. */
  compactionIntent?: boolean;
  /** Opaque product-defined message metadata. */
  metadata?: Record<string, unknown>;
  /** Attachments (shape not guaranteed to be normalized): the placeholder node passes them through for the render layer to sort out. */
  attachments?: readonly unknown[];
  /** Delivery id (engine `request_id`): the same value as in the `input.received` card after consumption. */
  requestId: string | null;
}

/** The only delivery category: something the user said themselves. */
const USER_MESSAGE_KIND = "user_message";

const PENDING_SEQ_BASE = Number.MAX_SAFE_INTEGER - 1_000_000;


/**
 * Inbox snapshot and committed cards are published together. An exact replacement
 * suppresses the matching unread row when the older inbox is still in hand.
 */
export function pendingUserNodes(
  inboxItems: ReadonlyArray<PendingInboxRow>,
  nodes: ReadonlyArray<ConversationEntry>,
): ConversationEntry[] {
  const replaced = new Set(nodes.filter(node => node.kind === "userMessage").flatMap(node => node.replaces ?? []));
  const pending: Array<{ requestId: string; content: string; arrival: number; compactionIntent: boolean;
    receivedAt?: number; attachments?: readonly unknown[]; metadata?: Record<string, unknown> }> = [];
  const seen = new Set<number>();
  for (const item of inboxItems) {
    if (item.kind !== USER_MESSAGE_KIND) continue;
    const hasAttachments = Array.isArray(item.attachments) && item.attachments.length > 0;
    const hasText = typeof item.content === "string" && item.content.trim().length > 0;
    if (!hasText && !hasAttachments && item.compactionIntent !== true) continue;
    const requestId = item.requestId;
    if (!requestId) continue;
    if (!Number.isSafeInteger(item.arrival) || item.arrival <= 0 || seen.has(item.arrival)
      || replaced.has(inboxNodeKey(item.arrival))) continue;
    seen.add(item.arrival);
    pending.push({
      requestId,
      content: typeof item.content === "string" ? item.content : "",
      arrival: item.arrival,
      ...(typeof item.receivedAt === "number" && Number.isFinite(item.receivedAt) && item.receivedAt > 0
        && !Number.isNaN(new Date(item.receivedAt * 1000).getTime()) ? { receivedAt: item.receivedAt } : {}),
      compactionIntent: item.compactionIntent === true,
      ...(item.metadata !== undefined ? { metadata: item.metadata } : {}),
      ...(hasAttachments ? { attachments: item.attachments } : {}),
    });
  }
  if (!pending.length) return [];

  pending.sort((left, right) => left.arrival - right.arrival);

  return pending.map((entry, index) => ({
    kind: "userMessage",
    key: inboxNodeKey(entry.arrival),
    // A placeholder is not an engine item, so there is no version to advance: the content comes only from the inbox, and a constant
    // `rev` of 0 also keeps the render list from repainting every frame when it keys on `key@rev`.
    rev: 0,
    seq: PENDING_SEQ_BASE + index,
    idx: 0,
    text: entry.content,
    compactionIntent: entry.compactionIntent,
    ...(entry.metadata !== undefined ? { metadata: entry.metadata } : {}),
    ...(entry.attachments?.length ? { attachments: entry.attachments as never } : {}),
    requestId: entry.requestId,
    unread: true,
    // Only the server receipt time is a clock; never convert the arrival sequence into a date.
    ...(entry.receivedAt !== undefined ? { sentAt: entry.receivedAt } : {}),
  }));
}

export function projectInboxItem(item: InboxItem) {
  const metadata = item.metadata;
  return {
    arrival: item.arrival,
    ...(typeof item.received_at === "number" && Number.isFinite(item.received_at) && item.received_at > 0
      && !Number.isNaN(new Date(item.received_at * 1000).getTime()) ? { receivedAt: item.received_at } : {}),
    // Structured compaction requests are user messages for the inbox and chat timeline.
    kind: item.kind === "compact" && item.compaction_intent === true ? "user_message" : item.kind,
    title: item.title,
    content: item.content,
    ...(metadata ? { metadata } : {}),
    attachments: Array.isArray(item.attachments) ? item.attachments : [],
    compactionIntent: item.compaction_intent === true,
    requestId: typeof item.request_id === "string" ? item.request_id : null,
  };
}
