/* The idempotency key (SK-01/SK-03, RQ-01/RQ-02): when a product retries over the network it must carry the same
 * request id, otherwise idempotency breaks -- so the key is generated once in the SDK and returned with the object,
 * and a retry is the caller resending with that same key. */
import { randomUUID } from "node:crypto";

export function newRequestId(): string {
  return randomUUID();
}
