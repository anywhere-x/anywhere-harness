/** Termination reason of the current engine execution card (R-05): `stop_reason: {kind, text}`. */
export function parseStopReason(payload: Record<string, unknown>): { kind: string; text: string } | null {
  const stopReason = payload.stop_reason;
  if (!stopReason || typeof stopReason !== "object" || Array.isArray(stopReason)) return null;
  const { kind, text } = stopReason as Record<string, unknown>;
  return typeof kind === "string" && kind && typeof text === "string" && text ? { kind, text } : null;
}
