/** Stable client identity and producer-declared facts. No layout, grouping or product types. */
export interface ConversationEntry {
  key: string;
  kind: string;
  rev: number;
  runKey?: string;
  seq?: number;
  idx?: number;
  step?: number;
  terminal?: boolean;
  replaces?: string[];
  interaction?: 'subagent' | 'wait' | 'aiReview' | 'background';
  [field: string]: unknown;
}

export interface RunEntry extends ConversationEntry {
  kind: 'run';
  runId: string;
  terminal: boolean;
  usage?: import("@anywhere-x/engine-sdk").UsageTotals;
  triggerEntryKey?: string;
  rewindCheckpointId?: string;
  rewindToSeq?: number;
  loadState: 'loading' | 'summary' | 'complete';
}
