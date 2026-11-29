export interface RecordSetMetrics {
  bytes: number;
  hasControlRecords: boolean;
}

/** Decoder information keyed by the original array, keeping the public message shape intact. */
export const recordSetMetrics = new WeakMap<readonly unknown[], RecordSetMetrics>();
