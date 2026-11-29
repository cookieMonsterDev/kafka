type OffsetsByTopic = Record<string, Record<string, bigint>>;

/** Prototype-free record, so a topic named `__proto__` (legal in Kafka) stays an ordinary key. */
function createRecord<Value>(): Record<string, Value> {
  return Object.create(null) as Record<string, Value>;
}

/**
 * Next offset to commit per topic and partition. Kafka commits the next offset to read, so
 * `resolve()` stores the last processed offset and defers the `+ 1n` until `snapshot()`: the
 * per-record path then allocates nothing once a partition has been seen.
 */
export class ResolvedOffsets {
  readonly #resolved: OffsetsByTopic = createRecord();
  readonly #pending = new Map<string, Map<number, bigint>>();
  #hasPending = false;

  resolve(topic: string, partition: number, offset: bigint): void {
    this.#pendingForTopic(topic).set(partition, offset);
    this.#hasPending = true;
  }

  resolvePartition(topic: string, partition: number): (offset: bigint) => void {
    const pendingTopic = this.#pendingForTopic(topic);
    return (offset) => {
      pendingTopic.set(partition, offset);
      this.#hasPending = true;
    };
  }

  #pendingForTopic(topic: string): Map<number, bigint> {
    let pendingTopic = this.#pending.get(topic);
    if (pendingTopic === undefined) {
      pendingTopic = new Map();
      this.#pending.set(topic, pendingTopic);
    }
    return pendingTopic;
  }

  /** Applies pending offsets and returns the map; callers may edit it until the next `resolve()`. */
  snapshot(): OffsetsByTopic {
    if (!this.#hasPending) return this.#resolved;

    for (const [topic, pendingTopic] of this.#pending) {
      if (pendingTopic.size === 0) continue;
      const resolvedTopic = (this.#resolved[topic] ??= createRecord());
      for (const [partition, offset] of pendingTopic) {
        resolvedTopic[partition] = offset + 1n;
      }
      // Cleared rather than deleted, so the next resolve() for this topic reuses the map.
      pendingTopic.clear();
    }
    this.#hasPending = false;
    return this.#resolved;
  }
}
