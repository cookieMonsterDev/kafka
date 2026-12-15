const COMPACT_HEAD_THRESHOLD = 64;

/**
 * FIFO queue backed by a head-indexed array. `push` and `shift` are amortized O(1) without the
 * O(N) element shift of `Array.prototype.shift`. Dequeued slots are cleared immediately so
 * processed objects are eligible for GC before the backing array compacts.
 *
 * `shift()` returns `undefined` when empty, so `T` should not include `undefined`.
 */
export class FifoQueue<T> {
  #items: Array<T | undefined> = [];
  #head = 0;

  get length(): number {
    return this.#items.length - this.#head;
  }

  push(item: T): void {
    this.#items.push(item);
  }

  shift(): T | undefined {
    const { length } = this.#items;
    if (this.#head >= length) return undefined;

    const item = this.#items[this.#head];
    this.#items[this.#head] = undefined;
    this.#head += 1;

    if (this.#head === length) {
      if (length > COMPACT_HEAD_THRESHOLD) {
        this.#items = [];
      } else {
        this.#items.length = 0;
      }
      this.#head = 0;
    } else if (this.#head >= COMPACT_HEAD_THRESHOLD && this.#head * 2 >= length) {
      this.#items = this.#items.slice(this.#head);
      this.#head = 0;
    }

    return item;
  }

  clear(): void {
    if (this.#items.length > COMPACT_HEAD_THRESHOLD) {
      this.#items = [];
    } else {
      this.#items.length = 0;
    }
    this.#head = 0;
  }

  /**
   * Removes queued items matching `predicate` (or every queued item when omitted) and returns them
   * in FIFO order, keeping all remaining items in order. `predicate` must not mutate this queue.
   */
  extract(predicate?: (item: T) => boolean): T[] {
    const { length } = this.#items;
    if (this.#head >= length) return [];

    if (predicate == null) {
      const removed = this.#head === 0 ? (this.#items as T[]) : (this.#items.slice(this.#head) as T[]);
      this.#items = [];
      this.#head = 0;
      return removed;
    }

    const removed: T[] = [];
    const kept: T[] = [];
    for (let i = this.#head; i < length; i++) {
      const item = this.#items[i] as T;
      if (predicate(item)) {
        removed.push(item);
      } else {
        kept.push(item);
      }
    }
    this.#items = kept;
    this.#head = 0;
    return removed;
  }

  *[Symbol.iterator](): IterableIterator<T> {
    for (let i = this.#head; i < this.#items.length; i++) {
      yield this.#items[i] as T;
    }
  }
}
