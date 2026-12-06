import { INT_32_MAX_VALUE } from '../constants';
import { KafkaDeliveryTimeoutError } from '../errors';
import { Deadline } from '../utils/deadline';

/** One pending send's delivery deadline, tracked by {@link DeliveryDeadlines}. */
export class DeliveryDeadline extends Deadline {
  /** `performance.now()` ms at which the deadline expires. */
  readonly at: number;
  /**
   * Neighbors in the list of {@link DeliveryDeadlines} that tracks this deadline, which alone sets
   * them. Both are cleared on removal, so a settled or expired deadline keeps no other alive.
   */
  previous: DeliveryDeadline | undefined;
  next: DeliveryDeadline | undefined;
  readonly #onExpire: ((error: Error) => void) | undefined;

  constructor(at: number, onExpire: ((error: Error) => void) | undefined) {
    super();
    this.at = at;
    this.#onExpire = onExpire;
  }

  /** Expires the deadline, then passes `reason` to its `onExpire`. Calls after the first are ignored. */
  override expire(reason: Error): void {
    if (this.reason) return;
    super.expire(reason);
    this.#onExpire?.(reason);
  }
}

/**
 * The delivery deadlines of one producer's pending sends, expired by a single timer. A producer's
 * `deliveryTimeoutMs` is fixed, so its sends mostly reach their deadlines in the order they start:
 * the timer is armed for the earliest deadline and re-armed only when it fires or a send starts
 * with an earlier deadline, not per send. A settled send leaves the timer armed, so it can fire
 * before any deadline is due. While nothing is tracked the timer is unref'd, so an idle producer
 * doesn't keep the process alive. It still stays armed for up to `deliveryTimeoutMs` after the last
 * send, holding only this object, so it takes no callback that could keep the producer reachable.
 *
 * Deadlines are `performance.now()` ms, so a wall-clock jump moves none of them. They are kept in
 * a linked list through their own links rather than a `Set`: with many concurrent sends, a `Set`
 * that grows and shrinks with every request keeps rebuilding its hash table, and the replaced
 * tables survive minor GCs.
 */
export class DeliveryDeadlines {
  readonly #deliveryTimeoutMs: number;
  /** The first deadline still tracked; tracking appends at `#tail`. */
  #head: DeliveryDeadline | undefined;
  #tail: DeliveryDeadline | undefined;
  /**
   * Whether the list from `#head` is in deadline order, so a sweep can stop at the first deadline
   * not yet due instead of scanning every pending send each time the timer fires.
   */
  #isInDeadlineOrder = true;
  #timer: ReturnType<typeof setTimeout> | undefined;
  /** When `#timer` fires; `Infinity` while it is not armed. */
  #timerAt = Number.POSITIVE_INFINITY;

  /** `deliveryTimeoutMs` is reported by the `KafkaDeliveryTimeoutError` each expired deadline gets. */
  constructor(deliveryTimeoutMs: number) {
    this.#deliveryTimeoutMs = deliveryTimeoutMs;
  }

  /**
   * Tracks a deadline at `performance.now()` ms `at`. Once it passes, the deadline is expired with
   * a new `KafkaDeliveryTimeoutError`, which `onExpire` also receives.
   */
  track(at: number, onExpire?: (error: Error) => void): DeliveryDeadline {
    const deadline = new DeliveryDeadline(at, onExpire);
    this.trackDeadline(deadline);
    return deadline;
  }

  /**
   * Tracks a deadline the caller built, such as a subclass that also holds its send, so tracking
   * allocates nothing more. It must not be tracked already.
   */
  trackDeadline(deadline: DeliveryDeadline): void {
    const { at } = deadline;
    // An ordered list ends with its latest deadline.
    this.#isInDeadlineOrder = this.#tail === undefined || (this.#isInDeadlineOrder && at >= this.#tail.at);
    if (this.#tail) {
      this.#tail.next = deadline;
      deadline.previous = this.#tail;
    } else {
      this.#head = deadline;
    }
    this.#tail = deadline;

    if (at < this.#timerAt) {
      this.#arm(at);
    } else if (this.#head === deadline) {
      this.#timer?.ref();
    }
  }

  /** Stops tracking the deadline of a settled send. Does nothing once it expired or was untracked. */
  untrack(deadline: DeliveryDeadline): void {
    const isTracked = deadline.previous !== undefined || deadline === this.#head;
    if (!isTracked) return;
    this.#remove(deadline);
    if (this.#head === undefined) this.#timer?.unref();
  }

  #remove(deadline: DeliveryDeadline): void {
    const { previous, next } = deadline;
    if (previous) previous.next = next;
    else this.#head = next;
    if (next) next.previous = previous;
    else this.#tail = previous;
    deadline.previous = undefined;
    deadline.next = undefined;
  }

  #arm(at: number): void {
    clearTimeout(this.#timer);
    this.#timerAt = at;
    // Node fires a longer delay after 1 ms, so a far deadline is re-armed until it is due.
    const delay = Math.min(Math.max(0, at - performance.now()), INT_32_MAX_VALUE);
    this.#timer = setTimeout(this.#expireDue, delay);
  }

  #expireDue = (): void => {
    this.#timer = undefined;
    this.#timerAt = Number.POSITIVE_INFINITY;

    const now = performance.now();
    const due: DeliveryDeadline[] = [];
    let nextAt = Number.POSITIVE_INFINITY;
    let previousAt = Number.NEGATIVE_INFINITY;
    let isRestInDeadlineOrder = true;
    let deadline = this.#head;
    while (deadline) {
      const { next } = deadline;
      if (deadline.at <= now) {
        this.#remove(deadline);
        due.push(deadline);
      } else if (this.#isInDeadlineOrder) {
        nextAt = deadline.at;
        break;
      } else {
        if (deadline.at < previousAt) isRestInDeadlineOrder = false;
        previousAt = deadline.at;
        nextAt = Math.min(nextAt, deadline.at);
      }
      deadline = next;
    }
    if (isRestInDeadlineOrder) this.#isInDeadlineOrder = true;
    if (nextAt !== Number.POSITIVE_INFINITY) this.#arm(nextAt);

    // Expired only after the walk and re-arm: an `onExpire` that tracks or untracks a deadline can't
    // cut the walk short, and a deadline it tracks is not re-armed over.
    for (const expired of due) expired.expire(new KafkaDeliveryTimeoutError(this.#deliveryTimeoutMs));
  };
}
