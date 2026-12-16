import { EventEmitter } from 'node:events';
import { INT_32_MAX_VALUE } from '../../constants';
import { KafkaInvariantViolation } from '../../errors';
import type { InstrumentationEventEmitter } from '../../instrumentation/emitter';
import type { Logger } from '../../loggers/index';
import { FifoQueue } from '../../utils/fifo-queue';
import { emitNetworkEvent, NETWORK_REQUEST_QUEUE_SIZE } from '../instrumentation-events';
import type { NetworkEventMap } from '../instrumentation-events';
import { SocketRequest } from './socket-request';
import type { RequestEntry } from './socket-request';

const REQUEST_QUEUE_EMPTY = 'requestQueueEmpty';

export interface PushedRequest {
  entry: RequestEntry;
  expectResponse: boolean;
  sendRequest: () => void;
  requestTimeout?: number | null;
  /**
   * Exact timeout in ms for this request, overriding `this.requestTimeout` (may be shorter or
   * longer) and enforced even when `enforceRequestTimeout` is false.
   */
  requestTimeoutOverride?: number | null;
}

export interface RequestQueueOptions {
  maxInFlightRequests: number | null;
  requestTimeout: number;
  enforceRequestTimeout: boolean;
  clientId: string;
  broker: string;
  logger: Logger;
  instrumentationEmitter?: InstrumentationEventEmitter<NetworkEventMap> | null;
  isConnected?: () => boolean;
}

/**
 * Owns every in-flight and queued request for one `Connection`: enforces `maxInFlightRequests`,
 * matches correlation ids, applies client-side throttling from KIP-219, and times out in-flight
 * requests with one timer for the connection.
 */
export class RequestQueue extends EventEmitter {
  readonly instrumentationEmitter: InstrumentationEventEmitter<NetworkEventMap> | null;
  readonly maxInFlightRequests: number | null;
  readonly requestTimeout: number;
  readonly enforceRequestTimeout: boolean;
  readonly clientId: string;
  readonly broker: string;
  readonly logger: Logger;
  readonly isConnected: () => boolean;

  readonly inflight = new Map<number, SocketRequest>();
  readonly pending = new FifoQueue<SocketRequest>();

  /**
   * Until when this request queue is throttled and shouldn't send requests: a ms-since-epoch
   * timestamp. A value in the past (or `-1`) means no throttling is active.
   */
  throttledUntil = -1;

  throttleCheckTimeoutId: NodeJS.Timeout | null = null;

  /**
   * The connection's one request-timeout timer, armed for the earliest in-flight deadline. A
   * connection receives responses in request order, so the next request's deadline is rarely
   * earlier than the one the timer waits for: a completed request leaves the timer armed, and it is
   * re-armed only when it fires or a request is sent with an earlier deadline, not per request.
   * Unref'd, so in-flight requests alone don't keep the process alive.
   */
  #requestTimeoutTimer: NodeJS.Timeout | undefined;
  /** When `#requestTimeoutTimer` fires; `Infinity` while it is not armed. */
  #requestTimeoutTimerAt = Number.POSITIVE_INFINITY;

  constructor(options: RequestQueueOptions) {
    super();
    this.instrumentationEmitter = options.instrumentationEmitter ?? null;
    this.maxInFlightRequests = options.maxInFlightRequests;
    this.requestTimeout = options.requestTimeout;
    this.enforceRequestTimeout = options.enforceRequestTimeout;
    this.clientId = options.clientId;
    this.broker = options.broker;
    this.logger = options.logger;
    this.isConnected = options.isConnected ?? (() => true);
  }

  isBusy(): boolean {
    return this.pending.length > 0 || this.inflight.size > 0;
  }

  #emitRequestQueueEmptyIfIdle(): void {
    if (!this.isBusy()) {
      this.emit(REQUEST_QUEUE_EMPTY);
    }
  }

  #emitQueueSizeEvent(): void {
    emitNetworkEvent(this.instrumentationEmitter, this.logger, NETWORK_REQUEST_QUEUE_SIZE, () => ({
      broker: this.broker,
      clientId: this.clientId,
      queueSize: this.pending.length,
    }));

    this.#emitRequestQueueEmptyIfIdle();
  }

  maybeThrottle(clientSideThrottleTime: number | null | undefined): void {
    if (clientSideThrottleTime != null && clientSideThrottleTime > 0) {
      this.logger.debug(`Client side throttling in effect for ${clientSideThrottleTime}ms`);
      const minimumThrottledUntil = Date.now() + clientSideThrottleTime;
      this.throttledUntil = Math.max(minimumThrottledUntil, this.throttledUntil);
    }
  }

  createSocketRequest(pushedRequest: PushedRequest): SocketRequest {
    const { correlationId } = pushedRequest.entry;
    const defaultRequestTimeout = this.requestTimeout;
    const customRequestTimeout = pushedRequest.requestTimeout;
    const override = pushedRequest.requestTimeoutOverride;

    // Some protocol requests have custom request timeouts (e.g. JoinGroup, Fetch, etc). The custom
    // timeouts are influenced by user configuration, which can be lower than the default requestTimeout.
    // An explicit `requestTimeoutOverride` replaces that floor so callers can bound a request below it.
    const requestTimeout = override ?? Math.max(defaultRequestTimeout, customRequestTimeout ?? 0);

    const socketRequest = new SocketRequest({
      entry: pushedRequest.entry,
      expectResponse: pushedRequest.expectResponse,
      broker: this.broker,
      clientId: this.clientId,
      instrumentationEmitter: this.instrumentationEmitter,
      logger: this.logger,
      requestTimeout,
      enforceTimeout: override != null,
      send: () => {
        if (this.inflight.has(correlationId)) {
          throw new KafkaInvariantViolation('Correlation id already exists');
        }
        this.inflight.set(correlationId, socketRequest);
        pushedRequest.sendRequest();
      },
      timeout: () => {
        this.inflight.delete(correlationId);
        this.checkPendingRequests();
        // Try to emit REQUEST_QUEUE_EMPTY. Otherwise, waitForPendingRequests may get stuck forever.
        this.#emitRequestQueueEmptyIfIdle();
      },
    });

    return socketRequest;
  }

  push(pushedRequest: PushedRequest): void {
    const { correlationId } = pushedRequest.entry;
    const socketRequest = this.createSocketRequest(pushedRequest);

    if (this.canSendSocketRequestImmediately()) {
      this.sendSocketRequest(socketRequest);
      return;
    }

    this.pending.push(socketRequest);
    this.scheduleCheckPendingRequests();

    this.logger.debug(`Request enqueued`, {
      clientId: this.clientId,
      broker: this.broker,
      correlationId,
    });

    this.#emitQueueSizeEvent();
  }

  sendSocketRequest(socketRequest: SocketRequest): void {
    socketRequest.send();

    if (socketRequest.expectResponse) {
      if (this.enforceRequestTimeout || socketRequest.enforceTimeout) {
        this.#armRequestTimeoutTimer(socketRequest.timeoutAt);
      }
    } else {
      this.logger.debug(`Request does not expect a response, resolving immediately`, {
        clientId: this.clientId,
        broker: this.broker,
        correlationId: socketRequest.correlationId,
      });

      this.inflight.delete(socketRequest.correlationId);
      socketRequest.completed({ size: 0, payload: null });
    }
  }

  fulfillRequest({ correlationId, payload, size }: { correlationId: number; payload: Buffer; size: number }): void {
    const socketRequest = this.inflight.get(correlationId);
    this.inflight.delete(correlationId);
    this.checkPendingRequests();

    if (socketRequest) {
      socketRequest.completed({ size, payload });
    } else {
      this.logger.warn(`Response without match`, {
        clientId: this.clientId,
        broker: this.broker,
        correlationId,
      });
    }

    this.#emitRequestQueueEmptyIfIdle();
  }

  rejectAll(error: unknown): void {
    const requests = [...this.inflight.values(), ...this.pending];

    for (const socketRequest of requests) {
      socketRequest.rejected(error);
      this.inflight.delete(socketRequest.correlationId);
    }

    this.pending.clear();
    this.inflight.clear();
    this.#emitQueueSizeEvent();
  }

  /** Resolves once nothing is pending or in flight, or after `timeoutMs` when given, whichever is first. */
  waitForPendingRequests(timeoutMs?: number): Promise<void> {
    return new Promise((resolve) => {
      if (this.pending.length === 0 && this.inflight.size === 0) {
        resolve();
        return;
      }

      this.logger.debug('Waiting for pending requests', {
        clientId: this.clientId,
        broker: this.broker,
        currentInflightRequests: this.inflight.size,
        currentPendingQueueSize: this.pending.length,
      });

      const onEmpty = (): void => {
        clearTimeout(timeoutId);
        resolve();
      };
      const timeoutId =
        timeoutMs == null
          ? undefined
          : setTimeout(() => {
              this.removeListener(REQUEST_QUEUE_EMPTY, onEmpty);
              resolve();
            }, timeoutMs);
      this.once(REQUEST_QUEUE_EMPTY, onEmpty);
    });
  }

  destroy(): void {
    clearTimeout(this.throttleCheckTimeoutId ?? undefined);
    this.throttleCheckTimeoutId = null;
    clearTimeout(this.#requestTimeoutTimer);
    this.#requestTimeoutTimer = undefined;
    this.#requestTimeoutTimerAt = Number.POSITIVE_INFINITY;
  }

  /** Arms the request-timeout timer for `performance.now()` ms `at`, unless it already fires by then. */
  #armRequestTimeoutTimer(at: number): void {
    if (at >= this.#requestTimeoutTimerAt) return;

    clearTimeout(this.#requestTimeoutTimer);
    this.#requestTimeoutTimerAt = at;
    // Node fires a longer delay after 1 ms, so a far deadline is re-armed until it is due.
    const delay = Math.min(Math.max(0, at - performance.now()), INT_32_MAX_VALUE);
    this.#requestTimeoutTimer = setTimeout(this.#timeOutExpiredRequests, delay);
    this.#requestTimeoutTimer.unref();
  }

  /**
   * Times out every in-flight request past its deadline, including one with a longer custom
   * `requestTimeout`, then re-arms the timer for the earliest deadline left.
   */
  #timeOutExpiredRequests = (): void => {
    this.#requestTimeoutTimer = undefined;
    this.#requestTimeoutTimerAt = Number.POSITIVE_INFINITY;

    const now = performance.now();
    const expired: SocketRequest[] = [];
    let nextAt = Number.POSITIVE_INFINITY;
    for (const socketRequest of this.inflight.values()) {
      if (!this.enforceRequestTimeout && !socketRequest.enforceTimeout) continue;
      const { timeoutAt } = socketRequest;
      if (timeoutAt <= now) {
        expired.push(socketRequest);
      } else {
        nextAt = Math.min(nextAt, timeoutAt);
      }
    }

    // Timing one out sends pending requests, which arm the timer for their own deadlines.
    for (const socketRequest of expired) socketRequest.timeoutRequest();
    if (nextAt !== Number.POSITIVE_INFINITY) this.#armRequestTimeoutTimer(nextAt);
  };

  canSendSocketRequestImmediately(): boolean {
    const shouldEnqueue =
      (this.maxInFlightRequests != null && this.inflight.size >= this.maxInFlightRequests) ||
      this.throttledUntil > Date.now();

    return !shouldEnqueue;
  }

  /**
   * Sends out as many pending requests as possible right now, taking throttling and in-flight
   * limits into account, then schedules another check for whatever remains.
   */
  checkPendingRequests(): void {
    while (this.pending.length > 0 && this.canSendSocketRequestImmediately()) {
      const pendingRequest = this.pending.shift(); // first in, first out
      if (pendingRequest == null) break;
      this.sendSocketRequest(pendingRequest);

      this.logger.debug(`Consumed pending request`, {
        clientId: this.clientId,
        broker: this.broker,
        correlationId: pendingRequest.correlationId,
        pendingDuration: pendingRequest.pendingDuration,
        currentPendingQueueSize: this.pending.length,
      });

      this.#emitQueueSizeEvent();
    }

    this.scheduleCheckPendingRequests();
  }

  /**
   * Ensures pending requests get checked again when client-side throttling lifts. Fulfilling or
   * timing out an in-flight request already calls `checkPendingRequests`, so there is no poll
   * when the queue is only blocked by `maxInFlightRequests`.
   */
  scheduleCheckPendingRequests(): void {
    if (this.throttleCheckTimeoutId) {
      return;
    }

    const throttleDelay = this.throttledUntil - Date.now();
    if (throttleDelay > 0) {
      this.throttleCheckTimeoutId = setTimeout(() => {
        this.throttleCheckTimeoutId = null;
        this.checkPendingRequests();
      }, throttleDelay);
    }
  }
}
