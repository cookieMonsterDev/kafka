import type { FetchPartitionRequest, FetchTopicRequest, ForgottenTopic } from '../protocol/requests/fetch/shared';

/** KIP-227: epoch 0 both opens a session and marks a client that never gets one (full fetch every time). */
export const FETCH_SESSION_INITIAL_EPOCH = 0;
/** KIP-227: epoch -1 asks the broker to close an open session. */
export const FETCH_SESSION_FINAL_EPOCH = -1;

/** The highest epoch a session reaches before it wraps around. */
const MAX_SESSION_EPOCH = 0x7fffffff;

/**
 * The epoch after `epoch` in a KIP-227 fetch session or a KIP-932 share session. It wraps to 1,
 * not 0, because epoch 0 opens a new session.
 */
export function nextSessionEpoch(epoch: number): number {
  return epoch === MAX_SESSION_EPOCH ? 1 : epoch + 1;
}

interface SessionPartitionState {
  currentLeaderEpoch: number;
  fetchOffset: bigint;
  lastFetchedEpoch: number;
  logStartOffset: bigint;
  maxBytes: number;
  generation: number;
}

interface SessionTopicState {
  topicId?: Buffer;
  partitions: Map<number, SessionPartitionState>;
  generation: number;
  seenCount: number;
}

export interface FetchSessionRequest {
  sessionId: number;
  sessionEpoch: number;
  topics: FetchTopicRequest[];
  forgottenTopics: ForgottenTopic[];
}

function createPartitionState(partition: FetchPartitionRequest, generation: number): SessionPartitionState {
  return {
    currentLeaderEpoch: partition.currentLeaderEpoch ?? -1,
    fetchOffset: partition.fetchOffset,
    lastFetchedEpoch: partition.lastFetchedEpoch ?? -1,
    logStartOffset: partition.logStartOffset ?? -1n,
    maxBytes: partition.maxBytes,
    generation,
  };
}

/**
 * Per-broker KIP-227 incremental fetch session. The first request establishes the session with
 * the full desired partition set (`sessionId: 0, sessionEpoch: 0`). Once the broker grants a
 * session id, later requests only carry partitions whose fetch parameters changed since the last
 * request (`topics`) and partitions dropped from the desired set (`forgottenTopics`) — everything
 * else stays implicit on the broker side.
 *
 * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-227%3A+Introduce+Incremental+FetchRequests+to+Increase+Partition+Scalability
 */
export class FetchSessionHandler {
  #sessionId = 0;
  #epoch = FETCH_SESSION_INITIAL_EPOCH;
  #generation = 0;
  #topics = new Map<string, SessionTopicState>();

  hasSession(): boolean {
    return this.#sessionId !== 0;
  }

  /** Build the next Fetch request patch for the full set of topic-partitions the caller wants. */
  buildRequest(desired: readonly FetchTopicRequest[]): FetchSessionRequest {
    if (!this.hasSession()) {
      this.#reconcile(desired, null, null);
      return { sessionId: 0, sessionEpoch: FETCH_SESSION_INITIAL_EPOCH, topics: [...desired], forgottenTopics: [] };
    }

    const topics: FetchTopicRequest[] = [];
    const forgottenTopics: ForgottenTopic[] = [];
    this.#reconcile(desired, topics, forgottenTopics);

    this.#epoch = nextSessionEpoch(this.#epoch);
    return { sessionId: this.#sessionId, sessionEpoch: this.#epoch, topics, forgottenTopics };
  }

  #reconcile(
    desired: readonly FetchTopicRequest[],
    topics: FetchTopicRequest[] | null,
    forgottenTopics: ForgottenTopic[] | null,
  ): void {
    const generation = ++this.#generation;
    const collectDiff = topics !== null;
    let seenTopics = 0;
    let hasRemovedPartitions = false;
    let previousTopicIds: Map<string, Buffer | undefined> | null = null;

    for (const { topic, topicId, partitions } of desired) {
      const topicState = this.#topics.get(topic);
      if (!topicState) {
        const partitionStates = new Map<number, SessionPartitionState>();
        for (const p of partitions) {
          partitionStates.set(p.partition, createPartitionState(p, generation));
        }
        this.#topics.set(topic, {
          topicId,
          partitions: partitionStates,
          generation,
          seenCount: partitionStates.size,
        });
        seenTopics += 1;
        if (collectDiff && partitions.length > 0) {
          topics.push({ topic, topicId, partitions: [...partitions] });
        }
        continue;
      }

      if (topicState.generation !== generation) {
        topicState.generation = generation;
        topicState.seenCount = 0;
        seenTopics += 1;
      }
      if (topicState.topicId !== topicId) {
        if (forgottenTopics !== null && !previousTopicIds?.has(topic)) {
          (previousTopicIds ??= new Map()).set(topic, topicState.topicId);
        }
        topicState.topicId = topicId;
      }

      let changed: FetchPartitionRequest[] | null = null;
      const partitionStates = topicState.partitions;

      for (const p of partitions) {
        const state = partitionStates.get(p.partition);
        if (!state) {
          partitionStates.set(p.partition, createPartitionState(p, generation));
          topicState.seenCount += 1;
          if (collectDiff) (changed ??= []).push(p);
          continue;
        }

        if (state.generation !== generation) {
          state.generation = generation;
          topicState.seenCount += 1;
        }

        const currentLeaderEpoch = p.currentLeaderEpoch ?? -1;
        const fetchOffset = p.fetchOffset;
        const lastFetchedEpoch = p.lastFetchedEpoch ?? -1;
        const logStartOffset = p.logStartOffset ?? -1n;
        const maxBytes = p.maxBytes;

        if (
          state.currentLeaderEpoch !== currentLeaderEpoch ||
          state.fetchOffset !== fetchOffset ||
          state.lastFetchedEpoch !== lastFetchedEpoch ||
          state.logStartOffset !== logStartOffset ||
          state.maxBytes !== maxBytes
        ) {
          state.currentLeaderEpoch = currentLeaderEpoch;
          state.fetchOffset = fetchOffset;
          state.lastFetchedEpoch = lastFetchedEpoch;
          state.logStartOffset = logStartOffset;
          state.maxBytes = maxBytes;
          if (collectDiff) (changed ??= []).push(p);
        }
      }

      if (topicState.seenCount < partitionStates.size) {
        hasRemovedPartitions = true;
      }
      if (topics !== null && changed !== null) {
        topics.push({ topic, topicId, partitions: changed });
      }
    }

    if (seenTopics < this.#topics.size || hasRemovedPartitions) {
      for (const [topic, topicState] of this.#topics) {
        if (topicState.generation !== generation) {
          if (forgottenTopics !== null && topicState.partitions.size > 0) {
            forgottenTopics.push({ topic, topicId: topicState.topicId, partitions: [...topicState.partitions.keys()] });
          }
          this.#topics.delete(topic);
          continue;
        }

        if (topicState.seenCount < topicState.partitions.size) {
          let removedPartitions: number[] | null = null;
          for (const [partition, state] of topicState.partitions) {
            if (state.generation !== generation) {
              if (forgottenTopics !== null) (removedPartitions ??= []).push(partition);
              topicState.partitions.delete(partition);
            }
          }
          if (forgottenTopics !== null && removedPartitions !== null) {
            const forgottenTopicId = previousTopicIds?.has(topic) ? previousTopicIds.get(topic) : topicState.topicId;
            forgottenTopics.push({ topic, topicId: forgottenTopicId, partitions: removedPartitions });
          }
        }
      }
    }
  }

  /** Adopt the session id the broker returned; 0 means it didn't grant one (stay sessionless). */
  handleResponse(sessionId: number): void {
    this.#sessionId = sessionId;
  }

  /** Drop all local state so the next `buildRequest` starts a fresh full fetch. */
  reset(): void {
    this.#sessionId = 0;
    this.#epoch = FETCH_SESSION_INITIAL_EPOCH;
    this.#topics.clear();
  }

  /** A final, empty incremental request telling the broker to evict the session now, or `null` if none is open. */
  closeRequest(): FetchSessionRequest | null {
    if (!this.hasSession()) return null;
    return { sessionId: this.#sessionId, sessionEpoch: FETCH_SESSION_FINAL_EPOCH, topics: [], forgottenTopics: [] };
  }
}
