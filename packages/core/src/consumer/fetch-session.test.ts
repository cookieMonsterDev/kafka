import { describe, expect, it } from 'vitest';
import type { FetchTopicRequest } from '../protocol/requests/fetch/shared';
import {
  FETCH_SESSION_FINAL_EPOCH,
  FETCH_SESSION_INITIAL_EPOCH,
  FetchSessionHandler,
  nextSessionEpoch,
} from './fetch-session';

const topicId = Buffer.alloc(16, 1);

function topic(
  partitions: { partition: number; fetchOffset: bigint; currentLeaderEpoch?: number }[],
): FetchTopicRequest[] {
  return [
    {
      topic: 'topic1',
      topicId,
      partitions: partitions.map(({ partition, fetchOffset, currentLeaderEpoch }) => ({
        partition,
        fetchOffset,
        currentLeaderEpoch,
        maxBytes: 1024,
      })),
    },
  ];
}

describe('consumer/fetch-session', () => {
  it('sends the full partition set with sessionId 0 before a session is established', () => {
    const handler = new FetchSessionHandler();
    const desired = topic([{ partition: 0, fetchOffset: 100n }]);

    const request = handler.buildRequest(desired);

    expect(request).toEqual({
      sessionId: 0,
      sessionEpoch: FETCH_SESSION_INITIAL_EPOCH,
      topics: desired,
      forgottenTopics: [],
    });
    expect(handler.hasSession()).toBe(false);
  });

  it('adopts the broker-granted session id and sends nothing further for unchanged partitions', () => {
    const handler = new FetchSessionHandler();
    const desired = topic([{ partition: 0, fetchOffset: 100n }]);

    handler.buildRequest(desired);
    handler.handleResponse(42);
    expect(handler.hasSession()).toBe(true);

    const secondRequest = handler.buildRequest(desired);

    expect(secondRequest).toEqual({ sessionId: 42, sessionEpoch: 1, topics: [], forgottenTopics: [] });
  });

  it('sends only the partition whose fetch offset advanced', () => {
    const handler = new FetchSessionHandler();
    handler.buildRequest(
      topic([
        { partition: 0, fetchOffset: 100n },
        { partition: 1, fetchOffset: 200n },
      ]),
    );
    handler.handleResponse(42);

    const request = handler.buildRequest(
      topic([
        { partition: 0, fetchOffset: 150n },
        { partition: 1, fetchOffset: 200n },
      ]),
    );

    expect(request.sessionId).toBe(42);
    expect(request.sessionEpoch).toBe(1);
    expect(request.topics).toEqual([
      {
        topic: 'topic1',
        topicId,
        partitions: [{ partition: 0, fetchOffset: 150n, currentLeaderEpoch: undefined, maxBytes: 1024 }],
      },
    ]);
    expect(request.forgottenTopics).toEqual([]);
  });

  it('sends a newly added partition and forgets a removed one in the same request', () => {
    const handler = new FetchSessionHandler();
    handler.buildRequest(topic([{ partition: 0, fetchOffset: 100n }]));
    handler.handleResponse(42);

    const request = handler.buildRequest(topic([{ partition: 1, fetchOffset: 500n }]));

    expect(request.topics).toEqual([
      {
        topic: 'topic1',
        topicId,
        partitions: [{ partition: 1, fetchOffset: 500n, currentLeaderEpoch: undefined, maxBytes: 1024 }],
      },
    ]);
    expect(request.forgottenTopics).toEqual([{ topic: 'topic1', topicId, partitions: [0] }]);
  });

  it('treats a changed currentLeaderEpoch as a partition update', () => {
    const handler = new FetchSessionHandler();
    handler.buildRequest(topic([{ partition: 0, fetchOffset: 100n, currentLeaderEpoch: 3 }]));
    handler.handleResponse(42);

    const request = handler.buildRequest(topic([{ partition: 0, fetchOffset: 100n, currentLeaderEpoch: 4 }]));

    expect(request.topics).toHaveLength(1);
    expect(request.topics[0]?.partitions).toEqual([
      { partition: 0, fetchOffset: 100n, currentLeaderEpoch: 4, maxBytes: 1024 },
    ]);
  });

  it('keeps sending the full partition set when the broker never grants a session (sessionless brokers)', () => {
    const handler = new FetchSessionHandler();
    const desired = topic([{ partition: 0, fetchOffset: 100n }]);

    handler.buildRequest(desired);
    handler.handleResponse(0);
    expect(handler.hasSession()).toBe(false);

    const secondRequest = handler.buildRequest(desired);

    expect(secondRequest).toEqual({
      sessionId: 0,
      sessionEpoch: FETCH_SESSION_INITIAL_EPOCH,
      topics: desired,
      forgottenTopics: [],
    });
  });

  it('resets to a fresh full fetch after reset()', () => {
    const handler = new FetchSessionHandler();
    handler.buildRequest(topic([{ partition: 0, fetchOffset: 100n }]));
    handler.handleResponse(42);

    handler.reset();

    expect(handler.hasSession()).toBe(false);
    const request = handler.buildRequest(topic([{ partition: 0, fetchOffset: 100n }]));
    expect(request.sessionId).toBe(0);
    expect(request.sessionEpoch).toBe(FETCH_SESSION_INITIAL_EPOCH);
    expect(request.topics).toHaveLength(1);
  });

  it('returns null from closeRequest when no session is open', () => {
    const handler = new FetchSessionHandler();
    expect(handler.closeRequest()).toBeNull();
  });

  it('builds a final-epoch close request for an open session', () => {
    const handler = new FetchSessionHandler();
    handler.buildRequest(topic([{ partition: 0, fetchOffset: 100n }]));
    handler.handleResponse(42);

    expect(handler.closeRequest()).toEqual({
      sessionId: 42,
      sessionEpoch: FETCH_SESSION_FINAL_EPOCH,
      topics: [],
      forgottenTopics: [],
    });
  });

  it('moves to the next session epoch, wrapping from 0x7fffffff to 1 rather than the opening epoch 0', () => {
    expect(nextSessionEpoch(1)).toBe(2);
    expect(nextSessionEpoch(0x7ffffffe)).toBe(0x7fffffff);
    expect(nextSessionEpoch(0x7fffffff)).toBe(1);
  });

  it('adds new topics and forgets dropped topics in place across incremental requests', () => {
    const topicId2 = Buffer.alloc(16, 2);
    const handler = new FetchSessionHandler();
    handler.buildRequest(topic([{ partition: 0, fetchOffset: 10n }]));
    handler.handleResponse(7);

    const added = handler.buildRequest([
      ...topic([{ partition: 0, fetchOffset: 10n }]),
      { topic: 'topic2', topicId: topicId2, partitions: [{ partition: 3, fetchOffset: 20n, maxBytes: 1024 }] },
    ]);
    expect(added.topics).toEqual([
      { topic: 'topic2', topicId: topicId2, partitions: [{ partition: 3, fetchOffset: 20n, maxBytes: 1024 }] },
    ]);
    expect(added.forgottenTopics).toEqual([]);

    const dropped = handler.buildRequest([
      { topic: 'topic2', topicId: topicId2, partitions: [{ partition: 3, fetchOffset: 20n, maxBytes: 1024 }] },
    ]);
    expect(dropped.topics).toEqual([]);
    expect(dropped.forgottenTopics).toEqual([{ topic: 'topic1', topicId, partitions: [0] }]);

    const steady = handler.buildRequest([
      { topic: 'topic2', topicId: topicId2, partitions: [{ partition: 3, fetchOffset: 20n, maxBytes: 1024 }] },
    ]);
    expect(steady.topics).toEqual([]);
    expect(steady.forgottenTopics).toEqual([]);
  });

  it('uses the previous topicId when forgetting partitions in the same request that changes topicId', () => {
    const newTopicId = Buffer.alloc(16, 9);
    const handler = new FetchSessionHandler();
    handler.buildRequest(
      topic([
        { partition: 0, fetchOffset: 10n },
        { partition: 1, fetchOffset: 20n },
      ]),
    );
    handler.handleResponse(42);

    const request = handler.buildRequest([
      {
        topic: 'topic1',
        topicId: newTopicId,
        partitions: [{ partition: 1, fetchOffset: 20n, maxBytes: 1024 }],
      },
    ]);
    expect(request.topics).toEqual([]);
    expect(request.forgottenTopics).toEqual([{ topic: 'topic1', topicId, partitions: [0] }]);

    const dropAll = handler.buildRequest([]);
    expect(dropAll.forgottenTopics).toEqual([{ topic: 'topic1', topicId: newTopicId, partitions: [1] }]);
  });

  it('detects changes to lastFetchedEpoch, logStartOffset, and maxBytes', () => {
    const handler = new FetchSessionHandler();
    const base = {
      topic: 'topic1',
      topicId,
      partitions: [{ partition: 0, fetchOffset: 10n, lastFetchedEpoch: 1, logStartOffset: 0n, maxBytes: 1024 }],
    };
    handler.buildRequest([base]);
    handler.handleResponse(42);

    const epochChange = handler.buildRequest([
      { ...base, partitions: [{ ...base.partitions[0]!, lastFetchedEpoch: 2 }] },
    ]);
    expect(epochChange.topics).toHaveLength(1);

    const logStartChange = handler.buildRequest([
      { ...base, partitions: [{ ...base.partitions[0]!, lastFetchedEpoch: 2, logStartOffset: 5n }] },
    ]);
    expect(logStartChange.topics).toHaveLength(1);

    const maxBytesChange = handler.buildRequest([
      { ...base, partitions: [{ ...base.partitions[0]!, lastFetchedEpoch: 2, logStartOffset: 5n, maxBytes: 2048 }] },
    ]);
    expect(maxBytesChange.topics).toHaveLength(1);

    const unchanged = handler.buildRequest([
      { ...base, partitions: [{ ...base.partitions[0]!, lastFetchedEpoch: 2, logStartOffset: 5n, maxBytes: 2048 }] },
    ]);
    expect(unchanged.topics).toEqual([]);
  });

  it('forgets all partitions of a topic when passed an empty partitions list and stays consistent after caller mutation', () => {
    const handler = new FetchSessionHandler();
    const mutable = topic([{ partition: 0, fetchOffset: 100n }]);
    handler.buildRequest(mutable);
    handler.handleResponse(42);

    // Mutating the caller's request after buildRequest must not mutate stored session state.
    mutable[0]!.partitions[0]!.fetchOffset = 999n;
    const afterMutation = handler.buildRequest(mutable);
    expect(afterMutation.topics).toHaveLength(1);
    expect(afterMutation.topics[0]?.partitions[0]?.fetchOffset).toBe(999n);

    const emptied = handler.buildRequest([{ topic: 'topic1', topicId, partitions: [] }]);
    expect(emptied.topics).toEqual([]);
    expect(emptied.forgottenTopics).toEqual([{ topic: 'topic1', topicId, partitions: [0] }]);

    const stillEmpty = handler.buildRequest([]);
    expect(stillEmpty.forgottenTopics).toEqual([]);
  });

  it('tracks removals cleanly across multiple sessionless fetches including dropped topics before a session is granted', () => {
    const topicId2 = Buffer.alloc(16, 2);
    const handler = new FetchSessionHandler();
    handler.buildRequest([
      ...topic([
        { partition: 0, fetchOffset: 10n },
        { partition: 1, fetchOffset: 20n },
      ]),
      { topic: 'topic2', topicId: topicId2, partitions: [{ partition: 0, fetchOffset: 5n, maxBytes: 1024 }] },
    ]);
    handler.handleResponse(0);

    // Drop topic2 and partition 0 while still sessionless.
    handler.buildRequest(topic([{ partition: 1, fetchOffset: 25n }]));
    handler.handleResponse(0);

    // Next sessionless round keeps the same partition; then the broker grants a session.
    handler.buildRequest(topic([{ partition: 1, fetchOffset: 25n }]));
    handler.handleResponse(42);

    const incremental = handler.buildRequest(topic([{ partition: 1, fetchOffset: 25n }]));
    expect(incremental.topics).toEqual([]);
    expect(incremental.forgottenTopics).toEqual([]);
  });

  it('uses new topicId in topics and previous topicId in forgottenTopics when both happen in one request', () => {
    const newTopicId = Buffer.alloc(16, 9);
    const handler = new FetchSessionHandler();
    handler.buildRequest(
      topic([
        { partition: 0, fetchOffset: 10n },
        { partition: 1, fetchOffset: 20n },
      ]),
    );
    handler.handleResponse(42);

    const request = handler.buildRequest([
      {
        topic: 'topic1',
        topicId: newTopicId,
        partitions: [
          { partition: 1, fetchOffset: 25n, maxBytes: 1024 },
          { partition: 2, fetchOffset: 0n, maxBytes: 1024 },
        ],
      },
    ]);

    expect(request.topics).toEqual([
      {
        topic: 'topic1',
        topicId: newTopicId,
        partitions: [
          { partition: 1, fetchOffset: 25n, maxBytes: 1024 },
          { partition: 2, fetchOffset: 0n, maxBytes: 1024 },
        ],
      },
    ]);
    expect(request.forgottenTopics).toEqual([{ topic: 'topic1', topicId, partitions: [0] }]);
  });

  it('merges repeated topic entries in one desired list without falsely forgetting earlier partitions', () => {
    const handler = new FetchSessionHandler();
    handler.buildRequest([
      { topic: 'topic1', topicId, partitions: [{ partition: 0, fetchOffset: 10n, maxBytes: 1024 }] },
      { topic: 'topic1', topicId, partitions: [{ partition: 1, fetchOffset: 20n, maxBytes: 1024 }] },
    ]);
    handler.handleResponse(42);

    const steady = handler.buildRequest([
      { topic: 'topic1', topicId, partitions: [{ partition: 0, fetchOffset: 10n, maxBytes: 1024 }] },
      { topic: 'topic1', topicId, partitions: [{ partition: 1, fetchOffset: 20n, maxBytes: 1024 }] },
    ]);
    expect(steady.topics).toEqual([]);
    expect(steady.forgottenTopics).toEqual([]);
  });
});
