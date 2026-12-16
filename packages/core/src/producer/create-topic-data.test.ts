import { describe, expect, it } from 'vitest';
import { createTopicData } from './create-topic-data';
import type { Message } from './types';

describe('producer/createTopicData', () => {
  it('formats data by topic and partition without cloning messages', () => {
    const p1 = [{ value: 'v1', key: '1', partition: 1 }];
    const p2 = [{ value: 'v2', key: '2', timestamp: 1234 }];
    const p3 = [
      { value: 'v3', key: '3', headers: { trace: 'abc' } },
      { value: 'v4', key: '4' },
    ];
    const messagesPerPartition = new Map<number, Message[]>([
      [1, p1],
      [2, p2],
      [3, p3],
    ]);

    const result = createTopicData([{ topic: 'test-topic', partitions: [1, 2, 3], messagesPerPartition }]);

    expect(result).toEqual([
      {
        topic: 'test-topic',
        partitions: [
          { partition: 1, messages: p1 },
          { partition: 2, messages: p2 },
          { partition: 3, messages: p3 },
        ],
      },
    ]);
    expect(result[0]?.partitions[0]?.messages).toBe(p1);
    expect(result[0]?.partitions[1]?.messages).toBe(p2);
    expect(result[0]?.partitions[2]?.messages).toBe(p3);
    expect(result[0]?.partitions[0]?.messages[0]).toBe(p1[0]);
  });

  it('produces an empty messages array for a partition missing from the map', () => {
    const result = createTopicData([{ topic: 'test-topic', partitions: [0], messagesPerPartition: new Map() }]);
    expect(result).toEqual([{ topic: 'test-topic', partitions: [{ partition: 0, messages: [] }] }]);
  });

  it('forwards an optional topicId onto Produce topicData', () => {
    const topicId = Buffer.from('0123456789abcdef');
    const result = createTopicData([
      { topic: 'test-topic', topicId, partitions: [0], messagesPerPartition: new Map() },
    ]);
    expect(result).toEqual([{ topic: 'test-topic', topicId, partitions: [{ partition: 0, messages: [] }] }]);
  });
});
