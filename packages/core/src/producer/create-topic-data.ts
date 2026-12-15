import type { ProducePartitionData, ProduceTopicData } from '../protocol/requests/produce/shared';
import type { Message } from './types';

export interface TopicDataInput {
  topic: string;
  topicId?: Buffer;
  partitions: readonly number[];
  messagesPerPartition: ReadonlyMap<number, readonly Message[]>;
}

/**
 * Shapes grouped-by-partition messages into the wire-ready `topicData` the Produce request expects.
 * Passes each partition's `Message[]` straight through: `Message` already satisfies `ProduceMessage`
 * and the Produce encoders only read `key`, `value`, `timestamp`, and `headers`.
 */
export function createTopicData(topicDataForBroker: readonly TopicDataInput[]): ProduceTopicData[] {
  return topicDataForBroker.map(({ topic, topicId, partitions, messagesPerPartition }) => ({
    topic,
    ...(topicId != null ? { topicId } : {}),
    partitions: partitions.map((partition): ProducePartitionData => ({
      partition,
      messages: messagesPerPartition.get(partition) ?? [],
    })),
  }));
}
