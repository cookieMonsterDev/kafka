import { Batch } from '../src/consumer/batch';
import type { ConsumerGroupHandle } from '../src/consumer/consumer-group';
import { ResolvedOffsets } from '../src/consumer/offset-manager/resolved-offsets';
import { PartitionPipeline } from '../src/consumer/partition-pipeline';
import { Runner } from '../src/consumer/runner';
import { InstrumentationEventEmitter } from '../src/instrumentation/emitter';
import { createLogger, LOG_LEVELS } from '../src/loggers/index';
import { Decoder } from '../src/protocol/decoder';
import { decodeRecordBatch, encodeRecordBatch } from '../src/protocol/records/batch';
import { encodeRecord } from '../src/protocol/records/record';
import { measure, printStats } from './measure';

export async function benchRunnerEachMessage(): Promise<void> {
  const recordCount = Number(process.env.BENCH_RECORDS ?? 10_000);
  const value = Buffer.alloc(1024, 1);
  const records = Array.from({ length: recordCount }, (_, offsetDelta) => encodeRecord({ offsetDelta, value }));
  const encoded = await encodeRecordBatch({ records, lastOffsetDelta: recordCount - 1 });
  const { records: messages } = await decodeRecordBatch(new Decoder(encoded.buffer));
  const batch = new Batch('bench', 0n, { partition: 0, highWatermark: BigInt(recordCount), messages });
  const offsets = new ResolvedOffsets();
  const noop = async (): Promise<void> => {};
  const nextHeartbeatAt = Date.now() + 30_000;
  const group: ConsumerGroupHandle = {
    groupId: 'bench',
    memberId: 'bench',
    nextHeartbeatAt,
    partitionPipeline: new PartitionPipeline({ readPosition: () => 0n }),
    connect: noop,
    joinAndSync: noop,
    leave: noop,
    fetch: async () => [],
    getNodeIds: () => [],
    resolveOffset: ({ topic, partition, offset }) => offsets.resolve(topic, partition, offset),
    resolvePartitionOffset: (topic, partition) => offsets.resolvePartition(topic, partition),
    commitOffsets: noop,
    commitOffsetsIfNecessary: noop,
    uncommittedOffsets: () => ({ topics: [] }),
    heartbeat: noop,
    pause() {},
    resume() {},
    recoverRejectedMember: noop,
    position: () => null,
    highWatermark: () => null,
  };
  let delivered = 0;
  const runner = new Runner({
    consumerGroup: group,
    logger: createLogger({ level: LOG_LEVELS.NOTHING, logCreator: () => () => {} }),
    instrumentationEmitter: new InstrumentationEventEmitter(),
    eachMessage: async ({ message }) => {
      delivered += message.value?.length ?? 0;
    },
    autoCommit: false,
    concurrency: 1,
    onCrash: (error) => {
      throw error;
    },
  });
  runner.running = true;
  try {
    printStats(
      await measure({
        name: 'Runner.eachMessage and group offset tracking',
        iterations: 50,
        messagesPerIter: recordCount,
        bytesPerIter: recordCount * value.length,
        run: async () => {
          delivered = 0;
          await runner.processEachMessage(batch);
          if (delivered !== recordCount * value.length) throw new Error(`unexpected delivered bytes: ${delivered}`);
        },
      }),
    );
  } finally {
    await runner.stop();
  }
}
