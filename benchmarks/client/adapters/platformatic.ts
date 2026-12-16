import { Consumer, MessagesStreamModes, Producer, stringSerializer } from '@platformatic/kafka';
import type {
  ConsumerOptions,
  Message,
  MessagesBatch,
  MessagesStream,
  MessageToProduce,
  ProducerOptions,
  SendOptions,
} from '@platformatic/kafka';
import { clientPackageNames, type ScenarioDefinition, type WireSettings } from '../spec.ts';
import type {
  AdapterOptions,
  BenchConsumer,
  BenchProducer,
  BenchRecord,
  ClientAdapter,
  ConsumeOptions,
} from './types.ts';
import {
  createOffsetCommitter,
  nextOffsetAfter,
  readInstalledVersion,
  sumValueBytes,
  unverifiedCrcGaps,
} from './shared.ts';

const packageName = clientPackageNames.platformatic;

// Header keys arrive as strings like in every other client; the library's own string serializer turns them
// into the Buffer the wire format needs. Keys, values and header values stay Buffers with no serializer.
type HeaderKey = string;
type BenchProducerOptions = ProducerOptions<Buffer, Buffer, HeaderKey, Buffer>;
type BenchSendSettings = Pick<SendOptions<Buffer, Buffer, HeaderKey, Buffer>, 'acks' | 'compression'>;
type BenchMessage = Message<Buffer, Buffer, Buffer, Buffer>;
type BenchBatch = MessagesBatch<Buffer, Buffer, Buffer, Buffer>;

function producerConfig(wire: WireSettings): Partial<BenchProducerOptions> {
  // The library forces maxInflights to 1 when idempotent is set; capabilityGaps reports it. batchMaxBytes only
  // applies while lingering, and like kafka-core's batchSize it is a total across partitions.
  return {
    idempotent: wire.idempotent,
    maxInflights: wire.maxInFlight,
    linger: wire.lingerMs,
    batchMaxBytes: wire.batchBytes,
  };
}

// acks goes on each send() call, the call shape of Platformatic's own benchmarks; send() falls back to the
// constructor's acks (default: leader only) only when the call sets none.
function sendSettings(wire: WireSettings): BenchSendSettings {
  return { acks: wire.acks, compression: wire.compression };
}

function consumerConfig(wire: WireSettings): Partial<ConsumerOptions<Buffer, Buffer, Buffer, Buffer>> {
  return {
    minBytes: wire.fetchMinBytes,
    maxBytes: wire.fetchMaxBytes,
    maxWaitTime: wire.fetchMaxWaitMs,
    maxBytesPerPartition: wire.partitionFetchMaxBytes,
  };
}

function toMessages(
  topic: string,
  records: readonly BenchRecord[],
): MessageToProduce<Buffer, Buffer, HeaderKey, Buffer>[] {
  return records.map((record) => ({ topic, key: record.key, value: record.value, headers: record.headers }));
}

function createProducer(options: AdapterOptions): BenchProducer {
  const isNormalized = options.profile === 'normalized';
  const producer = new Producer<Buffer, Buffer, HeaderKey, Buffer>({
    clientId: options.clientId,
    bootstrapBrokers: options.brokers,
    serializers: { headerKey: stringSerializer },
    ...(isNormalized ? producerConfig(options.wire) : {}),
  });
  const settings: BenchSendSettings = isNormalized ? sendSettings(options.wire) : {};
  return {
    async connect() {
      // The client connects lazily; an empty metadata request opens the bootstrap connection now.
      await producer.metadata({ topics: [] });
    },
    async send(topic, records) {
      // send() mutates its options object, so each call gets a fresh one.
      await producer.send({ messages: toMessages(topic, records), ...settings });
    },
    disconnect: () => producer.close(),
  };
}

/**
 * The stream has no handler to await, so a due commit pauses delivery until the broker answers, which is
 * what an awaited commit inside a kafkajs-style handler does.
 */
function commitWhilePaused(
  stream: MessagesStream<Buffer, Buffer, Buffer, Buffer, unknown>,
  commit: Promise<void>,
): void {
  stream.pause();
  commit.then(
    () => stream.resume(),
    (error: unknown) => stream.destroy(error instanceof Error ? error : new Error(String(error))),
  );
}

function createConsumer(options: AdapterOptions): BenchConsumer {
  let consumer: Consumer<Buffer, Buffer, Buffer, Buffer> | null = null;
  let streamError: Error | null = null;

  return {
    async connect() {
      // The library needs the groupId to build a consumer, and that only arrives with start().
    },
    async start(consume: ConsumeOptions) {
      const isNormalized = options.profile === 'normalized';
      const hasExplicitCommits = consume.commitEvery > 0;
      const activeConsumer = new Consumer<Buffer, Buffer, Buffer, Buffer>({
        clientId: options.clientId,
        bootstrapBrokers: options.brokers,
        groupId: consume.groupId,
        ...(isNormalized ? consumerConfig(options.wire) : {}),
        // Explicit commits only, unless the defaults profile leaves the library's auto-commit on.
        ...(isNormalized || hasExplicitCommits ? { autocommit: false } : {}),
      });
      consumer = activeConsumer;

      const committer = hasExplicitCommits
        ? createOffsetCommitter<BenchMessage>(consume.commitEvery, (lastRecords) =>
            activeConsumer.commit({
              offsets: [...lastRecords.values()].map((message) => ({
                topic: message.topic,
                partition: message.partition,
                offset: nextOffsetAfter(message.offset),
                leaderEpoch: message.leaderEpoch,
              })),
            }),
          )
        : null;
      const onStreamError = (error: Error): void => {
        streamError = error;
      };

      if (consume.mode === 'each-batch') {
        // `batch: true` keeps the library's default batch size: up to 100 records of one partition per batch.
        const stream = await activeConsumer.consume({
          topics: [consume.topic],
          mode: MessagesStreamModes.EARLIEST,
          batch: true,
        });
        stream.on('error', onStreamError);
        stream.on('data', (batch: BenchBatch) => {
          const { messages } = batch;
          const last = messages.at(-1);
          if (last === undefined) {
            return;
          }
          consume.onBatch(messages.length, sumValueBytes(messages));
          committer?.seen(batch.partition, last);
          const commit = committer?.delivered(messages.length) ?? null;
          if (commit !== null) {
            commitWhilePaused(stream, commit);
          }
        });
        return;
      }

      const stream = await activeConsumer.consume({ topics: [consume.topic], mode: MessagesStreamModes.EARLIEST });
      stream.on('error', onStreamError);
      stream.on('data', (message: BenchMessage) => {
        consume.onMessage(message.value ?? null);
        committer?.seen(message.partition, message);
        const commit = committer?.delivered(1) ?? null;
        if (commit !== null) {
          commitWhilePaused(stream, commit);
        }
      });
    },
    async disconnect() {
      // Forced, because a non-forced close refuses to run while a consume stream is open.
      await consumer?.close(true);
      if (streamError !== null) {
        throw new Error(`platformatic consume stream failed: ${streamError.message}`, { cause: streamError });
      }
    },
  };
}

function capabilityGaps(options: AdapterOptions, scenario: ScenarioDefinition): string[] {
  const gaps = unverifiedCrcGaps(scenario);
  if (options.profile === 'defaults' && scenario.kind === 'consume' && scenario.commitEvery === 0) {
    gaps.push('auto-commit: commits when a fetch enters the stream; offsets can advance before application delivery');
  }
  if (options.profile !== 'normalized' || scenario.kind === 'consume') {
    return gaps;
  }
  if (options.wire.lingerMs === 0) {
    gaps.push('batchBytes: applies only while lingering; with lingerMs 0 each send() call is its own request');
  }
  if (options.wire.idempotent && options.wire.maxInFlight > 1) {
    gaps.push(
      `maxInFlight: the library forces 1 in-flight request for idempotent producers, not ${options.wire.maxInFlight}`,
    );
  }
  return gaps;
}

export const adapter: ClientAdapter = {
  id: 'platformatic',
  packageName,
  version: () => readInstalledVersion(packageName),
  capabilityGaps,
  createProducer,
  createConsumer,
};

export default adapter;
