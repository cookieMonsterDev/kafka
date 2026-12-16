import { encodeRecord } from '../src/protocol/records/record';
import { encodeRecordBatch } from '../src/protocol/records/batch';
import { createRecordAccumulator } from '../src/producer/record-accumulator';
import { liveBrokers, measure, printStats, type BenchStats } from './measure';

const ENCODE_COUNT = Number(process.env.BENCH_ENCODE_MESSAGES ?? 10_000);
const MESSAGE_COUNT = Number(process.env.BENCH_PRODUCE_MESSAGES ?? 50_000);
const VALUE = Buffer.from('0123456789abcdef0123456789abcdef');
const BATCHED_SIZE = 16_384;
const IN_FLIGHT = 256;
const MEDIUM_VALUE = Buffer.alloc(1024);

export async function benchProduceLinger(): Promise<BenchStats | null> {
  const linger0 = await measure({
    name: `produce encode ${ENCODE_COUNT} msgs as 1-record batches (linger 0 analogue, no network)`,
    warmup: 0,
    iterations: 1,
    messagesPerIter: ENCODE_COUNT,
    bytesPerIter: 0,
    run: async () => {
      for (let i = 0; i < ENCODE_COUNT; i++) {
        await encodeRecordBatch({
          records: [encodeRecord({ offsetDelta: 0, key: `k-${i}`, value: VALUE })],
        });
      }
    },
  });
  printStats(linger0);

  const linger5 = await measure({
    name: `produce encode ${ENCODE_COUNT} msgs in ~${BATCHED_SIZE}-record batches (linger 5 analogue, no network)`,
    warmup: 0,
    iterations: 1,
    messagesPerIter: ENCODE_COUNT,
    bytesPerIter: 0,
    run: async () => {
      for (let offset = 0; offset < ENCODE_COUNT; offset += BATCHED_SIZE) {
        const count = Math.min(BATCHED_SIZE, ENCODE_COUNT - offset);
        const records = new Array(count);
        for (let i = 0; i < count; i++) {
          records[i] = encodeRecord({ offsetDelta: i, key: `k-${offset + i}`, value: VALUE });
        }
        await encodeRecordBatch({ lastOffsetDelta: count - 1, records });
      }
    },
  });
  printStats(linger5);

  const accumulator = createRecordAccumulator({
    dispatch: async () => [],
    lingerMs: 5,
    batchSize: BATCHED_SIZE,
    bufferMemory: undefined,
    deliveryTimeoutMs: 120_000,
    maxRequestSize: 1_048_576,
    maxInFlightRequests: 5,
    mergeWhileInFlight: true,
  });
  const call = {
    topicMessages: [{ topic: 'bench', messages: [{ value: MEDIUM_VALUE }] }],
    acks: -1,
    timeout: 30_000,
    bytes: MEDIUM_VALUE.length,
  };
  const accumulatorRounds = Math.max(1, Math.floor(ENCODE_COUNT / IN_FLIGHT));
  const accumulatorCpu = process.cpuUsage();
  printStats(
    await measure({
      name: `linger accumulator, ${IN_FLIGHT} concurrent one-message sends`,
      warmup: 0,
      iterations: accumulatorRounds,
      messagesPerIter: IN_FLIGHT,
      bytesPerIter: call.bytes * IN_FLIGHT,
      run: async () => {
        await Promise.all(Array.from({ length: IN_FLIGHT }, () => accumulator.append(call)));
      },
    }),
  );
  const { user, system } = process.cpuUsage(accumulatorCpu);
  console.log(`  CPU ${((user + system) / (accumulatorRounds * IN_FLIGHT)).toFixed(2)} µs/message`);

  const brokers = liveBrokers();
  if (!brokers) {
    console.log('skipping live produce send() × 50k linger 0 vs 5 (set KAFKA_EXTERNAL=1 or KAFKA_BROKERS=host:port)');
    return linger5;
  }

  const { Kafka, logLevel } = await import('../src/index');
  const topic = process.env.BENCH_TOPIC ?? 'bench-produce-linger';
  const kafka = new Kafka({ clientId: 'bench-produce', brokers, logLevel: logLevel.NOTHING });

  async function sendLoop(lingerMs: number): Promise<void> {
    const producer = kafka.producer({ lingerMs, batchSize: lingerMs > 0 ? BATCHED_SIZE : undefined });
    await producer.connect();
    try {
      const cpuStart = process.cpuUsage();
      let next = 0;
      const sendLane = async (): Promise<void> => {
        while (next < MESSAGE_COUNT) {
          const index = next++;
          await producer.send({
            topic,
            messages: [{ key: `k-${index}`, value: MEDIUM_VALUE }],
          });
        }
      };
      await Promise.all(Array.from({ length: IN_FLIGHT }, sendLane));
      await producer.flush();
      const { user, system } = process.cpuUsage(cpuStart);
      console.log(`  live lingerMs ${lingerMs}: ${((user + system) / MESSAGE_COUNT).toFixed(2)} CPU µs/message`);
    } finally {
      await producer.disconnect();
    }
  }

  const live0 = await measure({
    name: `live send() × ${MESSAGE_COUNT}, lingerMs 0`,
    warmup: 0,
    iterations: 1,
    messagesPerIter: MESSAGE_COUNT,
    bytesPerIter: call.bytes * MESSAGE_COUNT,
    run: () => sendLoop(0),
  });
  printStats(live0);

  const live5 = await measure({
    name: `live send() × ${MESSAGE_COUNT}, lingerMs 5`,
    warmup: 0,
    iterations: 1,
    messagesPerIter: MESSAGE_COUNT,
    bytesPerIter: call.bytes * MESSAGE_COUNT,
    run: () => sendLoop(5),
  });
  printStats(live5);
  return live5;
}
