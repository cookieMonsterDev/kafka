/**
 * End-to-end produce through `Kafka.producer()` against `fake-broker.ts` on localhost, with the
 * call shapes of the comparative benchmark's produce scenarios (`benchmarks/client/spec.ts`):
 *
 *   P1 one message per `send()`, awaited one at a time (acks 1, lingerMs 0)
 *   P2 100 messages per `send()`, awaited one at a time
 *   P3 one message per `send()`, 256 in flight (lingerMs 5)
 *   P5 as P3 with `idempotent: true` and acks -1
 *   E1 the producer half of E1: one message per `send()`, open loop at a fixed rate, no consumer
 *
 * Messages have the suite's `medium` payload size: a 16 B key, a 1 KiB value and two 16 B headers.
 * The broker runs in a child process, so CPU is the client's alone. It runs in seconds without
 * Docker, which makes it a check for producer changes before a full `pnpm benchmarks:run`
 * session; it does not replace that session's numbers.
 *
 *   pnpm --filter @cookiemonsterdev/kafka-core bench bench/produce-fake-broker.ts   # Node.js
 *   pnpm --filter @cookiemonsterdev/kafka-core exec bun bench/produce-fake-broker.ts
 *
 * Each row is the median of `BENCH_ROUNDS` (default 5) measured windows after one warm-up
 * window on the same producer. `BENCH_SHAPES=P1,P3` picks shapes, and `BENCH_COUNT_SCALE`
 * multiplies the sends per window. Columns: records/s; client CPU (user + system) per record;
 * records per Produce request, counted by the broker; `send()` latency, which for E1 starts at
 * the scheduled send time so a producer that falls behind cannot hide it; and GC count by kind
 * (Node.js only: Bun emits no GC events).
 */
import { spawn } from 'node:child_process';
import { constants, PerformanceObserver, performance } from 'node:perf_hooks';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { Kafka, logLevel, type Message, type Producer, type ProducerConfig } from '../src/index';
import type { FakeBrokerStats } from './fake-broker';
import { median, percentile } from './measure';

/** A closed loop keeps at most `concurrency` sends in flight; an open loop starts sends on a schedule. */
type SendLoop = { kind: 'closed'; concurrency: number } | { kind: 'open'; ratePerSecond: number };

interface ProduceShape {
  id: string;
  name: string;
  messagesPerSend: number;
  /** `send()` calls in one measured window before `BENCH_COUNT_SCALE`. */
  sendCount: number;
  loop: SendLoop;
  producer: ProducerConfig;
}

interface GcCounts {
  minor: number;
  major: number;
  incremental: number;
  weakCallbacks: number;
}

interface WindowSample {
  recordsPerSecond: number;
  cpuMicrosPerRecord: number;
  recordsPerRequest: number;
  p50Ms: number;
  p99Ms: number;
  gc: GcCounts | null;
}

interface FakeBroker {
  port: number;
  /** Counters since the previous call. */
  takeStats(): Promise<FakeBrokerStats>;
  stop(): void;
}

const TOPIC = 'bench';
const ROUNDS = Number(process.env.BENCH_ROUNDS ?? 5);
const COUNT_SCALE = Number(process.env.BENCH_COUNT_SCALE ?? 1);
const POOL_SIZE = 1024;
const KEY_BYTES = 16;
const VALUE_BYTES = 1024;
const HEADER_VALUE_BYTES = 16;

/** The suite's `normalized` wire settings that differ from the producer defaults. */
const baseProducer: ProducerConfig = {
  acks: 1,
  lingerMs: 0,
  batchSize: 16_384,
  maxInFlightRequests: 5,
  idempotent: false,
};
const throughputProducer: ProducerConfig = { ...baseProducer, lingerMs: 5 };

const SHAPES: readonly ProduceShape[] = [
  {
    id: 'P1',
    name: 'produce-single',
    messagesPerSend: 1,
    sendCount: 20_000,
    loop: { kind: 'closed', concurrency: 1 },
    producer: baseProducer,
  },
  {
    id: 'P2',
    name: 'produce-batch',
    messagesPerSend: 100,
    sendCount: 5_000,
    loop: { kind: 'closed', concurrency: 1 },
    producer: baseProducer,
  },
  {
    id: 'P3',
    name: 'produce-throughput',
    messagesPerSend: 1,
    sendCount: 500_000,
    loop: { kind: 'closed', concurrency: 256 },
    producer: throughputProducer,
  },
  {
    id: 'P5',
    name: 'produce-idempotent',
    messagesPerSend: 1,
    sendCount: 500_000,
    loop: { kind: 'closed', concurrency: 256 },
    producer: { ...throughputProducer, acks: -1, idempotent: true },
  },
  {
    id: 'E1',
    name: 'e2e-latency producer',
    messagesPerSend: 1,
    sendCount: 5_000,
    loop: { kind: 'open', ratePerSecond: 5_000 },
    producer: baseProducer,
  },
];

function selectedShapes(): readonly ProduceShape[] {
  const filter = process.env.BENCH_SHAPES;
  if (filter === undefined || filter.trim() === '') return SHAPES;

  const ids = filter.split(',').map((id) => id.trim().toUpperCase());
  const unknownIds = ids.filter((id) => !SHAPES.some((shape) => shape.id === id));
  if (unknownIds.length > 0) {
    const knownIds = SHAPES.map((shape) => shape.id).join(', ');
    throw new Error(`BENCH_SHAPES: unknown ${unknownIds.join(', ')}; expected some of ${knownIds}`);
  }
  return SHAPES.filter((shape) => ids.includes(shape.id));
}

function createMessagePool(): Message[] {
  const messages: Message[] = [];
  for (let index = 0; index < POOL_SIZE; index++) {
    messages.push({
      key: Buffer.from(`key-${index}`.padEnd(KEY_BYTES, '-')),
      value: Buffer.alloc(VALUE_BYTES, index % 256),
      headers: { h0: Buffer.alloc(HEADER_VALUE_BYTES, 1), h1: Buffer.alloc(HEADER_VALUE_BYTES, 2) },
    });
  }
  return messages;
}

/** Returns the messages for send `sendIndex`: `messagesPerSend` consecutive messages, cycling through the pool. */
function createSendPicker(pool: readonly Message[], messagesPerSend: number): (sendIndex: number) => Message[] {
  const sends = pool.map((_, sendIndex) =>
    Array.from({ length: messagesPerSend }, (_unused, offset) => {
      const message = pool[(sendIndex * messagesPerSend + offset) % pool.length];
      if (message === undefined) throw new Error('empty message pool');
      return message;
    }),
  );
  return (sendIndex) => {
    const messages = sends[sendIndex % sends.length];
    if (messages === undefined) throw new Error('empty message pool');
    return messages;
  };
}

async function startFakeBroker(): Promise<FakeBroker> {
  const script = fileURLToPath(new URL('./fake-broker.ts', import.meta.url));
  const child = spawn(process.execPath, [script], { stdio: ['pipe', 'pipe', 'inherit'] });
  const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
  const nextLine = async (): Promise<string> => {
    const { value, done } = await lines.next();
    if (done === true) throw new Error('fake broker exited');
    return value;
  };

  return {
    port: Number(await nextLine()),
    async takeStats() {
      child.stdin.write('stats\n');
      return JSON.parse(await nextLine()) as FakeBrokerStats;
    },
    stop: () => child.stdin.end(),
  };
}

/** Counts GC events by kind until the returned function is called; it returns null where the runtime emits none (Bun). */
function countGcByKind(): () => GcCounts | null {
  if (!PerformanceObserver.supportedEntryTypes.includes('gc')) return () => null;

  const counts: GcCounts = { minor: 0, major: 0, incremental: 0, weakCallbacks: 0 };
  const count = (entries: readonly PerformanceEntry[]): void => {
    for (const entry of entries) {
      const kind = (entry as PerformanceEntry & { detail?: { kind?: number } }).detail?.kind;
      if (kind === constants.NODE_PERFORMANCE_GC_MINOR) counts.minor++;
      else if (kind === constants.NODE_PERFORMANCE_GC_MAJOR) counts.major++;
      else if (kind === constants.NODE_PERFORMANCE_GC_INCREMENTAL) counts.incremental++;
      else if (kind === constants.NODE_PERFORMANCE_GC_WEAKCB) counts.weakCallbacks++;
    }
  };
  const observer = new PerformanceObserver((list) => count(list.getEntries()));
  observer.observe({ type: 'gc', buffered: false });
  return () => {
    // Entries still queued for the callback belong to this window too.
    count(observer.takeRecords());
    observer.disconnect();
    return counts;
  };
}

/** One window's sends; `latenciesMs[sendIndex]` is filled as each send is acknowledged. */
interface SendWindow {
  producer: Producer;
  messagesAt: (sendIndex: number) => Message[];
  sendCount: number;
  latenciesMs: Float64Array;
}

async function sendClosedLoop(window: SendWindow, concurrency: number): Promise<void> {
  let nextSend = 0;
  const worker = async (): Promise<void> => {
    while (nextSend < window.sendCount) {
      const sendIndex = nextSend++;
      const startedAt = performance.now();
      await window.producer.send({ topic: TOPIC, messages: window.messagesAt(sendIndex) });
      window.latenciesMs[sendIndex] = performance.now() - startedAt;
    }
  };
  await Promise.all(Array.from({ length: Math.min(concurrency, window.sendCount) }, worker));
}

/** Starts one send every `1 / ratePerSecond` s, catching up after a late timer, then awaits every ack. */
async function sendOpenLoop(window: SendWindow, ratePerSecond: number): Promise<void> {
  const intervalMs = 1000 / ratePerSecond;
  const acks: Promise<void>[] = [];
  const scheduleStart = performance.now();
  let nextSend = 0;

  await new Promise<void>((resolve) => {
    const sendDue = (): void => {
      const now = performance.now();
      while (nextSend < window.sendCount && scheduleStart + nextSend * intervalMs <= now) {
        const sendIndex = nextSend++;
        const scheduledAt = scheduleStart + sendIndex * intervalMs;
        const send = window.producer.send({ topic: TOPIC, messages: window.messagesAt(sendIndex) });
        acks.push(
          send.then(() => {
            window.latenciesMs[sendIndex] = performance.now() - scheduledAt;
          }),
        );
      }
      if (nextSend < window.sendCount) {
        setTimeout(sendDue, Math.max(0, scheduleStart + nextSend * intervalMs - performance.now()));
      } else {
        resolve();
      }
    };
    sendDue();
  });
  await Promise.all(acks);
}

async function measureWindow(
  shape: ProduceShape,
  producer: Producer,
  messagesAt: (sendIndex: number) => Message[],
  broker: FakeBroker,
): Promise<WindowSample> {
  const sendCount = Math.max(1, Math.round(shape.sendCount * COUNT_SCALE));
  const window: SendWindow = { producer, messagesAt, sendCount, latenciesMs: new Float64Array(sendCount) };

  await broker.takeStats();
  const stopGcCount = countGcByKind();
  const cpuBefore = process.cpuUsage();
  const startedAt = performance.now();
  if (shape.loop.kind === 'closed') await sendClosedLoop(window, shape.loop.concurrency);
  else await sendOpenLoop(window, shape.loop.ratePerSecond);
  const elapsedSeconds = (performance.now() - startedAt) / 1000;
  const cpu = process.cpuUsage(cpuBefore);
  const gc = stopGcCount();
  const stats = await broker.takeStats();

  const latenciesMs = window.latenciesMs.sort();
  return {
    recordsPerSecond: stats.records / elapsedSeconds,
    cpuMicrosPerRecord: (cpu.user + cpu.system) / stats.records,
    recordsPerRequest: stats.records / stats.produceRequests,
    p50Ms: percentile(latenciesMs, 50),
    p99Ms: percentile(latenciesMs, 99),
    gc,
  };
}

function formatRow(shape: ProduceShape, samples: readonly WindowSample[]): string {
  const medianOf = (metric: (sample: WindowSample) => number): number => median(samples.map(metric));
  const gcCounts = samples.flatMap((sample) => (sample.gc === null ? [] : [sample.gc]));
  const gcColumn =
    gcCounts.length === 0
      ? 'GC n/a'
      : [
          `GC minor ${median(gcCounts.map((gc) => gc.minor))}`,
          `major ${median(gcCounts.map((gc) => gc.major))}`,
          `incremental ${median(gcCounts.map((gc) => gc.incremental))}`,
          `weakcb ${median(gcCounts.map((gc) => gc.weakCallbacks))}`,
        ].join(' ');

  return [
    `${shape.id} ${shape.name}`.padEnd(24),
    `${medianOf((sample) => sample.recordsPerSecond).toFixed(0)} rec/s`.padStart(14),
    `${medianOf((sample) => sample.cpuMicrosPerRecord).toFixed(2)} cpu µs/rec`.padStart(18),
    `${medianOf((sample) => sample.recordsPerRequest).toFixed(1)} rec/req`.padStart(14),
    `p50 ${medianOf((sample) => sample.p50Ms).toFixed(2)} ms`.padStart(14),
    `p99 ${medianOf((sample) => sample.p99Ms).toFixed(2)} ms`.padStart(14),
    `  ${gcColumn}`,
  ].join(' ');
}

async function runShape(shape: ProduceShape, broker: FakeBroker, pool: readonly Message[]): Promise<string> {
  const kafka = new Kafka({
    clientId: 'bench-produce-fake-broker',
    brokers: [`127.0.0.1:${broker.port}`],
    logLevel: logLevel.NOTHING,
  });
  const producer = kafka.producer(shape.producer);
  const messagesAt = createSendPicker(pool, shape.messagesPerSend);
  await producer.connect();
  try {
    await measureWindow(shape, producer, messagesAt, broker);
    const samples: WindowSample[] = [];
    for (let round = 0; round < ROUNDS; round++) {
      samples.push(await measureWindow(shape, producer, messagesAt, broker));
    }
    return formatRow(shape, samples);
  } finally {
    await producer.disconnect();
  }
}

export async function benchProduceFakeBroker(): Promise<void> {
  const shapes = selectedShapes();
  const bun = (globalThis as { Bun?: { version: string } }).Bun;
  const runtime = bun ? `Bun ${bun.version}` : `Node.js ${process.version}`;
  console.log(`produce via fake broker: ${runtime}, ${process.platform}/${process.arch}, median of ${ROUNDS} rounds`);

  const pool = createMessagePool();
  const broker = await startFakeBroker();
  try {
    for (const shape of shapes) {
      console.log(await runShape(shape, broker, pool));
    }
  } finally {
    broker.stop();
  }
}

/** `bench/load-ts.mjs` runs a bench module given on its command line through its `main` export. */
export { benchProduceFakeBroker as main };

const isDirect = process.argv[1] !== undefined && process.argv[1].includes('produce-fake-broker');
if (isDirect) {
  benchProduceFakeBroker().catch((error: unknown) => {
    console.error(error);
    process.exitCode = 1;
  });
}
