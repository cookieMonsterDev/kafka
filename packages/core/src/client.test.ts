import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it, vi } from 'vitest';
import { Kafka } from './client';
import { KafkaNonRetriableError, logLevel, Partitioners, type KafkaConfig } from './index';

function createClient(overrides: Partial<KafkaConfig> = {}): Kafka {
  return new Kafka({
    brokers: ['localhost:9092'],
    logLevel: logLevel.NOTHING,
    logCreator: () => () => {},
    ...overrides,
  });
}

describe('Kafka', () => {
  it('exposes a logger', () => {
    const kafka = createClient();
    expect(typeof kafka.logger().info).toBe('function');
  });

  it('creates a producer with the public send/connect surface', () => {
    const producer = createClient().producer();
    expect(typeof producer.send).toBe('function');
    expect(typeof producer.sendBatch).toBe('function');
    expect(typeof producer.flush).toBe('function');
    expect(typeof producer.connect).toBe('function');
    expect(typeof producer.disconnect).toBe('function');
    expect(typeof producer.listTopics).toBe('function');
    expect(typeof producer.partitionsFor).toBe('function');
    expect(typeof producer[Symbol.asyncDispose]).toBe('function');
    expect(producer.isIdempotent()).toBe(false);
  });

  it('creates a consumer; groupId is optional at construction (required by subscribe())', () => {
    expect(() => createClient().consumer({})).not.toThrow();

    const consumer = createClient().consumer({ groupId: 'test-group' });
    expect(typeof consumer.subscribe).toBe('function');
    expect(typeof consumer.run).toBe('function');
    expect(typeof consumer.stream).toBe('function');
    expect(typeof consumer.listTopics).toBe('function');
    expect(typeof consumer.partitionsFor).toBe('function');
    expect(typeof consumer[Symbol.asyncDispose]).toBe('function');
  });

  it('creates a share consumer', () => {
    const shareConsumer = createClient().shareConsumer({ groupId: 'share-group' });
    expect(typeof shareConsumer.subscribe).toBe('function');
    expect(typeof shareConsumer.run).toBe('function');
    expect(typeof shareConsumer.stop).toBe('function');
    expect(typeof shareConsumer.on).toBe('function');
    expect(shareConsumer.events).toBeDefined();
    expect(typeof shareConsumer[Symbol.asyncDispose]).toBe('function');
  });

  it('creates an admin client', () => {
    const admin = createClient().admin();
    expect(typeof admin.listTopics).toBe('function');
    expect(typeof admin.createTopics).toBe('function');
    expect(typeof admin[Symbol.asyncDispose]).toBe('function');
  });

  it('disconnects without connecting, so await using is safe on a fresh client', async () => {
    const producer = createClient().producer();
    await expect(producer[Symbol.asyncDispose]()).resolves.toBeUndefined();
  });

  it('rejects connect when the signal is already aborted', async () => {
    const producer = createClient().producer();
    await expect(producer.connect({ signal: AbortSignal.abort('nope') })).rejects.toMatchObject({
      message: 'Aborted',
      cause: 'nope',
    });
  });

  it('warns once per client when the default partitioner is used', () => {
    const warnings: string[] = [];
    const kafka = createClient({
      logLevel: logLevel.WARN,
      logCreator: () => (entry) => {
        if (entry.label === 'WARN') warnings.push(entry.log.message);
      },
    });

    kafka.producer();
    kafka.producer();
    expect(warnings).toHaveLength(1);
    expect(warnings[0]).toMatch(/default partitioner/i);
  });

  it('does not warn when a partitioner is provided', () => {
    const warnings: string[] = [];
    const kafka = createClient({
      logLevel: logLevel.WARN,
      logCreator: () => (entry) => {
        if (entry.label === 'WARN') warnings.push(entry.log.message);
      },
    });

    kafka.producer({ createPartitioner: Partitioners.DefaultPartitioner });
    expect(warnings).toHaveLength(0);
  });

  it('silences the default-partitioner warning when the env var is set', () => {
    vi.stubEnv('KAFKA_NO_PARTITIONER_WARNING', '1');
    const warnings: string[] = [];
    const kafka = createClient({
      logLevel: logLevel.WARN,
      logCreator: () => (entry) => {
        if (entry.label === 'WARN') warnings.push(entry.log.message);
      },
    });

    kafka.producer();
    expect(warnings).toHaveLength(0);
    vi.unstubAllEnvs();
  });

  it('accepts a brokers function', () => {
    const kafka = createClient({ brokers: () => ['localhost:9092'] });
    expect(typeof kafka.producer().send).toBe('function');
  });

  it('accepts a metrics meter without installing OpenTelemetry', () => {
    const meter = {
      createCounter: () => ({ add: () => undefined }),
      createHistogram: () => ({ record: () => undefined }),
      createUpDownCounter: () => ({ add: () => undefined }),
    };
    expect(() => createClient({ metrics: { meter } }).producer()).not.toThrow();
  });

  it('accepts connection idle, DNS, and reconnect knobs', () => {
    expect(() =>
      createClient({
        connectionsMaxIdleMs: 60_000,
        clientDnsLookup: 'canonicalBootstrap',
        socketConnectionSetupTimeoutMaxMs: 15_000,
        reconnectBackoffMs: 100,
        reconnectBackoffMaxMs: 2_000,
      }).producer(),
    ).not.toThrow();
  });

  it('accepts producer maxInFlightRequests including null to uncap', () => {
    expect(() => createClient().producer()).not.toThrow();
    expect(() => createClient().producer({ maxInFlightRequests: 5 })).not.toThrow();
    expect(() => createClient().producer({ maxInFlightRequests: null })).not.toThrow();
  });

  it('accepts bootstrapControllers on admin()', () => {
    const admin = createClient().admin({ bootstrapControllers: ['localhost:9093'] });
    expect(typeof admin.describeMetadataQuorum).toBe('function');
  });

  it('accepts valid apiVersions caps by API name or api key', () => {
    expect(() =>
      createClient({ apiVersions: { Fetch: 12, Produce: 9, FindCoordinator: 3, 3: 9 } }).producer(),
    ).not.toThrow();
  });

  it('validates apiVersions at construction time, including via Kafka.from() and Kafka.fromConfig()', async () => {
    expect(() => createClient({ apiVersions: { OffsetFetch: 0 } })).toThrow(KafkaNonRetriableError);
    expect(() => createClient({ apiVersions: { Produce: -1 } })).toThrow(KafkaNonRetriableError);
    expect(() => createClient({ apiVersions: { Produce: 9, 0: 9 } })).toThrow(KafkaNonRetriableError);
    expect(() => Kafka.from({ client: { brokers: ['localhost:9092'], apiVersions: { WriteTxnMarkers: 0 } } })).toThrow(
      KafkaNonRetriableError,
    );

    const cwd = mkdtempSync(join(tmpdir(), 'kafka-client-api-versions-'));
    try {
      writeFileSync(
        join(cwd, 'kafka.config.json'),
        JSON.stringify({ client: { brokers: ['localhost:9092'], apiVersions: { Fetch: 12, Produce: 9 } } }),
      );
      const kafka = await Kafka.fromConfig({}, { cwd });
      expect(kafka.configSource().keys.apiVersions).toBe('file');

      writeFileSync(
        join(cwd, 'kafka.config.json'),
        JSON.stringify({ client: { brokers: ['localhost:9092'], apiVersions: { OffsetFetch: 0 } } }),
      );
      await expect(Kafka.fromConfig({}, { cwd })).rejects.toThrow(KafkaNonRetriableError);
    } finally {
      rmSync(cwd, { recursive: true, force: true });
    }
  });
});
