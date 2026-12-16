import { randomBytes, randomUUID } from 'node:crypto';
import type { ConnectionOptions as TlsConnectionOptions } from 'node:tls';
import { describe, expectTypeOf, it } from 'vitest';
import type * as IndexModule from './index';
import {
  CompressionTypes,
  Kafka,
  logLevel,
  type Admin,
  type AdminConfig,
  type ApiVersionCaps,
  type Batch,
  type Consumer,
  type EachMessageHandler,
  type EachMessagePayload,
  type KafkaApiName,
  type KafkaConfig,
  type KafkaMessage,
  type KafkaServerDoesNotSupportApiKey,
  type LogLevel,
  type Producer,
  type RecordMetadata,
  type SaslOptions,
} from './index';

describe('public types', () => {
  it('types KafkaConfig, including ssl: true and SASL mechanism unions', () => {
    expectTypeOf<KafkaConfig>().toHaveProperty('brokers');
    expectTypeOf<KafkaConfig['ssl']>().toEqualTypeOf<TlsConnectionOptions | boolean | undefined>();
    expectTypeOf<KafkaConfig['logLevel']>().toEqualTypeOf<LogLevel | undefined>();
    expectTypeOf(logLevel.INFO).toEqualTypeOf<4>();

    expectTypeOf({
      mechanism: 'plain' as const,
      username: 'u',
      password: 'p',
    }).toExtend<SaslOptions>();

    expectTypeOf({
      mechanism: 'scram-sha-256' as const,
      username: 'u',
      password: 'p',
    }).toExtend<SaslOptions>();

    expectTypeOf({
      mechanism: 'scram-sha-256' as const,
      tokenId: `token-${randomUUID()}`,
      tokenHmac: randomBytes(16),
    }).toExtend<SaslOptions>();

    expectTypeOf({
      mechanism: 'scram-sha-512' as const,
      tokenId: `token-${randomUUID()}`,
      tokenHmac: randomBytes(24).toString('base64'),
    }).toExtend<SaslOptions>();

    expectTypeOf({
      mechanism: 'gssapi' as const,
      serviceName: 'kafka',
      principal: 'user@EXAMPLE.COM',
      gssProvider: async () => ({ token: Buffer.alloc(0), complete: true }),
    }).toExtend<SaslOptions>();
  });

  it('types producer/consumer/admin factories and bigint offsets', () => {
    const kafka = new Kafka({ brokers: ['localhost:9092'] });

    expectTypeOf(kafka.producer()).toEqualTypeOf<Producer>();
    expectTypeOf(kafka.consumer({ groupId: 'g' })).toEqualTypeOf<Consumer>();
    expectTypeOf(kafka.admin()).toEqualTypeOf<Admin>();

    expectTypeOf<RecordMetadata['baseOffset']>().toEqualTypeOf<bigint>();
    expectTypeOf<KafkaMessage['offset']>().toEqualTypeOf<bigint>();
    expectTypeOf<KafkaMessage['timestamp']>().toEqualTypeOf<bigint>();
  });

  it('types AbortSignal on connect/send/run and asyncDispose', () => {
    const kafka = new Kafka({ brokers: ['localhost:9092'] });
    const producer = kafka.producer();
    const consumer = kafka.consumer({ groupId: 'g' });

    expectTypeOf(producer.connect).toBeCallableWith({ signal: AbortSignal.abort() });
    expectTypeOf<Parameters<Producer['send']>[0]>().toHaveProperty('signal');
    expectTypeOf<NonNullable<Parameters<Consumer['run']>[0]>>().toHaveProperty('signal');
    expectTypeOf(consumer.stream).returns.toEqualTypeOf<AsyncIterableIterator<Batch>>();
    expectTypeOf(producer[Symbol.asyncDispose]).returns.toEqualTypeOf<Promise<void>>();
    expectTypeOf(consumer[Symbol.asyncDispose]).returns.toEqualTypeOf<Promise<void>>();
  });

  it('accepts synchronous and asynchronous eachMessage handlers on consumer.run', () => {
    const consumer = new Kafka({ brokers: ['localhost:9092'] }).consumer({ groupId: 'g' });
    const syncHandler = (_payload: EachMessagePayload): void => undefined;
    const asyncHandler: EachMessageHandler = async () => undefined;

    expectTypeOf(consumer.run).toBeCallableWith({ eachMessage: syncHandler });
    expectTypeOf(consumer.run).toBeCallableWith({ eachMessage: asyncHandler });
    // The exported handler type still returns a promise, for callers that chain on it.
    expectTypeOf<EachMessageHandler>().returns.toEqualTypeOf<Promise<void>>();
  });

  it('types CompressionTypes as the frozen literal map', () => {
    expectTypeOf(CompressionTypes.GZIP).toEqualTypeOf<1>();
    expectTypeOf(CompressionTypes.ZSTD).toEqualTypeOf<4>();
  });

  it('types metrics, apiVersions caps, and bootstrapControllers', () => {
    expectTypeOf<KafkaConfig>().toHaveProperty('metrics');
    expectTypeOf<KafkaConfig['apiVersions']>().toEqualTypeOf<ApiVersionCaps | undefined>();
    expectTypeOf<KafkaServerDoesNotSupportApiKey['maxVersionCap']>().toEqualTypeOf<number | undefined>();
    expectTypeOf<'FindCoordinator'>().toExtend<KafkaApiName>();
    expectTypeOf<'Fetch'>().toExtend<KafkaApiName>();
    expectTypeOf<AdminConfig>().toHaveProperty('bootstrapControllers');

    const validCaps: ApiVersionCaps = { Fetch: 12, Produce: 9, FindCoordinator: 3, 3: 9 };
    expectTypeOf(validCaps).toEqualTypeOf<ApiVersionCaps>();

    // @ts-expect-error -- unknown Kafka API names are rejected at compile time
    const invalidName: ApiVersionCaps = { Fetchh: 12 };
    void invalidName;
  });

  it('types connection knobs and partitionsFor helpers', () => {
    expectTypeOf<KafkaConfig>().toHaveProperty('connectionsMaxIdleMs');
    expectTypeOf<KafkaConfig>().toHaveProperty('clientDnsLookup');
    expectTypeOf<KafkaConfig>().toHaveProperty('reconnectBackoffMs');
    expectTypeOf<Producer>().toHaveProperty('listTopics');
    expectTypeOf<Producer>().toHaveProperty('partitionsFor');
    expectTypeOf<Consumer>().toHaveProperty('listTopics');
    expectTypeOf<Consumer>().toHaveProperty('partitionsFor');
    expectTypeOf<KafkaConfig>().toHaveProperty('enableMetricsPush');
    expectTypeOf<Producer>().toHaveProperty('clientInstanceId');
    expectTypeOf<Consumer>().toHaveProperty('clientInstanceId');
    expectTypeOf<Admin>().toHaveProperty('clientInstanceId');
  });

  it('re-exports the Kafka-typed config facade, but not the generic loader machinery it is built on', () => {
    expectTypeOf<typeof IndexModule>().toHaveProperty('defineConfig');
    expectTypeOf<typeof IndexModule>().toHaveProperty('loadKafkaConfig');
    expectTypeOf<typeof IndexModule>().toHaveProperty('loadKafkaConfigAsync');
    expectTypeOf<typeof IndexModule>().toHaveProperty('resolveKafkaConfig');
    expectTypeOf<typeof IndexModule>().toHaveProperty('resolveKafkaConfigAsync');
    expectTypeOf<typeof IndexModule>().toHaveProperty('fromEnv');
    expectTypeOf<typeof IndexModule>().toHaveProperty('redactKafkaConfig');
    expectTypeOf<typeof IndexModule>().toHaveProperty('KafkaConfigError');
    expectTypeOf<typeof IndexModule>().toHaveProperty('KafkaConfigRequiresAsyncError');

    expectTypeOf<typeof IndexModule>().not.toHaveProperty('loadConfigFileSync');
    expectTypeOf<typeof IndexModule>().not.toHaveProperty('loadConfigFileAsync');
    expectTypeOf<typeof IndexModule>().not.toHaveProperty('discoverConfigFile');
    expectTypeOf<typeof IndexModule>().not.toHaveProperty('mergeConfigLayers');
    expectTypeOf<typeof IndexModule>().not.toHaveProperty('createDefineConfig');
    expectTypeOf<typeof IndexModule>().not.toHaveProperty('loadEnvFiles');
  });
});
