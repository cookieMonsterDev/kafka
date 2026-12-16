import { describe, expect, it, vi, type Mock } from 'vitest';
import {
  KafkaConnectionClosedError,
  KafkaInvariantViolation,
  KafkaMemberIdRequired,
  KafkaProtocolError,
  KafkaServerDoesNotSupportApiKey,
} from '../errors';
import { createLogger, LOG_LEVELS } from '../loggers/index';
import type { ConnectionPool } from '../network/connection-pool';
import { Decoder } from '../protocol/decoder';
import { OFFSET_SPECS } from '../protocol/enums/offset-specs';
import { API_KEYS } from '../protocol/requests/api-keys';
import type { RequestDefinition } from '../protocol/schema';
import { Broker } from './index';
import { CreateTopics, DescribeAcls, ListGroups } from '../protocol/requests/lazy-families';
import { ConsumerGroupHeartbeat } from '../protocol/requests/consumer-group-heartbeat/index';
import { Fetch } from '../protocol/requests/fetch/index';
import { Heartbeat } from '../protocol/requests/heartbeat/index';
import { JoinGroup } from '../protocol/requests/join-group/index';
import { LeaveGroupMembers } from '../protocol/requests/leave-group/index';
import { ListOffsets } from '../protocol/requests/list-offsets/index';
import { Metadata } from '../protocol/requests/metadata/index';
import { Produce } from '../protocol/requests/produce/index';

const silentLogger = createLogger({ level: LOG_LEVELS.NOTHING, logCreator: () => () => {} });

interface FakeConnectionPool {
  host: string;
  port: number;
  connectionTimeout: number;
  sasl: unknown;
  isConnected: ReturnType<typeof vi.fn>;
  isAuthenticated: ReturnType<typeof vi.fn>;
  getConnection: ReturnType<typeof vi.fn>;
  setVersions: ReturnType<typeof vi.fn>;
  setSupportAuthenticationProtocol: ReturnType<typeof vi.fn>;
  send: Mock<(options: SentRequest) => Promise<unknown>>;
  destroy: ReturnType<typeof vi.fn>;
}

/** What `Broker` hands `ConnectionPool#send`, as far as these tests look at it. */
interface SentRequest {
  request: Pick<RequestDefinition, 'apiKey' | 'apiVersion' | 'encode'>;
  response: { parse(data: unknown): unknown };
}

function createFakeConnectionPool(overrides: Partial<FakeConnectionPool> = {}): FakeConnectionPool {
  return {
    host: '127.0.0.1',
    port: 9092,
    connectionTimeout: 1000,
    sasl: null,
    isConnected: vi.fn().mockReturnValue(false),
    isAuthenticated: vi.fn().mockReturnValue(false),
    getConnection: vi.fn().mockResolvedValue({
      getSupportAuthenticationProtocol: vi.fn().mockReturnValue(null),
      authenticate: vi.fn().mockResolvedValue(undefined),
    }),
    setVersions: vi.fn(),
    setSupportAuthenticationProtocol: vi.fn(),
    send: vi.fn<(options: SentRequest) => Promise<unknown>>(),
    destroy: vi.fn().mockResolvedValue(undefined),
    ...overrides,
  };
}

const asConnectionPool = (fake: FakeConnectionPool): ConnectionPool => fake as unknown as ConnectionPool;

/** A fake `ConnectionPool#send` that parses `body` with the sent response definition, as `Connection` does. */
function parsedBy(body: unknown): (options: SentRequest) => Promise<unknown> {
  return ({ response }) => Promise.resolve(response.parse(body));
}

/** A broker that negotiated ApiVersions (from cached versions) on a pool that now reports `connected`. */
async function negotiatedBroker(pool: FakeConnectionPool): Promise<Broker> {
  const broker = new Broker({ connectionPool: asConnectionPool(pool), logger: silentLogger, versions: {} });
  await broker.connect();
  pool.isConnected.mockReturnValue(true);
  return broker;
}

describe('broker/Broker', () => {
  describe('constructor', () => {
    it('derives the broker address from the connection pool', () => {
      const pool = createFakeConnectionPool({ host: 'kafka-1', port: 9093 });
      const broker = new Broker({ connectionPool: asConnectionPool(pool), logger: silentLogger });
      expect(broker.brokerAddress).toBe('kafka-1:9093');
    });

    it('throws "Broker not connected" if a request is attempted before connect()', () => {
      const pool = createFakeConnectionPool();
      const broker = new Broker({ connectionPool: asConnectionPool(pool), logger: silentLogger });
      expect(() => broker.lookupRequest({} as never)).toThrow('Broker not connected');
    });
  });

  describe('isConnected', () => {
    it('only requires isConnected() when SASL is not configured', async () => {
      const broker = await negotiatedBroker(createFakeConnectionPool({ sasl: null }));
      expect(broker.isConnected()).toBe(true);
    });

    it('requires both isConnected() and isAuthenticated() when SASL is configured', async () => {
      const pool = createFakeConnectionPool({ sasl: { mechanism: 'plain' } });
      const broker = await negotiatedBroker(pool);
      expect(broker.isConnected()).toBe(false);
      pool.isAuthenticated.mockReturnValue(true);
      expect(broker.isConnected()).toBe(true);
    });

    it('is false on an open socket until connect() has negotiated ApiVersions', async () => {
      const pool = createFakeConnectionPool();
      let answerApiVersions: (body: unknown) => void = () => undefined;
      // The socket is open once getConnection() ran, before ApiVersions has been negotiated.
      pool.isConnected.mockImplementation(() => pool.getConnection.mock.calls.length > 0);
      pool.send.mockImplementationOnce(
        ({ response }) =>
          new Promise((resolve) => {
            answerApiVersions = (body) => resolve(response.parse(body));
          }),
      );
      const broker = new Broker({ connectionPool: asConnectionPool(pool), logger: silentLogger });

      const first = broker.connect();
      await vi.waitFor(() => expect(pool.send).toHaveBeenCalledOnce());
      expect(broker.isConnected()).toBe(false);

      // A second caller waits for the first connect() instead of sending on the bare socket.
      const second = broker.connect();
      answerApiVersions({ errorCode: 0, throttleTime: 0, apiVersions: [] });
      await Promise.all([first, second]);

      expect(broker.isConnected()).toBe(true);
      expect(pool.getConnection).toHaveBeenCalledOnce();
    });
  });

  describe('apiVersions', () => {
    it('tries the highest implemented version first and stops on success', async () => {
      const pool = createFakeConnectionPool();
      pool.send.mockResolvedValueOnce({
        errorCode: 0,
        throttleTime: 0,
        apiVersions: [{ apiKey: API_KEYS.Metadata, minVersion: 0, maxVersion: 6 }],
      });

      const broker = new Broker({ connectionPool: asConnectionPool(pool), logger: silentLogger });
      const versions = await broker.apiVersions();

      expect(pool.send).toHaveBeenCalledTimes(1);
      expect(versions).toEqual({ [API_KEYS.Metadata]: { minVersion: 0, maxVersion: 6 } });
    });

    it('falls back to lower versions on UNSUPPORTED_VERSION', async () => {
      const pool = createFakeConnectionPool();
      pool.send
        .mockRejectedValueOnce(new KafkaProtocolError({ message: 'nope', type: 'UNSUPPORTED_VERSION', code: 35 }))
        .mockResolvedValueOnce({ errorCode: 0, throttleTime: 0, apiVersions: [] });

      const broker = new Broker({ connectionPool: asConnectionPool(pool), logger: silentLogger });
      const versions = await broker.apiVersions();

      expect(pool.send).toHaveBeenCalledTimes(2);
      expect(versions).toEqual({});
    });

    it('falls back when a flexible ApiVersions body cannot be decoded', async () => {
      const pool = createFakeConnectionPool();
      pool.send
        .mockRejectedValueOnce(new RangeError('Tried to read past the end of the buffer (offset 14)'))
        .mockResolvedValueOnce({
          errorCode: 0,
          throttleTime: 0,
          apiVersions: [{ apiKey: API_KEYS.Metadata, minVersion: 0, maxVersion: 1 }],
        });

      const broker = new Broker({ connectionPool: asConnectionPool(pool), logger: silentLogger });
      const versions = await broker.apiVersions();

      expect(pool.send).toHaveBeenCalledTimes(2);
      expect(versions).toEqual({ [API_KEYS.Metadata]: { minVersion: 0, maxVersion: 1 } });
    });

    it('rethrows any other error immediately', async () => {
      const pool = createFakeConnectionPool();
      pool.send.mockRejectedValueOnce(new Error('connection reset'));

      const broker = new Broker({ connectionPool: asConnectionPool(pool), logger: silentLogger });
      await expect(broker.apiVersions()).rejects.toThrow('connection reset');
      expect(pool.send).toHaveBeenCalledTimes(1);
    });
  });

  describe('connect', () => {
    it('fetches api versions, sets them on the pool, and authenticates', async () => {
      const pool = createFakeConnectionPool();
      pool.send.mockResolvedValueOnce({
        errorCode: 0,
        throttleTime: 0,
        apiVersions: [{ apiKey: API_KEYS.SaslAuthenticate, minVersion: 0, maxVersion: 1 }],
      });

      const broker = new Broker({ connectionPool: asConnectionPool(pool), logger: silentLogger });
      await broker.connect();

      expect(pool.setVersions).toHaveBeenCalledWith(broker.versions);
      expect(pool.setSupportAuthenticationProtocol).toHaveBeenCalledWith(true);
    });

    it('keeps the finalized feature levels ApiVersions v3+ reports', async () => {
      const pool = createFakeConnectionPool();
      pool.send.mockResolvedValueOnce({
        errorCode: 0,
        throttleTime: 0,
        apiVersions: [],
        finalizedFeatures: [
          { name: 'metadata.version', minVersionLevel: 1, maxVersionLevel: 27 },
          { name: 'transaction.version', minVersionLevel: 0, maxVersionLevel: 2 },
        ],
      });

      const broker = new Broker({ connectionPool: asConnectionPool(pool), logger: silentLogger });
      expect(broker.finalizedFeatures).toEqual({});
      await broker.connect();

      expect(broker.finalizedFeatures).toEqual({ 'metadata.version': 27, 'transaction.version': 2 });
    });

    it('has no finalized features when ApiVersions predates v3', async () => {
      const pool = createFakeConnectionPool();
      pool.send.mockResolvedValueOnce({ errorCode: 0, throttleTime: 0, apiVersions: [] });

      const broker = new Broker({ connectionPool: asConnectionPool(pool), logger: silentLogger });
      await broker.connect();

      expect(broker.finalizedFeatures).toEqual({});
    });

    it('does not re-fetch api versions when already provided', async () => {
      const pool = createFakeConnectionPool();
      const broker = new Broker({
        connectionPool: asConnectionPool(pool),
        logger: silentLogger,
        versions: { [API_KEYS.SaslAuthenticate]: { maxVersion: 1 } },
      });

      await broker.connect();

      expect(pool.send).not.toHaveBeenCalled();
      expect(pool.setVersions).toHaveBeenCalledWith(broker.versions);
    });

    describe('misrouted connection check (KIP-1242)', () => {
      const identityResponse = {
        errorCode: 0,
        throttleTime: 0,
        apiVersions: [{ apiKey: API_KEYS.ApiVersions, minVersion: 0, maxVersion: 5 }],
      };

      /** Broker 2 of `cluster-a`, as metadata describes it, with versions cached up to ApiVersions `maxVersion`. */
      function knownBroker(pool: FakeConnectionPool, maxVersion = 5): Broker {
        return new Broker({
          connectionPool: asConnectionPool(pool),
          logger: silentLogger,
          nodeId: 2,
          clusterId: 'cluster-a',
          versions: { [API_KEYS.ApiVersions]: { maxVersion } },
        });
      }

      async function sentIdentity(sent: SentRequest): Promise<{ clusterId: string | null; nodeId: number }> {
        const decoder = new Decoder((await sent.request.encode()).buffer);
        decoder.readUVarIntString(); // client software name
        decoder.readUVarIntString(); // client software version
        return { clusterId: decoder.readUVarIntString(), nodeId: decoder.readInt32() };
      }

      it('asks a known broker to confirm its cluster id and node id, even with cached versions', async () => {
        const pool = createFakeConnectionPool();
        pool.send.mockResolvedValueOnce(identityResponse);
        const broker = knownBroker(pool);

        await broker.connect();

        expect(pool.send).toHaveBeenCalledOnce();
        const sent = pool.send.mock.calls[0]![0];
        expect(sent.request.apiVersion).toBe(5);
        await expect(sentIdentity(sent)).resolves.toEqual({ clusterId: 'cluster-a', nodeId: 2 });
        expect(broker.versions).toEqual({ [API_KEYS.ApiVersions]: { minVersion: 0, maxVersion: 5 } });
      });

      it('sends a null cluster id and node id -1 from a bootstrap broker', async () => {
        const pool = createFakeConnectionPool();
        pool.send.mockResolvedValueOnce(identityResponse);
        const broker = new Broker({ connectionPool: asConnectionPool(pool), logger: silentLogger });

        await broker.connect();

        await expect(sentIdentity(pool.send.mock.calls[0]![0])).resolves.toEqual({ clusterId: null, nodeId: -1 });
      });

      it('does not check again when the cached versions predate ApiVersions v5', async () => {
        const pool = createFakeConnectionPool();

        await knownBroker(pool, 4).connect();

        expect(pool.send).not.toHaveBeenCalled();
      });

      it('disconnects and rejects when the broker answers REBOOTSTRAP_REQUIRED', async () => {
        const pool = createFakeConnectionPool();
        pool.send.mockRejectedValueOnce(
          new KafkaProtocolError({ message: 'stale', type: 'REBOOTSTRAP_REQUIRED', code: 129 }),
        );

        await expect(knownBroker(pool).connect()).rejects.toMatchObject({ type: 'REBOOTSTRAP_REQUIRED' });
        expect(pool.destroy).toHaveBeenCalledOnce();
        expect(pool.send).toHaveBeenCalledOnce();
      });
    });

    it('is a no-op if already connected', async () => {
      const pool = createFakeConnectionPool();
      const broker = await negotiatedBroker(pool);

      await broker.connect();

      expect(pool.getConnection).toHaveBeenCalledOnce();
    });
  });

  describe('disconnect', () => {
    it('destroys the connection pool', async () => {
      const pool = createFakeConnectionPool();
      const broker = new Broker({ connectionPool: asConnectionPool(pool), logger: silentLogger });
      await broker.disconnect();
      expect(pool.destroy).toHaveBeenCalledOnce();
    });
  });

  describe('request dispatch', () => {
    async function connectedBroker(pool: FakeConnectionPool): Promise<Broker> {
      const allApiKeys = Object.values(API_KEYS).map((apiKey) => ({ apiKey, minVersion: 0, maxVersion: 99 }));
      pool.send.mockResolvedValueOnce({ errorCode: 0, throttleTime: 0, apiVersions: allApiKeys });
      const broker = new Broker({ connectionPool: asConnectionPool(pool), logger: silentLogger });
      await broker.connect();
      pool.send.mockClear();
      return broker;
    }

    it('heartbeat sends through the negotiated version and returns the parsed response', async () => {
      const pool = createFakeConnectionPool();
      const broker = await connectedBroker(pool);
      pool.send.mockResolvedValueOnce({ throttleTime: 0 });

      const result = await broker.send(Heartbeat, { groupId: 'g', groupGenerationId: 1, memberId: 'm' });

      expect(result).toEqual({ throttleTime: 0 });
      expect(pool.send).toHaveBeenCalledOnce();
      const [sent] = pool.send.mock.calls[0] as [{ request: { apiKey: number } }];
      expect(sent.request.apiKey).toBe(API_KEYS.Heartbeat);
    });

    it('consumerGroupHeartbeat sends through the negotiated version and returns the parsed response', async () => {
      const pool = createFakeConnectionPool();
      const broker = await connectedBroker(pool);
      pool.send.mockResolvedValueOnce({
        throttleTime: 0,
        memberId: 'm',
        memberEpoch: 1,
        heartbeatIntervalMs: 5_000,
        assignment: null,
      });

      const result = await broker.send(ConsumerGroupHeartbeat, {
        groupId: 'g',
        memberId: 'm',
        memberEpoch: 0,
        subscribedTopicNames: ['events'],
      });

      expect(result).toMatchObject({ memberId: 'm', memberEpoch: 1 });
      expect(pool.send).toHaveBeenCalledOnce();
      const [sent] = pool.send.mock.calls[0] as [{ request: { apiKey: number } }];
      expect(sent.request.apiKey).toBe(API_KEYS.ConsumerGroupHeartbeat);
    });

    it('joinGroup retries with the assigned memberId on KafkaMemberIdRequired', async () => {
      const pool = createFakeConnectionPool();
      const broker = await connectedBroker(pool);

      pool.send
        .mockRejectedValueOnce(new KafkaMemberIdRequired({ message: 'need a member id' }, { memberId: 'assigned-1' }))
        .mockResolvedValueOnce({ memberId: 'assigned-1', leader: 'assigned-1', members: [] });

      const result = await broker.send(JoinGroup, {
        groupId: 'g',
        sessionTimeout: 10_000,
        memberId: '',
        protocolType: 'consumer',
        groupProtocols: [],
      });

      expect(pool.send).toHaveBeenCalledTimes(2);
      expect(result).toMatchObject({ memberId: 'assigned-1' });
    });

    it('reconnects when the connection pool reports a closed connection', async () => {
      const pool = createFakeConnectionPool();
      const broker = await connectedBroker(pool);
      pool.send.mockRejectedValueOnce(new KafkaConnectionClosedError('closed'));

      await expect(broker.send(Heartbeat, { groupId: 'g', groupGenerationId: 1, memberId: 'm' })).rejects.toThrow(
        KafkaConnectionClosedError,
      );
      expect(pool.destroy).toHaveBeenCalledOnce();
    });

    it('rejects instead of throwing when the broker does not support Produce', async () => {
      const pool = createFakeConnectionPool();
      const broker = new Broker({
        connectionPool: asConnectionPool(pool),
        logger: silentLogger,
        versions: { [API_KEYS.Metadata]: { minVersion: 0, maxVersion: 12 } },
      });
      await broker.connect();

      let producing: Promise<unknown> | undefined;
      expect(() => {
        producing = broker.send(Produce, { acks: 1, timeout: 1000, topicData: [] });
      }).not.toThrow();
      await expect(producing).rejects.toThrow(KafkaServerDoesNotSupportApiKey);
      expect(pool.send).not.toHaveBeenCalled();
    });

    it('selects Produce v2 when the broker only advertises MessageSet versions', async () => {
      const pool = createFakeConnectionPool();
      const broker = new Broker({
        connectionPool: asConnectionPool(pool),
        logger: silentLogger,
        versions: { [API_KEYS.Produce]: { minVersion: 0, maxVersion: 2 } },
      });

      await broker.connect();
      pool.send.mockResolvedValueOnce({ topics: [], throttleTime: 0 });

      await broker.send(Produce, {
        acks: 1,
        timeout: 1000,
        topicData: [{ topic: 't', partitions: [{ partition: 0, messages: [{ value: 'v' }] }] }],
      });
      expect(pool.send).toHaveBeenCalledOnce();
    });

    it('falls back to Produce v12 when the broker advertises v13 but topicId is missing', async () => {
      const pool = createFakeConnectionPool();
      const broker = new Broker({
        connectionPool: asConnectionPool(pool),
        logger: silentLogger,
        versions: { [API_KEYS.Produce]: { minVersion: 0, maxVersion: 13 } },
      });

      await broker.connect();
      pool.send.mockResolvedValueOnce({ topics: [], throttleTime: 0 });

      await broker.send(Produce, {
        acks: 1,
        timeout: 1000,
        topicData: [{ topic: 't', partitions: [{ partition: 0, messages: [{ value: 'v' }] }] }],
      });
      expect(pool.send.mock.calls[0]?.[0]?.request.apiVersion).toBe(12);
    });

    it('uses Produce v13 when topicIds are supplied', async () => {
      const pool = createFakeConnectionPool();
      const topicId = Buffer.from('0123456789abcdef');
      const broker = new Broker({
        connectionPool: asConnectionPool(pool),
        logger: silentLogger,
        versions: { [API_KEYS.Produce]: { minVersion: 0, maxVersion: 13 } },
      });

      await broker.connect();
      pool.send.mockResolvedValueOnce({ topics: [], throttleTime: 0 });

      await broker.send(Produce, {
        acks: 1,
        timeout: 1000,
        topicData: [{ topic: 't', topicId, partitions: [{ partition: 0, messages: [{ value: 'v' }] }] }],
      });
      expect(pool.send.mock.calls[0]?.[0]?.request.apiVersion).toBe(13);
    });

    it('negotiates a lazily loaded family against the broker-advertised versions', async () => {
      const pool = createFakeConnectionPool();
      pool.send.mockResolvedValueOnce({
        errorCode: 0,
        throttleTime: 0,
        apiVersions: [{ apiKey: API_KEYS.CreateTopics, minVersion: 0, maxVersion: 2 }],
      });
      const broker = new Broker({ connectionPool: asConnectionPool(pool), logger: silentLogger });
      await broker.connect();
      pool.send.mockClear();
      pool.send.mockResolvedValue({ throttleTime: 0, topicErrors: [] });

      await broker.send(CreateTopics, { topics: [{ topic: 'orders' }] });
      await broker.send(CreateTopics, { topics: [{ topic: 'payments' }] });

      const sent = pool.send.mock.calls.map((call) => call[0]?.request);
      expect(sent.map((request) => [request?.apiKey, request?.apiVersion])).toEqual([
        [API_KEYS.CreateTopics, 2],
        [API_KEYS.CreateTopics, 2],
      ]);
    });

    it('rejects a lazily loaded family the broker does not advertise', async () => {
      const pool = createFakeConnectionPool();
      pool.send.mockResolvedValueOnce({ errorCode: 0, throttleTime: 0, apiVersions: [] });
      const broker = new Broker({ connectionPool: asConnectionPool(pool), logger: silentLogger });
      await broker.connect();
      pool.send.mockClear();

      await expect(
        broker.send(DescribeAcls, {
          resourceType: 1,
          resourceName: null,
          resourcePatternType: 1,
          principal: null,
          host: null,
          operation: 1,
          permissionType: 1,
        }),
      ).rejects.toThrow(KafkaServerDoesNotSupportApiKey);
      expect(pool.send).not.toHaveBeenCalled();
    });

    it('listGroups sends an empty options object', async () => {
      const pool = createFakeConnectionPool();
      const broker = await connectedBroker(pool);
      pool.send.mockResolvedValueOnce({ throttleTime: 0, groups: [] });

      const result = await broker.send(ListGroups, {});
      expect(result).toEqual({ throttleTime: 0, groups: [] });
    });

    it('normalizes ListOffsets v0 offsets[] to a single offset bigint', async () => {
      const pool = createFakeConnectionPool();
      const broker = new Broker({
        connectionPool: asConnectionPool(pool),
        logger: silentLogger,
        versions: { [API_KEYS.ListOffsets]: { minVersion: 0, maxVersion: 0 } },
      });
      await broker.connect();
      pool.send.mockImplementationOnce(
        parsedBy({ responses: [{ topic: 't', partitions: [{ partition: 0, errorCode: 0, offsets: [1n, 2n, 3n] }] }] }),
      );

      const result = await broker.send(ListOffsets, { topics: [{ topic: 't', partitions: [{ partition: 0 }] }] });

      expect(result.responses[0]?.partitions[0]).toEqual({
        partition: 0,
        errorCode: 0,
        timestamp: -1n,
        offset: 3n,
        leaderEpoch: -1,
      });
    });

    it('passes through leaderEpoch from ListOffsets v5+ responses', async () => {
      const pool = createFakeConnectionPool();
      const broker = await connectedBroker(pool);
      pool.send.mockImplementationOnce(
        parsedBy({
          throttleTime: 0,
          clientSideThrottleTime: 0,
          responses: [
            { topic: 't', partitions: [{ partition: 0, errorCode: 0, timestamp: 1n, offset: 9n, leaderEpoch: 4 }] },
          ],
        }),
      );

      const result = await broker.send(ListOffsets, { topics: [{ topic: 't', partitions: [{ partition: 0 }] }] });
      expect(result.responses[0]?.partitions[0]).toEqual({
        partition: 0,
        errorCode: 0,
        timestamp: 1n,
        offset: 9n,
        leaderEpoch: 4,
      });
    });

    it('falls back to Fetch v12 when the broker advertises v13+ but topicIds are missing', async () => {
      const pool = createFakeConnectionPool();
      const broker = new Broker({
        connectionPool: asConnectionPool(pool),
        logger: silentLogger,
        versions: { [API_KEYS.Fetch]: { minVersion: 4, maxVersion: 18 } },
      });

      await broker.connect();
      pool.send.mockResolvedValueOnce({
        throttleTime: 0,
        clientSideThrottleTime: 0,
        errorCode: 0,
        sessionId: 0,
        responses: [],
      });

      await broker.send(Fetch, {
        replicaId: -1,
        maxWaitTime: 100,
        minBytes: 1,
        maxBytes: 1024,
        topics: [{ topic: 't', partitions: [{ partition: 0, fetchOffset: 0n, maxBytes: 1024 }] }],
      });
      expect(pool.send.mock.calls[0]?.[0]?.request.apiVersion).toBe(12);
    });

    it('uses Fetch v18 when topicIds are supplied', async () => {
      const pool = createFakeConnectionPool();
      const topicId = Buffer.from('0123456789abcdef');
      const broker = new Broker({
        connectionPool: asConnectionPool(pool),
        logger: silentLogger,
        versions: { [API_KEYS.Fetch]: { minVersion: 4, maxVersion: 18 } },
      });

      await broker.connect();
      pool.send.mockResolvedValueOnce({
        throttleTime: 0,
        clientSideThrottleTime: 0,
        errorCode: 0,
        sessionId: 0,
        responses: [],
      });

      await broker.send(Fetch, {
        replicaId: -1,
        maxWaitTime: 100,
        minBytes: 1,
        maxBytes: 1024,
        topics: [{ topic: 't', topicId, partitions: [{ partition: 0, fetchOffset: 0n, maxBytes: 1024 }] }],
      });
      expect(pool.send.mock.calls[0]?.[0]?.request.apiVersion).toBe(18);
    });
    it('hands a Produce request to the pool before returning, without a promise hop', async () => {
      const pool = createFakeConnectionPool();
      const broker = await connectedBroker(pool);
      pool.send.mockResolvedValueOnce(undefined);

      const producing = broker.send(Produce, { acks: 0, timeout: 1000, topicData: [] });

      expect(pool.send).toHaveBeenCalledOnce();
      await producing;
    });

    it('resolves a Produce with acks: 0 to undefined', async () => {
      const pool = createFakeConnectionPool();
      const broker = await connectedBroker(pool);
      pool.send.mockResolvedValueOnce(undefined);

      await expect(broker.send(Produce, { acks: 0, timeout: 1000, topicData: [] })).resolves.toBeUndefined();
    });

    it('rejects when a request that expects a response gets none', async () => {
      const pool = createFakeConnectionPool();
      const broker = await connectedBroker(pool);
      pool.send.mockResolvedValueOnce(undefined);

      await expect(broker.send(Heartbeat, { groupId: 'g', groupGenerationId: 1, memberId: 'm' })).rejects.toThrow(
        KafkaInvariantViolation,
      );
    });

    describe('Metadata', () => {
      const failedTopic = {
        topicErrorCode: 3,
        topic: 'deleted',
        isInternal: false,
        partitionMetadata: [],
      };
      const healthyTopic = {
        topicErrorCode: 0,
        topic: 'orders',
        isInternal: false,
        partitionMetadata: [{ partitionErrorCode: 0, partitionId: 0, leader: 1, replicas: [1], isr: [1] }],
      };
      const body = {
        throttleTime: 0,
        clientSideThrottleTime: 0,
        brokers: [],
        clusterId: null,
        controllerId: 1,
        topicMetadata: [failedTopic, healthyTopic],
      };

      it('leaves out failed topics when asked for every topic', async () => {
        const pool = createFakeConnectionPool();
        const broker = await connectedBroker(pool);
        pool.send.mockImplementationOnce(parsedBy(body));

        const result = await broker.send(Metadata, { topics: [], allowAutoTopicCreation: true });

        expect(result.topicMetadata).toEqual([healthyTopic]);
      });

      it('fails on a failed topic it was asked for by name', async () => {
        const pool = createFakeConnectionPool();
        const broker = await connectedBroker(pool);
        pool.send.mockImplementationOnce(parsedBy(body));

        await expect(
          broker.send(Metadata, { topics: ['deleted', 'orders'], allowAutoTopicCreation: true }),
        ).rejects.toThrow(KafkaProtocolError);
      });
    });

    describe('LeaveGroupMembers', () => {
      it("returns each member's error code instead of throwing", async () => {
        const pool = createFakeConnectionPool();
        const broker = await connectedBroker(pool);
        const members = [{ memberId: 'm-1', groupInstanceId: null, errorCode: 25 }];
        pool.send.mockImplementationOnce(parsedBy({ throttleTime: 0, errorCode: 0, members }));

        const result = await broker.send(LeaveGroupMembers, { groupId: 'g', members: [{ memberId: 'm-1' }] });

        expect(result).toMatchObject({ members });
      });

      it('throws a group-level error', async () => {
        const pool = createFakeConnectionPool();
        const broker = await connectedBroker(pool);
        pool.send.mockImplementationOnce(parsedBy({ throttleTime: 0, errorCode: 16, members: [] }));

        await expect(broker.send(LeaveGroupMembers, { groupId: 'g', members: [{ memberId: 'm-1' }] })).rejects.toThrow(
          KafkaProtocolError,
        );
      });
    });

    it('forwards sendOptions.requestTimeout as requestTimeoutOverride to the connection pool', async () => {
      const pool = createFakeConnectionPool();
      const broker = await connectedBroker(pool);
      pool.send.mockImplementationOnce(parsedBy({ throttleTime: 0, errorCode: 0, members: [] }));

      await broker.send(LeaveGroupMembers, { groupId: 'g', members: [{ memberId: 'm-1' }] }, { requestTimeout: 1_500 });

      expect(pool.send).toHaveBeenLastCalledWith(expect.objectContaining({ requestTimeoutOverride: 1_500 }));
    });

    it('forwards sendOptions.requestTimeout through lazy request families', async () => {
      const pool = createFakeConnectionPool();
      const broker = await connectedBroker(pool);
      pool.send.mockImplementationOnce(parsedBy({ throttleTime: 0, errorCode: 0, groups: [] }));

      await broker.send(ListGroups, {}, { requestTimeout: 2_000 });

      expect(pool.send).toHaveBeenLastCalledWith(expect.objectContaining({ requestTimeoutOverride: 2_000 }));
    });

    describe('apiVersionCaps', () => {
      it('caps negotiated request versions on send and keeps Fetch below v13 even with topic ids', async () => {
        const pool = createFakeConnectionPool();
        const topicId = Buffer.from('0123456789abcdef');
        const broker = new Broker({
          connectionPool: asConnectionPool(pool),
          logger: silentLogger,
          versions: {
            [API_KEYS.Produce]: { minVersion: 0, maxVersion: 13 },
            [API_KEYS.Fetch]: { minVersion: 4, maxVersion: 18 },
            [API_KEYS.ListGroups]: { minVersion: 0, maxVersion: 5 },
          },
          apiVersionCaps: {
            [API_KEYS.Produce]: 9,
            [API_KEYS.Fetch]: 12,
            [API_KEYS.ListGroups]: 3,
          },
        });
        await broker.connect();

        pool.send.mockResolvedValueOnce({ topics: [], throttleTime: 0 });
        await broker.send(Produce, {
          acks: 1,
          timeout: 1000,
          topicData: [{ topic: 't', topicId, partitions: [{ partition: 0, messages: [{ value: 'v' }] }] }],
        });

        pool.send.mockResolvedValueOnce({
          throttleTime: 0,
          clientSideThrottleTime: 0,
          errorCode: 0,
          sessionId: 0,
          responses: [],
        });
        await broker.send(Fetch, {
          replicaId: -1,
          maxWaitTime: 100,
          minBytes: 1,
          maxBytes: 1024,
          topics: [{ topic: 't', topicId, partitions: [{ partition: 0, fetchOffset: 0n, maxBytes: 1024 }] }],
        });

        pool.send.mockResolvedValueOnce({ throttleTime: 0, groups: [] });
        await broker.send(ListGroups, {});

        expect(pool.send.mock.calls.map((call) => call[0]?.request.apiVersion)).toEqual([9, 12, 3]);
      });

      it('caps ApiVersions itself during negotiation, misrouted connection checks, and describeFeatures', async () => {
        const pool = createFakeConnectionPool();
        pool.send.mockResolvedValueOnce({
          errorCode: 0,
          throttleTime: 0,
          apiVersions: [{ apiKey: API_KEYS.ApiVersions, minVersion: 0, maxVersion: 5 }],
        });

        const broker = new Broker({
          connectionPool: asConnectionPool(pool),
          logger: silentLogger,
          apiVersionCaps: { [API_KEYS.ApiVersions]: 2 },
        });
        await broker.connect();

        expect(pool.send).toHaveBeenCalledOnce();
        expect(pool.send.mock.calls[0]?.[0]?.request.apiVersion).toBe(2);
        expect(broker.versions?.[API_KEYS.ApiVersions]).toEqual({ minVersion: 0, maxVersion: 2 });
        expect(broker.advertisedVersions?.[API_KEYS.ApiVersions]).toEqual({ minVersion: 0, maxVersion: 5 });
        await expect(broker.describeFeatures()).rejects.toThrow(
          'DescribeFeatures requires ApiVersions v3 or newer (capped at 2)',
        );

        // With ApiVersions capped at 4, a known broker skips the KIP-1242 v5 re-check on connect.
        const knownPool = createFakeConnectionPool();
        const knownBroker = new Broker({
          connectionPool: asConnectionPool(knownPool),
          logger: silentLogger,
          nodeId: 2,
          clusterId: 'cluster-a',
          versions: { [API_KEYS.ApiVersions]: { minVersion: 0, maxVersion: 5 } },
          apiVersionCaps: { [API_KEYS.ApiVersions]: 4 },
        });
        await knownBroker.connect();
        expect(knownPool.send).not.toHaveBeenCalled();
      });

      it('reports the real broker range and cap when a cap is below broker minVersion', async () => {
        const pool = createFakeConnectionPool();
        const broker = new Broker({
          connectionPool: asConnectionPool(pool),
          logger: silentLogger,
          versions: { [API_KEYS.Produce]: { minVersion: 3, maxVersion: 12 } },
          apiVersionCaps: { [API_KEYS.Produce]: 2 },
        });
        await broker.connect();

        expect(broker.versions?.[API_KEYS.Produce]).toBeUndefined();
        await expect(broker.send(Produce, { acks: 1, timeout: 1000, topicData: [] })).rejects.toMatchObject({
          name: 'KafkaServerDoesNotSupportApiKey',
          brokerMinVersion: 3,
          brokerMaxVersion: 12,
          maxVersionCap: 2,
        });
        expect(pool.send).not.toHaveBeenCalled();
      });

      it('returns raw broker-advertised versions from apiVersions() while capping broker.versions', async () => {
        const pool = createFakeConnectionPool();
        pool.send.mockResolvedValueOnce({
          errorCode: 0,
          throttleTime: 0,
          apiVersions: [{ apiKey: API_KEYS.Produce, minVersion: 0, maxVersion: 13 }],
        });
        const broker = new Broker({
          connectionPool: asConnectionPool(pool),
          logger: silentLogger,
          apiVersionCaps: { [API_KEYS.Produce]: 9 },
        });

        await expect(broker.apiVersions()).resolves.toEqual({
          [API_KEYS.Produce]: { minVersion: 0, maxVersion: 13 },
        });
      });

      it('disables SaslAuthenticate framing when SaslHandshake is capped at v0', async () => {
        const pool = createFakeConnectionPool();
        pool.send.mockResolvedValueOnce({
          errorCode: 0,
          throttleTime: 0,
          apiVersions: [
            { apiKey: API_KEYS.SaslHandshake, minVersion: 0, maxVersion: 1 },
            { apiKey: API_KEYS.SaslAuthenticate, minVersion: 0, maxVersion: 2 },
          ],
        });
        const broker = new Broker({
          connectionPool: asConnectionPool(pool),
          logger: silentLogger,
          apiVersionCaps: { [API_KEYS.SaslHandshake]: 0 },
        });

        await broker.connect();

        expect(pool.setSupportAuthenticationProtocol).toHaveBeenCalledWith(false);
      });

      it('keeps preferVersion hooks within the capped version for Produce and ListOffsets', async () => {
        const pool = createFakeConnectionPool();
        const topicId = Buffer.from('0123456789abcdef');
        const broker = new Broker({
          connectionPool: asConnectionPool(pool),
          logger: silentLogger,
          versions: {
            [API_KEYS.Produce]: { minVersion: 0, maxVersion: 13 },
            [API_KEYS.ListOffsets]: { minVersion: 0, maxVersion: 11 },
          },
          apiVersionCaps: {
            [API_KEYS.Produce]: 12,
            [API_KEYS.ListOffsets]: 6,
          },
        });
        await broker.connect();

        // Produce capped at 12 still downgrades to v11 for a transaction outside transaction v2.
        pool.send.mockResolvedValueOnce({ topics: [], throttleTime: 0 });
        await broker.send(Produce, {
          acks: -1,
          timeout: 1000,
          transactionalId: 'txn-1',
          isTransactionV2Enabled: false,
          topicData: [{ topic: 't', topicId, partitions: [{ partition: 0, messages: [{ value: 'v' }] }] }],
        });
        expect(pool.send.mock.calls[0]?.[0]?.request.apiVersion).toBe(11);

        // ListOffsets capped at 6 rejects an offset spec that needs v7+.
        await expect(
          broker.send(ListOffsets, {
            topics: [{ topic: 't', partitions: [{ partition: 0, timestamp: OFFSET_SPECS.MAX_TIMESTAMP }] }],
          }),
        ).rejects.toThrow(KafkaServerDoesNotSupportApiKey);
      });
    });
  });
});
