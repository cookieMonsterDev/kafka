import { describe, expect, it, vi } from 'vitest';
import { Broker } from '../broker/index';
import { createLogger, LOG_LEVELS } from '../loggers/index';
import { KafkaConnectionClosedError, KafkaConnectionError } from '../errors';
import type { ConnectionPool } from '../network/connection-pool';
import { createErrorFromCode } from '../protocol/error-codes';
import { API_KEYS } from '../protocol/requests/api-keys';
import { BrokerPool, clusterMetadataFromDescribeCluster } from './broker-pool';
import type { ConnectionPoolBuilder, ConnectionPoolDestination } from './connection-pool-builder';

const silentLogger = createLogger({ level: LOG_LEVELS.NOTHING, logCreator: () => () => {} });

function fakeConnectionPool(overrides: Partial<Record<string, unknown>> = {}): ConnectionPool {
  return {
    host: 'broker-1',
    port: 9092,
    rack: null,
    connectionTimeout: 1000,
    sasl: null,
    isConnected: vi.fn().mockReturnValue(false),
    isAuthenticated: vi.fn().mockReturnValue(false),
    getConnection: vi.fn().mockResolvedValue({
      getSupportAuthenticationProtocol: vi.fn().mockReturnValue(true),
      authenticate: vi.fn().mockResolvedValue(undefined),
    }),
    setVersions: vi.fn(),
    setSupportAuthenticationProtocol: vi.fn(),
    send: vi.fn().mockResolvedValue({ errorCode: 0, throttleTime: 0, apiVersions: [] }),
    destroy: vi.fn().mockResolvedValue(undefined),
    ...overrides,
  } as unknown as ConnectionPool;
}

function fakeBuilder(
  build: (destination?: ConnectionPoolDestination) => Promise<ConnectionPool>,
): ConnectionPoolBuilder {
  return { build };
}

describe('cluster/BrokerPool', () => {
  it('hasConnectedBrokers reflects the seed broker before any real broker exists', async () => {
    const pool = fakeConnectionPool({ isConnected: vi.fn().mockReturnValue(true) });
    const brokerPool = new BrokerPool({
      connectionPoolBuilder: fakeBuilder(async () => pool),
      logger: silentLogger,
    });

    expect(brokerPool.hasConnectedBrokers()).toBe(false);
    await brokerPool.createSeedBroker();
    expect(brokerPool.hasConnectedBrokers()).toBe(false);
    await brokerPool.seedBroker?.connect();
    expect(brokerPool.hasConnectedBrokers()).toBe(true);
  });

  it('connect rotates the seed broker on KafkaConnectionError and eventually succeeds', async () => {
    let attempt = 0;
    const build = vi.fn(async () => {
      attempt += 1;
      const isFirstAttempt = attempt === 1;
      return fakeConnectionPool({
        getConnection: vi.fn().mockImplementation(() => {
          if (isFirstAttempt) throw new KafkaConnectionError('refused');
          return Promise.resolve({
            getSupportAuthenticationProtocol: vi.fn().mockReturnValue(true),
            authenticate: vi.fn().mockResolvedValue(undefined),
          });
        }),
      });
    });

    const brokerPool = new BrokerPool({
      connectionPoolBuilder: fakeBuilder(build),
      logger: silentLogger,
      retry: { retries: 2, initialRetryTime: 1, maxRetryTime: 5 },
    });

    await brokerPool.connect();
    expect(build).toHaveBeenCalledTimes(2);
  });

  it('connect also rotates the seed broker on KafkaConnectionError subclasses', async () => {
    let attempt = 0;
    const build = vi.fn(async () => {
      attempt += 1;
      const isFirstAttempt = attempt === 1;
      return fakeConnectionPool({
        getConnection: vi.fn().mockImplementation(() => {
          if (isFirstAttempt) throw new KafkaConnectionClosedError('closed', { host: 'broker-1', port: 9092 });
          return Promise.resolve({
            getSupportAuthenticationProtocol: vi.fn().mockReturnValue(true),
            authenticate: vi.fn().mockResolvedValue(undefined),
          });
        }),
      });
    });

    const brokerPool = new BrokerPool({
      connectionPoolBuilder: fakeBuilder(build),
      logger: silentLogger,
      retry: { retries: 2, initialRetryTime: 1, maxRetryTime: 5 },
    });

    await brokerPool.connect();
    expect(build).toHaveBeenCalledTimes(2);
  });

  it('findBroker bails without retrying on a KafkaConnectionError subclass', async () => {
    const getConnection = vi
      .fn()
      .mockRejectedValue(new KafkaConnectionClosedError('closed', { host: 'broker-1', port: 9092 }));
    const destroy = vi.fn().mockResolvedValue(undefined);
    const brokerPool = new BrokerPool({
      connectionPoolBuilder: fakeBuilder(async () => fakeConnectionPool({ getConnection, destroy })),
      logger: silentLogger,
      retry: { retries: 3, initialRetryTime: 1, maxRetryTime: 5 },
    });
    await brokerPool.createSeedBroker();
    brokerPool.brokers = { '1': brokerPool.seedBroker! };

    await expect(brokerPool.findBroker({ nodeId: '1' })).rejects.toBeInstanceOf(KafkaConnectionClosedError);
    expect(getConnection).toHaveBeenCalledOnce();
    expect(destroy).toHaveBeenCalledOnce();
  });

  it("connect keeps the seed broker's finalized feature levels until disconnect", async () => {
    const pool = fakeConnectionPool({
      send: vi.fn().mockResolvedValue({
        errorCode: 0,
        throttleTime: 0,
        apiVersions: [],
        finalizedFeatures: [{ name: 'transaction.version', minVersionLevel: 0, maxVersionLevel: 2 }],
      }),
    });
    const brokerPool = new BrokerPool({ connectionPoolBuilder: fakeBuilder(async () => pool), logger: silentLogger });

    await brokerPool.connect();
    expect(brokerPool.finalizedFeatures).toEqual({ 'transaction.version': 2 });

    await brokerPool.disconnect();
    expect(brokerPool.finalizedFeatures).toEqual({});
  });

  it('disconnect tears down the seed broker and every known broker, clearing state', async () => {
    const destroySpy = vi.fn().mockResolvedValue(undefined);
    const pool = fakeConnectionPool({ destroy: destroySpy });
    const brokerPool = new BrokerPool({ connectionPoolBuilder: fakeBuilder(async () => pool), logger: silentLogger });
    await brokerPool.createSeedBroker();
    brokerPool.metadata = {
      brokers: [],
      topicMetadata: [],
      throttleTime: 0,
      clusterId: null,
      controllerId: 0,
      clientSideThrottleTime: 0,
      clusterAuthorizedOperations: -2147483648,
    };

    await brokerPool.disconnect();

    expect(destroySpy).toHaveBeenCalledOnce();
    expect(brokerPool.brokers).toEqual({});
    expect(brokerPool.metadata).toBeNull();
  });

  it('removeBroker drops the matching broker and reassigns the seed if it was removed', async () => {
    const seedPool = fakeConnectionPool({ host: 'seed-host', port: 9092 });
    const brokerPool = new BrokerPool({
      connectionPoolBuilder: fakeBuilder(async () => seedPool),
      logger: silentLogger,
    });
    await brokerPool.createSeedBroker();
    brokerPool.seedBroker!.nodeId = 1;
    brokerPool.brokers = { '1': brokerPool.seedBroker! };

    brokerPool.removeBroker({ host: 'seed-host', port: 9092 });

    expect(brokerPool.brokers['1']).toBeUndefined();
  });

  describe('findBroker / withBroker / findConnectedBroker', () => {
    it('findBroker throws KafkaBrokerNotFound for an unknown nodeId', async () => {
      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => fakeConnectionPool()),
        logger: silentLogger,
      });
      await expect(brokerPool.findBroker({ nodeId: 'missing' })).rejects.toThrow('not found in the cached metadata');
    });

    it('withBroker throws KafkaBrokerNotFound when the pool is empty', async () => {
      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => fakeConnectionPool()),
        logger: silentLogger,
      });
      await expect(brokerPool.withBroker(async () => 'x')).rejects.toThrow('No brokers in the broker pool');
    });

    it('withBroker returns the callback result from the first broker that succeeds', async () => {
      const connectedPool = fakeConnectionPool({ isConnected: vi.fn().mockReturnValue(true) });
      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => connectedPool),
        logger: silentLogger,
      });
      await brokerPool.createSeedBroker();
      brokerPool.brokers = { '1': brokerPool.seedBroker! };

      const result = await brokerPool.withBroker(async ({ nodeId }) => `handled-${nodeId}`);
      expect(result).toBe('handled-1');
    });
    it('withBroker moves on to the next broker when one cannot be connected', async () => {
      const unreachablePool = fakeConnectionPool({
        getConnection: vi.fn().mockRejectedValue(new KafkaConnectionError('refused')),
      });
      const connectedPool = fakeConnectionPool({ isConnected: vi.fn().mockReturnValue(true) });
      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => fakeConnectionPool()),
        logger: silentLogger,
      });
      brokerPool.brokers = {
        '1': new Broker({ connectionPool: unreachablePool, logger: silentLogger, nodeId: 1 }),
        '2': new Broker({ connectionPool: connectedPool, logger: silentLogger, nodeId: 2 }),
      };

      // Retry a few times so shuffle order puts the unreachable broker first at least once.
      for (let i = 0; i < 20; i++) {
        await expect(brokerPool.withBroker(async ({ nodeId }) => `handled-${nodeId}`)).resolves.toBe('handled-2');
      }
    });
  });

  describe('needsMetadataRefresh', () => {
    function newPool(options: { usingBootstrapControllers?: boolean } = {}) {
      return new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => fakeConnectionPool()),
        logger: silentLogger,
        ...options,
      });
    }

    function poolWithMetadata(topics: string[], options: { usingBootstrapControllers?: boolean } = {}) {
      const brokerPool = newPool(options);
      brokerPool.metadata = {
        brokers: [],
        topicMetadata: topics.map((topic) => ({ topicErrorCode: 0, topic, isInternal: false, partitionMetadata: [] })),
        throttleTime: 0,
        clusterId: null,
        controllerId: 0,
        clientSideThrottleTime: 0,
        clusterAuthorizedOperations: -2147483648,
      };
      brokerPool.metadataExpireAt = Date.now() + 60_000;
      return brokerPool;
    }

    it('is true before metadata has been loaded', () => {
      expect(newPool().needsMetadataRefresh([])).toBe(true);
    });

    it('is false while metadata is fresh and holds every topic', () => {
      expect(poolWithMetadata(['orders', 'payments']).needsMetadataRefresh(new Set(['orders', 'payments']))).toBe(
        false,
      );
    });

    it('is true when a topic is missing from the cached metadata', () => {
      expect(poolWithMetadata(['orders']).needsMetadataRefresh(['orders', 'payments'])).toBe(true);
    });

    it('is true once the cached metadata has expired', () => {
      const brokerPool = poolWithMetadata(['orders']);
      brokerPool.metadataExpireAt = Date.now() - 1;
      expect(brokerPool.needsMetadataRefresh(['orders'])).toBe(true);
    });

    it('ignores missing topics for a KIP-919 controller pool', () => {
      expect(poolWithMetadata([], { usingBootstrapControllers: true }).needsMetadataRefresh(['orders'])).toBe(false);
    });
  });

  describe('connectedBroker', () => {
    it('returns the broker only while it is connected', async () => {
      const isConnected = vi.fn().mockReturnValue(true);
      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => fakeConnectionPool()),
        logger: silentLogger,
      });
      const broker = new Broker({
        connectionPool: fakeConnectionPool({ isConnected }),
        logger: silentLogger,
        nodeId: 1,
      });
      brokerPool.brokers = { '1': broker };

      expect(brokerPool.connectedBroker('1')).toBeUndefined();
      await broker.connect();
      expect(brokerPool.connectedBroker('1')).toBe(broker);
      isConnected.mockReturnValue(false);
      expect(brokerPool.connectedBroker('1')).toBeUndefined();
      expect(brokerPool.connectedBroker('2')).toBeUndefined();
    });
  });

  describe('findBroker', () => {
    it('waits for a broker that another caller is still connecting', async () => {
      let answerApiVersions: () => void = () => undefined;
      const send = vi.fn().mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            answerApiVersions = () => resolve({ errorCode: 0, throttleTime: 0, apiVersions: [] });
          }),
      );
      const getConnection = vi.fn().mockResolvedValue({
        getSupportAuthenticationProtocol: vi.fn().mockReturnValue(true),
        authenticate: vi.fn().mockResolvedValue(undefined),
      });
      // The socket is open once getConnection() ran, before ApiVersions has been negotiated.
      const isConnected = vi.fn(() => getConnection.mock.calls.length > 0);
      const connectionPool = fakeConnectionPool({ send, getConnection, isConnected });
      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => fakeConnectionPool()),
        logger: silentLogger,
      });
      const broker = new Broker({ connectionPool, logger: silentLogger, nodeId: 1 });
      brokerPool.brokers = { '1': broker };

      const first = brokerPool.findBroker({ nodeId: '1' });
      await vi.waitFor(() => expect(send).toHaveBeenCalledOnce());
      let isSecondFound = false;
      const second = brokerPool.findBroker({ nodeId: '1' }).then((found) => {
        isSecondFound = true;
        return found;
      });
      // Let every pending callback run: the second caller must still be waiting for ApiVersions.
      await new Promise((resolve) => setImmediate(resolve));
      expect(isSecondFound).toBe(false);

      answerApiVersions();
      await expect(Promise.all([first, second])).resolves.toEqual([broker, broker]);
      expect(broker.isConnected()).toBe(true);
      expect(getConnection).toHaveBeenCalledOnce();
    });
  });

  describe('hasBrokerMoved', () => {
    it('reports a cached broker whose address differs, not an unknown node id', () => {
      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => fakeConnectionPool()),
        logger: silentLogger,
      });
      brokerPool.brokers = {
        '1': new Broker({ connectionPool: fakeConnectionPool(), logger: silentLogger, nodeId: 1 }),
      };

      expect(brokerPool.hasBrokerMoved({ nodeId: '1', host: 'broker-1', port: 9092 })).toBe(false);
      expect(brokerPool.hasBrokerMoved({ nodeId: '1', host: 'broker-1', port: 9093 })).toBe(true);
      expect(brokerPool.hasBrokerMoved({ nodeId: '1', host: 'broker-9', port: 9092 })).toBe(true);
      expect(brokerPool.hasBrokerMoved({ nodeId: '2', host: 'broker-9', port: 9092 })).toBe(false);
    });
  });

  describe('refreshMetadata', () => {
    it('assigns the seed broker its nodeId/rack and creates a new broker for every other address', async () => {
      const seedPool = fakeConnectionPool({ host: 'seed-host', port: 9092 });
      const metadataResponse = {
        errorCode: 0,
        throttleTime: 0,
        apiVersions: Array.from({ length: 50 }, (_, apiKey) => ({ apiKey, minVersion: 0, maxVersion: 99 })),
        finalizedFeatures: [{ name: 'transaction.version', minVersionLevel: 0, maxVersionLevel: 2 }],
      };
      seedPool.send = vi
        .fn()
        .mockResolvedValueOnce(metadataResponse) // apiVersions negotiated during connect()
        .mockResolvedValueOnce({
          brokers: [
            { nodeId: 1, host: 'seed-host', port: 9092, rack: 'rack-a' },
            { nodeId: 2, host: 'other-host', port: 9093, rack: null },
          ],
          topicMetadata: [],
          throttleTime: 0,
          clusterId: null,
          controllerId: 1,
          clientSideThrottleTime: 0,
          clusterAuthorizedOperations: -2147483648,
        }); // Metadata response inside refreshMetadata

      const otherPool = fakeConnectionPool({ host: 'other-host', port: 9093 });
      const build = vi.fn(async (destination?: ConnectionPoolDestination) =>
        destination?.host === 'other-host' ? otherPool : seedPool,
      );

      const brokerPool = new BrokerPool({ connectionPoolBuilder: fakeBuilder(build), logger: silentLogger });
      await brokerPool.connect();
      await brokerPool.refreshMetadata([]);

      expect(brokerPool.brokers['1']).toBe(brokerPool.seedBroker);
      expect(brokerPool.seedBroker!.nodeId).toBe(1);
      expect(brokerPool.seedBroker!.connectionPool.rack).toBe('rack-a');
      expect(brokerPool.brokers['2']).toBeDefined();
      expect(brokerPool.brokers['2']).not.toBe(brokerPool.seedBroker);
      // A broker built from the cached versions keeps the feature levels that came with them.
      expect(brokerPool.brokers['2']!.finalizedFeatures).toEqual({ 'transaction.version': 2 });
    });

    it('refreshMetadataIfNecessary loads metadata when the cache is still empty', async () => {
      const seedPool = fakeConnectionPool({ host: 'seed-host', port: 9092 });
      const metadataResponse = {
        brokers: [{ nodeId: 1, host: 'seed-host', port: 9092, rack: null }],
        topicMetadata: [
          {
            topic: 'orders',
            topicErrorCode: 0,
            isInternal: false,
            partitionMetadata: [],
          },
        ],
        throttleTime: 0,
        clusterId: null,
        controllerId: 1,
        clientSideThrottleTime: 0,
        clusterAuthorizedOperations: -2147483648,
      };
      seedPool.send = vi
        .fn()
        .mockResolvedValueOnce({
          errorCode: 0,
          throttleTime: 0,
          apiVersions: Array.from({ length: 50 }, (_, apiKey) => ({ apiKey, minVersion: 0, maxVersion: 99 })),
        })
        .mockResolvedValueOnce(metadataResponse);

      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => seedPool),
        logger: silentLogger,
      });
      await brokerPool.connect();
      expect(brokerPool.metadata).toBeNull();

      await expect(brokerPool.refreshMetadataIfNecessary(['orders'])).resolves.toBeUndefined();
      expect(brokerPool.metadata?.topicMetadata.map((entry) => entry.topic)).toEqual(['orders']);
    });

    it('concurrent refreshMetadataIfNecessary callers share one Metadata request', async () => {
      const seedPool = fakeConnectionPool({ host: 'seed-host', port: 9092 });
      const send = vi
        .fn()
        .mockResolvedValueOnce({
          errorCode: 0,
          throttleTime: 0,
          apiVersions: Array.from({ length: 50 }, (_, apiKey) => ({ apiKey, minVersion: 0, maxVersion: 99 })),
        })
        .mockResolvedValue({
          brokers: [{ nodeId: 1, host: 'seed-host', port: 9092, rack: null }],
          topicMetadata: [],
          throttleTime: 0,
          clusterId: null,
          controllerId: 1,
          clientSideThrottleTime: 0,
          clusterAuthorizedOperations: -2147483648,
        });
      seedPool.send = send;
      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => seedPool),
        logger: silentLogger,
        metadataMaxAge: 60_000,
      });
      await brokerPool.connect();
      seedPool.isConnected = vi.fn().mockReturnValue(true);
      const callsBefore = send.mock.calls.length;

      await Promise.all(Array.from({ length: 3 }, () => brokerPool.refreshMetadataIfNecessary([])));

      expect(send.mock.calls.length - callsBefore).toBe(1);
    });

    it('concurrent refreshes do not leak brokers created by the losing run', async () => {
      const seedPool = fakeConnectionPool({ host: 'seed-host', port: 9092 });
      seedPool.send = vi
        .fn()
        .mockResolvedValueOnce({
          errorCode: 0,
          throttleTime: 0,
          apiVersions: Array.from({ length: 50 }, (_, apiKey) => ({ apiKey, minVersion: 0, maxVersion: 99 })),
        })
        .mockResolvedValue({
          brokers: [
            { nodeId: 1, host: 'seed-host', port: 9092, rack: null },
            { nodeId: 2, host: 'other-host', port: 9093, rack: null },
          ],
          topicMetadata: [],
          throttleTime: 0,
          clusterId: null,
          controllerId: 1,
          clientSideThrottleTime: 0,
          clusterAuthorizedOperations: -2147483648,
        });

      const otherPools: ConnectionPool[] = [];
      const destroyed = new Set<ConnectionPool>();
      const build = vi.fn(async (destination?: ConnectionPoolDestination) => {
        if (destination?.host !== 'other-host') return seedPool;
        const pool = fakeConnectionPool({
          host: 'other-host',
          port: 9093,
          destroy: vi.fn(async () => {
            destroyed.add(pool);
          }),
        });
        otherPools.push(pool);
        return pool;
      });

      const brokerPool = new BrokerPool({ connectionPoolBuilder: fakeBuilder(build), logger: silentLogger });
      await brokerPool.connect();
      seedPool.isConnected = vi.fn().mockReturnValue(true);

      await Promise.all([brokerPool.refreshMetadata([]), brokerPool.refreshMetadata([])]);

      const live = brokerPool.brokers['2']!.connectionPool;
      expect(otherPools.filter((pool) => pool !== live && !destroyed.has(pool))).toEqual([]);
    });

    it('applyLeaderUpdate racing a refresh does not leak the broker it created', async () => {
      const seedPool = fakeConnectionPool({ host: 'seed-host', port: 9092 });
      const metadata = () => ({
        brokers: [
          { nodeId: 1, host: 'seed-host', port: 9092, rack: null },
          { nodeId: 2, host: 'other-host', port: 9093, rack: null },
        ],
        topicMetadata: [],
        throttleTime: 0,
        clusterId: null,
        controllerId: 1,
        clientSideThrottleTime: 0,
        clusterAuthorizedOperations: -2147483648,
      });
      seedPool.send = vi
        .fn()
        .mockResolvedValueOnce({
          errorCode: 0,
          throttleTime: 0,
          apiVersions: Array.from({ length: 50 }, (_, apiKey) => ({ apiKey, minVersion: 0, maxVersion: 99 })),
        })
        .mockImplementation(async () => metadata());

      // The refresh's broker build stalls until released, so the leader update can land between
      // the refresh snapshotting `brokers` and assigning its result.
      let releaseRefreshBuild!: () => void;
      const refreshBuildGate = new Promise<void>((resolve) => {
        releaseRefreshBuild = resolve;
      });
      const otherPools: ConnectionPool[] = [];
      const destroyed = new Set<ConnectionPool>();
      const build = vi.fn(async (destination?: ConnectionPoolDestination) => {
        if (destination?.host !== 'other-host') return seedPool;
        const pool = fakeConnectionPool({
          host: 'other-host',
          port: 9093,
          destroy: vi.fn(async () => {
            destroyed.add(pool);
          }),
        });
        otherPools.push(pool);
        if (otherPools.length === 1) await refreshBuildGate;
        return pool;
      });

      const brokerPool = new BrokerPool({ connectionPoolBuilder: fakeBuilder(build), logger: silentLogger });
      await brokerPool.connect();
      seedPool.isConnected = vi.fn().mockReturnValue(true);
      brokerPool.metadata = metadata();

      const refresh = brokerPool.refreshMetadata([]);
      await new Promise((resolve) => setTimeout(resolve, 10));
      const leaderUpdate = brokerPool.applyLeaderUpdate({
        topic: 'orders',
        partition: 0,
        currentLeader: { leaderId: 2, leaderEpoch: 1 },
        nodeEndpoints: [{ nodeId: 2, host: 'other-host', port: 9093, rack: null }],
      });
      await new Promise((resolve) => setTimeout(resolve, 10));
      releaseRefreshBuild();
      await Promise.all([refresh, leaderUpdate]);

      const live = brokerPool.brokers['2']!.connectionPool;
      expect(otherPools.filter((pool) => pool !== live && !destroyed.has(pool))).toEqual([]);
    });

    describe('racing disconnect() and removeBroker()', () => {
      const API_VERSIONS = {
        errorCode: 0,
        throttleTime: 0,
        apiVersions: Array.from({ length: 50 }, (_, apiKey) => ({ apiKey, minVersion: 0, maxVersion: 99 })),
      };
      const metadataFor = (brokers: { nodeId: number; host: string; port: number; rack: string | null }[]) => ({
        brokers,
        topicMetadata: [],
        throttleTime: 0,
        clusterId: null,
        controllerId: 1,
        clientSideThrottleTime: 0,
        clusterAuthorizedOperations: -2147483648,
      });

      /** A pool whose next build for `gatedHost` stalls until `release()`. */
      function gatedPool(gatedHost: string) {
        let release!: () => void;
        const gate = new Promise<void>((resolve) => {
          release = resolve;
        });
        let gated = false;
        const seedPool = fakeConnectionPool({ host: 'seed-host', port: 9092 });
        const built: ConnectionPool[] = [];
        const destroyed = new Set<ConnectionPool>();
        const build = vi.fn(async (destination?: ConnectionPoolDestination) => {
          if (!destination) return seedPool;
          const pool = fakeConnectionPool({
            host: destination.host,
            port: destination.port,
            destroy: vi.fn(async () => {
              destroyed.add(pool);
            }),
          });
          built.push(pool);
          if (destination.host === gatedHost && !gated) {
            gated = true;
            await gate;
          }
          return pool;
        });
        const brokerPool = new BrokerPool({ connectionPoolBuilder: fakeBuilder(build), logger: silentLogger });
        return { brokerPool, seedPool, built, destroyed, release: () => release() };
      }

      it('does not reinstall brokers or metadata when disconnect() lands mid-refresh', async () => {
        const { brokerPool, seedPool, built, destroyed, release } = gatedPool('other-host');
        seedPool.send = vi
          .fn()
          .mockResolvedValueOnce(API_VERSIONS)
          .mockResolvedValue(
            metadataFor([
              { nodeId: 1, host: 'seed-host', port: 9092, rack: null },
              { nodeId: 2, host: 'other-host', port: 9093, rack: null },
            ]),
          );
        await brokerPool.connect();
        seedPool.isConnected = vi.fn().mockReturnValue(true);

        const refresh = brokerPool.refreshMetadata([]);
        void refresh.catch(() => {});
        await new Promise((resolve) => setTimeout(resolve, 10));
        await brokerPool.disconnect();
        release();
        await expect(refresh).rejects.toThrow('disconnected during metadata refresh');

        expect(brokerPool.brokers).toEqual({});
        expect(brokerPool.metadata).toBeNull();
        expect(built.filter((pool) => !destroyed.has(pool))).toEqual([]);
      });

      it('does not reconnect the seed when disconnect() lands during a refresh retry backoff', async () => {
        const seedPool = fakeConnectionPool({ host: 'seed-host', port: 9092 });
        const send = vi
          .fn()
          .mockResolvedValueOnce(API_VERSIONS)
          .mockRejectedValueOnce(createErrorFromCode(5)) // LEADER_NOT_AVAILABLE: retried after a backoff
          .mockResolvedValue(metadataFor([{ nodeId: 1, host: 'seed-host', port: 9092, rack: null }]));
        seedPool.send = send;
        const brokerPool = new BrokerPool({
          connectionPoolBuilder: fakeBuilder(async () => seedPool),
          logger: silentLogger,
          retry: { retries: 2, initialRetryTime: 300, maxRetryTime: 300 },
        });
        await brokerPool.connect();
        seedPool.isConnected = vi.fn().mockReturnValue(true);

        const refresh = brokerPool.refreshMetadata([]);
        void refresh.catch(() => {});
        await vi.waitFor(() => expect(send).toHaveBeenCalledTimes(2), { interval: 5 });
        await brokerPool.disconnect();

        await expect(refresh).rejects.toThrow('disconnected during metadata refresh');
        expect(send).toHaveBeenCalledTimes(2);
      });

      it('does not resurrect a broker removeBroker() dropped mid-refresh', async () => {
        const { brokerPool, seedPool, release } = gatedPool('third-host');
        seedPool.send = vi
          .fn()
          .mockResolvedValueOnce(API_VERSIONS)
          .mockResolvedValueOnce(
            metadataFor([
              { nodeId: 1, host: 'seed-host', port: 9092, rack: null },
              { nodeId: 2, host: 'other-host', port: 9093, rack: null },
            ]),
          )
          .mockResolvedValue(
            metadataFor([
              { nodeId: 1, host: 'seed-host', port: 9092, rack: null },
              { nodeId: 2, host: 'other-host', port: 9093, rack: null },
              { nodeId: 3, host: 'third-host', port: 9094, rack: null },
            ]),
          );
        await brokerPool.connect();
        seedPool.isConnected = vi.fn().mockReturnValue(true);
        await brokerPool.refreshMetadata([]);
        expect(brokerPool.brokers['2']).toBeDefined();

        const refresh = brokerPool.refreshMetadata([]);
        await new Promise((resolve) => setTimeout(resolve, 10));
        brokerPool.removeBroker({ host: 'other-host', port: 9093 });
        release();
        await refresh;

        expect(brokerPool.brokers['2']).toBeUndefined();
        expect(brokerPool.brokers['3']).toBeDefined();
      });

      it('applyLeaderUpdate does not install a broker after disconnect()', async () => {
        const { brokerPool, seedPool, built, destroyed, release } = gatedPool('other-host');
        seedPool.send = vi.fn().mockResolvedValueOnce(API_VERSIONS);
        await brokerPool.connect();
        brokerPool.metadata = metadataFor([{ nodeId: 1, host: 'seed-host', port: 9092, rack: null }]);

        const leaderUpdate = brokerPool.applyLeaderUpdate({
          topic: 'orders',
          partition: 0,
          currentLeader: { leaderId: 2, leaderEpoch: 1 },
          nodeEndpoints: [{ nodeId: 2, host: 'other-host', port: 9093, rack: null }],
        });
        await new Promise((resolve) => setTimeout(resolve, 10));
        await brokerPool.disconnect();
        release();

        await expect(leaderUpdate).resolves.toBe(false);
        expect(brokerPool.brokers).toEqual({});
        expect(built.filter((pool) => !destroyed.has(pool))).toEqual([]);
      });
    });

    it('disconnects brokers no longer present in fresh metadata', async () => {
      const seedPool = fakeConnectionPool({ host: 'seed-host', port: 9092 });
      const staleDestroySpy = vi.fn().mockResolvedValue(undefined);
      const staleBrokerPool = fakeConnectionPool({ host: 'stale-host', port: 9094, destroy: staleDestroySpy });
      const freshMetadataOnly = (brokers: { nodeId: number; host: string; port: number; rack: string | null }[]) => ({
        brokers,
        topicMetadata: [],
        throttleTime: 0,
        clusterId: null,
        controllerId: 1,
        clientSideThrottleTime: 0,
        clusterAuthorizedOperations: -2147483648,
      });

      seedPool.send = vi
        .fn()
        .mockResolvedValueOnce({
          errorCode: 0,
          throttleTime: 0,
          apiVersions: Array.from({ length: 50 }, (_, apiKey) => ({ apiKey, minVersion: 0, maxVersion: 99 })),
        }) // apiVersions negotiated during connect()
        .mockResolvedValueOnce(freshMetadataOnly([{ nodeId: 1, host: 'seed-host', port: 9092, rack: null }])) // first refreshMetadata: establishes broker '1' = seed
        .mockResolvedValueOnce(freshMetadataOnly([{ nodeId: 1, host: 'seed-host', port: 9092, rack: null }])); // second refreshMetadata: broker '99' is gone

      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => seedPool),
        logger: silentLogger,
      });
      await brokerPool.connect();
      await brokerPool.refreshMetadata([]);
      expect(brokerPool.brokers['1']).toBe(brokerPool.seedBroker);

      // The seed is now the connected broker findConnectedBroker() should deterministically pick,
      // instead of racing shuffle order against the (not yet connected) stale broker below.
      seedPool.isConnected = vi.fn().mockReturnValue(true);

      // Inject an extra broker as if a previous refresh had discovered it.
      brokerPool.brokers['99'] = new Broker({ connectionPool: staleBrokerPool, logger: silentLogger });

      await brokerPool.refreshMetadata([]);

      expect(staleDestroySpy).toHaveBeenCalledOnce();
      expect(brokerPool.brokers['99']).toBeUndefined();
    });
  });

  describe('rebootstrap (KIP-1102)', () => {
    function apiVersionsResponse() {
      return {
        errorCode: 0,
        throttleTime: 0,
        apiVersions: Array.from({ length: 50 }, (_, apiKey) => ({ apiKey, minVersion: 0, maxVersion: 99 })),
      };
    }

    function rebootstrapRequiredError() {
      return Object.assign(new Error('Client metadata is stale'), {
        name: 'KafkaProtocolError',
        type: 'REBOOTSTRAP_REQUIRED',
        retriable: false,
      });
    }

    it('rebootstrap disconnects known brokers, clears metadata, and rebuilds the seed from the bootstrap list', async () => {
      const oldSeedPool = fakeConnectionPool({ host: 'old-seed', port: 9092 });
      const newSeedPool = fakeConnectionPool({ host: 'new-seed', port: 9092 });
      const staleBrokerDestroy = vi.fn().mockResolvedValue(undefined);
      const staleBrokerPool = fakeConnectionPool({ host: 'stale-broker', port: 9094, destroy: staleBrokerDestroy });

      const pools = [oldSeedPool, newSeedPool];
      let buildCount = 0;
      const build = vi.fn(async () => pools[buildCount++]!);

      const brokerPool = new BrokerPool({ connectionPoolBuilder: fakeBuilder(build), logger: silentLogger });
      await brokerPool.createSeedBroker();
      brokerPool.brokers = { '99': new Broker({ connectionPool: staleBrokerPool, logger: silentLogger }) };
      brokerPool.metadata = {
        brokers: [],
        topicMetadata: [],
        throttleTime: 0,
        clusterId: null,
        controllerId: 0,
        clientSideThrottleTime: 0,
        clusterAuthorizedOperations: -2147483648,
      };

      await brokerPool.rebootstrap();

      expect(staleBrokerDestroy).toHaveBeenCalledOnce();
      expect(brokerPool.brokers).toEqual({});
      expect(brokerPool.metadata).toBeNull();
      expect(brokerPool.seedBroker!.connectionPool.host).toBe('new-seed');
      expect(build).toHaveBeenCalledTimes(2);
    });

    it('refreshMetadata rebootstraps from the seed list on REBOOTSTRAP_REQUIRED and recovers', async () => {
      const staleSeedPool = fakeConnectionPool({ host: 'stale-seed', port: 9092 });
      const freshSeedPool = fakeConnectionPool({ host: 'fresh-seed', port: 9092 });

      staleSeedPool.send = vi
        .fn()
        .mockResolvedValueOnce(apiVersionsResponse()) // apiVersions negotiated on the initial connect()
        .mockRejectedValueOnce(rebootstrapRequiredError()); // the Metadata RPC itself signals rebootstrap

      const metadataResponse = {
        brokers: [{ nodeId: 1, host: 'fresh-seed', port: 9092, rack: null }],
        topicMetadata: [],
        throttleTime: 0,
        clusterId: null,
        controllerId: 1,
        clientSideThrottleTime: 0,
        clusterAuthorizedOperations: -2147483648,
      };
      freshSeedPool.send = vi
        .fn()
        .mockResolvedValueOnce(apiVersionsResponse()) // apiVersions negotiated while rebootstrapping
        .mockResolvedValueOnce(metadataResponse); // Metadata succeeds against the fresh seed

      const pools = [staleSeedPool, freshSeedPool];
      let buildCount = 0;
      const build = vi.fn(async () => pools[buildCount++]!);

      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(build),
        logger: silentLogger,
        retry: { retries: 2, initialRetryTime: 1, maxRetryTime: 5 },
      });

      await brokerPool.connect();
      await brokerPool.refreshMetadata([]);

      expect(brokerPool.seedBroker!.connectionPool.host).toBe('fresh-seed');
      expect(brokerPool.metadata).toEqual(metadataResponse);
      expect(build).toHaveBeenCalledTimes(2);
    });

    describe('misrouted connection (KIP-1242)', () => {
      const clusterMetadata = (clusterId: string | null) => ({
        brokers: [
          { nodeId: 1, host: 'seed-host', port: 9092, rack: null },
          { nodeId: 2, host: 'other-host', port: 9093, rack: null },
        ],
        topicMetadata: [],
        throttleTime: 0,
        clusterId,
        controllerId: 1,
        clientSideThrottleTime: 0,
        clusterAuthorizedOperations: -2147483648,
      });

      async function refreshedBrokerPool(metadataRecovery: 'rebootstrap' | 'none') {
        const seedPool = fakeConnectionPool({ host: 'seed-host', port: 9092 });
        seedPool.send = vi
          .fn()
          .mockResolvedValueOnce(apiVersionsResponse())
          .mockResolvedValueOnce(clusterMetadata('cluster-a'));
        const otherPool = fakeConnectionPool({ host: 'other-host', port: 9093 });
        const build = vi.fn(async (destination?: ConnectionPoolDestination) =>
          destination?.host === 'other-host' ? otherPool : seedPool,
        );
        const brokerPool = new BrokerPool({
          connectionPoolBuilder: fakeBuilder(build),
          logger: silentLogger,
          metadataRecovery,
        });
        await brokerPool.connect();
        await brokerPool.refreshMetadata([]);
        return brokerPool;
      }

      it('gives every known broker, the bootstrap broker included, the cluster id from metadata', async () => {
        const brokerPool = await refreshedBrokerPool('rebootstrap');

        expect(brokerPool.brokers['1']).toBe(brokerPool.seedBroker);
        expect(brokerPool.seedBroker!.clusterId).toBe('cluster-a');
        expect(brokerPool.brokers['2']!.clusterId).toBe('cluster-a');
      });

      it('sends no cluster id with metadataRecovery: "none", which cannot recover from a mismatch', async () => {
        const brokerPool = await refreshedBrokerPool('none');

        expect(brokerPool.seedBroker!.clusterId).toBeNull();
        expect(brokerPool.brokers['2']!.clusterId).toBeNull();
      });

      it('connects through another bootstrap broker when the seed broker answers REBOOTSTRAP_REQUIRED', async () => {
        const misroutedSeedPool = fakeConnectionPool({
          host: 'reused-host',
          port: 9092,
          send: vi.fn().mockRejectedValue(createErrorFromCode(129)), // REBOOTSTRAP_REQUIRED
        });
        const nextSeedPool = fakeConnectionPool({ host: 'next-seed', port: 9092 });
        const pools = [misroutedSeedPool, nextSeedPool];
        let buildCount = 0;
        const build = vi.fn(async () => pools[buildCount++]!);
        const brokerPool = new BrokerPool({
          connectionPoolBuilder: fakeBuilder(build),
          logger: silentLogger,
          retry: { retries: 2, initialRetryTime: 1, maxRetryTime: 5 },
        });
        await brokerPool.createSeedBroker();
        Object.assign(brokerPool.seedBroker!, {
          nodeId: 1,
          clusterId: 'cluster-a',
          versions: { [API_KEYS.ApiVersions]: { maxVersion: 5 } },
        });

        await brokerPool.connect();

        expect(brokerPool.seedBroker!.connectionPool.host).toBe('next-seed');
        expect(brokerPool.versions).toEqual({}); // negotiated with the new bootstrap broker
        expect(build).toHaveBeenCalledTimes(2);
      });

      it('rebootstraps on the next refresh after a broker answers REBOOTSTRAP_REQUIRED on connect', async () => {
        const staleSeedPool = fakeConnectionPool({
          host: 'stale-seed',
          port: 9092,
          isConnected: vi.fn().mockReturnValue(true),
        });
        const freshSeedPool = fakeConnectionPool({ host: 'fresh-seed', port: 9092 });
        const freshMetadata = {
          ...clusterMetadata('cluster-b'),
          brokers: [{ nodeId: 1, host: 'fresh-seed', port: 9092, rack: null }],
        };
        freshSeedPool.send = vi
          .fn()
          .mockResolvedValueOnce(apiVersionsResponse()) // apiVersions negotiated while rebootstrapping
          .mockResolvedValueOnce(freshMetadata);
        const misroutedDestroy = vi.fn().mockResolvedValue(undefined);
        const misroutedPool = fakeConnectionPool({
          host: 'other-host',
          port: 9093,
          send: vi.fn().mockRejectedValue(createErrorFromCode(129)), // REBOOTSTRAP_REQUIRED
          destroy: misroutedDestroy,
        });

        const pools = [staleSeedPool, freshSeedPool];
        let buildCount = 0;
        const build = vi.fn(async () => pools[buildCount++]!);
        const brokerPool = new BrokerPool({
          connectionPoolBuilder: fakeBuilder(build),
          logger: silentLogger,
          retry: { retries: 2, initialRetryTime: 1, maxRetryTime: 5 },
        });
        await brokerPool.createSeedBroker();
        brokerPool.brokers = {
          '2': new Broker({
            connectionPool: misroutedPool,
            logger: silentLogger,
            nodeId: 2,
            clusterId: 'cluster-a',
            versions: { [API_KEYS.ApiVersions]: { maxVersion: 5 } },
          }),
        };

        await expect(brokerPool.findBroker({ nodeId: '2' })).rejects.toMatchObject({ type: 'REBOOTSTRAP_REQUIRED' });
        expect(misroutedDestroy).toHaveBeenCalled();

        await brokerPool.refreshMetadata([]);

        expect(build).toHaveBeenCalledTimes(2);
        expect(brokerPool.seedBroker!.connectionPool.host).toBe('fresh-seed');
        expect(brokerPool.metadata).toEqual(freshMetadata);
        expect(Object.keys(brokerPool.brokers)).toEqual(['1']);
      });
    });

    it('metadataRecovery: "none" does not rebootstrap and surfaces REBOOTSTRAP_REQUIRED as non-retriable', async () => {
      const seedPool = fakeConnectionPool({ host: 'seed-host', port: 9092 });
      seedPool.send = vi
        .fn()
        .mockResolvedValueOnce(apiVersionsResponse())
        .mockRejectedValueOnce(rebootstrapRequiredError());

      const build = vi.fn(async () => seedPool);
      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(build),
        logger: silentLogger,
        metadataRecovery: 'none',
        retry: { retries: 2, initialRetryTime: 1, maxRetryTime: 5 },
      });

      await brokerPool.connect();
      await expect(brokerPool.refreshMetadata([])).rejects.toThrow();
      expect(build).toHaveBeenCalledTimes(1);
    });
  });

  describe('bootstrapControllers (KIP-919)', () => {
    function apiVersionsWithDescribeCluster(maxVersion: number) {
      return {
        errorCode: 0,
        throttleTime: 0,
        apiVersions: [
          ...Array.from({ length: 50 }, (_, apiKey) => ({ apiKey, minVersion: 0, maxVersion: 99 })),
          { apiKey: 60, minVersion: 0, maxVersion },
        ],
      };
    }

    function describeClusterBody(brokers: { nodeId: number; host: string; port: number; rack: string | null }[]) {
      return {
        errorCode: 0,
        errorMessage: null,
        endpointType: 2,
        clusterId: 'kraft',
        controllerId: brokers[0]?.nodeId ?? 1,
        brokers,
        clusterAuthorizedOperations: -2147483648,
        throttleTime: 0,
        clientSideThrottleTime: 0,
      };
    }

    it('clusterMetadataFromDescribeCluster maps controllers onto the Metadata shape', () => {
      expect(
        clusterMetadataFromDescribeCluster(
          describeClusterBody([{ nodeId: 1, host: 'controller-1', port: 9093, rack: 'r1' }]),
        ),
      ).toEqual({
        throttleTime: 0,
        clientSideThrottleTime: 0,
        brokers: [{ nodeId: 1, host: 'controller-1', port: 9093, rack: 'r1' }],
        clusterId: 'kraft',
        controllerId: 1,
        topicMetadata: [],
        clusterAuthorizedOperations: -2147483648,
      });
    });

    it('refreshMetadata discovers the controller quorum via DescribeCluster', async () => {
      const seedPool = fakeConnectionPool({ host: 'controller-1', port: 9093 });
      seedPool.send = vi
        .fn()
        .mockResolvedValueOnce(apiVersionsWithDescribeCluster(2))
        .mockResolvedValueOnce(
          describeClusterBody([
            { nodeId: 1, host: 'controller-1', port: 9093, rack: null },
            { nodeId: 2, host: 'controller-2', port: 9093, rack: null },
          ]),
        );

      const otherPool = fakeConnectionPool({ host: 'controller-2', port: 9093 });
      const build = vi.fn(async (destination?: ConnectionPoolDestination) =>
        destination?.host === 'controller-2' ? otherPool : seedPool,
      );

      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(build),
        logger: silentLogger,
        usingBootstrapControllers: true,
      });
      await brokerPool.connect();
      await brokerPool.refreshMetadata(['ignored-topic']);

      expect(brokerPool.usingBootstrapControllers).toBe(true);
      expect(brokerPool.brokers['1']).toBe(brokerPool.seedBroker);
      expect(brokerPool.brokers['2']).toBeDefined();
      expect(brokerPool.metadata?.topicMetadata).toEqual([]);
      expect(brokerPool.metadata?.controllerId).toBe(1);
      expect(brokerPool.metadata?.clusterId).toBe('kraft');
    });

    it('refreshMetadataIfNecessary does not refetch just because topics are absent', async () => {
      const seedPool = fakeConnectionPool({ host: 'controller-1', port: 9093 });
      const send = vi
        .fn()
        .mockResolvedValueOnce(apiVersionsWithDescribeCluster(2))
        .mockResolvedValueOnce(describeClusterBody([{ nodeId: 1, host: 'controller-1', port: 9093, rack: null }]));
      seedPool.send = send;

      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => seedPool),
        logger: silentLogger,
        usingBootstrapControllers: true,
        metadataMaxAge: 60_000,
      });
      await brokerPool.connect();
      await brokerPool.refreshMetadata([]);
      await brokerPool.refreshMetadataIfNecessary(['orders']);

      expect(send).toHaveBeenCalledTimes(2);
    });

    it('throws when DescribeCluster v1 is not advertised', async () => {
      const seedPool = fakeConnectionPool({ host: 'controller-1', port: 9093 });
      seedPool.send = vi
        .fn()
        .mockResolvedValueOnce(apiVersionsWithDescribeCluster(0))
        .mockResolvedValueOnce(describeClusterBody([{ nodeId: 1, host: 'controller-1', port: 9093, rack: null }]));

      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => seedPool),
        logger: silentLogger,
        usingBootstrapControllers: true,
        retry: { retries: 0, initialRetryTime: 1, maxRetryTime: 5 },
      });
      await brokerPool.connect();
      await expect(brokerPool.refreshMetadata([])).rejects.toThrow(/DescribeCluster v1/);
    });
  });

  describe('applyLeaderUpdate', () => {
    function metadataFixture(partitionMetadata: { partitionId: number; leader: number }[]) {
      return {
        brokers: [{ nodeId: 1, host: 'broker-1', port: 9092, rack: null }],
        topicMetadata: [
          {
            topic: 'orders',
            topicErrorCode: 0,
            isInternal: false,
            partitionMetadata: partitionMetadata.map((p) => ({
              partitionErrorCode: 0,
              partitionId: p.partitionId,
              leader: p.leader,
              replicas: [],
              isr: [],
            })),
          },
        ],
        throttleTime: 0,
        clusterId: null,
        controllerId: 1,
        clientSideThrottleTime: 0,
        clusterAuthorizedOperations: -2147483648,
      };
    }

    it('patches the cached partition leader without a Metadata RPC', async () => {
      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => fakeConnectionPool()),
        logger: silentLogger,
      });
      brokerPool.metadata = metadataFixture([{ partitionId: 0, leader: 1 }]);

      const applied = await brokerPool.applyLeaderUpdate({
        topic: 'orders',
        partition: 0,
        currentLeader: { leaderId: 2, leaderEpoch: 5 },
      });

      expect(applied).toBe(true);
      expect(brokerPool.metadata.topicMetadata[0]!.partitionMetadata[0]).toMatchObject({
        leader: 2,
        leaderEpoch: 5,
      });
    });

    it('registers a new broker from NodeEndpoints without a Metadata RPC', async () => {
      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async (destination) => fakeConnectionPool({ host: destination?.host })),
        logger: silentLogger,
      });
      brokerPool.metadata = metadataFixture([{ partitionId: 0, leader: 1 }]);

      const applied = await brokerPool.applyLeaderUpdate({
        topic: 'orders',
        partition: 0,
        currentLeader: { leaderId: 2, leaderEpoch: 5 },
        nodeEndpoints: [{ nodeId: 2, host: 'broker-2', port: 9093, rack: null }],
      });

      expect(applied).toBe(true);
      expect(brokerPool.brokers['2']).toBeDefined();
      expect(brokerPool.brokers['2']!.connectionPool.host).toBe('broker-2');
      expect(brokerPool.metadata.brokers).toContainEqual({
        nodeId: 2,
        host: 'broker-2',
        port: 9093,
        rack: null,
      });
    });

    it('returns false without patching when there is no cached metadata yet', async () => {
      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => fakeConnectionPool()),
        logger: silentLogger,
      });

      const applied = await brokerPool.applyLeaderUpdate({
        topic: 'orders',
        partition: 0,
        currentLeader: { leaderId: 2, leaderEpoch: 5 },
      });

      expect(applied).toBe(false);
    });

    it('returns false when the partition is not in the cached metadata', async () => {
      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => fakeConnectionPool()),
        logger: silentLogger,
      });
      brokerPool.metadata = metadataFixture([{ partitionId: 0, leader: 1 }]);

      const applied = await brokerPool.applyLeaderUpdate({
        topic: 'orders',
        partition: 99,
        currentLeader: { leaderId: 2, leaderEpoch: 5 },
      });

      expect(applied).toBe(false);
    });

    it('ignores a negative leaderId (no known leader) and does not patch', async () => {
      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => fakeConnectionPool()),
        logger: silentLogger,
      });
      brokerPool.metadata = metadataFixture([{ partitionId: 0, leader: 1 }]);

      const applied = await brokerPool.applyLeaderUpdate({
        topic: 'orders',
        partition: 0,
        currentLeader: { leaderId: -1, leaderEpoch: -1 },
      });

      expect(applied).toBe(false);
      expect(brokerPool.metadata.topicMetadata[0]!.partitionMetadata[0]!.leader).toBe(1);
    });

    it('keeps indexed partition metadata in sync after an in-place leader update', async () => {
      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => fakeConnectionPool()),
        logger: silentLogger,
      });
      brokerPool.metadata = metadataFixture([
        { partitionId: 0, leader: 1 },
        { partitionId: 1, leader: 1 },
      ]);

      // Populate the lazy partition index before patching the leader.
      expect(brokerPool.findTopicPartitionMetadataMap('orders').get(0)?.leader).toBe(1);

      const applied = await brokerPool.applyLeaderUpdate({
        topic: 'orders',
        partition: 0,
        currentLeader: { leaderId: 3, leaderEpoch: 9 },
      });

      expect(applied).toBe(true);
      expect(brokerPool.findTopicPartitionMetadataMap('orders').get(0)).toMatchObject({
        leader: 3,
        leaderEpoch: 9,
      });
    });
  });

  describe('metadata lookup indexes', () => {
    it('indexes topics and partitions and invalidates when metadata is replaced or cleared', () => {
      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(async () => fakeConnectionPool()),
        logger: silentLogger,
      });

      expect(brokerPool.findTopicMetadata('orders')).toBeUndefined();
      expect(brokerPool.findTopicPartitionMetadataMap('orders').size).toBe(0);

      const firstPartitions = [
        { partitionErrorCode: 0, partitionId: 0, leader: 1, replicas: [1], isr: [1] },
        { partitionErrorCode: 0, partitionId: 2, leader: 2, replicas: [2], isr: [2] },
      ];
      brokerPool.metadata = {
        brokers: [],
        topicMetadata: [
          { topic: null, topicErrorCode: 0, isInternal: true, partitionMetadata: [] },
          { topic: '__proto__', topicErrorCode: 0, isInternal: false, partitionMetadata: [] },
          { topic: 'orders', topicErrorCode: 0, isInternal: false, partitionMetadata: firstPartitions },
        ],
        throttleTime: 0,
        clusterId: null,
        controllerId: 1,
        clientSideThrottleTime: 0,
        clusterAuthorizedOperations: -2147483648,
      };

      expect(brokerPool.findTopicMetadata('orders')?.partitionMetadata).toBe(firstPartitions);
      expect(brokerPool.findTopicMetadata('__proto__')?.topic).toBe('__proto__');
      expect(brokerPool.findTopicMetadata('missing')).toBeUndefined();
      expect(brokerPool.findTopicPartitionMetadataMap('orders').get(2)?.leader).toBe(2);
      expect(brokerPool.findTopicPartitionMetadataMap('orders').get(1)).toBeUndefined();

      // Reassigning metadata must invalidate the cached topic and partition indexes.
      brokerPool.metadata = {
        brokers: [],
        topicMetadata: [
          {
            topic: 'orders',
            topicErrorCode: 0,
            isInternal: false,
            partitionMetadata: [{ partitionErrorCode: 0, partitionId: 0, leader: 9, replicas: [9], isr: [9] }],
          },
        ],
        throttleTime: 0,
        clusterId: null,
        controllerId: 1,
        clientSideThrottleTime: 0,
        clusterAuthorizedOperations: -2147483648,
      };

      expect(brokerPool.findTopicMetadata('__proto__')).toBeUndefined();
      expect(brokerPool.findTopicPartitionMetadataMap('orders').get(0)?.leader).toBe(9);
      expect(brokerPool.findTopicPartitionMetadataMap('orders').get(2)).toBeUndefined();

      brokerPool.metadata = null;
      expect(brokerPool.findTopicMetadata('orders')).toBeUndefined();
      expect(brokerPool.findTopicPartitionMetadataMap('orders').size).toBe(0);
    });
  });

  describe('apiVersionCaps', () => {
    it('propagates apiVersionCaps to discovered brokers while preserving raw advertised versions for errors', async () => {
      const seedPool = fakeConnectionPool({ host: 'seed', port: 9092 });
      const broker2Pool = fakeConnectionPool({ host: 'broker-2', port: 9093 });
      seedPool.send = vi
        .fn()
        .mockResolvedValueOnce({
          errorCode: 0,
          throttleTime: 0,
          apiVersions: [
            { apiKey: API_KEYS.Metadata, minVersion: 0, maxVersion: 12 },
            { apiKey: API_KEYS.Produce, minVersion: 3, maxVersion: 12 },
            { apiKey: API_KEYS.Fetch, minVersion: 4, maxVersion: 18 },
          ],
        })
        .mockResolvedValueOnce({
          throttleTime: 0,
          clientSideThrottleTime: 0,
          brokers: [
            { nodeId: 1, host: 'seed', port: 9092, rack: null },
            { nodeId: 2, host: 'broker-2', port: 9093, rack: null },
          ],
          clusterId: 'cluster-a',
          controllerId: 1,
          topicMetadata: [],
          clusterAuthorizedOperations: -2147483648,
        });

      const build = vi.fn(async (target?: { host?: string; port?: number }) =>
        target?.host === 'broker-2' ? broker2Pool : seedPool,
      );
      const brokerPool = new BrokerPool({
        connectionPoolBuilder: fakeBuilder(build),
        logger: silentLogger,
        apiVersionCaps: {
          [API_KEYS.Produce]: 2,
          [API_KEYS.Fetch]: 12,
        },
      });

      await brokerPool.connect();
      await brokerPool.refreshMetadata([]);

      expect(brokerPool.versions?.[API_KEYS.Fetch]).toEqual({ minVersion: 4, maxVersion: 12 });
      expect(brokerPool.versions?.[API_KEYS.Produce]).toBeUndefined();

      const broker2 = await brokerPool.findBroker({ nodeId: '2' });
      expect(broker2.versions?.[API_KEYS.Fetch]).toEqual({ minVersion: 4, maxVersion: 12 });
      expect(broker2.advertisedVersions?.[API_KEYS.Produce]).toEqual({ minVersion: 3, maxVersion: 12 });
      expect(broker2.apiVersionCaps).toEqual({
        [API_KEYS.Produce]: 2,
        [API_KEYS.Fetch]: 12,
      });
    });
  });
});
