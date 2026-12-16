import { EventEmitter } from 'node:events';
import net from 'node:net';
import type { OnReadOpts } from 'node:net';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Mock } from 'vitest';
import { KafkaConnectionClosedError, KafkaConnectionError } from '../errors';
import { InstrumentationEventEmitter } from '../instrumentation/emitter';
import { createLogger, LOG_LEVELS, type LogEntry } from '../loggers/index';
import { bufferPoolStats, clearBufferPool } from '../protocol/buffer-pool';
import { Decoder } from '../protocol/decoder';
import { Encoder } from '../protocol/encoder';
import { API_KEYS } from '../protocol/requests/api-keys';
import { Connection } from './connection';
import type { ConnectionOptions, CreateSaslAuthenticator } from './connection';
import { resolveBrokerAddresses } from './dns-lookup';
import { NETWORK_REQUEST, NETWORK_REQUEST_QUEUE_SIZE } from './instrumentation-events';
import type { NetworkEventMap } from './instrumentation-events';
import type * as DnsLookupModule from './dns-lookup';
import { createDefaultSocketFactory } from './socket-factory';
import type { SocketFactory } from './socket-factory';

vi.mock('./dns-lookup', async (importOriginal) => {
  const actual = await importOriginal<typeof DnsLookupModule>();
  return { ...actual, resolveBrokerAddresses: vi.fn(actual.resolveBrokerAddresses) };
});

const silentLogger = createLogger({ level: LOG_LEVELS.NOTHING, logCreator: () => () => {} });

interface DecodedRequest {
  apiKey: number;
  apiVersion: number;
  correlationId: number;
  clientId: string;
}

/** A minimal fake broker: decodes the standard Kafka request header, ignores the body. */
function startFakeBroker(
  onRequest: (request: DecodedRequest, socket: net.Socket) => void,
): Promise<{ server: net.Server; port: number }> {
  return new Promise((resolve) => {
    const server = net.createServer((socket) => {
      let buffered = Buffer.alloc(0);

      socket.on('data', (chunk: Buffer) => {
        buffered = Buffer.concat([buffered, chunk]);

        while (buffered.length >= 4) {
          const size = buffered.readInt32BE(0);
          if (buffered.length < 4 + size) break;

          const frame = buffered.subarray(4, 4 + size);
          buffered = buffered.subarray(4 + size);

          const decoder = new Decoder(frame);
          const apiKey = decoder.readInt16();
          const apiVersion = decoder.readInt16();
          const correlationId = decoder.readInt32();
          const clientId = decoder.readString() ?? '';

          onRequest({ apiKey, apiVersion, correlationId, clientId }, socket);
        }
      });
    });

    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address() as net.AddressInfo;
      resolve({ server, port });
    });
  });
}

function writeResponseFrame(
  socket: net.Socket,
  correlationId: number,
  body: Encoder,
  options: { flexibleHeader?: boolean } = {},
): void {
  const responseHeader = new Encoder().writeInt32(correlationId);
  if (options.flexibleHeader) {
    responseHeader.writeUVarInt(0);
  }
  responseHeader.writeEncoder(body);
  const framed = new Encoder().writeInt32(responseHeader.size()).writeEncoder(responseHeader);
  socket.write(framed.buffer);
}

const metadataRequest = () => ({
  apiKey: API_KEYS.Metadata,
  apiVersion: 0,
  apiName: 'Metadata',
  encode: () => Promise.resolve(new Encoder()),
});

/**
 * A fake `net.Socket`: an `EventEmitter` with the write/end/destroy/unref/removeAllListeners
 * surface `Connection` touches. The teardown methods are also returned as plain spy references
 * (rather than read back off the typed `net.Socket`) so assertions don't trip
 * `typescript/unbound-method` on its class methods.
 */
function createFakeSocket(): { socket: net.Socket; destroy: Mock; end: Mock; removeAllListeners: Mock } {
  const socket = new EventEmitter() as unknown as net.Socket;
  const end = vi.fn().mockReturnThis();
  const destroy = vi.fn().mockReturnThis();
  const removeAllListenersImpl = EventEmitter.prototype.removeAllListeners.bind(socket);
  const removeAllListeners = vi.fn((event?: string | symbol) => {
    removeAllListenersImpl(event);
    return socket;
  });
  socket.end = end;
  socket.unref = vi.fn().mockReturnThis();
  socket.write = vi.fn().mockReturnValue(true);
  socket.destroy = destroy;
  socket.removeAllListeners = removeAllListeners;
  return { socket, destroy, end, removeAllListeners };
}

/**
 * Connects using a fake socket whose factory keeps `onread`, and returns `receive`, which feeds bytes
 * through it the way Node does: it asks `buffer()` for the first target when the socket is created
 * and again after each read, and each read fills at most its target.
 */
async function connectWithOnreadSocket(
  createConnection: (port: number, overrides?: Partial<ConnectionOptions>) => Connection,
  overrides: Partial<ConnectionOptions> = {},
): Promise<{ connection: Connection; onread: OnReadOpts; receive: (bytes: Buffer) => Uint8Array[] }> {
  const { socket } = createFakeSocket();
  let onread: OnReadOpts | undefined;
  const socketFactory: SocketFactory = (args) => {
    onread = args.onread;
    queueMicrotask(args.onConnect);
    return socket;
  };

  const connection = createConnection(9999, { socketFactory, ...overrides });
  await connection.connect();
  if (onread === undefined) throw new Error('the connection passed no onread');
  const hook: OnReadOpts = onread;
  const nextTarget = (): Uint8Array => (typeof hook.buffer === 'function' ? hook.buffer() : hook.buffer);

  let target = nextTarget();
  const receive = (bytes: Buffer): Uint8Array[] => {
    const targets: Uint8Array[] = [];
    let offset = 0;
    while (offset < bytes.length) {
      const bytesRead = bytes.copy(target, 0, offset);
      offset += bytesRead;
      targets.push(target);
      hook.callback(bytesRead, target);
      target = nextTarget();
    }
    return targets;
  };
  return { connection, onread: hook, receive };
}

/** Connects using a fake socket that never emits data, so requests stay in flight indefinitely. */
async function connectWithFakeSocket(
  createConnection: (port: number, overrides?: Partial<ConnectionOptions>) => Connection,
  overrides: Partial<ConnectionOptions> = {},
): Promise<{ connection: Connection; socket: net.Socket; destroy: Mock; end: Mock; removeAllListeners: Mock }> {
  const { socket, destroy, end, removeAllListeners } = createFakeSocket();
  const socketFactory: SocketFactory = ({ onConnect }) => {
    queueMicrotask(onConnect);
    return socket;
  };

  const connection = createConnection(9999, { socketFactory, ...overrides });
  await connection.connect();
  return { connection, socket, destroy, end, removeAllListeners };
}

const alterPartitionReassignmentsRequest = () => ({
  apiKey: API_KEYS.AlterPartitionReassignments,
  apiVersion: 0,
  apiName: 'AlterPartitionReassignments',
  encode: () => Promise.resolve(new Encoder()),
});

describe('network/Connection', () => {
  let servers: net.Server[] = [];
  let connections: Connection[] = [];

  afterEach(async () => {
    await Promise.all(connections.map((c) => c.disconnect()));
    connections = [];
    await Promise.all(servers.map((s) => new Promise<void>((resolve) => s.close(() => resolve()))));
    servers = [];
  });

  const createConnection = (port: number, overrides: Partial<ConnectionOptions> = {}): Connection => {
    const connection = new Connection({
      host: '127.0.0.1',
      port,
      logger: silentLogger,
      socketFactory: createDefaultSocketFactory(),
      requestTimeout: 1000,
      connectionTimeout: 1000,
      ...overrides,
    });
    connections.push(connection);
    return connection;
  };

  describe('connect', () => {
    it('resolves true and marks the connection as connected', async () => {
      const { server, port } = await startFakeBroker(() => {});
      servers.push(server);

      const connection = createConnection(port);
      await expect(connection.connect()).resolves.toBe(true);
      expect(connection.isConnected()).toBe(true);
    });

    it('resolves immediately without reconnecting when already connected', async () => {
      const { server, port } = await startFakeBroker(() => {});
      servers.push(server);

      const connection = createConnection(port);
      await connection.connect();
      await expect(connection.connect()).resolves.toBe(true);
    });

    it('shares one socket between concurrent connect calls', async () => {
      const sockets: net.Socket[] = [];
      const socketFactory: SocketFactory = ({ onConnect }) => {
        const { socket } = createFakeSocket();
        sockets.push(socket);
        setTimeout(onConnect, 5);
        return socket;
      };

      const connection = createConnection(9999, { socketFactory });
      await expect(Promise.all([connection.connect(), connection.connect()])).resolves.toEqual([true, true]);
      expect(sockets).toHaveLength(1);
      expect(connection.isConnected()).toBe(true);
    });

    it('falls back to the next resolved address when the first one fails', async () => {
      vi.mocked(resolveBrokerAddresses).mockResolvedValueOnce({
        hostname: 'broker.example',
        addresses: [
          { address: '10.0.0.1', family: 4 },
          { address: '10.0.0.2', family: 4 },
        ],
      });
      const attempted: string[] = [];
      const socketFactory: SocketFactory = ({ host, onConnect }) => {
        attempted.push(host);
        const { socket } = createFakeSocket();
        if (host === '10.0.0.1') {
          setImmediate(() => socket.emit('error', Object.assign(new Error('refused'), { code: 'ECONNREFUSED' })));
        } else {
          setImmediate(onConnect);
        }
        return socket;
      };

      const connection = createConnection(9092, { host: 'broker.example', socketFactory });
      await expect(connection.connect()).resolves.toBe(true);
      expect(attempted).toEqual(['10.0.0.1', '10.0.0.2']);
    });

    it('rejects with a connection error when the broker is unreachable', async () => {
      const temp = net.createServer();
      const port = await new Promise<number>((resolve) => {
        temp.listen(0, '127.0.0.1', () => resolve((temp.address() as net.AddressInfo).port));
      });
      await new Promise<void>((resolve) => temp.close(() => resolve()));

      const connection = createConnection(port);
      await expect(connection.connect()).rejects.toThrow(KafkaConnectionError);
      expect(connection.isConnected()).toBe(false);
    });

    it('rejects with a timeout error when the socket never connects in time', async () => {
      const socketFactory = () => {
        const socket = new EventEmitter() as unknown as net.Socket;
        socket.end = vi.fn().mockReturnThis();
        socket.unref = vi.fn().mockReturnThis();
        socket.write = vi.fn().mockReturnValue(true);
        socket.destroy = vi.fn().mockReturnThis();
        return socket;
      };

      const connection = createConnection(9999, { socketFactory, connectionTimeout: 1 });
      await expect(connection.connect()).rejects.toThrow('Connection timeout');
      expect(connection.isConnected()).toBe(false);
    });
  });

  describe('disconnect', () => {
    it('flips the connection status back to disconnected', async () => {
      const { server, port } = await startFakeBroker(() => {});
      servers.push(server);

      const connection = createConnection(port);
      await connection.connect();
      await expect(connection.disconnect()).resolves.toBe(true);
      expect(connection.isConnected()).toBe(false);
    });

    it('destroys and removes all listeners from the socket instead of ending it gracefully', async () => {
      const { connection, destroy, end, removeAllListeners } = await connectWithFakeSocket(createConnection);

      await connection.disconnect();

      expect(destroy).toHaveBeenCalled();
      expect(removeAllListeners).toHaveBeenCalled();
      expect(end).not.toHaveBeenCalled();
    });
  });

  describe('disconnect while requests are in flight', () => {
    const response = { decode: async (rawData: Buffer) => rawData, parse: async (data: Buffer) => data };

    it('rejects new sends once disconnecting', async () => {
      const { connection } = await connectWithFakeSocket(createConnection, { requestTimeout: 50 });
      const inFlight = connection.send({ request: metadataRequest(), response });
      await new Promise((resolve) => setImmediate(resolve));

      const disconnecting = connection.disconnect();
      await expect(connection.send({ request: metadataRequest(), response })).rejects.toThrow(KafkaConnectionError);

      await expect(inFlight).rejects.toThrow();
      await disconnecting;
    });

    it('bounds the wait for in-flight requests and rejects whatever is left', async () => {
      const { connection } = await connectWithFakeSocket(createConnection, {
        requestTimeout: 20,
        enforceRequestTimeout: false,
      });
      const inFlight = connection.send({ request: metadataRequest(), response });
      void inFlight.catch(() => {});
      await new Promise((resolve) => setImmediate(resolve));

      const outcome = await Promise.race([
        connection.disconnect().then(() => 'disconnected'),
        new Promise((resolve) => setTimeout(() => resolve('still waiting'), 500)),
      ]);

      expect(outcome).toBe('disconnected');
      await expect(inFlight).rejects.toThrow(KafkaConnectionError);
    });

    it('completes a response that was partially received when disconnect started', async () => {
      const { connection, socket } = await connectWithFakeSocket(createConnection, {
        requestTimeout: 1000,
        enforceRequestTimeout: false,
      });
      const inFlight = connection.send({ request: metadataRequest(), response });
      await new Promise((resolve) => setImmediate(resolve));
      const responseHeader = new Encoder().writeInt32(0);
      const body = Buffer.alloc(32, 7);
      const frame = Buffer.concat([
        new Encoder().writeInt32(responseHeader.size() + body.length).writeEncoder(responseHeader).buffer,
        body,
      ]);

      socket.emit('data', frame.subarray(0, 10));
      const disconnecting = connection.disconnect();
      socket.emit('data', frame.subarray(10));

      await expect(inFlight).resolves.toEqual(body);
      await disconnecting;
    });
  });

  describe('post-connect socket errors', () => {
    it('rejects in-flight requests and disconnects when the socket errors after the handshake completes', async () => {
      const { connection, socket, destroy } = await connectWithFakeSocket(createConnection);
      expect(connection.isConnected()).toBe(true);

      const response = {
        decode: async (rawData: Buffer) => new Decoder(rawData),
        parse: async (data: Decoder) => data,
      };

      const sendPromise = connection.send({ request: metadataRequest(), response });
      await new Promise((resolve) => setImmediate(resolve));

      socket.emit('error', Object.assign(new Error('boom'), { code: 'ECONNRESET' }));

      await expect(sendPromise).rejects.toThrow(KafkaConnectionError);
      await vi.waitFor(() => expect(connection.isConnected()).toBe(false));
      expect(destroy).toHaveBeenCalled();
    });
  });

  describe('connectionsMaxIdleMs', () => {
    it('closes a connected socket after the idle interval with no traffic', async () => {
      const { server, port } = await startFakeBroker(() => {});
      servers.push(server);

      const connection = createConnection(port, { connectionsMaxIdleMs: 40 });
      await connection.connect();
      expect(connection.isConnected()).toBe(true);

      await new Promise((resolve) => setTimeout(resolve, 80));
      expect(connection.isConnected()).toBe(false);
    });

    it('does not close when idle close is disabled', async () => {
      const { server, port } = await startFakeBroker(() => {});
      servers.push(server);

      const connection = createConnection(port, { connectionsMaxIdleMs: 0 });
      await connection.connect();
      await new Promise((resolve) => setTimeout(resolve, 40));
      expect(connection.isConnected()).toBe(true);
    });
  });

  describe('idle timer', () => {
    it('restarts the idle countdown in place on traffic instead of creating a new timer', async () => {
      const { connection, socket } = await connectWithFakeSocket(createConnection, { connectionsMaxIdleMs: 60_000 });
      const setTimeoutSpy = vi.spyOn(globalThis, 'setTimeout');
      try {
        for (let i = 0; i < 5; i += 1) socket.emit('data', Buffer.alloc(1));
        expect(setTimeoutSpy.mock.calls.filter(([, delay]) => delay === 60_000)).toEqual([]);
      } finally {
        setTimeoutSpy.mockRestore();
      }
      expect(connection.isConnected()).toBe(true);
    });

    it('keeps a connection with steady traffic open past the idle interval, then closes it once idle', async () => {
      const { connection, socket } = await connectWithFakeSocket(createConnection, { connectionsMaxIdleMs: 80 });

      for (let i = 0; i < 4; i += 1) {
        await new Promise((resolve) => setTimeout(resolve, 40));
        socket.emit('data', Buffer.alloc(1));
      }
      expect(connection.isConnected()).toBe(true);

      await vi.waitFor(() => expect(connection.isConnected()).toBe(false), { timeout: 1_000 });
    });
  });

  describe('receive framing', () => {
    const rawResponse = { decode: async (rawData: Buffer) => rawData, parse: async (data: Buffer) => data };
    const responseFrame = (correlationId: number, body: Buffer): Buffer => {
      const responseHeader = new Encoder().writeInt32(correlationId);
      return Buffer.concat([
        new Encoder().writeInt32(responseHeader.size() + body.length).writeEncoder(responseHeader).buffer,
        body,
      ]);
    };
    /** Copies `parts` into one unpooled buffer, so a payload sharing its `ArrayBuffer` proves no copy was made. */
    const unpooledChunk = (...parts: Buffer[]): Buffer => {
      const chunk = Buffer.alloc(parts.reduce((total, part) => total + part.length, 0));
      let offset = 0;
      for (const part of parts) offset += part.copy(chunk, offset);
      return chunk;
    };
    const sendInFlight = async (connection: Connection, count: number): Promise<Promise<Buffer | undefined>[]> => {
      const requests = Array.from({ length: count }, () =>
        connection.send({ request: metadataRequest(), response: rawResponse }),
      );
      await new Promise((resolve) => setImmediate(resolve));
      return requests;
    };

    it('parses several complete frames from one chunk without copying them', async () => {
      const { connection, socket } = await connectWithFakeSocket(createConnection, { maxInFlightRequests: 5 });
      const requests = await sendInFlight(connection, 2);
      const chunk = unpooledChunk(responseFrame(0, Buffer.alloc(40, 1)), responseFrame(1, Buffer.alloc(30, 2)));

      const allocUnsafe = vi.spyOn(Buffer, 'allocUnsafe');
      try {
        socket.emit('data', chunk);
        expect(allocUnsafe.mock.calls.filter(([size]) => size > 0)).toEqual([]);
      } finally {
        allocUnsafe.mockRestore();
      }

      const [first, second] = await Promise.all(requests);
      expect(first).toEqual(Buffer.alloc(40, 1));
      expect(second).toEqual(Buffer.alloc(30, 2));
      expect(first?.buffer).toBe(chunk.buffer);
      expect(second?.buffer).toBe(chunk.buffer);
    });

    it('copies a frame split across chunks once, into a buffer of exactly its size', async () => {
      const { connection, socket } = await connectWithFakeSocket(createConnection);
      const [request] = await sendInFlight(connection, 1);
      const body = Buffer.alloc(10_000, 7);
      const frame = responseFrame(0, body);

      const chunks = [frame.subarray(0, 3_000), frame.subarray(3_000, 7_000), frame.subarray(7_000)].map((part) =>
        unpooledChunk(part),
      );

      const allocUnsafe = vi.spyOn(Buffer, 'allocUnsafe');
      try {
        for (const chunk of chunks) socket.emit('data', chunk);
        expect(allocUnsafe.mock.calls.filter(([size]) => size > 0)).toEqual([[frame.length]]);
      } finally {
        allocUnsafe.mockRestore();
      }

      await expect(request).resolves.toEqual(body);
    });

    it('reassembles a size prefix split across chunks, after a complete frame in the same chunk', async () => {
      const { connection, socket } = await connectWithFakeSocket(createConnection, { maxInFlightRequests: 5 });
      const [first, second] = await sendInFlight(connection, 2);
      const firstFrame = responseFrame(0, Buffer.from('first'));
      const secondFrame = responseFrame(1, Buffer.from('second'));

      socket.emit('data', unpooledChunk(firstFrame, secondFrame.subarray(0, 2)));
      await expect(first).resolves.toEqual(Buffer.from('first'));
      socket.emit('data', unpooledChunk(secondFrame.subarray(2, 3)));
      socket.emit('data', unpooledChunk(secondFrame.subarray(3)));

      await expect(second).resolves.toEqual(Buffer.from('second'));
    });

    it('does not let a received payload change when later chunks arrive', async () => {
      const { connection, socket } = await connectWithFakeSocket(createConnection, { maxInFlightRequests: 5 });
      const [first, second, third] = await sendInFlight(connection, 3);
      const frames = [
        responseFrame(0, Buffer.alloc(100, 0xa1)),
        responseFrame(1, Buffer.alloc(100, 0xb2)),
        responseFrame(2, Buffer.alloc(100, 0xc3)),
      ];
      const stream = Buffer.concat(frames);

      socket.emit('data', unpooledChunk(stream.subarray(0, 150)));
      const firstPayload = await first;
      socket.emit('data', unpooledChunk(stream.subarray(150, 250)));
      const secondPayload = await second;
      socket.emit('data', unpooledChunk(stream.subarray(250)));
      const thirdPayload = await third;

      expect(firstPayload).toEqual(Buffer.alloc(100, 0xa1));
      expect(secondPayload).toEqual(Buffer.alloc(100, 0xb2));
      expect(thirdPayload).toEqual(Buffer.alloc(100, 0xc3));
    });

    it('caps the up-front allocation for a huge length prefix until its bytes arrive', async () => {
      const { connection, socket } = await connectWithFakeSocket(createConnection, { requestTimeout: 50 });
      const [request] = await sendInFlight(connection, 1);
      const settled = request!.then(
        () => 'resolved',
        () => 'rejected',
      );
      const prefix = Buffer.alloc(8);
      prefix.writeInt32BE(0x7fffffff, 0);

      const allocUnsafe = vi.spyOn(Buffer, 'allocUnsafe');
      try {
        socket.emit('data', prefix);
        const largest = Math.max(0, ...allocUnsafe.mock.calls.map(([size]) => size));
        expect(largest).toBeLessThanOrEqual(16 * 1024 * 1024);
      } finally {
        allocUnsafe.mockRestore();
      }

      expect(connection.isConnected()).toBe(true);
      await expect(settled).resolves.toBe('rejected');
    });

    it('fails the connection on a negative length prefix and ignores the rest of the stream', async () => {
      const { connection, socket, destroy } = await connectWithFakeSocket(createConnection);
      const [request] = await sendInFlight(connection, 1);
      const corrupt = Buffer.alloc(12, 0xff);

      expect(() => socket.emit('data', corrupt)).not.toThrow();
      await expect(request).rejects.toThrow(KafkaConnectionError);
      await expect(request).rejects.toThrow('Invalid response size -1');
      expect(() => socket.emit('data', responseFrame(0, Buffer.alloc(4)))).not.toThrow();
      await vi.waitFor(() => expect(connection.isConnected()).toBe(false));
      expect(destroy).toHaveBeenCalled();
    });

    it.each([
      { name: 'a negative', prefix: Buffer.from([0xff, 0xff, 0xff, 0xff]), message: 'Invalid response size -1' },
      { name: 'a 0-size', prefix: Buffer.alloc(4), message: 'Invalid response size 0' },
    ])('fails the connection on $name length prefix split across chunks', async ({ prefix, message }) => {
      const { connection, socket } = await connectWithFakeSocket(createConnection);
      const [request] = await sendInFlight(connection, 1);

      expect(() => socket.emit('data', unpooledChunk(prefix.subarray(0, 2)))).not.toThrow();
      expect(() => socket.emit('data', unpooledChunk(prefix.subarray(2, 3)))).not.toThrow();
      expect(() => socket.emit('data', unpooledChunk(prefix.subarray(3)))).not.toThrow();

      await expect(request).rejects.toThrow(KafkaConnectionError);
      await expect(request).rejects.toThrow(message);
      await vi.waitFor(() => expect(connection.isConnected()).toBe(false));
    });

    it('fails the connection on a frame too short to hold a correlation id', async () => {
      const { connection, socket } = await connectWithFakeSocket(createConnection);
      const [request] = await sendInFlight(connection, 1);
      const frame = Buffer.alloc(6);
      frame.writeInt32BE(2, 0);

      expect(() => socket.emit('data', frame)).not.toThrow();
      await expect(request).rejects.toThrow('Invalid response size 2');
      await vi.waitFor(() => expect(connection.isConnected()).toBe(false));
    });

    describe('with onread', () => {
      it('keeps receiving through data events when a custom factory ignores onread', async () => {
        let receivedOnread = false;
        const { socket } = createFakeSocket();
        const socketFactory: SocketFactory = ({ onConnect, onread }) => {
          receivedOnread = onread !== undefined;
          queueMicrotask(onConnect);
          return socket;
        };
        const connection = createConnection(9999, { socketFactory });
        await connection.connect();
        const [request] = await sendInFlight(connection, 1);

        socket.emit('data', responseFrame(0, Buffer.from('via data')));

        expect(receivedOnread).toBe(true);
        await expect(request).resolves.toEqual(Buffer.from('via data'));
      });

      it('reads the rest of a split frame straight into its buffer, stopping at the frame end', async () => {
        const { connection, receive } = await connectWithOnreadSocket(createConnection, { maxInFlightRequests: 5 });
        const [first, second] = await sendInFlight(connection, 2);
        const firstFrame = responseFrame(0, Buffer.alloc(10_000, 0xa1));
        const secondFrame = responseFrame(1, Buffer.alloc(100, 0xb2));

        const [scratch] = receive(firstFrame.subarray(0, 3_000));
        const [frameRemainder, nextTarget] = receive(Buffer.concat([firstFrame.subarray(3_000), secondFrame]));

        expect(frameRemainder?.length).toBe(firstFrame.length - 3_000);
        expect(nextTarget).toBe(scratch);
        const firstPayload = await first;
        expect(firstPayload).toEqual(Buffer.alloc(10_000, 0xa1));
        expect(firstPayload?.buffer).toBe(frameRemainder?.buffer);
        await expect(second).resolves.toEqual(Buffer.alloc(100, 0xb2));
      });

      it('never writes a frame again once it has been handed on', async () => {
        const { connection, receive } = await connectWithOnreadSocket(createConnection, { maxInFlightRequests: 5 });
        const [first, second] = await sendInFlight(connection, 2);
        const firstFrame = responseFrame(0, Buffer.alloc(5_000, 0xa1));
        const secondFrame = responseFrame(1, Buffer.alloc(5_000, 0xb2));

        receive(firstFrame.subarray(0, 100));
        receive(Buffer.concat([firstFrame.subarray(100), secondFrame.subarray(0, 100)]));
        const firstPayload = await first;
        receive(secondFrame.subarray(100));

        expect(firstPayload).toEqual(Buffer.alloc(5_000, 0xa1));
        await expect(second).resolves.toEqual(Buffer.alloc(5_000, 0xb2));
      });

      it('copies complete frames out of the reused read buffer before the next read', async () => {
        const { connection, receive } = await connectWithOnreadSocket(createConnection, { maxInFlightRequests: 5 });
        const [first, second, third] = await sendInFlight(connection, 3);

        const [scratch] = receive(
          Buffer.concat([responseFrame(0, Buffer.alloc(40, 0xa1)), responseFrame(1, Buffer.alloc(30, 0xb2))]),
        );
        const [nextTarget] = receive(responseFrame(2, Buffer.alloc(50, 0xc3)));

        expect(nextTarget).toBe(scratch);
        const [firstPayload, secondPayload, thirdPayload] = await Promise.all([first, second, third]);
        expect(firstPayload).toEqual(Buffer.alloc(40, 0xa1));
        expect(secondPayload).toEqual(Buffer.alloc(30, 0xb2));
        expect(thirdPayload).toEqual(Buffer.alloc(50, 0xc3));
        expect(firstPayload?.buffer).not.toBe(scratch?.buffer);
      });

      it('ignores a read into anything but the pending frame remainder', async () => {
        const { connection, onread, receive } = await connectWithOnreadSocket(createConnection);
        const [request] = await sendInFlight(connection, 1);
        const frame = responseFrame(0, Buffer.alloc(1_000, 0xe5));

        receive(frame.subarray(0, 100));
        onread.callback(500, Buffer.alloc(500, 0xff));
        receive(frame.subarray(100));

        await expect(request).resolves.toEqual(Buffer.alloc(1_000, 0xe5));
      });

      it('grows a frame larger than the up-front allocation while reading into it', async () => {
        const { connection, receive } = await connectWithOnreadSocket(createConnection, { requestTimeout: 5_000 });
        const [request] = await sendInFlight(connection, 1);
        const body = Buffer.alloc(16 * 1024 * 1024 + 100_000);
        for (let i = 0; i < body.length; i += 4096) body[i] = (i / 4096) % 256;

        receive(responseFrame(0, body));

        const payload = await request;
        expect(payload?.equals(body)).toBe(true);
      });

      it('reads SASL responses through the reused read buffer', async () => {
        const { connection, receive } = await connectWithOnreadSocket(createConnection);
        const reply = connection.sendAuthRequest({
          request: { encode: () => Buffer.alloc(0) },
          response: { decode: async (rawData: Buffer) => Buffer.from(rawData), parse: async (data: Buffer) => data },
        });
        const frame = responseFrame(0, Buffer.alloc(100, 0xd4));

        const [scratch] = receive(frame.subarray(0, 50));
        const [nextTarget] = receive(frame.subarray(50));

        expect(nextTarget).toBe(scratch);
        await expect(reply).resolves.toEqual(frame);
      });
    });
  });

  describe('maxInFlightRequests', () => {
    it('defaults to null so the request queue is unbounded', () => {
      const connection = createConnection(0);
      expect(connection.requestQueue.maxInFlightRequests).toBeNull();
    });

    it('passes a numeric cap through to the request queue', () => {
      const connection = createConnection(0, { maxInFlightRequests: 5 });
      expect(connection.requestQueue.maxInFlightRequests).toBe(5);
    });
  });

  describe('send', () => {
    it('writes a framed request and resolves with the parsed response', async () => {
      const { server, port } = await startFakeBroker((request, socket) => {
        writeResponseFrame(socket, request.correlationId, new Encoder().writeString('hello'));
      });
      servers.push(server);

      const connection = createConnection(port);
      await connection.connect();

      const response = {
        decode: async (rawData: Buffer) => ({ greeting: new Decoder(rawData).readString() }),
        parse: async (data: { greeting: string | null }) => data,
      };

      await expect(connection.send({ request: metadataRequest(), response })).resolves.toEqual({ greeting: 'hello' });
    });

    const responseFrame = (correlationId: number, body: Buffer): Buffer =>
      new Encoder()
        .writeInt32(4 + body.length)
        .writeInt32(correlationId)
        .writeBuffer(body).buffer;

    it('frames a synchronous encode and writes it before send returns', async () => {
      const { connection, socket } = await connectWithFakeSocket(createConnection, { enforceRequestTimeout: false });
      const write = vi.fn().mockReturnValue(true);
      socket.write = write;
      const request = { ...metadataRequest(), encode: () => new Encoder().writeInt32(7) };
      const response = { decode: (rawData: Buffer) => rawData, parse: (data: Buffer) => data };

      void connection.send({ request, response }).catch(() => {});

      expect(write).toHaveBeenCalledOnce();
    });

    it('rejects instead of throwing when encode throws synchronously', async () => {
      const { connection, socket } = await connectWithFakeSocket(createConnection);
      const write = vi.fn().mockReturnValue(true);
      socket.write = write;
      const request = {
        ...metadataRequest(),
        encode: (): Encoder => {
          throw new RangeError('cannot encode');
        },
      };
      const response = { decode: (rawData: Buffer) => rawData, parse: (data: Buffer) => data };

      let sending: Promise<unknown> | undefined;
      expect(() => {
        sending = connection.send({ request, response });
      }).not.toThrow();
      await expect(sending).rejects.toThrow('cannot encode');
      expect(write).not.toHaveBeenCalled();
    });

    it('decodes and parses synchronously in the response callback', async () => {
      const { connection, socket } = await connectWithFakeSocket(createConnection);
      const parse = vi.fn((data: { value: number }) => data);
      const response = { decode: (rawData: Buffer) => ({ value: new Decoder(rawData).readInt32() }), parse };

      const sending = connection.send({ request: metadataRequest(), response });
      await new Promise((resolve) => setImmediate(resolve));
      socket.emit('data', responseFrame(0, new Encoder().writeInt32(42).buffer));

      expect(parse).toHaveBeenCalledWith({ value: 42 });
      await expect(sending).resolves.toEqual({ value: 42 });
    });

    it('rejects and logs a synchronous parse failure without throwing from the socket data handler', async () => {
      const entries: LogEntry[] = [];
      const logger = createLogger({ level: LOG_LEVELS.ERROR, logCreator: () => (entry) => entries.push(entry) });
      const { connection, socket } = await connectWithFakeSocket(createConnection, { logger });
      const response = {
        decode: (rawData: Buffer) => rawData,
        parse: (): Buffer => {
          throw new RangeError('bad response');
        },
      };

      const sending = connection.send({ request: metadataRequest(), response });
      await new Promise((resolve) => setImmediate(resolve));

      expect(() => socket.emit('data', responseFrame(0, Buffer.alloc(4)))).not.toThrow();
      await expect(sending).rejects.toThrow('bad response');
      expect(entries).toEqual([
        expect.objectContaining({
          label: 'ERROR',
          log: expect.objectContaining({ message: 'Response Metadata(key: 3, version: 0)', error: 'bad response' }),
        }),
      ]);
    });

    it('logs the request and the response at debug level', async () => {
      const entries: LogEntry[] = [];
      const logger = createLogger({ level: LOG_LEVELS.DEBUG, logCreator: () => (entry) => entries.push(entry) });
      const { connection, socket } = await connectWithFakeSocket(createConnection, { logger });
      const response = { decode: (rawData: Buffer) => rawData.length, parse: (data: number) => data };

      const sending = connection.send({ request: metadataRequest(), response });
      await new Promise((resolve) => setImmediate(resolve));
      socket.emit('data', responseFrame(0, Buffer.alloc(4)));
      await sending;

      const connectionEntries = entries.filter((entry) => entry.namespace === 'Connection');
      expect(connectionEntries.map((entry) => entry.log.message)).toEqual(
        expect.arrayContaining(['Request Metadata(key: 3, version: 0)', 'Response Metadata(key: 3, version: 0)']),
      );
    });

    it('returns the framing buffer to the pool only once the socket write completes', async () => {
      const { connection, socket } = await connectWithFakeSocket(createConnection, { enforceRequestTimeout: false });
      let completeWrite: (() => void) | undefined;
      socket.write = vi.fn((_chunk: unknown, _encoding: unknown, callback?: () => void) => {
        completeWrite = callback;
        return true;
      });

      const response = { decode: async (rawData: Buffer) => rawData, parse: async (data: Buffer) => data };
      void connection.send({ request: metadataRequest(), response }).catch(() => {});
      await new Promise((resolve) => setImmediate(resolve));

      // A release before the write completes would land before this reset and leave the count at 0.
      clearBufferPool();
      expect(completeWrite).toBeTypeOf('function');
      completeWrite?.();
      expect(bufferPoolStats().releaseCount).toBe(1);
    });

    it('returns the framing buffer of a queued request to the pool when it is rejected before the write', async () => {
      const { connection, socket } = await connectWithFakeSocket(createConnection, {
        enforceRequestTimeout: false,
        maxInFlightRequests: 1,
      });
      const writeCallbacks: (() => void)[] = [];
      socket.write = vi.fn((_chunk: unknown, _encoding: unknown, callback?: () => void) => {
        if (callback) writeCallbacks.push(callback);
        return true;
      });

      const response = { decode: async (rawData: Buffer) => rawData, parse: async (data: Buffer) => data };
      const inflight = connection.send({ request: metadataRequest(), response });
      const queued = connection.send({ request: metadataRequest(), response });
      await new Promise((resolve) => setImmediate(resolve));
      expect(connection.requestQueue.pending).toHaveLength(1);

      clearBufferPool();
      connection.requestQueue.rejectAll(new Error('socket closed'));
      await expect(queued).rejects.toThrow('socket closed');
      await expect(inflight).rejects.toThrow('socket closed');
      // The written request keeps its buffer until the socket's write callback runs.
      expect(bufferPoolStats().releaseCount).toBe(1);

      expect(writeCallbacks).toHaveLength(1);
      writeCallbacks[0]?.();
      expect(bufferPoolStats().releaseCount).toBe(2);
    });

    it('returns the framing buffer to the pool when the connection closes before the request is queued', async () => {
      const { connection } = await connectWithFakeSocket(createConnection);
      const response = { decode: async (rawData: Buffer) => rawData, parse: async (data: Buffer) => data };

      // The request encodes asynchronously, so the connection is closed by the time it is queued.
      clearBufferPool();
      const sending = connection.send({ request: metadataRequest(), response });
      await connection.disconnect();

      await expect(sending).rejects.toThrow(KafkaConnectionError);
      const { acquireCount, releaseCount } = bufferPoolStats();
      expect(acquireCount).toBeGreaterThan(0);
      expect(releaseCount).toBe(acquireCount);
    });

    it('strips flexible response header tagged fields before decode', async () => {
      const { server, port } = await startFakeBroker((request, socket) => {
        writeResponseFrame(socket, request.correlationId, new Encoder().writeString('hello'), {
          flexibleHeader: true,
        });
      });
      servers.push(server);

      const connection = createConnection(port);
      await connection.connect();

      const response = {
        decode: async (rawData: Buffer) => ({ greeting: new Decoder(rawData).readString() }),
        parse: async (data: { greeting: string | null }) => data,
      };

      await expect(connection.send({ request: alterPartitionReassignmentsRequest(), response })).resolves.toEqual({
        greeting: 'hello',
      });
    });

    it('does not strip tagged fields from ApiVersions responses (header stays v0)', async () => {
      const { server, port } = await startFakeBroker((request, socket) => {
        writeResponseFrame(socket, request.correlationId, new Encoder().writeString('hello'));
      });
      servers.push(server);

      const connection = createConnection(port);
      await connection.connect();

      const request = {
        apiKey: API_KEYS.ApiVersions,
        apiVersion: 3,
        apiName: 'ApiVersions',
        encode: () => Promise.resolve(new Encoder()),
      };
      const response = {
        decode: async (rawData: Buffer) => ({ greeting: new Decoder(rawData).readString() }),
        parse: async (data: { greeting: string | null }) => data,
      };

      await expect(connection.send({ request, response })).resolves.toEqual({ greeting: 'hello' });
    });

    it('reassembles a response split across multiple TCP chunks', async () => {
      const { server, port } = await startFakeBroker((request, socket) => {
        const body = new Encoder().writeString('x'.repeat(5000));
        const responseHeader = new Encoder().writeInt32(request.correlationId).writeEncoder(body);
        const framed = new Encoder().writeInt32(responseHeader.size()).writeEncoder(responseHeader);

        const full = framed.buffer;
        let offset = 0;
        const sendChunk = (): void => {
          if (offset >= full.length) return;
          const end = Math.min(offset + 97, full.length);
          socket.write(full.subarray(offset, end));
          offset = end;
          setImmediate(sendChunk);
        };
        sendChunk();
      });
      servers.push(server);

      const connection = createConnection(port);
      await connection.connect();

      const response = {
        decode: async (rawData: Buffer) => ({ greeting: new Decoder(rawData).readString() }),
        parse: async (data: { greeting: string | null }) => data,
      };

      const result = await connection.send({ request: metadataRequest(), response });
      expect(result?.greeting).toHaveLength(5000);
    });

    it('reassembles a response delivered one byte at a time', async () => {
      const greeting = 'hello-from-tiny-chunks';
      const { server, port } = await startFakeBroker((request, socket) => {
        const body = new Encoder().writeString(greeting);
        const responseHeader = new Encoder().writeInt32(request.correlationId).writeEncoder(body);
        const framed = new Encoder().writeInt32(responseHeader.size()).writeEncoder(responseHeader);
        const full = framed.buffer;

        let offset = 0;
        const sendByte = (): void => {
          if (offset >= full.length) return;
          socket.write(full.subarray(offset, offset + 1));
          offset += 1;
          setImmediate(sendByte);
        };
        sendByte();
      });
      servers.push(server);

      const connection = createConnection(port);
      await connection.connect();

      const response = {
        decode: async (rawData: Buffer) => ({ greeting: new Decoder(rawData).readString() }),
        parse: async (data: { greeting: string | null }) => data,
      };

      await expect(connection.send({ request: metadataRequest(), response })).resolves.toEqual({ greeting });
    });

    it('reassembles a large response from many small TCP chunks', async () => {
      const payload = Buffer.alloc(64_000, 0x7a);
      const { server, port } = await startFakeBroker((request, socket) => {
        const body = new Encoder().writeBytes(payload);
        const responseHeader = new Encoder().writeInt32(request.correlationId).writeEncoder(body);
        const framed = new Encoder().writeInt32(responseHeader.size()).writeEncoder(responseHeader);
        const full = framed.buffer;

        let offset = 0;
        const sendChunk = (): void => {
          if (offset >= full.length) return;
          const end = Math.min(offset + 32, full.length);
          socket.write(full.subarray(offset, end));
          offset = end;
          setImmediate(sendChunk);
        };
        sendChunk();
      });
      servers.push(server);

      const connection = createConnection(port, { requestTimeout: 5_000 });
      await connection.connect();

      const response = {
        decode: async (rawData: Buffer) => ({ bytes: new Decoder(rawData).readBytes() }),
        parse: async (data: { bytes: Buffer | null }) => data,
      };

      const result = await connection.send({ request: metadataRequest(), response });
      expect(result?.bytes).toHaveLength(64_000);
      expect(result?.bytes?.equals(payload)).toBe(true);
    });

    it('keeps a throwing instrumentation listener out of the socket data handler', async () => {
      const instrumentationEmitter = new InstrumentationEventEmitter<NetworkEventMap>();
      const listener = vi.fn(() => {
        throw new Error('listener blew up');
      });
      instrumentationEmitter.addListener(NETWORK_REQUEST, listener);
      instrumentationEmitter.addListener(NETWORK_REQUEST_QUEUE_SIZE, listener);
      const { connection, socket } = await connectWithFakeSocket(createConnection, {
        instrumentationEmitter,
        maxInFlightRequests: 1,
      });
      const response = { decode: async (rawData: Buffer) => rawData, parse: async (data: Buffer) => data };
      const frame = (correlationId: number): Buffer => {
        const responseHeader = new Encoder().writeInt32(correlationId);
        return new Encoder().writeInt32(responseHeader.size()).writeEncoder(responseHeader).buffer;
      };

      const first = connection.send({ request: metadataRequest(), response });
      const second = connection.send({ request: metadataRequest(), response });
      await new Promise((resolve) => setImmediate(resolve));

      expect(() => socket.emit('data', frame(0))).not.toThrow();
      await expect(first).resolves.toHaveLength(0);
      await new Promise((resolve) => setImmediate(resolve));
      expect(() => socket.emit('data', frame(1))).not.toThrow();
      await expect(second).resolves.toHaveLength(0);
      expect(listener).toHaveBeenCalled();
    });

    it('does not keep reallocating a large receive buffer once a big response has been consumed', async () => {
      const { connection, socket } = await connectWithFakeSocket(createConnection);
      const response = {
        decode: async (rawData: Buffer) => rawData,
        parse: async (data: Buffer) => data,
      };
      const frame = (correlationId: number, body: Buffer): Buffer => {
        const responseHeader = new Encoder().writeInt32(correlationId);
        const framed = new Encoder().writeInt32(responseHeader.size() + body.length).writeEncoder(responseHeader);
        return Buffer.concat([framed.buffer, body]);
      };

      const big = connection.send({ request: metadataRequest(), response });
      await new Promise((resolve) => setImmediate(resolve));
      socket.emit('data', frame(0, Buffer.alloc(1_000_000)));
      await expect(big).resolves.toHaveLength(1_000_000);

      const small = connection.send({ request: metadataRequest(), response });
      await new Promise((resolve) => setImmediate(resolve));
      const allocUnsafe = vi.spyOn(Buffer, 'allocUnsafe');
      try {
        socket.emit('data', frame(1, Buffer.alloc(16)));
        await expect(small).resolves.toHaveLength(16);
        expect(allocUnsafe.mock.calls.filter(([size]) => size >= 1_000_000)).toEqual([]);
      } finally {
        allocUnsafe.mockRestore();
      }
    });

    it('allocates once per chunk when pipelined responses split across socket reads', async () => {
      const { connection, socket } = await connectWithFakeSocket(createConnection, { maxInFlightRequests: 20 });
      const response = { decode: async (rawData: Buffer) => rawData, parse: async (data: Buffer) => data };
      const frames = Array.from({ length: 20 }, (_, correlationId) => {
        const responseHeader = new Encoder().writeInt32(correlationId);
        const body = Buffer.alloc(50, correlationId);
        return Buffer.concat([
          new Encoder().writeInt32(responseHeader.size() + body.length).writeEncoder(responseHeader).buffer,
          body,
        ]);
      });
      const requests = frames.map(() => connection.send({ request: metadataRequest(), response }));
      await new Promise((resolve) => setImmediate(resolve));

      const stream = Buffer.concat(frames);
      const chunks: Buffer[] = [];
      for (let offset = 0; offset < stream.length; offset += 100) chunks.push(stream.subarray(offset, offset + 100));

      const allocUnsafe = vi.spyOn(Buffer, 'allocUnsafe');
      try {
        for (const chunk of chunks) socket.emit('data', chunk);
        expect(allocUnsafe.mock.calls.filter(([size]) => size > 0).length).toBeLessThanOrEqual(chunks.length);
      } finally {
        allocUnsafe.mockRestore();
      }
      const payloads = await Promise.all(requests);
      expect(payloads.map((payload) => payload?.[0])).toEqual(frames.map((_, correlationId) => correlationId));
    });

    it('rejects in-flight requests when the broker closes the connection', async () => {
      const { server, port } = await startFakeBroker((_request, socket) => {
        socket.end();
      });
      servers.push(server);

      const connection = createConnection(port);
      await connection.connect();

      const response = {
        decode: async (rawData: Buffer) => new Decoder(rawData),
        parse: async (data: Decoder) => data,
      };

      await expect(connection.send({ request: metadataRequest(), response })).rejects.toThrow(
        KafkaConnectionClosedError,
      );
    });

    it('applies KIP-219 client-side throttling from the decoded response', async () => {
      const { server, port } = await startFakeBroker((request, socket) => {
        writeResponseFrame(socket, request.correlationId, new Encoder());
      });
      servers.push(server);

      const connection = createConnection(port);
      await connection.connect();

      const response = {
        decode: async () => ({ clientSideThrottleTime: 5000 }),
        parse: async (data: { clientSideThrottleTime: number }) => data,
      };

      const before = Date.now();
      await connection.send({ request: metadataRequest(), response });
      expect(connection.requestQueue.throttledUntil).toBeGreaterThanOrEqual(before + 5000);
    });
  });

  describe('SASL authentication', () => {
    const noThrottleResponse = { decode: async () => ({}), parse: async (data: object) => data };

    it('authenticates lazily on the first non-bootstrap request', async () => {
      const { server, port } = await startFakeBroker((request, socket) => {
        writeResponseFrame(socket, request.correlationId, new Encoder());
      });
      servers.push(server);

      const authenticate = vi.fn().mockResolvedValue(undefined);
      const createSaslAuthenticator: CreateSaslAuthenticator = () => ({ sessionLifetime: 0n, authenticate });

      const connection = createConnection(port, { sasl: { mechanism: 'plain' }, createSaslAuthenticator });
      await connection.connect();
      expect(authenticate).not.toHaveBeenCalled();

      await connection.send({ request: metadataRequest(), response: noThrottleResponse });
      expect(authenticate).toHaveBeenCalledOnce();
    });

    it('does not authenticate before ApiVersions/SaslHandshake/SaslAuthenticate', async () => {
      const { server, port } = await startFakeBroker((request, socket) => {
        writeResponseFrame(socket, request.correlationId, new Encoder());
      });
      servers.push(server);

      const authenticate = vi.fn().mockResolvedValue(undefined);
      const createSaslAuthenticator: CreateSaslAuthenticator = () => ({ sessionLifetime: 0n, authenticate });

      const connection = createConnection(port, { sasl: { mechanism: 'plain' }, createSaslAuthenticator });
      await connection.connect();

      const request = {
        apiKey: API_KEYS.ApiVersions,
        apiVersion: 0,
        apiName: 'ApiVersions',
        encode: () => Promise.resolve(new Encoder()),
      };
      await connection.send({ request, response: noThrottleResponse });

      expect(authenticate).not.toHaveBeenCalled();
    });

    it('throws when sasl is configured but no authenticator factory was provided', async () => {
      const { server, port } = await startFakeBroker(() => {});
      servers.push(server);

      const connection = createConnection(port, { sasl: { mechanism: 'plain' } });
      await connection.connect();

      await expect(connection.send({ request: metadataRequest(), response: noThrottleResponse })).rejects.toThrow(
        'SASL is configured but no SASL authenticator was provided',
      );
    });

    it('aborts an in-flight connect() when disconnect() is called and destroys the pending socket', async () => {
      const destroy = vi.fn();
      let triggerConnect: (() => void) | undefined;
      const fakeSocket = Object.assign(new EventEmitter(), {
        destroy,
        unref: vi.fn(),
        setKeepAlive: vi.fn(),
        write: vi.fn(),
      }) as unknown as net.Socket;

      const connection = createConnection(9092, {
        connectionTimeout: 10_000,
        socketFactory: ({ onConnect }) => {
          triggerConnect = onConnect;
          return fakeSocket;
        },
      });

      const connecting = connection.connect();
      await vi.waitFor(() => {
        expect(triggerConnect).toBeDefined();
      });

      await Promise.all([connection.disconnect(), expect(connecting).rejects.toThrow(KafkaConnectionClosedError)]);

      triggerConnect?.();
      expect(destroy).toHaveBeenCalled();
      expect(connection.isConnected()).toBe(false);
    });

    it('forwards requestTimeoutOverride from send() into requestQueue.push()', async () => {
      const { connection } = await connectWithFakeSocket(createConnection);
      const pushSpy = vi.spyOn(connection.requestQueue, 'push');
      const response = { decode: async (rawData: Buffer) => rawData, parse: async (data: Buffer) => data };

      const sending = connection.send({
        request: metadataRequest(),
        response,
        requestTimeoutOverride: 75,
      });
      sending.catch(() => undefined);

      await vi.waitFor(() => {
        expect(pushSpy).toHaveBeenCalledWith(expect.objectContaining({ requestTimeoutOverride: 75 }));
      });
      await connection.disconnect();
    });
  });
});
