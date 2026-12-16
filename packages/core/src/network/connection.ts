import type { OnReadOpts, Socket } from 'node:net';
import net from 'node:net';
import type { ConnectionOptions as TlsConnectionOptions } from 'node:tls';
import { INT_32_MAX_VALUE } from '../constants';
import { KafkaConnectionClosedError, KafkaConnectionError } from '../errors';
import type { InstrumentationEventEmitter } from '../instrumentation/emitter';
import { isLogLevelEnabled, LOG_LEVELS, type Logger } from '../loggers/index';
import { createRequest } from '../protocol/request';
import { Decoder } from '../protocol/decoder';
import type { Encoder } from '../protocol/encoder';
import { usesFlexibleResponseHeader } from '../protocol/requests/kafka-apis';
import { API_KEYS } from '../protocol/requests/api-keys';
import type { AnyRequestDefinition, BrokerVersions, ProtocolResult } from '../protocol/requests/index';
import { sharedPromiseTo } from '../utils/shared-promise-to';
import { CONNECTED_STATUS, CONNECTION_STATUS } from './connection-status';
import type { ConnectionStatus } from './connection-status';
import { DEFAULT_CONNECTIONS_MAX_IDLE_MS } from './defaults';
import { connectHappyEyeballs, resolveBrokerAddresses, type ClientDnsLookup } from './dns-lookup';
import type { NetworkEventMap } from './instrumentation-events';
import { RequestQueue } from './request-queue/index';
import type { RequestEntry } from './request-queue/socket-request';
import { createSocket } from './socket';
import type { SocketFactory } from './socket-factory';

const requestInfo = ({
  apiName,
  apiKey,
  apiVersion,
}: {
  apiName: string;
  apiKey: number;
  apiVersion: number;
}): string => `${apiName}(key: ${apiKey}, version: ${apiVersion})`;

const FRAME_SIZE_BYTES = Decoder.int32Size();
/** Every response header starts with an INT32 correlation id. */
const MIN_RESPONSE_SIZE_BYTES = Decoder.int32Size();

/**
 * Largest frame buffer allocated up front from a length prefix alone. Bigger frames start at this
 * size and double as their bytes arrive, so a corrupt or hostile prefix (up to 2 GiB) can't force a
 * huge allocation that no received data backs. Sized above the consumer's 10 MiB default `maxBytes`.
 */
const MAX_PREALLOCATED_FRAME_BYTES = 16 * 1024 * 1024;

/** Size of the reused buffer for socket reads that don't continue a pending frame; Node's default read size. */
const READ_BUFFER_BYTES = 64 * 1024;

const NON_AUTHENTICATED_API_KEYS: readonly number[] = [
  API_KEYS.ApiVersions,
  API_KEYS.SaslHandshake,
  API_KEYS.SaslAuthenticate,
];

const isAuthenticatedRequest = (request: Pick<AnyRequestDefinition, 'apiKey'>): boolean =>
  !NON_AUTHENTICATED_API_KEYS.includes(request.apiKey);

/**
 * The minimal shape `Connection` needs from a SASL config: a mechanism name, and (once resolved,
 * either by the caller or by a built-in provider) a way to run the actual exchange. Left generic
 * enough that a broker layer's concrete mechanism config is directly assignable here.
 */
export interface SaslConfig {
  mechanism: string;
  authenticationProvider?: (args: AuthenticationProviderArgs) => SaslAuthenticationProvider;
  [key: string]: unknown;
}

export interface AuthenticationProviderArgs {
  host: string;
  port: number;
  logger: Logger;
  /**
   * `Decoded` and `ParseResult` are independent type parameters (not one type reused for both)
   * because a mechanism's `decode` and `parse` steps can genuinely differ - SCRAM's `decode`
   * yields a raw `Buffer` that `parse` only then turns into `{r, s, i, ...}`, while PLAIN's both
   * steps just resolve `true` without ever looking at the bytes.
   */
  saslAuthenticate: <Decoded, ParseResult = Decoded>(args: {
    request: { encode(): Buffer | Promise<Buffer> };
    response?: { decode(rawResponse: Buffer): Promise<Decoded>; parse(data: Decoded): Promise<ParseResult> };
  }) => Promise<ParseResult | undefined>;
}

export interface SaslAuthenticationProvider {
  authenticate(): Promise<void>;
}

export interface SaslAuthenticator {
  readonly sessionLifetime: bigint;
  authenticate(): Promise<void>;
}

/**
 * Builds the object that runs the actual SASL handshake/exchange for this connection. Kept as an
 * injected dependency (rather than an import of a concrete implementation) so this module has no
 * hard dependency on the broker layer's mechanism implementations.
 */
export type CreateSaslAuthenticator = (
  connection: Connection,
  logger: Logger,
  versions: BrokerVersions | null,
  supportAuthenticationProtocol: boolean | null,
) => SaslAuthenticator;

export interface ConnectionOptions {
  host: string;
  port: number;
  logger: Logger;
  socketFactory: SocketFactory;
  requestTimeout: number;
  connectionTimeout: number;
  reauthenticationThreshold?: number;
  rack?: string | null;
  ssl?: TlsConnectionOptions | null;
  sasl?: SaslConfig | null;
  clientId?: string;
  enforceRequestTimeout?: boolean;
  maxInFlightRequests?: number | null;
  instrumentationEmitter?: InstrumentationEventEmitter<NetworkEventMap> | null;
  createSaslAuthenticator?: CreateSaslAuthenticator;
  /**
   * Close the socket after this many ms with no send/receive and no in-flight requests.
   * Default 9 minutes. `0` disables idle close.
   */
  connectionsMaxIdleMs?: number;
  /** DNS policy for hostname brokers. Default `useAllDnsIps`. */
  clientDnsLookup?: ClientDnsLookup;
  /**
   * Cap, in ms, for exponential growth of the connect/TLS handshake timeout after consecutive
   * failures. Initial timeout is {@link ConnectionOptions.connectionTimeout}. Default 30_000.
   */
  socketConnectionSetupTimeoutMaxMs?: number;
  /** Initial wait before reconnecting a dropped socket. Default 50. `0` disables. */
  reconnectBackoffMs?: number;
  /** Cap for reconnect backoff. Default 1000. */
  reconnectBackoffMaxMs?: number;
}

interface AuthHandlers {
  onSuccess: (rawData: Buffer) => void;
  onError: () => void;
}

/**
 * The optional KIP-219 client-side throttle hint `Connection#send` reads off the decoded response
 * before handing it to `parse`. Read via a cast rather than a generic constraint on `T` — a
 * constraint here would make every concrete response type "weak" (all-optional) against
 * TypeScript's own eyes and defeat inference at call sites that don't carry this field at all.
 */
interface ThrottleableResponseData {
  clientSideThrottleTime?: number;
}

export interface ConnectionResponseDefinition<T> {
  decode(rawData: Buffer): T | Promise<T>;
  parse(data: T): T | Promise<T>;
}

export interface SendOptions<T> {
  request: AnyRequestDefinition;
  response: ConnectionResponseDefinition<T>;
  requestTimeout?: number | null;
  requestTimeoutOverride?: number | null;
  logResponseError?: boolean;
}

/**
 * A version-dispatched family's `protocol({version})(values)` result (`ProtocolResult` from
 * `protocol/requests/index.ts`) has an untyped `response` by design - the version picked is a
 * runtime decision, so its shape can't be known at the dispatch layer. Callers that know which
 * concrete response type a family resolves to (broker methods, the SASL authenticator) use this to
 * recover that type for `Connection#send`/`ConnectionPool#send`, in one clearly-labeled place
 * rather than casting ad hoc at every call site.
 */
export function asTypedSend<T>(protocolResult: ProtocolResult): SendOptions<T> {
  return {
    request: protocolResult.request,
    response: protocolResult.response as ConnectionResponseDefinition<T>,
    logResponseError: protocolResult.logResponseError,
    requestTimeout: protocolResult.requestTimeout,
  };
}

/**
 * One TCP (or TLS) connection to a single broker: frames requests onto the wire, demultiplexes
 * responses by correlation id via `RequestQueue`, and lazily authenticates over SASL before the
 * first non-bootstrap request.
 */
export class Connection {
  readonly host: string;
  readonly port: number;
  readonly rack: string | null;
  readonly clientId: string;
  readonly broker: string;
  readonly logger: Logger;
  readonly requestQueue: RequestQueue;
  readonly sasl: SaslConfig | null;

  readonly #socketFactory: SocketFactory;
  readonly #ssl: TlsConnectionOptions | null;
  readonly #connectionTimeout: number;
  readonly #reauthenticationThreshold: number;
  readonly #connectionsMaxIdleMs: number;
  readonly #clientDnsLookup: ClientDnsLookup;
  readonly #shouldLogBuffers: boolean;
  readonly #shouldLogFetchBuffer: boolean;
  readonly #createSaslAuthenticator: CreateSaslAuthenticator | undefined;

  #socket: Socket | undefined;
  #idleTimer: NodeJS.Timeout | undefined;
  #connectionStatus: ConnectionStatus = CONNECTION_STATUS.DISCONNECTED;
  #correlationId = 0;
  #versions: BrokerVersions | null = null;
  #supportAuthenticationProtocol: boolean | null = null;
  #authHandlers: AuthHandlers | null = null;
  #authExpectResponse = false;
  #authenticatedAt: [number, number] | null = null;
  #sessionLifetime = 0n;

  /**
   * Receive state. Complete frames are parsed straight from the chunk `#processData` gets, which is
   * never written again, so decoded responses may keep views into it. A `'data'` chunk is handed over
   * by the socket; with `onread` it is a copy of the reused read buffer. A frame split across chunks
   * gets its own buffer, which is likewise never written after it is handed on. With `onread` the
   * socket reads the rest of such a frame straight into that buffer; on the `'data'` path each chunk
   * is copied into it once.
   */
  #pendingFrame: Buffer | null = null;
  #pendingFrameLength = 0;
  #pendingFrameSize = 0;
  /**
   * Bytes processed ahead of the next chunk: a size prefix split across chunks, or whatever follows
   * a SASL response frame until the exchange moves on.
   */
  #deferredReceiveBytes: Buffer | null = null;
  #isReceiveStreamCorrupt = false;
  /** `onread` target for reads that don't continue a pending frame. Copied out after each read, so reused. */
  #readBuffer: Buffer | null = null;

  /**
   * Node's `onread` hook, passed to the socket factory. Node asks `buffer` for the next read's target
   * after each `callback`. While a frame is pending, the target is the frame's unfilled remainder, so
   * the kernel copies straight into the frame and a read never runs past the frame's end. Runtimes and
   * factories that ignore `onread` emit `'data'` instead, which `#processData` handles.
   */
  readonly #readOptions: OnReadOpts = {
    buffer: () => this.#nextReadTarget(),
    callback: (bytesRead, target) => {
      this.#handleRead(bytesRead, target);
      return true;
    },
  };

  #abortPendingConnect: (() => void) | null = null;

  #authenticate = sharedPromiseTo(async (): Promise<void> => {
    if (this.sasl && !this.isAuthenticated()) {
      if (!this.#createSaslAuthenticator) {
        throw new KafkaConnectionError('SASL is configured but no SASL authenticator was provided', {
          broker: this.broker,
        });
      }

      const authenticator = this.#createSaslAuthenticator(
        this,
        this.logger,
        this.#versions,
        this.#supportAuthenticationProtocol,
      );

      await authenticator.authenticate();
      this.#authenticatedAt = process.hrtime();
      this.#sessionLifetime = authenticator.sessionLifetime;
    }
  });

  constructor(options: ConnectionOptions) {
    const {
      host,
      port,
      logger,
      socketFactory,
      requestTimeout,
      reauthenticationThreshold = 10_000,
      rack = null,
      ssl = null,
      sasl = null,
      clientId = 'kafka',
      connectionTimeout,
      enforceRequestTimeout = true,
      maxInFlightRequests = null,
      instrumentationEmitter = null,
      createSaslAuthenticator,
      connectionsMaxIdleMs = DEFAULT_CONNECTIONS_MAX_IDLE_MS,
      clientDnsLookup = 'useAllDnsIps',
    } = options;

    this.host = host;
    this.port = port;
    this.rack = rack;
    this.clientId = clientId;
    this.broker = `${host}:${port}`;
    this.logger = logger.namespace('Connection');

    this.#socketFactory = socketFactory;
    this.#ssl = ssl;
    this.sasl = sasl;
    this.#createSaslAuthenticator = createSaslAuthenticator;

    this.#connectionTimeout = connectionTimeout;
    this.#reauthenticationThreshold = reauthenticationThreshold;
    this.#connectionsMaxIdleMs = connectionsMaxIdleMs;
    this.#clientDnsLookup = clientDnsLookup;

    this.requestQueue = new RequestQueue({
      instrumentationEmitter,
      maxInFlightRequests,
      requestTimeout,
      enforceRequestTimeout,
      clientId,
      broker: this.broker,
      logger: logger.namespace('RequestQueue'),
      isConnected: () => this.isConnected(),
    });

    this.#shouldLogBuffers = process.env.KAFKA_DEBUG_PROTOCOL_BUFFERS === '1';
    this.#shouldLogFetchBuffer = this.#shouldLogBuffers && process.env.KAFKA_DEBUG_EXTENDED_PROTOCOL_BUFFERS === '1';
  }

  #isDebugEnabled(): boolean {
    return isLogLevelEnabled(this.logger, LOG_LEVELS.DEBUG);
  }

  #logDebug(message: string, extra: Record<string, unknown> = {}): void {
    this.logger.debug(message, { broker: this.broker, clientId: this.clientId, ...extra });
  }

  #logError(message: string, extra: Record<string, unknown> = {}): void {
    this.logger.error(message, { broker: this.broker, clientId: this.clientId, ...extra });
  }

  getSupportAuthenticationProtocol(): boolean | null {
    return this.#supportAuthenticationProtocol;
  }

  setSupportAuthenticationProtocol(isSupported: boolean | null): void {
    this.#supportAuthenticationProtocol = isSupported;
  }

  setVersions(versions: BrokerVersions | null): void {
    this.#versions = versions;
  }

  isConnected(): boolean {
    return CONNECTED_STATUS.includes(this.#connectionStatus);
  }

  /**
   * Concurrent callers share one in-flight attempt; otherwise each would open its own socket and
   * reset the receive buffer and auth state under the others.
   */
  connect(setupTimeoutMs?: number): Promise<boolean> {
    return this.#connect(setupTimeoutMs);
  }

  #connect = sharedPromiseTo((setupTimeoutMs?: number) => this.#openSocket(setupTimeoutMs));

  #openSocket(setupTimeoutMs?: number): Promise<boolean> {
    return new Promise((resolve, reject) => {
      if (this.isConnected()) {
        resolve(true);
        return;
      }

      this.#authenticatedAt = null;
      this.#resetReceiveBuffer();

      const timeoutMs = setupTimeoutMs ?? this.#connectionTimeout;
      const abort = new AbortController();
      const timeouts: NodeJS.Timeout[] = [];
      let settled = false;

      const clearSetupTimeout = (): void => {
        for (const timeoutId of timeouts) clearTimeout(timeoutId);
      };

      const fail = (error: Error): void => {
        if (settled) return;
        settled = true;
        if (this.#abortPendingConnect === onDisconnect) this.#abortPendingConnect = null;
        abort.abort();
        clearSetupTimeout();
        this.#clearIdleTimer();
        reject(error);
      };

      const onDisconnect = (): void => {
        fail(
          new KafkaConnectionClosedError('Connection closed while connecting', { host: this.host, port: this.port }),
        );
      };
      this.#abortPendingConnect = onDisconnect;

      const succeed = (socket: Socket): void => {
        if (settled) {
          if (typeof socket.destroy === 'function') socket.destroy();
          return;
        }
        settled = true;
        if (this.#abortPendingConnect === onDisconnect) this.#abortPendingConnect = null;
        abort.abort();
        clearSetupTimeout();
        this.#socket = socket;
        this.#connectionStatus = CONNECTION_STATUS.CONNECTED;
        this.#armIdleTimer();
        socket.on('error', this.#onPostConnectSocketError);
        resolve(true);
      };

      const onData = (data: Buffer): void => {
        this.#processData(data);
      };

      const onEnd = (): void => {
        void (async () => {
          const wasConnected = this.isConnected();

          if (this.#authHandlers) {
            this.#authHandlers.onError();
          } else if (wasConnected) {
            this.#logDebug('Kafka server has closed connection');
            this.#rejectRequests(
              new KafkaConnectionClosedError('Closed connection', { host: this.host, port: this.port }),
            );
          }

          await this.disconnect();
        })();
      };

      const onTimeout = (): void => {
        void (async () => {
          const error = new KafkaConnectionError('Connection timeout', {
            broker: `${this.host}:${this.port}`,
          });

          this.#logError(error.message);
          this.#rejectRequests(error);
          fail(error);
          await this.disconnect();
        })();
      };

      this.#logDebug('Connecting', { ssl: !!this.#ssl, sasl: !!this.sasl });

      timeouts.push(
        setTimeout(() => {
          onTimeout();
        }, timeoutMs),
      );

      const connectAddress = (address: { address: string }, servername: string | undefined): Promise<Socket> =>
        new Promise((resolveAddress, rejectAddress) => {
          if (abort.signal.aborted) {
            rejectAddress(new KafkaConnectionError('Connection attempt aborted', { broker: this.broker }));
            return;
          }

          let finished = false;
          const finishReject = (error: Error): void => {
            if (finished) return;
            finished = true;
            abort.signal.removeEventListener('abort', onAbort);
            try {
              if (typeof socket.destroy === 'function') socket.destroy();
            } catch {
              // ignore
            }
            rejectAddress(error);
          };

          const onAbort = (): void => {
            finishReject(new KafkaConnectionError('Connection attempt aborted', { broker: this.broker }));
          };

          const socket = createSocket({
            socketFactory: this.#socketFactory,
            host: address.address,
            port: this.port,
            ssl: this.#ssl,
            servername,
            onConnect: () => {
              if (finished || abort.signal.aborted) {
                if (typeof socket.destroy === 'function') socket.destroy();
                return;
              }
              finished = true;
              abort.signal.removeEventListener('abort', onAbort);
              socket.removeListener('error', onSocketError);
              resolveAddress(socket);
            },
            onData,
            onread: this.#readOptions,
            onEnd,
            // A setup error only fails this candidate (`onSocketError`), so Happy Eyeballs can try
            // the next address; once connected, `#onPostConnectSocketError` takes over.
            onError: () => {},
            onTimeout,
          });

          const onSocketError = (e: Error & { code?: string }): void => {
            this.#logError(`Connection error: ${e.message}`, { address: address.address, stack: e.stack });
            finishReject(
              new KafkaConnectionError(`Connection error: ${e.message}`, {
                broker: `${this.host}:${this.port}`,
                code: e.code,
              }),
            );
          };

          socket.once('error', onSocketError);
          abort.signal.addEventListener('abort', onAbort, { once: true });
        });

      void (async () => {
        try {
          const resolved = await resolveBrokerAddresses(this.host, this.#clientDnsLookup);
          if (abort.signal.aborted) return;
          if (resolved.addresses.length === 0) {
            fail(new KafkaConnectionError(`Failed to resolve broker host "${this.host}"`, { broker: this.broker }));
            return;
          }

          const servername = net.isIP(resolved.hostname) ? undefined : resolved.hostname;
          const socket = await connectHappyEyeballs(resolved.addresses, (address) =>
            connectAddress(address, servername),
          );
          succeed(socket);
        } catch (e) {
          const error =
            e instanceof KafkaConnectionError
              ? e
              : new KafkaConnectionError(`Failed to connect: ${(e as Error).message}`, {
                  broker: `${this.host}:${this.port}`,
                });
          fail(error);
        }
      })();
    });
  }

  async disconnect(): Promise<boolean> {
    this.#abortPendingConnect?.();
    this.#clearIdleTimer();
    this.#authenticatedAt = null;
    this.#connectionStatus = CONNECTION_STATUS.DISCONNECTING;
    this.#logDebug('disconnecting...');

    // In-flight responses keep arriving during the drain; resetting first would corrupt a partial frame.
    await this.requestQueue.waitForPendingRequests(this.requestQueue.requestTimeout);
    this.#resetReceiveBuffer();
    if (this.requestQueue.isBusy()) {
      this.#rejectRequests(
        new KafkaConnectionError('Connection closed before pending requests completed', { broker: this.broker }),
      );
    }
    this.requestQueue.destroy();

    if (this.#socket) {
      this.#socket.removeAllListeners();
      this.#socket.destroy();
      this.#socket.unref();
    }

    this.#connectionStatus = CONNECTION_STATUS.DISCONNECTED;
    this.#logDebug('disconnected');
    return true;
  }

  isAuthenticated(): boolean {
    return this.#authenticatedAt != null && !this.#shouldReauthenticate();
  }

  #shouldReauthenticate(): boolean {
    if (this.#sessionLifetime === 0n) {
      return false;
    }

    if (this.#authenticatedAt == null) {
      return true;
    }

    const [secondsSince, remainingNanosSince] = process.hrtime(this.#authenticatedAt);
    const millisSince = BigInt(secondsSince) * 1000n + BigInt(remainingNanosSince) / 1_000_000n;

    const reauthenticateAt = millisSince + BigInt(this.#reauthenticationThreshold);
    return reauthenticateAt >= this.#sessionLifetime;
  }

  async authenticate(): Promise<void> {
    await this.#authenticate();
  }

  /**
   * The pre-KIP-152 raw SASL exchange path: writes a mechanism's raw bytes directly to the socket
   * with no Kafka request framing, and (optionally) decodes the broker's raw reply the same way.
   * `response` is omitted for exchange steps that don't care about the reply's content — only that
   * one arrives — since every broker in scope for this port speaks `SaslAuthenticate` (KIP-152) and
   * never actually exercises this path; it exists for parity with the public `Authenticator` shape.
   */
  sendAuthRequest<Decoded, ParseResult = Decoded>({
    request,
    response,
  }: {
    request: { encode(): Buffer | Promise<Buffer> };
    response?: { decode(rawData: Buffer): Promise<Decoded>; parse(data: Decoded): Promise<ParseResult> };
  }): Promise<ParseResult | undefined> {
    this.#authExpectResponse = !!response;

    return new Promise((resolve, reject) => {
      this.#authHandlers = {
        onSuccess: (rawData) => {
          this.#authHandlers = null;
          this.#authExpectResponse = false;

          if (!response) {
            resolve(undefined);
            return;
          }

          response
            .decode(rawData)
            .then((data) => response.parse(data))
            .then(resolve)
            // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- forward the decode/parse rejection reason as-is
            .catch((e: unknown) => reject(e));
        },
        onError: () => {
          this.#authHandlers = null;
          this.#authExpectResponse = false;

          reject(
            new KafkaConnectionError('Connection closed by the server', {
              broker: `${this.host}:${this.port}`,
            }),
          );
        },
      };

      void (async () => {
        try {
          const requestPayload = await request.encode();
          this.#failIfNotConnected();
          this.#socket!.write(requestPayload, 'binary');
        } catch (e) {
          // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- forward the encode/write failure as-is
          reject(e);
        }
      })();
    });
  }

  /**
   * Frames and queues the request without a promise hop when its `encode` is synchronous, and
   * decodes and parses the response in the response callback. Every failure, including a
   * synchronous `encode` throw, rejects the returned promise.
   */
  send<T>(options: SendOptions<T>): Promise<T | undefined> {
    try {
      // Without SASL, `#authenticate` has nothing to do, so skip its promise hop.
      if (this.sasl && !this.isAuthenticated() && isAuthenticatedRequest(options.request)) {
        return this.#authenticate().then(() => this.#frameAndQueueRequest(options));
      }
      return this.#frameAndQueueRequest(options);
    } catch (e) {
      // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- forward the framing failure as-is
      return Promise.reject(e);
    }
  }

  #frameAndQueueRequest<T>(options: SendOptions<T>): Promise<T | undefined> {
    this.#failIfNotAcceptingRequests();

    const correlationId = this.#nextCorrelationId();
    const requestPayload = createRequest({ request: options.request, correlationId, clientId: this.clientId });
    if (requestPayload instanceof Promise) {
      return requestPayload.then((payload) => this.#queueRequest(options, correlationId, payload));
    }
    return this.#queueRequest(options, correlationId, requestPayload);
  }

  #queueRequest<T>(
    {
      request,
      response,
      requestTimeout = null,
      requestTimeoutOverride = null,
      logResponseError = true,
    }: SendOptions<T>,
    correlationId: number,
    requestPayload: Encoder,
  ): Promise<T | undefined> {
    const expectResponse = !request.expectResponse || request.expectResponse();
    if (this.#isDebugEnabled()) {
      this.#logDebug(`Request ${requestInfo(request)}`, {
        correlationId,
        expectResponse,
        size: Buffer.byteLength(requestPayload.buffer),
      });
    }

    return new Promise((resolve, reject) => {
      // Once written, the socket's write callback owns the framing buffer. A request rejected
      // before the write returns it here.
      let isWritten = false;
      const rejectAndReleaseUnwritten = (error: unknown): void => {
        if (!isWritten) requestPayload.release();
        // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- forward the rejection as-is
        reject(error);
      };

      const { apiKey, apiName, apiVersion } = request;
      const entry: RequestEntry = {
        apiKey,
        apiName,
        apiVersion,
        correlationId,
        resolve: ({ size, payload }) => {
          if (!expectResponse) {
            resolve(undefined);
            return;
          }
          this.#settleResponse({ entry, response, size, payload: payload!, logResponseError, resolve, reject });
        },
        reject: rejectAndReleaseUnwritten,
      };

      try {
        // Encoding may have been asynchronous, so check again before queueing.
        this.#failIfNotAcceptingRequests();
        this.requestQueue.push({
          entry,
          expectResponse,
          requestTimeout,
          requestTimeoutOverride,
          sendRequest: () => {
            this.#touchActivity();
            // A stream may keep reading a chunk until its write callback runs, so pool the
            // framing buffer only then.
            this.#socket!.write(requestPayload.buffer, 'binary', () => requestPayload.release());
            isWritten = true;
          },
        });
      } catch (e) {
        rejectAndReleaseUnwritten(e);
      }
    });
  }

  /**
   * Decodes and parses a response and settles the caller's promise, chaining only when a step
   * returns a promise. It runs in the socket data callback, so it must never throw.
   */
  #settleResponse<T>({
    entry,
    response,
    size,
    payload,
    logResponseError,
    resolve,
    reject,
  }: {
    entry: RequestEntry;
    response: ConnectionResponseDefinition<T>;
    size: number;
    payload: Buffer;
    logResponseError: boolean;
    resolve: (data: T) => void;
    reject: (error: unknown) => void;
  }): void {
    const fail = (e: unknown): void => {
      try {
        this.#logResponseFailure({ entry, error: e as Error, size, payload, logResponseError });
        reject(e);
      } catch (logFailure) {
        reject(logFailure);
      }
    };

    const succeed = (data: T): void => {
      try {
        if (this.#isDebugEnabled()) {
          const isFetchApi = entry.apiName === 'Fetch';
          this.#logDebug(`Response ${requestInfo(entry)}`, {
            correlationId: entry.correlationId,
            size,
            data: isFetchApi && !this.#shouldLogFetchBuffer ? '[filtered]' : data,
          });
        }
        resolve(data);
      } catch (e) {
        fail(e);
      }
    };

    const parse = (decoded: T): void => {
      try {
        // KIP-219: if the response says to throttle client-side, do that.
        this.requestQueue.maybeThrottle((decoded as ThrottleableResponseData).clientSideThrottleTime);

        const data = response.parse(decoded);
        if (data instanceof Promise) {
          data.then(succeed, fail);
          return;
        }
        succeed(data);
      } catch (e) {
        fail(e);
      }
    };

    try {
      const decoded = response.decode(payload);
      if (decoded instanceof Promise) {
        decoded.then(parse, fail);
        return;
      }
      parse(decoded);
    } catch (e) {
      fail(e);
    }
  }

  #logResponseFailure({
    entry,
    error,
    size,
    payload,
    logResponseError,
  }: {
    entry: RequestEntry;
    error: Error;
    size: number;
    payload: Buffer;
    logResponseError: boolean;
  }): void {
    const { correlationId } = entry;
    if (logResponseError) {
      this.#logError(`Response ${requestInfo(entry)}`, { error: error.message, correlationId, size });
    }
    if (this.#isDebugEnabled()) {
      this.#logDebug(`Response ${requestInfo(entry)}`, {
        error: error.message,
        correlationId,
        payload: this.#shouldLogBuffers ? payload : { type: 'Buffer', data: '[filtered]' },
      });
    }
  }

  #failIfNotConnected(): void {
    if (!this.isConnected()) {
      throw new KafkaConnectionError('Not connected', { broker: `${this.host}:${this.port}` });
    }
  }

  /** `DISCONNECTING` still counts as connected so in-flight responses drain, but takes no new requests. */
  #failIfNotAcceptingRequests(): void {
    if (this.#connectionStatus === CONNECTION_STATUS.DISCONNECTING) {
      throw new KafkaConnectionError('Connection is closing', { broker: this.broker });
    }
    this.#failIfNotConnected();
  }

  /**
   * Restarts the idle countdown on every write and received chunk. `refresh()` reschedules the
   * existing timer in place instead of allocating a new one. Without a timer (idle close disabled,
   * or cleared by `disconnect`) there is nothing to restart.
   */
  #touchActivity(): void {
    if (this.#idleTimer !== undefined && this.isConnected()) {
      this.#idleTimer.refresh();
    }
  }

  #armIdleTimer(): void {
    if (this.#connectionsMaxIdleMs <= 0 || !this.isConnected()) {
      this.#clearIdleTimer();
      return;
    }
    // `refresh()` also re-arms a timer that has already fired.
    if (this.#idleTimer !== undefined) {
      this.#idleTimer.refresh();
      return;
    }
    this.#idleTimer = setTimeout(this.#onIdleTimeout, this.#connectionsMaxIdleMs);
  }

  #onIdleTimeout = (): void => {
    void this.#closeIfIdle();
  };

  #clearIdleTimer(): void {
    if (this.#idleTimer) {
      clearTimeout(this.#idleTimer);
      this.#idleTimer = undefined;
    }
  }

  async #closeIfIdle(): Promise<void> {
    if (!this.isConnected()) return;
    if (this.requestQueue.isBusy()) {
      this.#armIdleTimer();
      return;
    }
    this.#logDebug('Closing idle connection');
    await this.disconnect();
  }

  #nextCorrelationId(): number {
    if (this.#correlationId >= INT_32_MAX_VALUE) {
      this.#correlationId = 0;
    }

    return this.#correlationId++;
  }

  #resetReceiveBuffer(): void {
    this.#pendingFrame = null;
    this.#pendingFrameLength = 0;
    this.#pendingFrameSize = 0;
    this.#deferredReceiveBytes = null;
    this.#isReceiveStreamCorrupt = false;
  }

  /**
   * The rest of the pending frame, or the reused read buffer when no frame is pending. A SASL
   * exchange or a corrupt stream also gets the read buffer, so `#processData` sees its raw bytes.
   */
  #nextReadTarget(): Buffer {
    if (this.#pendingFrame === null || this.#authHandlers !== null || this.#isReceiveStreamCorrupt) {
      this.#readBuffer ??= Buffer.allocUnsafe(READ_BUFFER_BYTES);
      return this.#readBuffer;
    }
    // The pending frame is never longer than its size, so this remainder ends at the frame's end.
    return this.#reservePendingFrame(this.#pendingFrameLength + 1).subarray(this.#pendingFrameLength);
  }

  #handleRead(bytesRead: number, target: Uint8Array): void {
    if (target === this.#readBuffer) {
      this.#processData(Buffer.copyBytesFrom(target, 0, bytesRead));
      return;
    }
    // A read aimed at anything but the pending frame's remainder, such as a frame a reset dropped,
    // belongs to a socket that is being torn down.
    const frame = this.#pendingFrame;
    if (
      frame === null ||
      target.buffer !== frame.buffer ||
      target.byteOffset !== frame.byteOffset + this.#pendingFrameLength
    ) {
      return;
    }

    this.#touchActivity();
    this.#pendingFrameLength += bytesRead;
    if (this.#pendingFrameLength < this.#pendingFrameSize) return;
    // A SASL exchange that started after this read's target was chosen still gets the frame.
    this.#handOnFrame(this.#takePendingFrame());
  }

  #processData(chunk: Buffer): void {
    this.#touchActivity();
    if (this.#authHandlers && !this.#authExpectResponse) {
      this.#authHandlers.onSuccess(chunk);
      return;
    }
    if (this.#isReceiveStreamCorrupt) return;

    let data = chunk;
    if (this.#deferredReceiveBytes) {
      data = Buffer.concat([this.#deferredReceiveBytes, chunk]);
      this.#deferredReceiveBytes = null;
    }

    let offset = 0;
    while (offset < data.length) {
      let frame: Buffer;

      if (this.#pendingFrame !== null) {
        offset = this.#appendToPendingFrame(data, offset);
        if (this.#pendingFrameLength < this.#pendingFrameSize) return;
        frame = this.#takePendingFrame();
      } else if (data.length - offset < FRAME_SIZE_BYTES) {
        // A size prefix split across chunks is rare, so it is simply joined with the next chunk.
        this.#deferredReceiveBytes = data.subarray(offset);
        return;
      } else {
        const frameSize = this.#frameSizeFromPrefix(data.readInt32BE(offset));
        if (frameSize === null) return;
        if (data.length - offset < frameSize) {
          this.#startPendingFrame(frameSize);
          continue;
        }
        frame = data.subarray(offset, offset + frameSize);
        offset += frameSize;
      }

      if (this.#authHandlers && offset < data.length) {
        // The SASL exchange sets its next handler asynchronously, so later bytes wait for the next chunk.
        this.#deferredReceiveBytes = data.subarray(offset);
      }
      if (!this.#handOnFrame(frame)) return;
    }
  }

  /**
   * Hands a complete frame to the waiting SASL exchange, or else to its request. Returns `false` when
   * no further frame should be processed from the current chunk.
   */
  #handOnFrame(frame: Buffer): boolean {
    if (this.#authHandlers) {
      this.#authHandlers.onSuccess(frame);
      return false;
    }
    return this.#fulfillResponse(frame);
  }

  /** Returns the whole frame size (prefix included), or `null` after failing the connection on a corrupt prefix. */
  #frameSizeFromPrefix(responseSize: number): number | null {
    if (responseSize < 0) {
      this.#failCorruptReceiveStream(responseSize);
      return null;
    }
    return FRAME_SIZE_BYTES + responseSize;
  }

  #startPendingFrame(frameSize: number): void {
    this.#pendingFrame = Buffer.allocUnsafe(Math.min(frameSize, MAX_PREALLOCATED_FRAME_BYTES));
    this.#pendingFrameLength = 0;
    this.#pendingFrameSize = frameSize;
  }

  #appendToPendingFrame(data: Buffer, offset: number): number {
    const end = Math.min(data.length, offset + this.#pendingFrameSize - this.#pendingFrameLength);
    const frame = this.#reservePendingFrame(this.#pendingFrameLength + (end - offset));
    this.#pendingFrameLength += data.copy(frame, this.#pendingFrameLength, offset, end);
    return end;
  }

  /** Grows the pending frame, never past its size, until it can hold `required` bytes. */
  #reservePendingFrame(required: number): Buffer {
    const frame = this.#pendingFrame!;
    if (required <= frame.length) return frame;
    const grown = Buffer.allocUnsafe(Math.min(this.#pendingFrameSize, Math.max(frame.length * 2, required)));
    frame.copy(grown, 0, 0, this.#pendingFrameLength);
    this.#pendingFrame = grown;
    return grown;
  }

  #takePendingFrame(): Buffer {
    const frame = this.#pendingFrame!;
    this.#pendingFrame = null;
    this.#pendingFrameLength = 0;
    this.#pendingFrameSize = 0;
    return frame;
  }

  /** Decodes the response header and hands the payload to its request. Returns `false` once the stream is corrupt. */
  #fulfillResponse(frame: Buffer): boolean {
    const responseSize = frame.length - FRAME_SIZE_BYTES;
    if (responseSize < MIN_RESPONSE_SIZE_BYTES) {
      this.#failCorruptReceiveStream(responseSize);
      return false;
    }

    const response = new Decoder(frame.subarray(FRAME_SIZE_BYTES));
    const correlationId = response.readInt32();
    const inflight = this.requestQueue.inflight.get(correlationId);
    if (inflight && usesFlexibleResponseHeader(inflight.entry.apiKey, inflight.entry.apiVersion)) {
      response.readTaggedFields();
    }
    const payload = response.readAll();

    this.requestQueue.fulfillRequest({ size: responseSize, correlationId, payload });
    return true;
  }

  /**
   * The byte stream can't be resynchronised after a bad length prefix, so fail the connection like
   * a socket error: reject everything waiting on it and disconnect. Further chunks are ignored.
   */
  #failCorruptReceiveStream(responseSize: number): void {
    this.#isReceiveStreamCorrupt = true;
    this.#pendingFrame = null;
    this.#deferredReceiveBytes = null;

    const error = new KafkaConnectionError(`Invalid response size ${responseSize}`, { broker: this.broker });
    this.#logError(error.message);
    this.#authHandlers?.onError();
    this.#rejectRequests(error);
    void this.disconnect();
  }

  #rejectRequests(error: unknown): void {
    this.requestQueue.rejectAll(error);
  }

  /**
   * Permanent post-handshake socket error handler. Setup-phase errors only fail their own Happy
   * Eyeballs candidate; once connected, an error on the active socket would otherwise have no
   * listener reacting to it at all.
   */
  #onPostConnectSocketError = (e: Error & { code?: string }): void => {
    if (!this.isConnected()) return;

    void (async () => {
      const error = new KafkaConnectionError(`Connection error: ${e.message}`, {
        broker: `${this.host}:${this.port}`,
        code: e.code,
      });

      this.#logError(error.message, { stack: e.stack });
      this.#rejectRequests(error);
      await this.disconnect();
    })();
  };
}
