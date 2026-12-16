import {
  KafkaConnectionClosedError,
  KafkaInvalidVarIntError,
  KafkaInvariantViolation,
  KafkaProtocolError,
} from '../errors';
import { isRebootstrapRequired, isUnsupportedVersion } from '../cluster/error-classifier';
import type { Logger } from '../loggers/index';
import type { ConnectionPool } from '../network/connection-pool';
import { asTypedSend } from '../network/connection';
import { API_KEYS } from '../protocol/requests/api-keys';
import { ApiVersions } from '../protocol/requests/api-versions/index';
import {
  finalizedFeatureLevels,
  type ApiVersionsFeatureFields,
  type FinalizedFeatureLevels,
} from '../protocol/requests/api-versions/feature-fields';
import type { ApiVersionsResponseV1Body } from '../protocol/requests/api-versions/v1/response';
import type { ApiVersionsResponseV3Body } from '../protocol/requests/api-versions/v3/response';
import { applyApiVersionCaps, lookup } from '../protocol/requests/index';
import type {
  BrokerVersions,
  LazyRequestFamily,
  NormalizedApiVersionCaps,
  ProtocolFactory,
  ProtocolResult,
  RequestFamily,
} from '../protocol/requests/index';
import { SaslAuthenticate } from '../protocol/requests/sasl-authenticate/index';
import { Lock } from '../utils/lock';
import { supportsMisroutedConnectionCheck } from './capabilities';

type LookupRequest = ReturnType<typeof lookup>;

const notInitializedLookup: LookupRequest = () => {
  throw new Error('Broker not connected');
};

/** Pre-flexible brokers answer ApiVersions v3+ with a v0/v1 body instead of UNSUPPORTED_VERSION. */
function isApiVersionsNegotiationFallback(error: unknown): boolean {
  if (error instanceof KafkaProtocolError) return isUnsupportedVersion(error);
  return error instanceof RangeError || error instanceof KafkaInvalidVarIntError;
}

export interface BrokerSendOptions {
  /**
   * Exact timeout in ms for this single request, overriding the connection's `requestTimeout`
   * (may be shorter or longer) and enforced even when `enforceRequestTimeout` is false.
   */
  requestTimeout?: number;
}

export interface BrokerOptions {
  connectionPool: ConnectionPool;
  logger: Logger;
  nodeId?: number | null;
  /**
   * The cluster the broker belongs to, from metadata. With `nodeId`, ApiVersions v5 asks the
   * broker to confirm both, so a reused address answers `REBOOTSTRAP_REQUIRED` (KIP-1242).
   */
  clusterId?: string | null;
  versions?: BrokerVersions | null;
  /** Validated per-apiKey maximum version caps from `KafkaConfig.apiVersions`. */
  apiVersionCaps?: NormalizedApiVersionCaps;
  /** The finalized feature levels that came with cached `versions`. */
  finalizedFeatures?: FinalizedFeatureLevels;
  authenticationTimeout?: number;
  allowAutoTopicCreation?: boolean;
}

/**
 * One connection to a broker: `connect()` negotiates `ApiVersions` and authenticates, and `send`
 * runs one request of any family with the version negotiated through `lookupRequest`.
 */
export class Broker {
  connectionPool: ConnectionPool;
  nodeId: number | null;
  clusterId: string | null;
  rootLogger: Logger;
  logger: Logger;
  /** Effective per-apiKey version ranges, after applying any `apiVersionCaps`. */
  versions: BrokerVersions | null;
  /** Raw per-apiKey version ranges advertised by the broker, before `apiVersionCaps`. */
  advertisedVersions: BrokerVersions | null;
  /** Validated per-apiKey maximum version caps from `KafkaConfig.apiVersions`. */
  readonly apiVersionCaps: NormalizedApiVersionCaps | undefined;
  /**
   * The finalized feature levels, such as `transaction.version`, from the same ApiVersions
   * response as `versions`; empty before ApiVersions v3.
   */
  finalizedFeatures: FinalizedFeatureLevels;
  authenticationTimeout: number;
  allowAutoTopicCreation: boolean;
  brokerAddress: string;
  lock: Lock;
  lookupRequest: LookupRequest;

  constructor({
    connectionPool,
    logger,
    nodeId = null,
    clusterId = null,
    versions = null,
    apiVersionCaps,
    finalizedFeatures = {},
    authenticationTimeout = 10_000,
    allowAutoTopicCreation = true,
  }: BrokerOptions) {
    this.connectionPool = connectionPool;
    this.nodeId = nodeId;
    this.clusterId = clusterId;
    this.rootLogger = logger;
    this.logger = logger.namespace('Broker');
    this.apiVersionCaps = apiVersionCaps;
    this.advertisedVersions = versions;
    this.versions = versions == null ? null : applyApiVersionCaps(versions, apiVersionCaps);
    this.finalizedFeatures = finalizedFeatures;
    this.authenticationTimeout = authenticationTimeout;
    this.allowAutoTopicCreation = allowAutoTopicCreation;

    // The lock timeout has twice the connectionTimeout because the same timeout is used for the
    // first ApiVersions call.
    const lockTimeout = 2 * this.connectionPool.connectionTimeout + this.authenticationTimeout;
    this.brokerAddress = `${this.connectionPool.host}:${this.connectionPool.port}`;

    this.lock = new Lock({ timeout: lockTimeout, description: `connect to broker ${this.brokerAddress}` });
    this.lookupRequest = notInitializedLookup;
  }

  /**
   * Whether requests can be sent now: ApiVersions has been negotiated at least once, the socket is
   * open and, with SASL, authenticated. The first `connect()` opens the socket before it negotiates,
   * so an open socket alone would let a concurrent caller skip `connect()` and send before any
   * version is known.
   */
  isConnected(): boolean {
    if (this.lookupRequest === notInitializedLookup) return false;
    return this.connectionPool.sasl
      ? this.connectionPool.isConnected() && this.connectionPool.isAuthenticated()
      : this.connectionPool.isConnected();
  }

  async connect(): Promise<void> {
    await this.lock.acquire();
    try {
      if (this.isConnected()) return;

      const connection = await this.connectionPool.getConnection();

      // On a Kafka 4.4+ cluster a known broker is asked to confirm its node id and cluster id on every
      // connect, even with cached versions, so a reused address fails here before any other request.
      if (
        this.versions == null ||
        (this.#expectedIdentity() != null && supportsMisroutedConnectionCheck(this.versions))
      ) {
        try {
          const negotiated = await this.#negotiateApiVersions();
          this.advertisedVersions = negotiated.versions;
          this.versions = applyApiVersionCaps(negotiated.versions, this.apiVersionCaps);
          this.finalizedFeatures = negotiated.finalizedFeatures;
        } catch (e) {
          // The socket leads to another broker or cluster; keep nothing open on it.
          if (isRebootstrapRequired(e)) await this.disconnect();
          throw e;
        }
      }
      this.connectionPool.setVersions(this.versions);

      this.lookupRequest = lookup(this.advertisedVersions ?? this.versions, this.apiVersionCaps);

      if (connection.getSupportAuthenticationProtocol() === null) {
        let supportAuthenticationProtocol = false;
        try {
          this.lookupRequest(SaslAuthenticate);
          const handshakeMax = this.versions[API_KEYS.SaslHandshake]?.maxVersion;
          // KIP-152: SaslAuthenticate framing requires SaslHandshake v1+. When SaslHandshake is
          // advertised or capped at v0, the broker expects raw SASL framing instead.
          supportAuthenticationProtocol = handshakeMax === undefined || handshakeMax >= 1;
        } catch {
          supportAuthenticationProtocol = false;
        }
        this.connectionPool.setSupportAuthenticationProtocol(supportAuthenticationProtocol);

        this.logger.debug('Verified support for SaslAuthenticate', {
          broker: this.brokerAddress,
          supportAuthenticationProtocol,
        });
      }

      await connection.authenticate();
    } finally {
      await this.lock.release();
    }
  }

  async disconnect(): Promise<void> {
    await this.connectionPool.destroy();
  }

  /**
   * Negotiates the highest ApiVersions version the broker supports and returns its advertised
   * versions. When the broker's node id and cluster id are known, v5+ asks the broker to confirm
   * them and rejects with `REBOOTSTRAP_REQUIRED` when it does not (KIP-1242).
   */
  async apiVersions(): Promise<BrokerVersions> {
    return (await this.#negotiateApiVersions()).versions;
  }

  /** Like {@link apiVersions}, with the finalized feature levels ApiVersions v3+ reports. */
  async #negotiateApiVersions(): Promise<{ versions: BrokerVersions; finalizedFeatures: FinalizedFeatureLevels }> {
    let response: (ApiVersionsResponseV1Body & Partial<ApiVersionsFeatureFields>) | undefined;
    const requestOptions = this.#expectedIdentity() ?? {};
    const apiVersionsCap = this.apiVersionCaps?.[ApiVersions.apiKey];
    const availableVersions = ApiVersions.versions
      .filter((version) => apiVersionsCap === undefined || version <= apiVersionsCap)
      .sort((a, b) => b - a);
    const oldestVersion = availableVersions[availableVersions.length - 1];

    // Find the best version implemented by the server. Flexible ApiVersions (v3+) uses a v2
    // request header that pre-KIP-482 brokers cannot parse; they reply with a non-flexible body
    // which throws RangeError on tagged-field decode instead of UNSUPPORTED_VERSION.
    for (const candidateVersion of availableVersions) {
      try {
        const apiVersions = ApiVersions.protocol({ version: candidateVersion });
        response = await this.#sendRequest<ApiVersionsResponseV1Body & Partial<ApiVersionsFeatureFields>>({
          ...apiVersions(requestOptions),
          requestTimeout: this.connectionPool.connectionTimeout,
        });
        break;
      } catch (e) {
        if (candidateVersion !== oldestVersion && isApiVersionsNegotiationFallback(e)) {
          this.logger.debug('ApiVersions negotiation falling back', {
            broker: this.brokerAddress,
            candidateVersion,
            error: (e as Error).message,
          });
          continue;
        }
        throw e;
      }
    }

    if (!response) {
      throw new KafkaProtocolError({ message: 'API Versions not supported', retriable: false });
    }

    const versions: Record<number, { minVersion: number; maxVersion: number }> = {};
    for (const version of response.apiVersions) {
      versions[version.apiKey] = { minVersion: version.minVersion, maxVersion: version.maxVersion };
    }
    return { versions, finalizedFeatures: finalizedFeatureLevels(response.finalizedFeatures ?? []) };
  }

  /** The cluster id and node id ApiVersions v5 asks the broker to confirm, once both are known. */
  #expectedIdentity(): { clusterId: string; nodeId: number } | null {
    if (this.clusterId == null || this.nodeId == null || this.nodeId < 0) return null;
    return { clusterId: this.clusterId, nodeId: this.nodeId };
  }

  /** ApiVersions v3+ with KIP-584 supported and finalized feature metadata. */
  async describeFeatures(): Promise<ApiVersionsResponseV3Body> {
    const advertised = this.versions?.[ApiVersions.apiKey];
    const brokerMax = advertised?.maxVersion ?? 0;
    const featureVersions = ApiVersions.versions.filter((version) => version >= 3 && version <= brokerMax);
    if (featureVersions.length === 0) {
      const cap = this.apiVersionCaps?.[ApiVersions.apiKey];
      const message =
        cap != null && cap < 3
          ? `DescribeFeatures requires ApiVersions v3 or newer (capped at ${cap})`
          : 'DescribeFeatures requires ApiVersions v3 or newer on the broker';
      throw new KafkaProtocolError({
        message,
        retriable: false,
      });
    }

    const version = Math.max(...featureVersions);
    const apiVersions = ApiVersions.protocol({ version });
    const response = await this.#sendRequest<ApiVersionsResponseV3Body>({
      ...apiVersions({}),
      requestTimeout: this.connectionPool.connectionTimeout,
    });
    return requireResponse(response);
  }

  /**
   * Sends one `family` request with the version negotiated for this broker and resolves to the
   * family's response. A family that loads on demand is imported first. Any other family builds and
   * frames its request synchronously, without a promise hop, and a synchronous throw still rejects.
   */
  send<Options, Response>(
    family: RequestFamily<Options, Response> | LazyRequestFamily<Options, Response>,
    options: NoInfer<Options>,
    sendOptions?: BrokerSendOptions,
  ): Promise<Response> {
    if ('load' in family) {
      return family.load().then((loaded) => this.send(loaded, options, sendOptions));
    }

    try {
      const response = this.#sendOnce(family, options, sendOptions);
      if (family.retryOptions === undefined) return response;

      return response.catch((error: unknown) => {
        const retryOptions = family.retryOptions?.(error, options);
        if (retryOptions === undefined) throw error;
        return this.#sendOnce(family, retryOptions, sendOptions);
      });
    } catch (e) {
      // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- forward the failure as-is
      return Promise.reject(e);
    }
  }

  #sendOnce<Options, Response>(
    family: RequestFamily<Options, Response>,
    callerOptions: Options,
    sendOptions?: BrokerSendOptions,
  ): Promise<Response> {
    const options = family.prepareOptions === undefined ? callerOptions : family.prepareOptions(callerOptions);
    let protocol = this.lookupRequest(family)(options);

    if (family.preferVersion !== undefined) {
      const negotiatedVersion = protocol.request.apiVersion;
      const advertised = this.versions?.[family.apiKey];
      if (advertised === undefined) {
        throw new KafkaInvariantViolation(`no advertised ${family.apiName} versions after negotiating one`);
      }
      const version = family.preferVersion(options, negotiatedVersion, advertised);
      if (version !== negotiatedVersion) protocol = family.protocol({ version })(options);
    }

    if (family.parseResponse !== undefined) protocol = withParseResponse(protocol, family, options);

    const response = this.#sendRequest<Response>(protocol, sendOptions);
    // Only a request that may expect no response (Produce, with `acks: 0`) resolves without one; its
    // family's response type includes `undefined`. Every other response is checked here once.
    if (protocol.request.expectResponse !== undefined) return response as Promise<Response>;
    return response.then(requireResponse);
  }

  #sendRequest<T>(protocolResult: ProtocolResult, sendOptions?: BrokerSendOptions): Promise<T | undefined> {
    const typed = asTypedSend<T>(protocolResult);
    if (sendOptions?.requestTimeout != null) {
      typed.requestTimeoutOverride = sendOptions.requestTimeout;
    }
    return this.connectionPool.send<T>(typed).catch(async (e: unknown) => {
      if (e instanceof KafkaConnectionClosedError) {
        await this.disconnect();
      }
      throw e;
    });
  }
}

/** Parses the response with the family's `parseResponse` hook, which may call the version's own `parse`. */
function withParseResponse<Options, Response>(
  protocol: ProtocolResult,
  family: RequestFamily<Options, Response>,
  options: Options,
): ProtocolResult {
  const { response } = protocol;
  return {
    ...protocol,
    response: {
      decode: (rawData: Buffer) => response.decode(rawData),
      parse: (body: unknown) => family.parseResponse?.(body, options, (versionBody) => response.parse(versionBody)),
    },
  };
}

function requireResponse<Response>(response: Response | undefined): Response {
  if (response === undefined) {
    throw new KafkaInvariantViolation('Broker request unexpectedly returned no response');
  }
  return response;
}

export type { ProtocolFactory };
