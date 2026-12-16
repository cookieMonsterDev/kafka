import { KafkaNonRetriableError } from '../../errors';
import { apiKeyName } from './api-keys';
import type { BrokerApiVersion, BrokerVersions } from './index';
import { KAFKA_APIS, type KafkaApi } from './kafka-apis';

/**
 * Name of a Kafka API this client implements. Includes `FindCoordinator` (the protocol name for
 * api key 10) alongside `GroupCoordinator`.
 */
export type KafkaApiName = keyof typeof KAFKA_APIS | 'FindCoordinator';

/**
 * Per-API maximum version caps for `KafkaConfig.apiVersions`. Keys may be Kafka API names
 * (such as `'Fetch'`, `'Produce'`, `'FindCoordinator'`) or numeric api keys (such as `0`, `1`, `10`).
 */
export type ApiVersionCaps = Readonly<Partial<Record<KafkaApiName, number>> & Partial<Record<number, number>>>;

/** Validated per-apiKey maximum version caps, keyed by numeric Kafka api key. */
export type NormalizedApiVersionCaps = Readonly<Record<number, number>>;

const IMPLEMENTED_APIS_BY_NAME: ReadonlyMap<string, KafkaApi> = new Map([
  ...Object.entries(KAFKA_APIS),
  ['FindCoordinator', KAFKA_APIS.GroupCoordinator],
]);

const IMPLEMENTED_APIS_BY_KEY: ReadonlyMap<number, KafkaApi> = new Map(
  Object.values(KAFKA_APIS).map((api) => [api.apiKey, api]),
);

const CANONICAL_NON_NEGATIVE_INTEGER = /^(0|[1-9]\d*)$/;

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null) return false;
  const proto: unknown = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function resolveImplementedApi(rawKey: string): KafkaApi | undefined {
  const byName = IMPLEMENTED_APIS_BY_NAME.get(rawKey);
  if (byName !== undefined) return byName;
  if (CANONICAL_NON_NEGATIVE_INTEGER.test(rawKey)) {
    return IMPLEMENTED_APIS_BY_KEY.get(Number(rawKey));
  }
  return undefined;
}

/**
 * Validates and normalizes `KafkaConfig.apiVersions` once at client construction. Keys may be any
 * implemented Kafka API name (including `FindCoordinator` for api key 10) or its numeric api key.
 * Rejects unknown/unimplemented APIs, duplicate entries targeting the same API, non-integer or
 * negative caps, and caps below the lowest version this client implements for that API.
 */
export function normalizeApiVersionCaps(apiVersions: ApiVersionCaps | undefined): NormalizedApiVersionCaps | undefined {
  if (apiVersions === undefined) return undefined;

  if (!isPlainRecord(apiVersions)) {
    throw new KafkaNonRetriableError(
      'Invalid apiVersions: expected an object mapping Kafka API names or api keys to non-negative integers',
    );
  }

  const caps: Record<number, number> = {};
  let hasEntries = false;

  for (const [rawKey, rawCap] of Object.entries(apiVersions)) {
    if (rawCap === undefined) continue;

    const api = resolveImplementedApi(rawKey);
    if (api === undefined) {
      throw new KafkaNonRetriableError(`Unknown or unsupported Kafka API "${rawKey}" in apiVersions`);
    }

    const displayName = apiKeyName(api.apiKey) ?? api.apiName;

    if (caps[api.apiKey] !== undefined) {
      throw new KafkaNonRetriableError(`Duplicate apiVersions cap for ${displayName} (${api.apiKey})`);
    }

    if (typeof rawCap !== 'number' || !Number.isSafeInteger(rawCap) || rawCap < 0) {
      throw new KafkaNonRetriableError(
        `Invalid apiVersions cap for ${displayName} (${api.apiKey}): expected a non-negative integer, received ${String(rawCap)}`,
      );
    }

    if (rawCap < api.minImplementedVersion) {
      throw new KafkaNonRetriableError(
        `Invalid apiVersions cap for ${displayName} (${api.apiKey}): ${rawCap} is below the lowest version this client supports (${api.minImplementedVersion})`,
      );
    }

    caps[api.apiKey] = rawCap;
    hasEntries = true;
  }

  return hasEntries ? Object.freeze(caps) : undefined;
}

/**
 * Applies validated per-API caps to a broker's advertised version ranges. When a cap falls below
 * the broker's advertised `minVersion`, the API has no usable version and is omitted so broker
 * capability checks report `false`. `lookup()` receives the raw advertised versions alongside the
 * caps so `KafkaServerDoesNotSupportApiKey` still reports the real broker range and cap.
 */
export function applyApiVersionCaps(
  brokerVersions: BrokerVersions,
  apiVersionCaps?: NormalizedApiVersionCaps,
): BrokerVersions {
  if (apiVersionCaps === undefined) return brokerVersions;

  const effective: Record<number, BrokerApiVersion> = {};
  for (const [key, range] of Object.entries(brokerVersions)) {
    if (range === undefined) continue;
    const apiKey = Number(key);
    const cap = apiVersionCaps[apiKey];
    if (cap === undefined) {
      effective[apiKey] = range;
      continue;
    }
    const minVersion = range.minVersion ?? 0;
    if (cap < minVersion) {
      continue;
    }
    effective[apiKey] = {
      ...(range.minVersion === undefined ? {} : { minVersion: range.minVersion }),
      maxVersion: Math.min(range.maxVersion, cap),
    };
  }
  return effective;
}
