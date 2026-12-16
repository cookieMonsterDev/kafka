import { describe, expect, it } from 'vitest';
import { KafkaNonRetriableError } from '../../errors';
import { API_KEYS } from './api-keys';
import { applyApiVersionCaps, normalizeApiVersionCaps, type ApiVersionCaps } from './api-version-caps';
import type { BrokerVersions } from './index';

describe('protocol/requests/api-version-caps', () => {
  describe('normalizeApiVersionCaps', () => {
    it('returns undefined when omitted, empty, or containing only undefined values', () => {
      expect(normalizeApiVersionCaps(undefined)).toBeUndefined();
      expect(normalizeApiVersionCaps({})).toBeUndefined();
      expect(normalizeApiVersionCaps({ Fetch: undefined, Produce: undefined })).toBeUndefined();
    });

    it('accepts Kafka API names, FindCoordinator, and numeric api keys', () => {
      const caps = normalizeApiVersionCaps({
        Fetch: 12,
        Produce: 9,
        FindCoordinator: 3,
        [API_KEYS.Metadata]: 9,
      });

      expect(caps).toEqual({
        [API_KEYS.Fetch]: 12,
        [API_KEYS.Produce]: 9,
        [API_KEYS.GroupCoordinator]: 3,
        [API_KEYS.Metadata]: 9,
      });
      expect(Object.isFrozen(caps)).toBe(true);
    });

    it('accepts GroupCoordinator as an alias for FindCoordinator (api key 10)', () => {
      expect(normalizeApiVersionCaps({ GroupCoordinator: 3 })).toEqual({
        [API_KEYS.GroupCoordinator]: 3,
      });
    });

    it('accepts caps at the client minimum or above the client maximum', () => {
      expect(normalizeApiVersionCaps({ Produce: 0, OffsetFetch: 1, Fetch: 99 })).toEqual({
        [API_KEYS.Produce]: 0,
        [API_KEYS.OffsetFetch]: 1,
        [API_KEYS.Fetch]: 99,
      });
    });

    it('accepts null-prototype objects', () => {
      const input = Object.assign(Object.create(null) as Record<string, number>, { Fetch: 12 });
      expect(normalizeApiVersionCaps(input)).toEqual({ [API_KEYS.Fetch]: 12 });
    });

    it.each([null, 'Fetch', 12, [], new Map([['Fetch', 12]]), Buffer.from('x')])(
      'rejects non-plain value %p',
      (invalid) => {
        expect(() => normalizeApiVersionCaps(invalid as unknown as ApiVersionCaps)).toThrow(KafkaNonRetriableError);
      },
    );

    it.each(['NotAnApi', 'Vote', 'StreamsGroupHeartbeat', '52', '999', '01', '-1', '1.0', ' 0 '])(
      'rejects unknown or unimplemented API key %p',
      (rawKey) => {
        expect(() => normalizeApiVersionCaps({ [rawKey]: 0 })).toThrow(KafkaNonRetriableError);
        expect(() => normalizeApiVersionCaps({ [rawKey]: 0 })).toThrow(`Unknown or unsupported Kafka API "${rawKey}"`);
      },
    );

    it('rejects duplicate caps that resolve to the same api key', () => {
      expect(() => normalizeApiVersionCaps({ Produce: 9, 0: 9 })).toThrow('Duplicate apiVersions cap for Produce (0)');
      expect(() => normalizeApiVersionCaps({ FindCoordinator: 3, GroupCoordinator: 4 })).toThrow(
        'Duplicate apiVersions cap for FindCoordinator (10)',
      );
    });

    it.each([-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, Number.MAX_SAFE_INTEGER + 1, '12', null, true])(
      'rejects invalid cap value %p',
      (rawCap) => {
        expect(() => normalizeApiVersionCaps({ Fetch: rawCap as unknown as number })).toThrow(KafkaNonRetriableError);
        expect(() => normalizeApiVersionCaps({ Fetch: rawCap as unknown as number })).toThrow(
          'Invalid apiVersions cap for Fetch (1): expected a non-negative integer',
        );
      },
    );

    it.each([
      ['OffsetFetch', API_KEYS.OffsetFetch, 0, 1],
      ['WriteTxnMarkers', API_KEYS.WriteTxnMarkers, 0, 1],
      ['ShareGroupHeartbeat', API_KEYS.ShareGroupHeartbeat, 0, 1],
      ['ShareGroupDescribe', API_KEYS.ShareGroupDescribe, 0, 1],
      ['ShareFetch', API_KEYS.ShareFetch, 0, 1],
      ['ShareAcknowledge', API_KEYS.ShareAcknowledge, 0, 1],
    ] as const)('rejects %s cap %d below the lowest version this client supports (%d)', (name, apiKey, cap, min) => {
      expect(() => normalizeApiVersionCaps({ [name]: cap })).toThrow(KafkaNonRetriableError);
      expect(() => normalizeApiVersionCaps({ [name]: cap })).toThrow(
        `Invalid apiVersions cap for ${name} (${apiKey}): ${cap} is below the lowest version this client supports (${min})`,
      );
    });
  });

  describe('applyApiVersionCaps', () => {
    it('returns the original versions reference when no caps are provided', () => {
      const versions: BrokerVersions = { [API_KEYS.Produce]: { minVersion: 0, maxVersion: 13 } };
      expect(applyApiVersionCaps(versions, undefined)).toBe(versions);
    });

    it('caps maxVersion without raising it above brokerMax or modifying uncapped APIs', () => {
      const advertised: BrokerVersions = {
        [API_KEYS.Produce]: { minVersion: 0, maxVersion: 13 },
        [API_KEYS.Fetch]: { minVersion: 4, maxVersion: 12 },
        [API_KEYS.Metadata]: { maxVersion: 12 },
      };
      const caps = normalizeApiVersionCaps({ Produce: 9, Fetch: 18 });

      expect(applyApiVersionCaps(advertised, caps)).toEqual({
        [API_KEYS.Produce]: { minVersion: 0, maxVersion: 9 },
        [API_KEYS.Fetch]: { minVersion: 4, maxVersion: 12 },
        [API_KEYS.Metadata]: { maxVersion: 12 },
      });
    });

    it('omits an API when the cap falls below the broker advertised minVersion', () => {
      const advertised: BrokerVersions = {
        [API_KEYS.Produce]: { minVersion: 3, maxVersion: 12 },
        [API_KEYS.Metadata]: { minVersion: 0, maxVersion: 12 },
      };
      const caps = normalizeApiVersionCaps({ Produce: 2 });

      expect(applyApiVersionCaps(advertised, caps)).toEqual({
        [API_KEYS.Metadata]: { minVersion: 0, maxVersion: 12 },
      });
    });
  });
});
