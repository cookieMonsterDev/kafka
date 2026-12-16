import { describe, expect, it } from 'vitest';
import { API_KEYS } from '../protocol/requests/api-keys';
import { applyApiVersionCaps, normalizeApiVersionCaps, type BrokerVersions } from '../protocol/requests/index';
import {
  supportsAclPatternType,
  supportsBatchedFindCoordinator,
  supportsBatchedOffsetFetch,
  supportsClientTelemetry,
  supportsDescribeClusterControllers,
  supportsHeaders,
  supportsMisroutedConnectionCheck,
  supportsRecordBatch,
  supportsTransactions,
  supportsTransactionV2,
  supportsTxnOffsetCommitTopicIds,
  supportsZstd,
} from './capabilities';

describe('broker/capabilities', () => {
  it('supportsRecordBatch when Produce maxVersion is at least 3', () => {
    expect(supportsRecordBatch({ [API_KEYS.Produce]: { maxVersion: 2 } })).toBe(false);
    expect(supportsRecordBatch({ [API_KEYS.Produce]: { maxVersion: 3 } })).toBe(true);
    expect(supportsRecordBatch({})).toBe(false);
  });

  it('treats headers as the same capability as RecordBatch', () => {
    const versions: BrokerVersions = { [API_KEYS.Produce]: { maxVersion: 3 } };
    expect(supportsHeaders(versions)).toBe(supportsRecordBatch(versions));
  });

  it('supportsTransactions when InitProducerId is advertised', () => {
    expect(supportsTransactions({})).toBe(false);
    expect(supportsTransactions({ [API_KEYS.InitProducerId]: { minVersion: 0, maxVersion: 0 } })).toBe(true);
  });

  it('supportsZstd when Produce maxVersion is at least 7', () => {
    expect(supportsZstd({ [API_KEYS.Produce]: { maxVersion: 6 } })).toBe(false);
    expect(supportsZstd({ [API_KEYS.Produce]: { maxVersion: 7 } })).toBe(true);
  });

  it('supportsAclPatternType when DescribeAcls maxVersion is at least 1', () => {
    expect(supportsAclPatternType({ [API_KEYS.DescribeAcls]: { maxVersion: 0 } })).toBe(false);
    expect(supportsAclPatternType({ [API_KEYS.DescribeAcls]: { maxVersion: 1 } })).toBe(true);
    expect(supportsAclPatternType({})).toBe(false);
  });

  it('supportsTransactionV2 once transaction.version is finalized at 2 or higher', () => {
    expect(supportsTransactionV2({ 'transaction.version': 1 })).toBe(false);
    expect(supportsTransactionV2({ 'transaction.version': 2 })).toBe(true);
    expect(supportsTransactionV2({ 'metadata.version': 27 })).toBe(false);
    expect(supportsTransactionV2({})).toBe(false);
  });

  it('supportsDescribeClusterControllers when DescribeCluster maxVersion is at least 1', () => {
    expect(supportsDescribeClusterControllers({ [API_KEYS.DescribeCluster]: { maxVersion: 0 } })).toBe(false);
    expect(supportsDescribeClusterControllers({ [API_KEYS.DescribeCluster]: { maxVersion: 1 } })).toBe(true);
    expect(supportsDescribeClusterControllers({ [API_KEYS.DescribeCluster]: { maxVersion: 2 } })).toBe(true);
    expect(supportsDescribeClusterControllers({})).toBe(false);
  });

  it('supportsClientTelemetry when GetTelemetrySubscriptions is advertised', () => {
    expect(supportsClientTelemetry({ [API_KEYS.GetTelemetrySubscriptions]: { maxVersion: 0 } })).toBe(true);
    expect(supportsClientTelemetry({})).toBe(false);
  });

  it('supportsMisroutedConnectionCheck when ApiVersions maxVersion is at least 5', () => {
    expect(supportsMisroutedConnectionCheck({ [API_KEYS.ApiVersions]: { maxVersion: 4 } })).toBe(false);
    expect(supportsMisroutedConnectionCheck({ [API_KEYS.ApiVersions]: { maxVersion: 5 } })).toBe(true);
    expect(supportsMisroutedConnectionCheck({})).toBe(false);
  });

  it('supportsTxnOffsetCommitTopicIds when TxnOffsetCommit maxVersion is at least 6', () => {
    expect(supportsTxnOffsetCommitTopicIds({})).toBe(false);
    expect(supportsTxnOffsetCommitTopicIds({ [API_KEYS.TxnOffsetCommit]: { maxVersion: 5 } })).toBe(false);
    expect(supportsTxnOffsetCommitTopicIds({ [API_KEYS.TxnOffsetCommit]: { maxVersion: 6 } })).toBe(true);
  });

  it('downgrades capabilities when apiVersionCaps lower the effective maxVersion', () => {
    const advertised: BrokerVersions = {
      [API_KEYS.Produce]: { minVersion: 0, maxVersion: 13 },
      [API_KEYS.GroupCoordinator]: { minVersion: 0, maxVersion: 5 },
      [API_KEYS.OffsetFetch]: { minVersion: 1, maxVersion: 10 },
    };
    const capped = applyApiVersionCaps(
      advertised,
      normalizeApiVersionCaps({ Produce: 6, FindCoordinator: 3, OffsetFetch: 7 }),
    );

    expect(supportsRecordBatch(capped)).toBe(true);
    expect(supportsZstd(capped)).toBe(false);
    expect(supportsBatchedFindCoordinator(capped)).toBe(false);
    expect(supportsBatchedOffsetFetch(capped)).toBe(false);
  });
});
