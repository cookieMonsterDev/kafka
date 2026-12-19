import { describe, expect, it } from 'vitest';
import type { AclEntryView, QuotaEntryView, TransactionListEntry } from '../../shared/contracts/security';
import { filterAcls, filterQuotas, filterTransactions, quotaEntityLabel } from './security-filters';

const acl = (overrides: Partial<AclEntryView> = {}): AclEntryView => ({
  resourceType: 'TOPIC',
  resourceName: 'orders',
  resourcePatternType: 'LITERAL',
  principal: 'User:alice',
  host: '*',
  operation: 'READ',
  permissionType: 'ALLOW',
  ...overrides,
});

describe('quotaEntityLabel', () => {
  it('labels the cluster default, named entities, and per-type defaults', () => {
    expect(quotaEntityLabel({ entity: [], values: [] })).toBe('(cluster default)');
    expect(
      quotaEntityLabel({
        entity: [
          { entityType: 'user', entityName: 'alice' },
          { entityType: 'client-id', entityName: null },
        ],
        values: [],
      }),
    ).toBe('user=alice, client-id=(default)');
  });
});

describe('filterAcls', () => {
  it('filters on any column, including the permission, ignoring case', () => {
    const acls = [acl(), acl({ principal: 'User:bob', permissionType: 'DENY' })];
    expect(filterAcls(acls, 'deny').map((entry) => entry.principal)).toEqual(['User:bob']);
    expect(filterAcls(acls, 'ALICE').map((entry) => entry.principal)).toEqual(['User:alice']);
  });

  it('needs every term to match some column', () => {
    const acls = [acl(), acl({ principal: 'User:bob', permissionType: 'DENY' })];
    expect(filterAcls(acls, 'orders  read')).toHaveLength(2);
    expect(filterAcls(acls, 'bob allow')).toEqual([]);
  });

  it('returns the rows unchanged for a blank query', () => {
    const acls = [acl()];
    expect(filterAcls(acls, '   ')).toBe(acls);
  });
});

describe('filterQuotas', () => {
  it('filters on the entity label and quota keys, not values', () => {
    const quotas: QuotaEntryView[] = [
      { entity: [{ entityType: 'user', entityName: 'alice' }], values: [{ key: 'producer_byte_rate', value: 1024 }] },
      { entity: [], values: [{ key: 'request_percentage', value: 50 }] },
    ];
    expect(filterQuotas(quotas, 'alice')).toEqual([quotas[0]]);
    expect(filterQuotas(quotas, 'cluster default')).toEqual([quotas[1]]);
    expect(filterQuotas(quotas, 'request_percentage')).toEqual([quotas[1]]);
    expect(filterQuotas(quotas, '1024')).toEqual([]);
  });
});

describe('filterTransactions', () => {
  it('filters on transactional id, producer id, and state', () => {
    const transactions: TransactionListEntry[] = [
      { transactionalId: 'checkout-1', producerId: '4001', transactionState: 'Ongoing' },
      { transactionalId: 'billing-1', producerId: '4002', transactionState: 'CompleteCommit' },
    ];
    expect(filterTransactions(transactions, 'checkout')).toEqual([transactions[0]]);
    expect(filterTransactions(transactions, '4002')).toEqual([transactions[1]]);
    expect(filterTransactions(transactions, 'ongoing')).toEqual([transactions[0]]);
  });
});
