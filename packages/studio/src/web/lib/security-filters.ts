import type { AclEntryView, QuotaEntryView, TransactionListEntry } from '../../shared/contracts/security';

/**
 * The items where every whitespace-separated term of `query` appears, case-insensitively, in at
 * least one of the item's `fields`. A blank query returns `items` unchanged.
 */
function filterByQuery<T>(items: readonly T[], query: string, fields: (item: T) => readonly string[]): readonly T[] {
  const terms = query.trim().toLowerCase().split(/\s+/).filter(Boolean);
  if (terms.length === 0) return items;
  return items.filter((item) => {
    const values = fields(item).map((field) => field.toLowerCase());
    return terms.every((term) => values.some((value) => value.includes(term)));
  });
}

/** The entity a quota applies to, as `type=name` pairs; an empty entity is the cluster-wide default. */
export function quotaEntityLabel(entry: QuotaEntryView): string {
  if (entry.entity.length === 0) return '(cluster default)';
  return entry.entity.map((component) => `${component.entityType}=${component.entityName ?? '(default)'}`).join(', ');
}

export function filterAcls(acls: readonly AclEntryView[], query: string): readonly AclEntryView[] {
  return filterByQuery(acls, query, (acl) => [
    acl.resourceType,
    acl.resourceName,
    acl.resourcePatternType,
    acl.principal,
    acl.host,
    acl.operation,
    acl.permissionType,
  ]);
}

/** Matches the entity label and quota keys; the numeric values are left out. */
export function filterQuotas(quotas: readonly QuotaEntryView[], query: string): readonly QuotaEntryView[] {
  return filterByQuery(quotas, query, (entry) => [quotaEntityLabel(entry), ...entry.values.map((value) => value.key)]);
}

export function filterTransactions(
  transactions: readonly TransactionListEntry[],
  query: string,
): readonly TransactionListEntry[] {
  return filterByQuery(transactions, query, (transaction) => [
    transaction.transactionalId,
    transaction.producerId,
    transaction.transactionState,
  ]);
}
