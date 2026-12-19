import { useState, type ComponentType } from 'react';
import { createLazyRoute } from '@tanstack/react-router';
import { PageLayout } from '../components/layout/page';
import { AclTable } from '../components/security/acl-table';
import { QuotaTable } from '../components/security/quota-table';
import type { SecurityTableProps } from '../components/security/table-shell';
import { TransactionTable } from '../components/security/transaction-table';
import { Input } from '../components/ui/input';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../components/ui/tabs';

export const Route = createLazyRoute('/security')({
  component: SecurityPage,
});

type Tab = 'acls' | 'quotas' | 'transactions';

const TAB_LABEL: Record<Tab, string> = { acls: 'ACLs', quotas: 'Quotas', transactions: 'Transactions' };
const TAB_FILTER_NOUN: Record<Tab, string> = { acls: 'ACLs', quotas: 'quotas', transactions: 'transactions' };
const TAB_TABLE: Record<Tab, ComponentType<SecurityTableProps>> = {
  acls: AclTable,
  quotas: QuotaTable,
  transactions: TransactionTable,
};

/** Read-only cluster inspection: ACLs, client quotas, and in-flight transactions — nothing here mutates anything, so it's exposed the same way whether or not `--read-only` is set. */
function SecurityPage() {
  const [tab, setTab] = useState<Tab>('acls');
  const [search, setSearch] = useState('');
  const Table = TAB_TABLE[tab];

  const toolbar = (
    <>
      <TabsList aria-label="Security and quotas section">
        {(Object.keys(TAB_LABEL) as Tab[]).map((value) => (
          <TabsTrigger key={value} value={value}>
            {TAB_LABEL[value]}
          </TabsTrigger>
        ))}
      </TabsList>
      <label className="flex min-w-0 flex-1 basis-full items-center sm:basis-auto sm:max-w-xs">
        <span className="sr-only">Filter {TAB_FILTER_NOUN[tab]}</span>
        <Input
          type="search"
          placeholder={`Filter ${TAB_FILTER_NOUN[tab]}…`}
          value={search}
          onChange={(event) => setSearch(event.target.value)}
        />
      </label>
    </>
  );

  return (
    <Tabs value={tab} onValueChange={(value) => setTab(value as Tab)} className="flex min-h-0 min-w-0 flex-1 flex-col">
      <PageLayout toolbar={toolbar}>
        <TabsContent value={tab}>
          <section aria-label={TAB_LABEL[tab]} className="flex flex-col gap-4">
            <Table search={search} onClearSearch={() => setSearch('')} />
          </section>
        </TabsContent>
      </PageLayout>
    </Tabs>
  );
}
