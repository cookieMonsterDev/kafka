import { useState } from 'react';
import { ArrowLeftRight, Gauge, ShieldCheck } from 'lucide-react';
import { createLazyRoute } from '@tanstack/react-router';
import { PageLayout } from '../components/layout/page';
import { AclTable } from '../components/settings/acl-table';
import { QuotaTable } from '../components/settings/quota-table';
import { TransactionTable } from '../components/settings/transaction-table';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../components/ui/tabs';

export const Route = createLazyRoute('/settings')({
  component: SettingsPage,
});

type Tab = 'acls' | 'quotas' | 'transactions';

const TAB_LABEL: Record<Tab, string> = { acls: 'ACLs', quotas: 'Quotas', transactions: 'Transactions' };
const TAB_ICON: Record<Tab, typeof ShieldCheck> = { acls: ShieldCheck, quotas: Gauge, transactions: ArrowLeftRight };

/** Read-only cluster inspection: ACLs, client quotas, and in-flight transactions — nothing here mutates anything, so it's exposed the same way whether or not `--read-only` is set. */
function SettingsPage() {
  const [tab, setTab] = useState<Tab>('acls');
  const Icon = TAB_ICON[tab];

  const toolbar = (
    <TabsList aria-label="Settings section">
      {(Object.keys(TAB_LABEL) as Tab[]).map((value) => (
        <TabsTrigger key={value} value={value}>
          {TAB_LABEL[value]}
        </TabsTrigger>
      ))}
    </TabsList>
  );

  return (
    <Tabs value={tab} onValueChange={(value) => setTab(value as Tab)} className="flex min-h-0 min-w-0 flex-1 flex-col">
      <PageLayout toolbar={toolbar}>
        <TabsContent value={tab}>
          <section aria-label={TAB_LABEL[tab]} className="flex flex-col gap-4">
            <h2 className="flex items-center gap-2 text-sm font-semibold text-muted-foreground">
              <Icon className="size-4" aria-hidden="true" />
              {TAB_LABEL[tab]}
            </h2>
            {tab === 'acls' && <AclTable />}
            {tab === 'quotas' && <QuotaTable />}
            {tab === 'transactions' && <TransactionTable />}
          </section>
        </TabsContent>
      </PageLayout>
    </Tabs>
  );
}
