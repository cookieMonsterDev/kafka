import { RadioGroup } from 'radix-ui';
import { useState } from 'react';
import { ArrowLeftRight, Gauge, ShieldCheck } from 'lucide-react';
import { createLazyRoute } from '@tanstack/react-router';
import { PageLayout } from '../components/layout/page';
import { AclTable } from '../components/settings/acl-table';
import { QuotaTable } from '../components/settings/quota-table';
import { TransactionTable } from '../components/settings/transaction-table';
import { cn } from '../lib/utils';

export const Route = createLazyRoute('/settings')({
  component: SettingsPage,
});

type Tab = 'acls' | 'quotas' | 'transactions';

const TAB_LABEL: Record<Tab, string> = { acls: 'ACLs', quotas: 'Quotas', transactions: 'Transactions' };
const TAB_ICON: Record<Tab, typeof ShieldCheck> = { acls: ShieldCheck, quotas: Gauge, transactions: ArrowLeftRight };

function TabToggle({ tab, onChange }: { readonly tab: Tab; readonly onChange: (tab: Tab) => void }) {
  return (
    <RadioGroup.Root
      value={tab}
      onValueChange={(value) => onChange(value as Tab)}
      orientation="horizontal"
      aria-label="Settings section"
      className="flex flex-wrap gap-1 rounded-lg border border-border-strong p-1"
    >
      {(Object.keys(TAB_LABEL) as Tab[]).map((value) => (
        <RadioGroup.Item
          key={value}
          value={value}
          className={cn(
            'rounded-md px-3 py-1 text-sm transition-colors focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring',
            tab === value ? 'bg-accent font-medium text-foreground' : 'text-muted-foreground hover:text-foreground',
          )}
        >
          {TAB_LABEL[value]}
        </RadioGroup.Item>
      ))}
    </RadioGroup.Root>
  );
}

/** Read-only cluster inspection: ACLs, client quotas, and in-flight transactions — nothing here mutates anything, so it's exposed the same way whether or not `--read-only` is set. */
function SettingsPage() {
  const [tab, setTab] = useState<Tab>('acls');
  const Icon = TAB_ICON[tab];

  const toolbar = <TabToggle tab={tab} onChange={setTab} />;

  return (
    <PageLayout toolbar={toolbar}>
      <section aria-label={TAB_LABEL[tab]} className="flex flex-col gap-4">
        <h2 className="flex items-center gap-2 text-sm font-semibold text-muted-foreground">
          <Icon className="size-4" aria-hidden="true" />
          {TAB_LABEL[tab]}
        </h2>
        {tab === 'acls' && <AclTable />}
        {tab === 'quotas' && <QuotaTable />}
        {tab === 'transactions' && <TransactionTable />}
      </section>
    </PageLayout>
  );
}
