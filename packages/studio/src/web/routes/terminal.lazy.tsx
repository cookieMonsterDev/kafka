import { Terminal } from 'lucide-react';
import { createLazyRoute } from '@tanstack/react-router';
import { PageLayout } from '../components/layout/page';
import { useTerminal } from '../components/terminal/terminal-context';
import { Button } from '../components/ui/button';
import { EmptyState } from '../components/ui/empty-state';

export const Route = createLazyRoute('/terminal')({ component: TerminalPage });

function TerminalPage() {
  const { mode, mounted, open } = useTerminal();

  if (mode !== 'hidden') return null;

  return (
    <PageLayout>
      <EmptyState
        icon={Terminal}
        title={mounted ? 'Terminal is minimized' : 'Terminal session ended'}
        description={
          mounted
            ? 'Your Kafka shell session is still running in the background.'
            : 'Start a new Kafka command shell for the active profile.'
        }
        action={
          <Button type="button" onClick={() => open('expanded')}>
            {mounted ? 'Resume terminal' : 'Open terminal'}
          </Button>
        }
      />
    </PageLayout>
  );
}
