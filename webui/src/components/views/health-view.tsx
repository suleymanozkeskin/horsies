// Health: the eight checks of the health read, each as one tile. A tile is a
// dot (passing or failing), the name of the check, and what the check saw.
// A failing check shows its words at once; a passing one shows them on hover.

import type { ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';

import { Hint } from '@/components/ui/hint';
import { PageHeader } from '@/components/ui/page-header';
import { ErrorState } from '@/components/views/error-state';
import { errorText, Key, type KeyItem } from '@/components/views/shared';
import { getHealth } from '@/services/api';
import { SNAPSHOT_REFRESH_MS } from '@/lib/refresh-timers';
import type { HealthCheck, HealthCheckName } from '@/types/api';

/** What each check looks at, in a short line. */
export const CHECK_WORDS: Record<HealthCheckName, { title: string; meaning: string }> = {
  SCHEMA: { title: 'Schema', meaning: 'The stored migrations are exactly the chain of this build.' },
  FUTURE_ID_RANGES: {
    title: 'Future id ranges',
    meaning: 'Each retention class has the ranges ahead that new runs need.',
  },
  FEED_READER_LAG: {
    title: 'Feed readers',
    meaning: 'No feed reader has used most of its allowed lag.',
  },
  TASK_BODY_MISSING: {
    title: 'Task bodies',
    meaning: 'No live worker released a task for lack of a body.',
  },
  FEED_SEQUENCER_LAG: {
    title: 'Feed sequencer',
    meaning: 'Pending feed groups are moved: some sequencer runs.',
  },
  PINNED_RANGES: {
    title: 'Pinned ranges',
    meaning: 'Few id ranges are kept open past their class period by an open run.',
  },
  ENDING_RUNS: {
    title: 'Ending runs',
    meaning: 'No run stays in its ending state or past its end window for long.',
  },
  UNSERVED_ROUTES: {
    title: 'Unserved routes',
    meaning: 'A live worker serves each queue and execution mode with due work.',
  },
};

export const HEALTH_KEY: KeyItem[] = [
  { label: 'passing', color: 'var(--success)', hint: 'The check found nothing to act on.' },
  { label: 'failing', color: 'var(--error)', hint: 'The check found a fact that needs an operator.' },
];

function Tile({ check }: { check: HealthCheck }): ReactNode {
  const words = CHECK_WORDS[check.name];
  const failing = check.status === 'FAILING';
  return (
    <li
      className="content-surface flex min-w-0 flex-col gap-1 rounded-xl p-3"
      aria-label={`${words.title}: ${check.status.toLowerCase()}`}
    >
      <div className="flex items-center gap-2">
        <Hint text={failing ? 'This check is failing.' : 'This check is passing.'}>
          <span
            role="img"
            aria-label={check.status.toLowerCase()}
            className="inline-block size-3 rounded-full"
            style={{ background: failing ? 'var(--error)' : 'var(--success)' }}
          />
        </Hint>
        <Hint text={words.meaning}>
          <h2 className="text-sm font-semibold">{words.title}</h2>
        </Hint>
      </div>
      {failing ? (
        <p className="text-xs break-words">{check.detail}</p>
      ) : (
        <Hint text={check.detail}>
          <p className="truncate text-xs text-muted-foreground">{check.detail}</p>
        </Hint>
      )}
    </li>
  );
}

export function HealthView(): ReactNode {
  const query = useQuery({
    queryKey: ['health'],
    queryFn: getHealth,
    refetchInterval: SNAPSHOT_REFRESH_MS,
  });
  if (query.error !== null) {
    return <ErrorState message={errorText(query.error)} onRetry={() => void query.refetch()} />;
  }
  const checks = query.data?.checks ?? [];
  const failing = checks.filter(check => check.status === 'FAILING').length;
  return (
    <div className="flex flex-col gap-4">
      <PageHeader title="Health">
        {query.data === undefined ? 'reading…' : failing === 0 ? 'all checks pass' : `${failing} failing`}
      </PageHeader>
      <Key items={HEALTH_KEY} />
      {query.data === undefined && <p className="p-4 text-sm text-muted-foreground">Loading…</p>}
      <ul className="grid grid-cols-[repeat(auto-fit,minmax(min(100%,16rem),1fr))] gap-3">
        {checks.map(check => (
          <Tile key={check.name} check={check} />
        ))}
      </ul>
    </div>
  );
}
