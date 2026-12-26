// Health: the checks of the health read as tiles, the failing ones first, the
// held calls that were refused, and the feed that the page follows.

import type { ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';
import { CircleCheck, CircleX } from 'lucide-react';

import { Hint } from '@/components/ui/hint';
import { FeedPanel } from '@/components/views/feed-panel';
import { ReadPart } from '@/components/views/read-states';
import { RefusedHeldCallsTile } from '@/components/views/refused-held-calls';
import { SNAPSHOT_REFRESH_MS } from '@/lib/refresh-timers';
import { cn } from '@/lib/utils';
import { getHealth } from '@/services/api';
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
  APP_DATABASE_RELAYS: {
    title: 'App databases',
    meaning: 'Each relay that listens has its LISTEN. Without it the relay looks for held calls about every 5 seconds; while an app database does not answer, its held calls wait.',
  },
};

function Tile({ check }: { check: HealthCheck }): ReactNode {
  const { title, meaning } = CHECK_WORDS[check.name];
  const isFailing = check.status === 'FAILING';
  const Icon = isFailing ? CircleX : CircleCheck;
  return (
    <li
      className={cn('content-surface flex min-w-0 flex-col gap-1.5 rounded-xl border p-3.5', isFailing ? 'border-error' : 'border-hairline')}
      aria-label={`${title}: ${check.status.toLowerCase()}`}
    >
      <Hint text={meaning}>
        <h2 className="flex items-center gap-2 text-sm font-semibold">
          <Icon className="size-4 shrink-0" style={{ color: isFailing ? 'var(--error)' : 'var(--success)' }} role="img" aria-label={check.status.toLowerCase()} />
          {title}
        </h2>
      </Hint>
      <p className={cn('text-xs break-words', !isFailing && 'text-muted-foreground')}>{check.detail}</p>
    </li>
  );
}

export function HealthView(): ReactNode {
  const query = useQuery({
    queryKey: ['health'],
    queryFn: getHealth,
    refetchInterval: SNAPSHOT_REFRESH_MS,
  });
  const checks = [...(query.data?.checks ?? [])].sort((a, b) => Number(b.status === 'FAILING') - Number(a.status === 'FAILING'));
  const failing = checks.filter(check => check.status === 'FAILING').length;
  return (
    <div className="flex flex-col gap-6">
      <div className="flex flex-col gap-3">
        <h1 className="flex items-baseline gap-3 text-lg font-semibold">
          Health
          {failing > 0 && <span className="text-sm text-error">{failing} failing</span>}
        </h1>
        <ReadPart query={query}>
          {health => (
            <>
              <ul className="grid grid-cols-[repeat(auto-fill,minmax(min(100%,15rem),1fr))] gap-3" aria-label="Health checks">
                {checks.map(check => (
                  <Tile key={check.name} check={check} />
                ))}
              </ul>
              <RefusedHeldCallsTile refused={health.refused_held_calls} />
            </>
          )}
        </ReadPart>
      </div>
      <FeedPanel />
    </div>
  );
}
