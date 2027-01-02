// The feed: the events that this page received since it was opened, one row for
// each kind, over time.

import type { ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';

import { Hint } from '@/components/ui/hint';
import { useNow } from '@/hooks/use-now';
import { FEED_EVENTS_KEY, type FollowedFeed } from '@/hooks/use-feed-stream';
import { clockSecondTextFrom } from '@/lib/clock-text';
import { countsByKind, KEPT_EVENTS, type KindCounts } from '@/lib/feed-events';
import { formatAxisTick } from '@/lib/format-duration';
import { timeTicks } from '@/lib/run-timeline';
import { cn } from '@/lib/utils';
import type { FeedEventKind } from '@/types/api';

const PARTS = 90;
const TICK_MS = 1_000;

const KIND_WORDS: Record<FeedEventKind, string> = {
  TASK_RUN_SENT: 'task sent',
  TASK_RUN_ENDED: 'task ended',
  ATTEMPT_SUPERSEDED: 'attempt retried',
  WORKFLOW_RUN_STARTED: 'workflow started',
  SIGNAL_RECEIVED: 'signal received',
  WAKE_UP_ENDED: 'turn ended',
  WORKFLOW_RUN_EVENT: 'workflow changed',
  CHILD_PROCESS_INCIDENT: 'child process died',
  SCHEDULE_FIRE_REFUSED: 'fire refused',
  HELD_CALL_REFUSED: 'held call refused',
  TASK_PLACEMENT_CHANGED: 'task placement changed',
};

const COLUMNS = 'grid grid-cols-[9rem_minmax(0,1fr)_4rem] items-end gap-x-4';

function KindRow({ counts: { kind, total, parts }, fromMs, untilMs }: { counts: KindCounts; fromMs: number; untilMs: number }): ReactNode {
  const most = Math.max(...parts);
  const partMs = (untilMs - fromMs) / parts.length;
  return (
    <li className={cn(COLUMNS, 'border-t border-hairline py-2 text-sm')}>
      <span>{KIND_WORDS[kind]}</span>
      <span className="flex h-7 items-end gap-0.5" role="img" aria-label={`${KIND_WORDS[kind]}: ${total} events`}>
        {parts.map((count, place) => (
          <Hint
            key={place}
            text={`from ${clockSecondTextFrom(fromMs, fromMs + place * partMs)}: ${count} ${KIND_WORDS[kind]}`}
            className="flex h-full min-w-0 flex-1 items-end hover:bg-surface-hover"
          >
            {count > 0 && <span className="block min-h-[3px] w-full bg-info" style={{ height: `${(count / most) * 100}%` }} aria-hidden />}
          </Hint>
        ))}
      </span>
      <span className="text-right font-mono tabular-nums">{total.toLocaleString('en-US')}</span>
    </li>
  );
}

function Rows({ feed }: { feed: FollowedFeed }): ReactNode {
  const nowMs = useNow(TICK_MS);
  const isFull = feed.events.length === KEPT_EVENTS;
  // The clock of the server can be behind the clock of the browser.
  const firstMs = feed.events[0]?.atMs ?? feed.sinceMs;
  const fromMs = isFull ? firstMs : Math.min(firstMs, feed.sinceMs);
  const untilMs = Math.max(nowMs, feed.events.at(-1)?.atMs ?? 0, fromMs + 1);
  const rows = countsByKind(feed.events, fromMs, untilMs, PARTS);
  return (
    <>
      <div className="flex flex-wrap items-baseline gap-x-3 text-xs text-muted-foreground">
        <h2 className="text-sm font-semibold text-foreground">Feed</h2>
        <Hint text="The events that this page received since you opened it.">
          {isFull ? `the newest ${KEPT_EVENTS.toLocaleString('en-US')} events` : `${feed.events.length.toLocaleString('en-US')} events`} since {clockSecondTextFrom(nowMs, fromMs)}
        </Hint>
        <span className="ml-auto">each row has its own height scale</span>
      </div>
      {rows.length === 0 ? (
        <p className="text-sm text-muted-foreground">no event yet</p>
      ) : (
        <div>
          <div className={cn(COLUMNS, 'h-5 font-mono text-10 text-muted-foreground')} aria-hidden>
            <span />
            <span className="relative h-full">
              {timeTicks({ startMs: fromMs, endMs: untilMs, cuts: [] }).map(({ sinceMs, pct }) => (
                <span key={sinceMs} className={cn('absolute bottom-1 whitespace-nowrap', pct > 1 && '-translate-x-1/2')} style={{ left: `${pct}%` }}>
                  {sinceMs === 0 ? '0' : formatAxisTick(sinceMs)}
                </span>
              ))}
            </span>
            <span />
          </div>
          <ul aria-label="Feed events by kind">
            {rows.map(counts => (
              <KindRow key={counts.kind} counts={counts} fromMs={fromMs} untilMs={untilMs} />
            ))}
          </ul>
        </div>
      )}
    </>
  );
}

export function FeedPanel(): ReactNode {
  // The stream of the page writes this answer; it is never asked for.
  const { data } = useQuery<FollowedFeed>({ queryKey: FEED_EVENTS_KEY, enabled: false });
  return (
    <section className="flex flex-col gap-2" aria-label="Feed">
      {data === undefined ? <p className="text-sm text-muted-foreground">the page does not follow the feed yet</p> : <Rows feed={data} />}
    </section>
  );
}
