// The queues: what each one holds, what waits, how long the first one waits,
// and an alert when no worker takes its work.

import type { ReactNode } from 'react';

import { CircleX, X } from 'lucide-react';

import { Button } from '@/components/ui/button';
import { Hint } from '@/components/ui/hint';
import { CommandButton, Effect } from '@/components/views/command-button';
import { NoRows, ReadPart } from '@/components/views/read-states';
import { Chip, Key, markStyle, type KeyItem } from '@/components/views/shared';
import { useFleet } from '@/hooks/use-fleet';
import { useNow } from '@/hooks/use-now';
import type { CommandAccess } from '@/lib/command-access';
import { formatMilliseconds, formatTime } from '@/lib/format-duration';
import { queueLoads, WAITS, type Count, type CoverageGap, type QueueLoad, type Wait } from '@/lib/queue-load';
import { statusLabel } from '@/lib/status-utils';
import { cn } from '@/lib/utils';
import { wholeSeconds } from '@/lib/worker-health';
import { commandQueue } from '@/services/api';

const HELD: KeyItem = { label: 'held', color: 'var(--info)', hint: 'Tasks and turns that a worker claimed or runs.' };
const CAP: KeyItem = {
  label: 'cap of the queue',
  color: 'var(--info)',
  style: 'outline',
  hint: 'At most this many run at once, over all workers. The free part of the frame is the room that is left.',
};
export const WAIT_MARKS: Record<Wait, KeyItem> = {
  seat: {
    label: 'waits for a seat',
    color: 'var(--phase-enqueued-fill)',
    hint: 'Due work that the caps allow now. It starts when a worker has a free seat of its mode.',
  },
  cap: {
    label: 'waits for the cap',
    color: 'var(--phase-child-run)',
    style: 'hatched',
    hint: 'Due work behind a full cap of the queue or of the cluster. A free seat does not help: another run must end first.',
  },
  limit: { label: 'waits for a limit place', color: 'var(--warning)', hint: 'Work whose run limit has no free place for its key. The Limits page shows the line.' },
  later: {
    label: 'not claimable yet',
    color: 'var(--muted-foreground)',
    style: 'hatched',
    hint: 'Work that waits for its retry, for its start time or for its workflow run, and all due work of a paused queue.',
  },
};

/** A yellow dot means the same here and at a worker that drains: no new work is taken. */
const PAUSED: KeyItem = { label: 'paused', color: 'var(--warning)', shape: 'dot', hint: 'No worker claims from the queue. Its running work finishes.' };

/** The words of a count: `22 wait for the cap`. */
const WAIT_WORDS: Record<Wait, string> = { seat: 'wait for a seat', cap: 'wait for the cap', limit: 'wait for a limit place', later: 'not claimable yet' };

const COLUMNS = 'grid grid-cols-[minmax(6rem,8rem)_minmax(0,1fr)_4rem_minmax(4.5rem,auto)] items-center gap-x-3';

const countText = (count: Count): string => (count.kind === 'FAILED' ? '?' : `${count.capped ? '≥' : ''}${count.count.toLocaleString('en-US')}`);

const GAP_WORDS: Record<CoverageGap['why'], { label: string; hint: string }> = {
  unserved: { label: 'no worker', hint: 'Work is due, and no live worker serves this queue in this mode' },
  no_capacity: { label: 'no seat', hint: 'Work is due, and the workers of this queue have no seat of this mode' },
};

const sizeOf = (count: Count): number => (count.kind === 'READ' ? count.count : 0);

/** The width of the held part: a capped queue has the frame of its cap. */
const frameSize = ({ held, cap }: QueueLoad): number => (cap.kind === 'CAPPED' ? Math.max(cap.limit, cap.in_use) : sizeOf(held));

/** The length of the whole bar of a queue. */
const barSize = (queue: QueueLoad): number => frameSize(queue) + WAITS.reduce((sum, wait) => sum + sizeOf(queue.waits[wait]), 0);

function HeldPart({ queue, most }: { queue: QueueLoad; most: number }): ReactNode {
  const { cap, held } = queue;
  const frame = frameSize(queue);
  const filled = cap.kind === 'CAPPED' ? cap.in_use : sizeOf(held);
  return frame === 0 ? null : (
    <Hint
      text={cap.kind === 'CAPPED' ? `${filled.toLocaleString('en-US')} of ${cap.limit.toLocaleString('en-US')} held. ${HELD.hint} ${CAP.hint}` : `${countText(held)} held. ${HELD.hint}`}
      className={cn('block h-full min-w-1 shrink-0 overflow-hidden rounded-xs', cap.kind === 'CAPPED' && 'border-[1.5px] border-info')}
      style={{ width: `${(frame / most) * 100}%` }}
    >
      <span className="block h-full bg-info" style={{ width: `${(filled / frame) * 100}%` }} aria-hidden />
    </Hint>
  );
}

function QueueBar({ queue, most }: { queue: QueueLoad; most: number }): ReactNode {
  return (
    <span className="flex h-3.5 gap-0.5">
      <HeldPart queue={queue} most={most} />
      {WAITS.map(wait => {
        const count = sizeOf(queue.waits[wait]);
        return count === 0 ? null : (
          <Hint
            key={wait}
            text={`${countText(queue.waits[wait])} ${WAIT_WORDS[wait]}. ${WAIT_MARKS[wait].hint}`}
            className="block h-full min-w-0.5 rounded-xs"
            style={{ width: `${(count / most) * 100}%`, ...markStyle(WAIT_MARKS[wait]) }}
          />
        );
      })}
    </span>
  );
}

/** The numbers of the bar in words, each with the hint of its mark. */
function QueueCounts({ queue: { held, cap, waits } }: { queue: QueueLoad }): ReactNode {
  const isShown = (count: Count): boolean => count.kind === 'FAILED' || count.count > 0;
  const shown = WAITS.filter(wait => isShown(waits[wait]));
  const hasHeld = cap.kind !== 'NO_CAP' || isShown(held);
  return (
    <span className="flex flex-wrap gap-x-3.5">
      {hasHeld && (
        <Hint text={cap.kind === 'CAPPED' ? `${HELD.hint} ${CAP.hint}` : HELD.hint}>
          <b className="font-mono font-semibold tabular-nums">
            {cap.kind === 'CAPPED' ? `${cap.in_use.toLocaleString('en-US')} of ${cap.limit.toLocaleString('en-US')}` : countText(held)}
          </b>{' '}
          held
        </Hint>
      )}
      {shown.map(wait => (
        <Hint key={wait} text={WAIT_MARKS[wait].hint}>
          <b className="font-mono font-semibold tabular-nums">{countText(waits[wait])}</b> {WAIT_WORDS[wait]}
        </Hint>
      ))}
      {!hasHeld && shown.length === 0 && <span className="text-muted-foreground">empty</span>}
    </span>
  );
}

/** The queue whose workers the page lights, and how to choose another one. */
export interface QueueChoice {
  /** `null`: no queue is selected. */
  selected: string | null;
  select: (queue: string | null) => void;
}

/** The workers and the seats that serve a queue, or `null` before they are read. */
export type ServedBy = (queue: string) => { workers: number; seats: number } | null;

interface RowProps {
  access: CommandAccess;
  choice: QueueChoice;
  servedBy: ServedBy;
}

function ServedWords({ served }: { served: { workers: number; seats: number } }): ReactNode {
  const plural = (count: number, noun: string): string => `${count.toLocaleString('en-US')} ${noun}${count === 1 ? '' : 's'}`;
  return (
    <Hint text="The live workers that claim from this queue, and their seats of the modes that its work has. Select the queue to light them." className="text-muted-foreground">
      served by {plural(served.workers, 'worker')}, {plural(served.seats, 'seat')}
    </Hint>
  );
}

function QueueRow({ queue, most, access, choice, servedBy }: { queue: QueueLoad; most: number } & RowProps): ReactNode {
  const { name, oldestMs, gaps, pausedAt } = queue;
  const isPaused = pausedAt !== null;
  const isSelected = choice.selected === name;
  const served = servedBy(name);
  return (
    <li className={cn(COLUMNS, 'min-h-9 border-t border-hairline py-1 text-xs', gaps.length > 0 && 'bg-error-bg', isSelected && '-mx-2 rounded-lg bg-accent-surface px-2 ring-2 ring-ring')}>
      <button
        type="button"
        className="cursor-pointer truncate text-left font-mono text-sm font-semibold underline-offset-2 hover:underline focus-visible:outline-2 focus-visible:outline-ring"
        title={name}
        aria-pressed={isSelected}
        aria-label={`Light the workers of the queue ${name}`}
        onClick={() => choice.select(isSelected ? null : name)}
      >
        {name}
      </button>
      <span className="flex min-w-0 flex-col gap-1">
        {barSize(queue) > 0 && <QueueBar queue={queue} most={most} />}
        <QueueCounts queue={queue} />
        {served !== null && <ServedWords served={served} />}
        {isPaused && (
          <span className="flex">
            <Chip label={PAUSED.label} color={PAUSED.color} hint={`Paused since ${formatTime(pausedAt)}. No worker claims from it.`} />
          </span>
        )}
      </span>
      <span className="text-right font-mono tabular-nums">
        {oldestMs.kind === 'READ' ? formatMilliseconds(oldestMs.ms) : oldestMs.kind === 'FAILED' ? '?' : '–'}
      </span>
      <span className="text-right">
        <CommandButton
          label={isPaused ? 'Resume' : 'Pause'}
          hint={isPaused ? 'Workers claim from this queue again.' : 'No worker claims from this queue until you resume it. Running work finishes.'}
          access={access}
          isMain={isPaused}
          subject={`queue ${name}`}
          title={`${isPaused ? 'Resume' : 'Pause'} the queue ${name}`}
          effects={
            isPaused ? (
              <Effect is="goes_on">workers claim from it again</Effect>
            ) : (
              <>
                <Effect is="finishes">running work finishes</Effect>
                <Effect is="waits">no worker claims from it until you resume it</Effect>
              </>
            )
          }
          confirm={isPaused ? 'resume the queue' : 'pause the queue'}
          done={isPaused ? 'resumed' : 'paused'}
          send={request => commandQueue(name, isPaused ? 'resume' : 'pause', request)}
          refreshKeys={['fleet']}
        />
      </span>
      {gaps.length > 0 && (
        <span className="col-span-3 col-start-2 flex flex-wrap gap-x-4 gap-y-1">
          {gaps.map(({ execution, why }) => (
            <Hint key={execution} text={`${GAP_WORDS[why].hint}: ${statusLabel(execution)}.`} className="inline-flex items-center gap-1.5">
              <CircleX className="size-3.5 shrink-0 text-error" aria-hidden />
              {GAP_WORDS[why].label}: {statusLabel(execution)}
            </Hint>
          ))}
        </span>
      )}
    </li>
  );
}

function QueueRows({ queues, ...row }: { queues: QueueLoad[] } & RowProps): ReactNode {
  if (queues.length === 0) {
    return <NoRows noun="no queue" filter={null} />;
  }
  const most = Math.max(1, ...queues.map(barSize));
  return (
    <>
      <div className={cn(COLUMNS, 'h-5 text-xs text-muted-foreground')}>
        <span />
        <span />
        <Hint text="How long the oldest due work of the queue has waited for its claim." className="text-right">
          oldest
        </Hint>
        <span />
      </div>
      <ul aria-label="Queues">
        {queues.map(queue => (
          <QueueRow key={queue.name} queue={queue} most={most} {...row} />
        ))}
      </ul>
    </>
  );
}

const AGE_TICK_MS = 1_000;

/** How old the counts of the queues and the busy seats are. */
function CountsAge({ ageMs, receivedMs }: { ageMs: number; receivedMs: number }): ReactNode {
  const nowMs = useNow(AGE_TICK_MS);
  return (
    <Hint text="The counts of the queues, the free seats and the busy seats are of this moment. The server counts them at most every 15s." className="text-xs text-muted-foreground tabular-nums">
      counted {wholeSeconds(ageMs + Math.max(nowMs - receivedMs, 0))} ago
    </Hint>
  );
}

export function QueuesPanel(row: RowProps): ReactNode {
  const { selected, select } = row.choice;
  const query = useFleet();
  return (
    <section className="flex flex-col gap-2" aria-label="Queues">
      <div className="flex min-h-8 items-center justify-between gap-2">
        <div className="flex items-baseline gap-3">
          <h1 className="text-lg font-semibold">Queues</h1>
          {query.data !== undefined && <CountsAge ageMs={query.data.age_ms} receivedMs={query.dataUpdatedAt} />}
        </div>
        {selected !== null && (
          <Button variant="outline" size="sm" onClick={() => select(null)} aria-label={`Show all workers, not only those of ${selected}`}>
            <span className="font-mono">{selected}</span> <X aria-hidden />
          </Button>
        )}
      </div>
      <Key items={[HELD, CAP, ...WAITS.map(wait => WAIT_MARKS[wait]), PAUSED]} />
      <ReadPart query={query}>{fleet => <QueueRows queues={queueLoads(fleet)} {...row} />}</ReadPart>
    </section>
  );
}
