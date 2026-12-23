// The queues: what each one holds, what waits, how long the first one waits,
// and an alert when no worker takes its work.

import type { ReactNode } from 'react';

import { CircleX } from 'lucide-react';

import { Hint } from '@/components/ui/hint';
import { CommandButton, Effect } from '@/components/views/command-button';
import { NoRows, ReadPart } from '@/components/views/read-states';
import { Chip, Key, markStyle, type KeyItem } from '@/components/views/shared';
import { useFleet } from '@/hooks/use-fleet';
import { formatMilliseconds, formatTime } from '@/lib/format-duration';
import { queueLoads, queueSize, type Count, type CoverageGap, type QueueLoad } from '@/lib/queue-load';
import { statusLabel } from '@/lib/status-utils';
import { cn } from '@/lib/utils';
import { commandQueue } from '@/services/api';

const HELD: KeyItem = { label: 'held', color: 'var(--info)', hint: 'Tasks that a worker claimed or runs.' };
const WAITING: KeyItem = { label: 'waits for a seat', color: 'var(--phase-enqueued-fill)', hint: 'Due tasks and turns that a worker can claim now.' };
const PARKED: KeyItem = {
  label: 'not claimable yet',
  color: 'var(--phase-claimed-fill)',
  hint: 'Tasks that wait for their retry, for their start time, for a place of a run limit, or for their workflow run.',
};

const COLUMNS = 'grid grid-cols-[minmax(6rem,8rem)_minmax(0,1fr)_7.5rem_4rem_minmax(4.5rem,auto)] items-center gap-x-3';

const countText = (count: Count): string => (count.kind === 'FAILED' ? '?' : `${count.capped ? '≥' : ''}${count.count.toLocaleString('en-US')}`);
const countWords = (count: Count): string => (count.kind === 'FAILED' ? 'not read' : countText(count));

const GAP_WORDS: Record<CoverageGap['why'], { label: string; hint: string }> = {
  unserved: { label: 'no worker', hint: 'Work is due, and no live worker serves this queue in this mode' },
  no_capacity: { label: 'no seat', hint: 'Work is due, and the workers of this queue have no seat of this mode' },
};

function QueueBar({ queue, most }: { queue: QueueLoad; most: number }): ReactNode {
  const parts: [KeyItem, Count][] = [
    [HELD, queue.held],
    [WAITING, queue.waiting],
    [PARKED, queue.parked],
  ];
  return (
    <Hint text={parts.map(([item, count]) => `${item.label}: ${countWords(count)}`).join(', ')} className="flex h-3 gap-0.5">
      {parts.map(([item, count]) =>
        count.kind === 'READ' && count.count > 0 ? (
          <span key={item.label} className="block h-full min-w-0.5 rounded-xs" style={{ width: `${(count.count / most) * 100}%`, ...markStyle(item) }} aria-hidden />
        ) : null
      )}
    </Hint>
  );
}

function QueueRow({ queue, most, canAct }: { queue: QueueLoad; most: number; canAct: boolean }): ReactNode {
  const { name, held, waiting, parked, oldestMs, gaps, pausedAt } = queue;
  const isPaused = pausedAt !== null;
  return (
    <li className={cn(COLUMNS, 'min-h-9 border-t border-hairline py-1 text-xs', gaps.length > 0 && 'bg-error-bg')}>
      <span className="truncate font-mono text-sm font-semibold" title={name}>
        {name}
      </span>
      <span className="flex min-w-0 flex-col gap-1">
        {queueSize(queue) > 0 && <QueueBar queue={queue} most={most} />}
        {isPaused && (
          <span className="flex">
            <Chip label="paused" color="var(--warning)" hint={`Paused since ${formatTime(pausedAt)}. No worker claims from it.`} />
          </span>
        )}
      </span>
      <span className="text-right font-mono whitespace-nowrap tabular-nums">
        {countText(held)} / {countText(waiting)} / {countText(parked)}
      </span>
      <span className="text-right font-mono tabular-nums">
        {oldestMs.kind === 'READ' ? formatMilliseconds(oldestMs.ms) : oldestMs.kind === 'FAILED' ? '?' : '–'}
      </span>
      <span className="text-right">
        <CommandButton
          label={isPaused ? 'Resume' : 'Pause'}
          hint={isPaused ? 'Workers claim from this queue again.' : 'No worker claims from this queue until you resume it. Running work finishes.'}
          enabled={canAct}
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
        <span className="col-span-4 col-start-2 flex flex-wrap gap-x-4 gap-y-1">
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

function QueueRows({ queues, canAct }: { queues: QueueLoad[]; canAct: boolean }): ReactNode {
  if (queues.length === 0) {
    return <NoRows noun="no queue" filter={null} />;
  }
  const most = Math.max(1, ...queues.map(queueSize));
  return (
    <>
      <div className={cn(COLUMNS, 'h-5 text-xs text-muted-foreground')} aria-hidden>
        <span />
        <span />
        <span className="text-right">held/seat/not yet</span>
        <span className="text-right">oldest</span>
        <span />
      </div>
      <ul aria-label="Queues">
        {queues.map(queue => (
          <QueueRow key={queue.name} queue={queue} most={most} canAct={canAct} />
        ))}
      </ul>
    </>
  );
}

export function QueuesPanel({ canAct }: { canAct: boolean }): ReactNode {
  const query = useFleet();
  return (
    <section className="flex flex-col gap-2" aria-label="Queues">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h1 className="text-lg font-semibold">Queues</h1>
        <Key items={[HELD, WAITING, PARKED]} />
      </div>
      <ReadPart query={query}>{fleet => <QueueRows queues={queueLoads(fleet)} canAct={canAct} />}</ReadPart>
    </section>
  );
}
