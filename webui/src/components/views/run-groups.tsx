// The newest task runs by their task, their queue or their worker: the states
// of the runs of each, and the share that failed.

import type { ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import { NoRows } from '@/components/views/read-states';
import { Key } from '@/components/views/shared';
import { groupRows, shareAxisEnd, type GroupRow } from '@/lib/run-groups';
import { statusColorVar, statusLabel } from '@/lib/status-utils';
import { cn } from '@/lib/utils';
import type { RecentTasks, RunStatus } from '@/types/api';

export type GroupBy = 'task' | 'queue' | 'worker';

const GROUPS_OF = { task: 'tasks', queue: 'queues', worker: 'workers' } as const;

const COLUMNS = 'grid grid-cols-[12.5rem_minmax(0,1.7fr)_4rem_4rem_4rem_minmax(0,1fr)_4rem] items-center gap-x-4.5';

const countText = (count: number): string => (count === 0 ? '–' : count.toLocaleString('en-US'));
const percentText = (share: number): string => `${(share * 100).toFixed(1)}%`;

const stateWords = ({ counts }: GroupRow): string => counts.map(({ status, count }) => `${count.toLocaleString('en-US')} ${statusLabel(status)}`).join(', ');

function StatesBar({ row, most }: { row: GroupRow; most: number }): ReactNode {
  return (
    <Hint text={stateWords(row)} className="flex h-3 w-full gap-0.5">
      {row.counts.map(({ status, count }) => (
        <span
          key={status}
          data-state-of={status}
          className="min-w-0.75 rounded-xs"
          style={{ width: `${(count / most) * 100}%`, background: statusColorVar(status) }}
        />
      ))}
    </Hint>
  );
}

function ShareBar({ row: { failedShare, failed }, axisEnd }: { row: GroupRow; axisEnd: number }): ReactNode {
  return (
    <span className="relative h-3">
      {[0, 50, 100].map(left => (
        <span key={left} className="absolute inset-y-0 w-px bg-hairline" style={{ left: `${left}%` }} aria-hidden />
      ))}
      {failedShare.kind === 'OF_ENDED' && failed > 0 && (
        <span className="absolute top-0.5 left-0 h-2 rounded-xs bg-error" style={{ width: `${(failedShare.share / axisEnd) * 100}%` }} aria-hidden />
      )}
    </span>
  );
}

function Head({ by, axisEnd }: { by: GroupBy; axisEnd: number }): ReactNode {
  const end = axisEnd * 100;
  return (
    <div className={cn(COLUMNS, 'h-6 text-xs text-muted-foreground')} aria-hidden>
      <span>{by}</span>
      <span>runs by state</span>
      <span className="text-right">runs</span>
      <span className="text-right">live</span>
      <span className="text-right">failed</span>
      <span className="relative h-4 font-mono text-10">
        <span className="absolute left-0">0%</span>
        <span className="absolute left-1/2 -translate-x-1/2">{end / 2}%</span>
        <span className="absolute right-0">{end}% failed</span>
      </span>
      <span />
    </div>
  );
}

/** The groups of `answer`. `onPick` gets the name of the group of a click. */
export function RunGroups({ answer, by, onPick }: { answer: RecentTasks; by: GroupBy; onPick: (name: string) => void }): ReactNode {
  const rows = groupRows(answer[GROUPS_OF[by]]);
  if (rows.length === 0) {
    return <NoRows noun={`no ${by}`} filter={null} />;
  }
  const most = Math.max(...rows.map(row => row.runs));
  const axisEnd = shareAxisEnd(rows);
  const used: RunStatus[] = answer.statuses.filter(({ count }) => count > 0).map(({ status }) => status);
  return (
    <div className="flex flex-col gap-2">
      <Key items={used.map(status => ({ label: statusLabel(status), color: statusColorVar(status), hint: `The runs that are ${statusLabel(status)}.` }))} />
      <div className="overflow-x-auto">
        <div className="min-w-4xl">
          <Head by={by} axisEnd={axisEnd} />
          <ul aria-label={`Runs by ${by}`}>
            {rows.map(row => (
              <li key={row.name} className={cn(COLUMNS, 'h-8 border-t border-hairline font-mono text-xs tabular-nums')}>
                <button
                  type="button"
                  title={`The runs of ${row.name}`}
                  onClick={() => onPick(row.name)}
                  className="truncate text-left text-13 font-medium underline-offset-2 hover:underline focus-visible:outline-2 focus-visible:outline-ring"
                >
                  {by === 'worker' ? `worker ${row.name}` : row.name}
                </button>
                <StatesBar row={row} most={most} />
                <span className="text-right">{countText(row.runs)}</span>
                <span className="text-right">{countText(row.live)}</span>
                <span className="text-right">{countText(row.failed)}</span>
                <ShareBar row={row} axisEnd={axisEnd} />
                <b className="text-right font-semibold">{row.failedShare.kind === 'NONE_ENDED' ? '–' : percentText(row.failedShare.share)}</b>
              </li>
            ))}
          </ul>
        </div>
      </div>
    </div>
  );
}
