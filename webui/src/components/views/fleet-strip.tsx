// The top of the Workers page: the due work against the free seats, by
// execution mode. Work that waits for a cap does not take a free seat.

import type { ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import { WAIT_MARKS } from '@/components/views/queues-panel';
import { markStyle, type KeyItem } from '@/components/views/shared';
import { dueOfMode, type Count, type DueOfMode } from '@/lib/queue-load';
import { EXECUTIONS, freeSeats } from '@/lib/worker-groups';
import { MODE_WORDS } from '@/lib/worker-health';
import type { ExecutionMode, Fleet, Worker } from '@/types/api';

const FREE_SEATS: KeyItem = {
  label: 'free seats',
  color: 'var(--muted-foreground)',
  style: 'outline',
  hint: 'Seats that can take work now. A draining worker and a child process that is replaced have none.',
};

interface ModeRow {
  execution: ExecutionMode;
  due: DueOfMode;
  free: number | null;
  seats: number;
}

const sizeOf = (count: Count): number => (count.kind === 'READ' ? count.count : 0);
const dueSize = ({ due }: ModeRow): number => sizeOf(due.seat) + sizeOf(due.cap);

/** The share of its side that the longest bar takes: the rest is for the numbers. */
const BAR_SHARE_PERCENT = 66;

function DueSide({ row, most }: { row: ModeRow; most: number }): ReactNode {
  const { seat, cap } = row.due;
  const isRead = seat.kind === 'READ' && cap.kind === 'READ';
  const isCapped = isRead && (seat.capped || cap.capped);
  const parts = [
    { mark: WAIT_MARKS.seat, count: sizeOf(seat) },
    { mark: WAIT_MARKS.cap, count: sizeOf(cap) },
  ].filter(({ count }) => count > 0);
  return (
    <span className="flex min-w-0 items-center justify-end gap-1.5">
      <b className="font-mono font-semibold tabular-nums">{isRead ? `${isCapped ? '≥' : ''}${dueSize(row).toLocaleString('en-US')}` : '?'}</b>
      {parts.map(({ mark, count }) => (
        <Hint
          key={mark.label}
          text={`${count.toLocaleString('en-US')}: ${mark.label}. ${mark.hint}`}
          className="block h-3.5 min-w-0.5 rounded-xs"
          style={{ width: `${(count / most) * BAR_SHARE_PERCENT}%`, ...markStyle(mark) }}
        />
      ))}
    </span>
  );
}

function FreeSide({ row: { free, seats }, most }: { row: ModeRow; most: number }): ReactNode {
  return (
    <Hint text={FREE_SEATS.hint} className="flex min-w-0 items-center gap-1.5">
      {free !== null && free > 0 && <span className="block h-3.5 min-w-0.5 rounded-xs" style={{ width: `${(free / most) * BAR_SHARE_PERCENT}%`, ...markStyle(FREE_SEATS) }} aria-hidden />}
      <b className="font-mono font-semibold tabular-nums">{free === null ? '?' : free.toLocaleString('en-US')}</b>
      <span className="whitespace-nowrap text-muted-foreground tabular-nums">of {seats.toLocaleString('en-US')}</span>
    </Hint>
  );
}

const COLUMNS = 'grid grid-cols-[minmax(0,1fr)_4.5rem_minmax(0,1fr)] items-center gap-x-2';

export function ModeStrip({ fleet, workers }: { fleet: Fleet; workers: readonly Worker[] }): ReactNode {
  const rows = EXECUTIONS.map(execution => ({ execution, due: dueOfMode(fleet, execution), ...freeSeats(workers, fleet, execution) }));
  const most = Math.max(1, ...rows.map(dueSize), ...rows.map(({ free }) => free ?? 0));
  return (
    <section aria-label="Due work and free seats">
      <div className={`${COLUMNS} h-5 text-xs text-muted-foreground`} aria-hidden>
        <span className="text-right">due work</span>
        <span />
        <span>free seats</span>
      </div>
      <ul aria-label="Due work and free seats by mode">
        {rows.map(row => (
          <li key={row.execution} className={`${COLUMNS} h-7 border-t border-hairline text-sm`}>
            <DueSide row={row} most={most} />
            <span className="text-center">{MODE_WORDS[row.execution]}</span>
            <FreeSide row={row} most={most} />
          </li>
        ))}
      </ul>
    </section>
  );
}
