// The child processes of a worker as boxes, with one cell for each seat.

import type { ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import { markStyle, type KeyItem } from '@/components/views/shared';
import { useNow } from '@/hooks/use-now';
import { formatRelative } from '@/lib/format-duration';
import { statusLabel } from '@/lib/status-utils';
import { instantMs } from '@/lib/time-text';
import type { ChildFacts, ChildState, ExecutionMode, WorkerSnapshot } from '@/types/api';

const BUSY: KeyItem = { label: 'seat, busy', color: 'var(--info)', hint: 'The seat holds a running attempt or a running turn.' };
const FREE: KeyItem = { label: 'seat, free', color: 'var(--muted-foreground)', style: 'outline', hint: 'The seat can take work.' };
const STUCK: KeyItem = { label: 'seat, stuck', color: 'var(--error)', hint: 'The occupant did not end in time. The worker kills the process after its drain clock.' };
export const SEATS_KEY: KeyItem[] = [BUSY, FREE, STUCK];
/** The seats of a mode: the live reading does not know which occupant is stuck. */
export const MODE_SEATS_KEY: KeyItem[] = [BUSY, FREE];

export const MODE_WORDS: Record<ExecutionMode, string> = { ISOLATED: 'isolated', SHARED_ASYNC: 'async', SHARED_THREAD: 'thread' };

/** The words for each state of a child process, and the ring of its box. */
const CHILD_STATES: Record<ChildState, { hint: string; ring: string }> = {
  SERVING: { hint: 'The process takes work.', ring: 'var(--hairline-strong)' },
  CLOSING: { hint: 'The process takes no new work; its healthy occupants finish.', ring: 'var(--warning)' },
  DRAINING: { hint: 'An occupant is stuck: the drain clock runs, and the worker kills the process at its deadline.', ring: 'var(--warning)' },
  KILLED: { hint: 'The worker killed the process; its exit is not seen yet.', ring: 'var(--error)' },
};

/** The seats of `child`. The snapshot counts the seats of a mode for all of its
 * processes together, so they are known for one process only when they divide
 * evenly. `null`: they do not. */
export function seatsOfChild({ seats, children }: WorkerSnapshot, { mode }: ChildFacts): number | null {
  switch (mode) {
    case 'ISOLATED':
      return 1;
    case 'SHARED_ASYNC':
    case 'SHARED_THREAD': {
      const all = mode === 'SHARED_ASYNC' ? seats.shared_async : seats.shared_thread;
      const processes = children.filter(child => child.mode === mode).length;
      return all % processes === 0 ? all / processes : null;
    }
  }
}

/** `busy` of `seats` cells. */
export function SeatCells({ busy, seats }: { busy: number; seats: number }): ReactNode {
  return (
    <span className="flex flex-wrap gap-0.5" aria-hidden>
      {Array.from({ length: Math.max(seats, busy) }, (_, place) => (
        <span key={place} className="block size-3 rounded-xs" style={markStyle(place < busy ? BUSY : FREE)} />
      ))}
    </span>
  );
}

/** The child processes of a snapshot that do not simply serve, in words. */
export function troubledChildren({ children }: WorkerSnapshot): { pid: number; words: string; hint: string }[] {
  return children
    .filter(child => child.state !== 'SERVING' || child.stuck > 0)
    .map(child => ({
      pid: child.pid,
      words: `${MODE_WORDS[child.mode]} ${child.pid} ${child.stuck > 0 ? `has ${child.stuck} stuck` : `is ${statusLabel(child.state)}`}`,
      hint: childWords(child, null),
    }));
}

function childWords(child: ChildFacts, seats: number | null): string {
  const deadline = child.drain.kind === 'running' ? ` Deadline ${formatRelative(child.drain.deadline)}.` : '';
  const of = seats === null ? '' : ` of ${seats}`;
  return `${statusLabel(child.mode)} process ${child.pid}, ${statusLabel(child.state)}: ${child.occupants}${of} seats busy, ${child.stuck} stuck. ${CHILD_STATES[child.state].hint}${deadline}`;
}

function ChildBox({ child, seats }: { child: ChildFacts; seats: number | null }): ReactNode {
  const cells = Array.from({ length: Math.max(seats ?? 0, child.occupants) }, (_, place) =>
    place < child.occupants - child.stuck ? BUSY : place < child.occupants ? STUCK : FREE
  );
  const words = childWords(child, seats);
  return (
    <li>
      <Hint text={words} className="flex flex-col gap-1 rounded-lg border px-2 py-1.5" style={{ borderColor: CHILD_STATES[child.state].ring }}>
        <span className="sr-only">{words}</span>
        <span className="grid min-h-3 w-max gap-0.5" style={{ gridTemplateColumns: `repeat(${Math.min(Math.max(cells.length, 1), 8)}, 0.75rem)` }} aria-hidden>
          {cells.map((cell, place) => (
            <span key={place} className="block size-3 rounded-xs" style={markStyle(cell)} />
          ))}
        </span>
        <span className="font-mono text-10 whitespace-nowrap text-muted-foreground" aria-hidden>
          {MODE_WORDS[child.mode]} {child.pid} · <b className="text-foreground">{seats === null ? child.occupants : `${child.occupants} / ${seats}`}</b>
          {child.state !== 'SERVING' && ` · ${statusLabel(child.state)}`}
          {child.drain.kind === 'running' && `, ${formatRelative(child.drain.deadline)}`}
        </span>
      </Hint>
    </li>
  );
}

export function ChildProcesses({ snapshot }: { snapshot: WorkerSnapshot }): ReactNode {
  return snapshot.children.length === 0 ? (
    <p className="text-xs text-muted-foreground">no child process</p>
  ) : (
    <ul className="flex flex-wrap gap-2" aria-label="Child processes">
      {snapshot.children.map(child => (
        <ChildBox key={child.pid} child={child} seats={seatsOfChild(snapshot, child)} />
      ))}
    </ul>
  );
}

const AGE_TICK_MS = 1_000;

/** How old the seats on the screen are: a worker writes them with its
 * snapshot. `snapshotAt`: the time of the snapshot that the seats are from. */
export function SeatsAge({ snapshotAt }: { snapshotAt: string }): ReactNode {
  const nowMs = useNow(AGE_TICK_MS);
  const seconds = Math.max(Math.round((nowMs - instantMs(snapshotAt)) / 1_000), 0);
  return (
    <Hint text="Each worker writes its seats in a snapshot from time to time. The busy seats on the page of all workers are of the moment of the queues, so the two can differ.">
      , {seconds}s ago
    </Hint>
  );
}
