// The turns of a workflow run: one row for each wake-up that ended, in time
// order, with its worker, its duration on a log axis, and how it ended. The
// color of a bar says what the end means for the run.

import type { ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import { LogAxis, TRACK } from '@/components/views/log-axis';
import { Drawing } from '@/components/views/marks';
import { markStyle, type KeyItem } from '@/components/views/shared';
import { clockTextFrom, dateLineText } from '@/lib/clock-text';
import { logDomain, logPct, type LogDomain } from '@/lib/duration-axis';
import { exitText } from '@/lib/exit-text';
import { formatMilliseconds } from '@/lib/format-duration';
import { statusLabel } from '@/lib/status-utils';
import { instantMs } from '@/lib/time-text';
import type { WakeUpEnd, WakeUpTurn } from '@/types/api';

const TURN_OUTCOMES = ['goes_on', 'run_ended', 'quarantined', 'blamed', 'cannot_go_on', 'lost'] as const;
/** What the end of a turn means for the run. */
export type TurnOutcome = (typeof TURN_OUTCOMES)[number];

/** The mark of each outcome: the color of its bars and its entry in the key. */
const TURN_MARKS: Record<TurnOutcome, KeyItem> = {
  goes_on: {
    label: 'run goes on',
    color: 'var(--info)',
    hint: 'The code did its part and gave its seat back. A later turn goes on.',
  },
  run_ended: { label: 'run ended', color: 'var(--success)', hint: 'The run ended in this turn.' },
  quarantined: {
    label: 'quarantined',
    color: 'var(--error-dark)',
    hint: 'The run was quarantined in this turn: an operator decides how it goes on.',
  },
  blamed: {
    label: 'crash',
    color: 'var(--error)',
    hint: 'The code of the run stopped the turn: a crash, a memory limit, a time limit, a blocked event loop or a stuck body. It counts against the crash limit.',
  },
  cannot_go_on: {
    label: 'cannot go on',
    color: 'var(--warning-dark)',
    hint: 'The database refused a statement of the turn, or a stored record of the run cannot be read. The run tries again later. It counts against the crash limit.',
  },
  lost: {
    label: 'lost',
    color: 'var(--warning)',
    hint: 'The turn was lost for a cause outside the code of the run. It counts against no limit.',
  },
};

export function turnOutcome(end: WakeUpEnd): TurnOutcome {
  switch (end) {
    case 'SUSPENDED':
    case 'RE_ARMED':
    case 'YIELDED':
    case 'NEW_SEGMENT':
      return 'goes_on';
    case 'WORKFLOW_RUN_ENDED':
      return 'run_ended';
    case 'QUARANTINED_WORKFLOW_RUN':
      return 'quarantined';
    case 'CRASHED_ALONE_IN_FRESH_CHILD_PROCESS':
    case 'MEMORY_LIMIT_ALONE_IN_FRESH_CHILD_PROCESS':
    case 'TIME_LIMIT_ALONE_IN_OWN_CODE':
    case 'BLOCKED_SHARED_EVENT_LOOP':
    case 'STUCK_CHILD_KILLED':
      return 'blamed';
    case 'DATABASE_STATEMENT_REFUSED':
    case 'RECORD_UNREADABLE':
    case 'RESULT_REFUSED_BY_VALUE_CODEC':
      return 'cannot_go_on';
    case 'WORKER_SHUTDOWN_DRAIN_BOUND':
    case 'WORKER_LOST':
    case 'NOT_HELD_BY_WORKER':
    case 'LOST_WITH_SHARED_CHILD_PROCESS':
    case 'KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP':
    case 'END_NOT_RECORDED':
    case 'LOST_IN_REUSED_CHILD_PROCESS':
    case 'TIME_LIMIT_ON_SHARED_SEAT':
    case 'TIME_LIMIT_IN_DATABASE_CALL':
    case 'KILLED_AS_NEIGHBOUR_OF_STUCK_OCCUPANT':
    case 'SEAT_OCCUPANT_LEASE_EXPIRED':
    case 'SEAT_DEFECT':
    case 'DATABASE_CALL_FAILED':
      return 'lost';
  }
}

/** Whether the turn ended with no end of its own: with its worker, its child
 * process or its seat, or at a failure of its engine. */
export function isLostTurn(turn: WakeUpTurn): boolean {
  const outcome = turnOutcome(turn.ended_how);
  return outcome === 'lost' || outcome === 'blamed' || outcome === 'cannot_go_on';
}

/** The key of the outcomes that `turns` have, in the order of the outcomes. */
export function turnKey(turns: WakeUpTurn[]): KeyItem[] {
  const present = new Set(turns.map(turn => turnOutcome(turn.ended_how)));
  return TURN_OUTCOMES.filter(outcome => present.has(outcome)).map(outcome => TURN_MARKS[outcome]);
}

const durationMs = (turn: WakeUpTurn): number => instantMs(turn.ended_at) - instantMs(turn.began_at);

const countText = (count: number, noun: string): string => `${count} ${noun}${count === 1 ? '' : 's'}`;

/** How the turn ended, in words, with the exit of the child process when it
 * ended one: `suspended`, `worker lost`, `… · signal 9`. */
export function turnEndText(turn: WakeUpTurn): string {
  const end = statusLabel(turn.ended_how);
  if (turn.exit_kind === null) {
    return end;
  }
  return `${end} · ${exitText(turn.exit_kind, turn.exit_value)}`;
}

/** Every fact of a turn in one line; `baseMs` is the day that the date line
 * of the view shows. */
function turnWords(turn: WakeUpTurn, baseMs: number): string {
  const began = clockTextFrom(baseMs, instantMs(turn.began_at));
  const ended = clockTextFrom(baseMs, instantMs(turn.ended_at));
  return (
    `turn ${turn.generation} on worker ${turn.worker_id}: ${formatMilliseconds(durationMs(turn))}, ` +
    `${began} to ${ended}, recorded ${countText(turn.steps_recorded, 'step')}, ${turnEndText(turn)}`
  );
}

const TURN_COLUMNS = 'grid grid-cols-[2.5rem_5rem_minmax(8rem,1fr)_4.5rem_minmax(8rem,16rem)] items-center gap-x-3';

/** The labels of the columns, and the axis over the bars. */
function AxisRow({ domain }: { domain: LogDomain }): ReactNode {
  return (
    <div className={`${TURN_COLUMNS} text-11 text-muted-foreground`}>
      <span>turn</span>
      <span>worker</span>
      <LogAxis domain={domain} what="How long each turn ran." />
      <span>recorded</span>
      <span>end</span>
    </div>
  );
}

function TurnRow({ turn, domain, baseMs }: { turn: WakeUpTurn; domain: LogDomain; baseMs: number }): ReactNode {
  const ms = durationMs(turn);
  const outcome = turnOutcome(turn.ended_how);
  const widthPct = logPct(ms, domain);
  return (
    <li className={`${TURN_COLUMNS} min-h-6 text-sm`} data-turn={turn.generation} data-outcome={outcome}>
      <span className="font-mono text-xs tabular-nums">{turn.generation}</span>
      <span className="text-xs">worker {turn.worker_id}</span>
      <Hint text={turnWords(turn, baseMs)} className={`${TRACK} h-4`}>
        <span
          className="absolute inset-y-0.5 left-0 block min-w-0.5 rounded-r-sm"
          style={{ width: `${widthPct}%`, ...markStyle(TURN_MARKS[outcome]) }}
        />
        <span
          className="absolute top-1/2 ml-1.5 -translate-y-1/2 font-mono text-11 whitespace-nowrap tabular-nums"
          style={{ left: `${widthPct}%` }}
        >
          {formatMilliseconds(ms)}
        </span>
      </Hint>
      <span className="text-xs">{countText(turn.steps_recorded, 'step')}</span>
      <span className="text-xs">{turnEndText(turn)}</span>
    </li>
  );
}

/** The newest turns of a run. `truncated`: the run had older turns. */
export function WakeUpTurns({ turns, truncated }: { turns: WakeUpTurn[]; truncated: boolean }): ReactNode {
  const first = turns[0];
  if (first === undefined) {
    return <p className="text-sm text-muted-foreground">No turn ended yet.</p>;
  }
  const baseMs = instantMs(first.began_at);
  const domain = logDomain(Math.max(...turns.map(durationMs)));
  return (
    <Drawing legend={turnKey(turns)}>
      <p className="text-xs text-muted-foreground">
        {truncated && 'the newest '}
        {countText(turns.length, 'turn')} · {dateLineText(baseMs)}
      </p>
      <div className="max-h-96 overflow-auto">
        <AxisRow domain={domain} />
        <ol className="flex flex-col" aria-label="Turns">
          {turns.map(turn => (
            <TurnRow key={turn.generation} turn={turn} domain={domain} baseMs={baseMs} />
          ))}
        </ol>
      </div>
    </Drawing>
  );
}
