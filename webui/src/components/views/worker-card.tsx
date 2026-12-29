// One worker that is up: as a card with its health, its seats and its load, or
// as one line of the compact list.

import type { ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import { TriangleAlert } from 'lucide-react';

import { Hint } from '@/components/ui/hint';
import { SeatCells, seatWords } from '@/components/views/child-processes';
import { BusyChart } from '@/components/views/worker-load';
import { livenessLook } from '@/components/views/worker-liveness';
import { useInView } from '@/hooks/use-in-view';
import { formatMilliseconds } from '@/lib/format-duration';
import { sinceStart } from '@/lib/load-chart';
import type { ReadClock } from '@/lib/read-clock';
import { SNAPSHOT_REFRESH_MS } from '@/lib/refresh-timers';
import { startLine } from '@/lib/started-with';
import { instantMs } from '@/lib/time-text';
import { cn } from '@/lib/utils';
import { EXECUTIONS, modeSeats, seatUse, type ModeSeats } from '@/lib/worker-groups';
import { beatAgeMs, healthMarks, isLate, memoryText, MODE_WORDS, stuckOf, wholeSeconds, type HealthMark } from '@/lib/worker-health';
import { getWorkerHistory } from '@/services/api';
import type { ExecutionMode, Fleet, Worker } from '@/types/api';

const NAME_CLASS = 'font-semibold underline-offset-2 hover:underline focus-visible:outline-2 focus-visible:outline-ring';

/** What a selected queue does to one mode of a worker: it is served there, or it
 * is not. `NOTHING_SELECTED`: no queue is selected. */
export type Light = 'NOTHING_SELECTED' | 'LIT' | 'DIM';

export type LightOf = (worker: Worker, execution: ExecutionMode) => Light;

const LIGHT_CLASS: Record<Light, string> = { NOTHING_SELECTED: '', LIT: 'rounded-md bg-accent-surface ring-2 ring-ring', DIM: 'opacity-30' };

export function WorkerName({ worker, isShort = false }: { worker: Worker; isShort?: boolean }): ReactNode {
  return (
    <Link to="/workers/$workerId" params={{ workerId: String(worker.worker_id) }} className={NAME_CLASS} aria-label={`worker ${worker.worker_id}`}>
      {isShort ? worker.worker_id : `worker ${worker.worker_id}`}
    </Link>
  );
}

export function LivenessDot({ worker, late = false }: { worker: Worker; late?: boolean }): ReactNode {
  const { color, hint } = livenessLook(worker.liveness);
  return (
    <Hint text={hint} className="shrink-0">
      <span className="block size-2 rounded-full" style={{ background: late ? 'var(--error)' : color }} role="img" aria-label={worker.liveness.kind} />
    </Hint>
  );
}

const TONE_CLASS: Record<HealthMark['tone'], string> = { error: 'text-error', warning: 'text-warning-dark' };

export function HealthMarks({ marks, isShort = false }: { marks: readonly HealthMark[]; isShort?: boolean }): ReactNode {
  return marks.map(mark => (
    <Hint key={mark.key} text={mark.hint} className={cn('inline-flex items-center gap-1.5 text-xs font-semibold whitespace-nowrap', TONE_CLASS[mark.tone])}>
      <TriangleAlert className="size-3.5 shrink-0" aria-hidden />
      {isShort ? mark.short : mark.words}
    </Hint>
  ));
}

/** `7 / 40`; `? / 40` while the running work is not read. */
const useText = ({ busy, seats }: { busy: number | null; seats: number }): string => `${busy ?? '?'} / ${seats.toLocaleString('en-US')}`;

const counted = (count: number, one: string, many: string): string => `${count.toLocaleString('en-US')} ${count === 1 ? one : many}`;

const splitWords = ({ split }: ModeSeats): string =>
  split === null ? 'The seats of this mode.' : `${counted(split.processes, 'child process', 'child processes')} with ${counted(split.each, 'seat', 'seats')} each.`;

/** One line for each mode of the worker: its child processes, and its busy seats. */
function ModeLines({ worker, modes, lightOf }: { worker: Worker; modes: ModeSeats[]; lightOf: LightOf }): ReactNode {
  return (
    <ul aria-label="Seats by mode" className="min-w-0 flex-1 text-sm">
      {modes.map(mode => {
        const light = lightOf(worker, mode.execution);
        return (
          <li
            key={mode.execution}
            data-light={light}
            className={cn('-mx-2 grid min-h-7 grid-cols-[7rem_4rem_minmax(0,1fr)] items-center gap-x-2.5 border-t border-hairline px-2 py-1', LIGHT_CLASS[light])}
          >
            <Hint text={splitWords(mode)} className="whitespace-nowrap">
              {MODE_WORDS[mode.execution]}
              {mode.split !== null && (
                <span className="ml-1.5 font-mono text-xs text-muted-foreground">
                  {mode.split.processes} × {mode.split.each}
                </span>
              )}
            </Hint>
            <b className="text-right font-mono text-xs font-semibold whitespace-nowrap tabular-nums">{useText(mode)}</b>
            <SeatCells busy={mode.busy ?? 0} seats={mode.seats} stuck={stuckOf(worker, mode.execution)} />
          </li>
        );
      })}
    </ul>
  );
}

/** The busy seats of the last hour. A card that was never on the screen reads
 * nothing. */
function CardLoad({ worker }: { worker: Worker }): ReactNode {
  const { ref, wasSeen } = useInView<HTMLDivElement>();
  const query = useQuery({
    queryKey: ['worker-history', worker.worker_id, 'HOUR'],
    queryFn: () => getWorkerHistory(worker.worker_id, 'HOUR'),
    enabled: wasSeen,
    refetchInterval: SNAPSHOT_REFRESH_MS,
  });
  return (
    <div ref={ref} className="min-h-24 w-56 shrink-0">
      {query.data !== undefined && <BusyChart load={sinceStart(query.data, worker.started_at)} />}
    </div>
  );
}

export const BEAT_HINT = `How old the last beat was when the page read the workers. It reads them every ${SNAPSHOT_REFRESH_MS / 1_000}s.`;
export const MEMORY_HINT = 'The resident memory of the worker process and its child processes.';

/** The beat, the age and the memory of a worker. */
function Vitals({ worker, clock }: { worker: Worker; clock: ReadClock }): ReactNode {
  const memory = memoryText(worker);
  return (
    <p className="flex flex-wrap gap-x-4 pl-5 text-xs text-muted-foreground tabular-nums">
      <Hint text={BEAT_HINT} className={cn(isLate(worker, clock) && 'font-semibold text-error')}>
        beat {wholeSeconds(beatAgeMs(worker, clock))} ago
      </Hint>
      <Hint text="The time since the start of the worker.">up {formatMilliseconds(Math.max(clock.nowMs - instantMs(worker.started_at), 0))}</Hint>
      {memory !== null && <Hint text={MEMORY_HINT}>{memory}</Hint>}
    </p>
  );
}

export interface WorkerItemProps {
  worker: Worker;
  fleet: Fleet | undefined;
  clock: ReadClock;
  lightOf: LightOf;
}

export function WorkerCard({ worker, fleet, clock, lightOf }: WorkerItemProps): ReactNode {
  const modes = modeSeats(worker, fleet);
  const marks = healthMarks(worker, clock);
  const { snapshot } = worker;
  return (
    <li className="content-surface flex flex-col gap-2 rounded-xl p-3.5" aria-label={`Worker ${worker.worker_id}`}>
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs">
        <LivenessDot worker={worker} late={isLate(worker, clock)} />
        <span className="text-sm">
          <WorkerName worker={worker} />
        </span>
        {snapshot !== null && (
          <Hint text="The host of the worker, and the id of its process there." className="font-mono text-muted-foreground">
            {snapshot.hostname} · {snapshot.pid}
          </Hint>
        )}
        {snapshot !== null && (
          <Hint text="The busy seats and all seats of the worker, over its modes." className="ml-auto font-mono text-sm font-semibold tabular-nums">
            {useText(seatUse(modes))}
          </Hint>
        )}
      </div>
      <Vitals worker={worker} clock={clock} />
      {marks.length > 0 && (
        <p className="flex flex-wrap gap-x-4 gap-y-1">
          <HealthMarks marks={marks} />
        </p>
      )}
      {snapshot === null ? (
        <p className="text-xs text-muted-foreground">no snapshot yet</p>
      ) : (
        <div className="flex flex-wrap items-start gap-x-7 gap-y-3">
          <ModeLines worker={worker} modes={modes} lightOf={lightOf} />
          <CardLoad worker={worker} />
        </div>
      )}
      <p className="truncate border-t border-hairline pt-1.5 text-xs">
        <span className="mr-2 text-muted-foreground">started with</span>
        {startLine(worker.start)}
      </p>
    </li>
  );
}

export const COMPACT_COLUMNS = 'grid grid-cols-[4rem_3.5rem_4.5rem_repeat(3,minmax(0,1fr))_minmax(0,10.5rem)] items-center gap-x-3';

function CompactMode({ mode, light, stuck }: { mode: ModeSeats | undefined; light: Light; stuck: number }): ReactNode {
  if (mode === undefined) {
    return <span />;
  }
  const share = mode.seats === 0 ? 0 : (Math.min(mode.busy ?? 0, mode.seats) / mode.seats) * 100;
  return (
    <span className={cn('px-1', LIGHT_CLASS[light])} data-light={light}>
      <Hint text={mode.busy === null ? 'The running work is not read.' : seatWords({ busy: mode.busy, seats: mode.seats, stuck })} className="flex items-center gap-1.5">
        <span className="h-2.5 min-w-0 flex-1 overflow-hidden rounded-xs border border-border" aria-hidden>
          <span className="block h-full bg-info" style={{ width: `${share}%` }} />
        </span>
        <span className="w-12 shrink-0 text-right font-mono text-11 tabular-nums">
          {mode.busy ?? '?'}/{mode.seats.toLocaleString('en-US')}
        </span>
      </Hint>
    </span>
  );
}

/** One worker in one line: its seats as bars, and its marks in short. */
export function WorkerLine({ worker, fleet, clock, lightOf }: WorkerItemProps): ReactNode {
  const modes = modeSeats(worker, fleet);
  return (
    <li className={cn(COMPACT_COLUMNS, 'min-h-6 border-t border-hairline text-xs')} aria-label={`Worker ${worker.worker_id}`}>
      <span className="flex items-center gap-1.5">
        <LivenessDot worker={worker} late={isLate(worker, clock)} />
        <WorkerName worker={worker} isShort />
      </span>
      <span className={cn('text-right font-mono text-11 tabular-nums', isLate(worker, clock) ? 'font-semibold text-error' : 'text-muted-foreground')}>{wholeSeconds(beatAgeMs(worker, clock))}</span>
      <span className="text-right font-mono text-11 whitespace-nowrap text-muted-foreground tabular-nums">{memoryText(worker) ?? '–'}</span>
      {EXECUTIONS.map(execution => (
        <CompactMode key={execution} mode={modes.find(mode => mode.execution === execution)} light={lightOf(worker, execution)} stuck={stuckOf(worker, execution)} />
      ))}
      <span className="flex min-w-0 flex-wrap gap-x-3">
        <HealthMarks marks={healthMarks(worker, clock)} isShort />
      </span>
    </li>
  );
}
