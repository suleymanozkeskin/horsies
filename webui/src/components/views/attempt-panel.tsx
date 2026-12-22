// The attempts of a task run on two scales. The strip is linear: the order of
// the phases and the share of each. The rows have a log axis: the size of each
// phase, from a millisecond to an hour. Each error shows once.

import type { ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import { LogAxis, TRACK } from '@/components/views/log-axis';
import { ATTEMPT_MARKS, attemptKey, attemptMarkName, attemptWords, Drawing } from '@/components/views/marks';
import { markStyle, type KeyItem } from '@/components/views/shared';
import { useNow } from '@/hooks/use-now';
import { attemptErrors, attemptPhases, PHASE_KINDS, phaseMs, type AttemptError, type Phase, type PhaseKind } from '@/lib/attempt-phases';
import { clockTextFrom, dateLineText } from '@/lib/clock-text';
import { logDomain, logPct, type LogDomain } from '@/lib/duration-axis';
import { exitText } from '@/lib/exit-text';
import { formatMilliseconds } from '@/lib/format-duration';
import { statusLabel } from '@/lib/status-utils';
import { instantMs } from '@/lib/time-text';
import type { Attempt } from '@/types/api';

/** The clock of an attempt that goes on, for its times so far. */
const LIVE_TICK_MS = 1_000;

/** The mark of each wait. A run of the body has the colour of its outcome. */
const WAIT_MARKS: Record<Exclude<PhaseKind, 'running'>, KeyItem> = {
  'queue wait': {
    label: 'queue wait',
    color: 'var(--muted-foreground)',
    style: 'hatched',
    hint: 'The attempt was due, and no worker had claimed it yet.',
  },
  'seat wait': {
    label: 'seat wait',
    color: 'var(--info-light)',
    hint: 'A worker held the attempt, and its body had not begun yet.',
  },
  'retry wait': {
    label: 'retry wait',
    color: 'var(--warning)',
    style: 'hatched',
    hint: 'The attempt failed, and its retry was not due yet.',
  },
};

const lookOf = (phase: Phase, attempt: Attempt): KeyItem =>
  phase.kind === 'running' ? ATTEMPT_MARKS[attemptMarkName(attempt)] : WAIT_MARKS[phase.kind];

/** The key of the marks that the drawing has: how the attempts stand, then the
 * waits. */
export function panelKey(attempts: Attempt[], phases: Phase[]): KeyItem[] {
  const present = new Set(phases.map(phase => phase.kind));
  const waits = PHASE_KINDS.filter(kind => kind !== 'running').filter(kind => present.has(kind));
  return [...attemptKey(attempts), ...waits.map(kind => WAIT_MARKS[kind])];
}

/** Every fact of a phase in one line; `baseMs` is the day of the date line. */
export function phaseWords(phase: Phase, attempt: Attempt, baseMs: number): string {
  const time = `${formatMilliseconds(phaseMs(phase))}${phase.isOpen ? ' so far' : ''}`;
  const from = clockTextFrom(baseMs, phase.fromMs);
  const to = phase.isOpen ? 'now' : clockTextFrom(baseMs, phase.toMs);
  return `attempt ${attempt.attempt}, ${phase.kind}: ${time}, ${from} to ${to}`;
}

// ---- the linear strip ----

/** All phases in time order, each as wide as its share of the whole time. */
function PhaseStrip({ attempts, phases, baseMs }: { attempts: Attempt[]; phases: Phase[]; baseMs: number }): ReactNode {
  return (
    <div className="flex h-5 w-full gap-px overflow-hidden rounded-sm" role="group" aria-label="The time of the attempts, in order">
      {phases.map(phase => {
        const attempt = attempts[phase.entry]!;
        const words = phaseWords(phase, attempt, baseMs);
        return (
          <Hint
            key={`${phase.entry} ${phase.kind}`}
            text={words}
            className="block h-full min-w-0.5"
            style={{ flexGrow: phaseMs(phase), flexBasis: 0, ...markStyle(lookOf(phase, attempt)) }}
          >
            <span className="sr-only">{words}</span>
          </Hint>
        );
      })}
    </div>
  );
}

// ---- the rows ----

const COLUMNS =
  'grid grid-cols-[3.5rem_5rem_minmax(8rem,1fr)_7rem_minmax(8rem,16rem)] items-center gap-x-3';

/** How the attempt ended, in words: its outcome, and the exit of its child
 * process when it ended one. */
export function attemptEndText(attempt: Attempt): string {
  const mark = attempt.status.kind === 'live' ? statusLabel(attempt.status.state) : ATTEMPT_MARKS[attemptMarkName(attempt)].label;
  const by = attempt.ended_by === null || attempt.ended_by === 'WORKER' ? '' : ` by ${statusLabel(attempt.ended_by)}`;
  const exit = attempt.exit_kind === null ? '' : ` · ${exitText(attempt.exit_kind, attempt.exit_value)}`;
  return `${mark}${by}${exit}`;
}

/** One phase as a bar from the start of the axis. The run of the body is the
 * high bar with its time; a wait is a thin bar over or under it. */
function PhaseBar({ phase, attempt, domain, baseMs }: { phase: Phase; attempt: Attempt; domain: LogDomain; baseMs: number }): ReactNode {
  const widthPct = logPct(phaseMs(phase), domain);
  const isRun = phase.kind === 'running';
  return (
    <Hint text={phaseWords(phase, attempt, baseMs)} className={`relative block ${isRun ? 'h-3' : 'h-1.5'}`}>
      <span
        className="absolute inset-y-0 left-0 block min-w-0.5 rounded-r-sm"
        style={{ width: `${widthPct}%`, ...markStyle(lookOf(phase, attempt)) }}
        data-phase={phase.kind}
      />
      {isRun && (
        <span
          className="absolute top-1/2 ml-1.5 -translate-y-1/2 font-mono text-11 whitespace-nowrap tabular-nums"
          style={{ left: `${widthPct}%` }}
        >
          {formatMilliseconds(phaseMs(phase))}
        </span>
      )}
    </Hint>
  );
}

function AttemptRow({
  attempt,
  phases,
  domain,
  baseMs,
}: {
  attempt: Attempt;
  phases: Phase[];
  domain: LogDomain;
  baseMs: number;
}): ReactNode {
  return (
    <li className={`${COLUMNS} min-h-7 text-xs`} data-attempt={attempt.attempt}>
      <span className="font-mono tabular-nums">{attempt.attempt}</span>
      <span>{attempt.worker_id === null ? '' : `worker ${attempt.worker_id}`}</span>
      <span className={`${TRACK} flex flex-col gap-px py-1`}>
        {phases.map(phase => (
          <PhaseBar key={phase.kind} phase={phase} attempt={attempt} domain={domain} baseMs={baseMs} />
        ))}
      </span>
      <span className="font-mono tabular-nums">
        {attempt.began_at === null ? '' : clockTextFrom(baseMs, instantMs(attempt.began_at))}
      </span>
      <Hint text={attemptWords(attempt)}>{attemptEndText(attempt)}</Hint>
    </li>
  );
}

// ---- the errors ----

/** `attempt 2`, or `attempts 1, 2, 5`. */
export const attemptsText = (numbers: number[]): string =>
  `${numbers.length === 1 ? 'attempt' : 'attempts'} ${numbers.join(', ')}`;

function Errors({ errors }: { errors: AttemptError[] }): ReactNode {
  return (
    <ul className="flex flex-col gap-2" aria-label="Errors of the attempts">
      {errors.map(error => (
        <li key={`${error.code} ${error.message}`} className="flex flex-col gap-1 rounded-md bg-glass-inset px-3 py-2 text-xs">
          <span className="flex flex-wrap items-baseline gap-x-3">
            <span className="font-mono font-semibold" style={{ color: 'var(--error)' }}>
              {error.code}
            </span>
            <span className="text-muted-foreground">{attemptsText(error.attempts)}</span>
          </span>
          {error.message !== null && (
            <pre className="max-h-32 overflow-auto font-mono whitespace-pre-wrap">{error.message}</pre>
          )}
        </li>
      ))}
    </ul>
  );
}

// ---- the panel ----

/** The attempts of a run whose first attempt is due at `dueAt`. */
export function AttemptPanel({ attempts, dueAt }: { attempts: Attempt[]; dueAt: string }): ReactNode {
  const isLive = attempts.some(attempt => attempt.status.kind === 'live');
  const nowMs = useNow(isLive ? LIVE_TICK_MS : undefined);
  const baseMs = instantMs(dueAt);
  const phases = attemptPhases(attempts, baseMs, nowMs);
  const errors = attemptErrors(attempts);
  const domain = logDomain(phases.reduce((longest, phase) => Math.max(longest, phaseMs(phase)), 0));
  const last = phases.at(-1);
  return (
    <div className="flex flex-col gap-3">
      <Drawing legend={panelKey(attempts, phases)}>
        {last !== undefined && (
          <>
            <p className="text-xs text-muted-foreground">
              <span className="font-mono text-sm font-semibold text-foreground">{formatMilliseconds(last.toMs - baseMs)}</span>
              {last.isOpen ? ' so far' : ''} · {dateLineText(baseMs)}
            </p>
            <PhaseStrip attempts={attempts} phases={phases} baseMs={baseMs} />
          </>
        )}
        <div className="max-h-96 overflow-auto">
          <div className={`${COLUMNS} text-11 text-muted-foreground`}>
            <span>attempt</span>
            <span>worker</span>
            <LogAxis domain={domain} what="How long each phase of an attempt took." />
            <span>began</span>
            <span>end</span>
          </div>
          <ol className="flex flex-col" aria-label="Attempts">
            {attempts.map((attempt, entry) => (
              <AttemptRow
                key={entry}
                attempt={attempt}
                phases={phases.filter(phase => phase.entry === entry)}
                domain={domain}
                baseMs={baseMs}
              />
            ))}
          </ol>
        </div>
      </Drawing>
      {errors.length > 0 && <Errors errors={errors} />}
    </div>
  );
}
