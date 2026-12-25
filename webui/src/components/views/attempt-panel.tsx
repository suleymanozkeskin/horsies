// The attempts of a task run on two scales. The strip is linear: the order of
// the phases and the share of each. The rows have a log axis: the size of each
// phase, from a tenth of a millisecond to hours. Each error shows once.

import type { ReactNode } from 'react';

import { Ban, CircleCheck, CircleDot, CircleX, CircleOff, Scissors, TimerOff, Undo2 } from 'lucide-react';

import { Hint } from '@/components/ui/hint';
import { LogAxis } from '@/components/views/log-axis';
import { ATTEMPT_MARKS, attemptMarkName, attemptWords } from '@/components/views/marks';
import { Key, markStyle, type KeyItem } from '@/components/views/shared';
import { useNow } from '@/hooks/use-now';
import { attemptErrors, attemptPhases, PHASE_KINDS, phaseMs, type AttemptError, type Phase, type PhaseKind } from '@/lib/attempt-phases';
import { clockSecondTextFrom, clockTextFrom, dateLineText } from '@/lib/clock-text';
import { logDomain, logMajorTicks, logPct, type LogDomain } from '@/lib/duration-axis';
import { exitText } from '@/lib/exit-text';
import { formatMilliseconds } from '@/lib/format-duration';
import { statusLabel } from '@/lib/status-utils';
import { instantMs } from '@/lib/time-text';
import type { Attempt, CutOutput, TaskOutput } from '@/types/api';

/** The clock of an attempt that goes on, for its times so far. */
const LIVE_TICK_MS = 1_000;

/** The mark of each phase: the same in the strip, in the rows and in the key. */
export const PHASE_MARKS: Record<PhaseKind, KeyItem> = {
  'queue wait': {
    label: 'queue wait',
    color: 'var(--phase-enqueued-fill)',
    hint: 'The attempt was due, and no worker had claimed it yet.',
  },
  'seat wait': {
    label: 'seat wait',
    color: 'var(--phase-claimed-fill)',
    hint: 'A worker held the attempt, and its body had not begun yet.',
  },
  running: { label: 'running', color: 'var(--phase-running-fill)', hint: 'The body of the task ran.' },
  'retry wait': {
    label: 'retry wait',
    color: 'var(--phase-retry-wait-fill)',
    hint: 'The attempt failed, and its retry was not due yet.',
  },
};

/** The key: each phase that the drawing has, with its whole time. */
export function panelKey(phases: Phase[]): KeyItem[] {
  return PHASE_KINDS.flatMap(kind => {
    const own = phases.filter(phase => phase.kind === kind);
    const total = own.reduce((sum, phase) => sum + phaseMs(phase), 0);
    return own.length === 0 ? [] : [{ ...PHASE_MARKS[kind], value: formatMilliseconds(total) }];
  });
}

/** Every fact of a phase in one line; `baseMs` is the day of the date line. */
export function phaseWords(phase: Phase, attempt: Attempt, baseMs: number): string {
  const time = `${formatMilliseconds(phaseMs(phase))}${phase.isOpen ? ' so far' : ''}`;
  const from = clockTextFrom(baseMs, phase.fromMs);
  const to = phase.isOpen ? 'now' : clockTextFrom(baseMs, phase.toMs);
  return `attempt ${attempt.attempt}, ${phase.kind}: ${time}, ${from} to ${to}`;
}

/** How an attempt stands, as an icon in its colour, with its words. */
export function AttemptMark({ attempt }: { attempt: Attempt }): ReactNode {
  const name = attemptMarkName(attempt);
  const Icon = {
    live: CircleDot,
    released: Undo2,
    retried: CircleX,
    completed: CircleCheck,
    failed: CircleX,
    cancelled: Ban,
    'deadline passed': TimerOff,
  }[name];
  // A retried attempt failed too: it has the colour of a failure.
  const color = name === 'retried' ? ATTEMPT_MARKS.failed.color : ATTEMPT_MARKS[name].color;
  return (
    <Hint text={attemptWords(attempt)} className="inline-flex">
      <Icon className="size-3.5" style={{ color }} aria-label={ATTEMPT_MARKS[name].label} />
    </Hint>
  );
}

// ---- the linear strip ----

/** All phases in time order, each as wide as its share of the whole time, with
 * the number of each attempt over the place where its body began. */
function PhaseStrip({ attempts, phases, baseMs, endMs }: { attempts: Attempt[]; phases: Phase[]; baseMs: number; endMs: number }): ReactNode {
  const wholeMs = Math.max(endMs - baseMs, 1);
  const pct = (ms: number): string => `${((ms - baseMs) / wholeMs) * 100}%`;
  const numbered = attempts.flatMap((attempt, entry) => {
    const first = phases.find(phase => phase.entry === entry && phase.kind === 'running') ?? phases.find(phase => phase.entry === entry);
    return first === undefined ? [] : [{ attempt, entry, atMs: first.fromMs }];
  });
  return (
    <div className="flex flex-col gap-0.5">
      <div className="relative h-4 text-xs" aria-hidden>
        {numbered.map(({ attempt, entry, atMs }) => (
          <span key={entry} className="absolute font-semibold tabular-nums" style={{ left: `min(${pct(atMs)}, calc(100% - 1ch))` }}>
            {attempt.attempt}
          </span>
        ))}
      </div>
      <div className="relative h-3.5 w-full overflow-hidden rounded-sm" role="group" aria-label="The time of the attempts, in order">
        {phases.map(phase => {
          const words = phaseWords(phase, attempts[phase.entry]!, baseMs);
          return (
            <Hint
              key={`${phase.entry} ${phase.kind}`}
              text={words}
              className="absolute inset-y-0 block min-w-0.5"
              style={{ left: pct(phase.fromMs), width: `${(phaseMs(phase) / wholeMs) * 100}%`, ...markStyle(PHASE_MARKS[phase.kind]) }}
            >
              <span className="sr-only">{words}</span>
            </Hint>
          );
        })}
      </div>
    </div>
  );
}

// ---- the rows on the log axis ----

/** Whether no later entry has the same attempt: a drain gives an attempt back, and it goes on in a new entry. */
const isLastEntryOf = (attempts: Attempt[], entry: number): boolean => attempts.slice(entry + 1).every(({ attempt }) => attempt !== attempts[entry]!.attempt);

/** The columns of the rows: the attempt, the phase, and its bar. */
const COLUMNS = 'grid grid-cols-[2.25rem_4.75rem_minmax(0,1fr)] items-center gap-x-2';

function PhaseRow({ phase, attempt, domain, baseMs, lead }: { phase: Phase; attempt: Attempt; domain: LogDomain; baseMs: number; lead: ReactNode }): ReactNode {
  const widthPct = logPct(phaseMs(phase), domain);
  return (
    <div className={`${COLUMNS} h-[17px]`} data-phase={phase.kind}>
      <span className="inline-flex items-center gap-1 font-semibold tabular-nums">{lead}</span>
      <span>{phase.kind}</span>
      <Hint text={phaseWords(phase, attempt, baseMs)} className="relative mr-16 block h-full">
        {logMajorTicks(domain).map(ms => (
          <span key={ms} className="absolute inset-y-0 w-px bg-hairline" style={{ left: `${logPct(ms, domain)}%` }} aria-hidden />
        ))}
        <span
          className="absolute inset-y-1 left-0 block min-w-0.5 rounded-r-sm"
          style={{ width: `${widthPct}%`, ...markStyle(PHASE_MARKS[phase.kind]) }}
          aria-hidden
        />
        <span className="absolute top-1/2 ml-1.5 -translate-y-1/2 font-mono text-11 whitespace-nowrap tabular-nums" style={{ left: `${widthPct}%` }}>
          {formatMilliseconds(phaseMs(phase))}
        </span>
      </Hint>
    </div>
  );
}

/** What an operator sees of an output that was cut: where, and what is lost. */
export function outputCutWords(lastChunk: number): { words: string; hint: string } {
  const chunk = lastChunk.toLocaleString('en-US');
  const stored = lastChunk === 0 ? 'No chunk is stored.' : `The chunks up to ${chunk} are stored, later ones are not.`;
  return {
    words: lastChunk === 0 ? 'output cut before the first chunk' : `output cut after chunk ${chunk}`,
    hint: `The live output of this attempt reached its limit. ${stored} The cut does not stop the body.`,
  };
}

function OutputCutMark({ lastChunk }: { lastChunk: number }): ReactNode {
  const { words, hint } = outputCutWords(lastChunk);
  return (
    <Hint text={hint} className="ml-11 inline-flex items-center gap-1">
      <Scissors className="size-3 shrink-0" style={{ color: 'var(--warning)' }} aria-hidden />
      {words}
    </Hint>
  );
}

/** What an operator sees when the partition of the output does not exist. */
export const outputGoneHint = (partition: string): string =>
  `The database does not hold the partition ${partition} any more, so the live output of this run cannot be read, and nothing says whether it was cut.`;

/** The one line for a run whose stored output is gone. */
function OutputGone({ partition }: { partition: string }): ReactNode {
  return (
    <Hint text={outputGoneHint(partition)} className="inline-flex items-center gap-1 self-start text-xs">
      <CircleOff className="size-3 shrink-0" style={{ color: 'var(--warning)' }} aria-hidden />
      the live output of this run is gone
    </Hint>
  );
}

function AttemptRows({ attempts, cuts, phases, domain, baseMs }: { attempts: Attempt[]; cuts: CutOutput[]; phases: Phase[]; domain: LogDomain; baseMs: number }): ReactNode {
  return (
    <ol className="flex flex-col gap-1.5 text-xs" aria-label="Attempts">
      {attempts.map((attempt, entry) => {
        const own = phases.filter(phase => phase.entry === entry);
        const cut = isLastEntryOf(attempts, entry) ? cuts.find(output => output.attempt === attempt.attempt) : undefined;
        const mark = (
          <>
            {attempt.attempt}
            <AttemptMark attempt={attempt} />
          </>
        );
        return (
          <li key={entry} data-attempt={attempt.attempt}>
            {own.length === 0 && <div className={COLUMNS}><span className="inline-flex items-center gap-1 font-semibold">{mark}</span></div>}
            {own.map((phase, place) => (
              <PhaseRow key={phase.kind} phase={phase} attempt={attempt} domain={domain} baseMs={baseMs} lead={place === 0 && mark} />
            ))}
            {cut !== undefined && <OutputCutMark lastChunk={cut.last_chunk} />}
          </li>
        );
      })}
    </ol>
  );
}

// ---- the errors ----

/** `attempt 2`, or `attempts 1, 2, 5`. */
export const attemptsText = (numbers: number[]): string =>
  `${numbers.length === 1 ? 'attempt' : 'attempts'} ${numbers.join(', ')}`;

function Errors({ errors }: { errors: AttemptError[] }): ReactNode {
  return (
    <ul className="flex flex-col gap-1.5" aria-label="Errors of the attempts">
      {errors.map(error => (
        <li key={`${error.code} ${error.message}`} className="flex flex-col gap-1 text-xs">
          <span className="flex flex-wrap items-baseline gap-x-3">
            <span className="rounded-sm border-l-2 bg-surface-muted px-1.5 py-0.5 font-mono" style={{ borderColor: 'var(--error)' }}>
              {error.code}
            </span>
            <span className="text-muted-foreground">{attemptsText(error.attempts)}</span>
          </span>
          {error.message !== null && (
            <pre className="max-h-32 overflow-auto rounded-md bg-surface-muted px-3 py-2 font-mono whitespace-pre-wrap">{error.message}</pre>
          )}
        </li>
      ))}
    </ul>
  );
}

// ---- the panel ----

/** The attempts of a run whose first attempt is due at `dueAt`. */
export function AttemptPanel({ attempts, output, dueAt }: { attempts: Attempt[]; output: TaskOutput; dueAt: string }): ReactNode {
  const isLive = attempts.some(attempt => attempt.status.kind === 'live');
  const nowMs = useNow(isLive ? LIVE_TICK_MS : undefined);
  const baseMs = instantMs(dueAt);
  const phases = attemptPhases(attempts, baseMs, nowMs);
  const errors = attemptErrors(attempts);
  const domain = logDomain(phases.reduce((longest, phase) => Math.max(longest, phaseMs(phase)), 0));
  const last = phases.at(-1);
  return (
    <div className="flex flex-col gap-3">
      {errors.length > 0 && <Errors errors={errors} />}
      {last !== undefined && (
        <>
          <p className="flex flex-wrap items-baseline gap-x-2 text-xs text-muted-foreground">
            {last.isOpen ? 'so far' : 'duration'}
            <span className="text-xl font-semibold tracking-tight text-foreground tabular-nums">{formatMilliseconds(last.toMs - baseMs)}</span>
            <Hint text={dateLineText(baseMs)} className="ml-auto font-mono">
              {clockSecondTextFrom(baseMs, baseMs)} → {last.isOpen ? 'now' : clockSecondTextFrom(baseMs, last.toMs)}
            </Hint>
          </p>
          <PhaseStrip attempts={attempts} phases={phases} baseMs={baseMs} endMs={last.toMs} />
          <Key items={panelKey(phases)} />
          <div className={`${COLUMNS} border-b border-hairline-strong text-xs text-muted-foreground`}>
            <span className="col-span-2" />
            <LogAxis domain={domain} what="How long each phase of an attempt took." />
          </div>
        </>
      )}
      <AttemptRows attempts={attempts} cuts={output.kind === 'stored' ? output.cuts : []} phases={phases} domain={domain} baseMs={baseMs} />
      {output.kind === 'gone' && <OutputGone partition={output.partition} />}
    </div>
  );
}

// ---- the table ----

/** How an attempt ended, who ended it, and how its child process exited. */
export function attemptEndText(attempt: Attempt): string {
  const mark = attempt.status.kind === 'live' ? statusLabel(attempt.status.state) : ATTEMPT_MARKS[attemptMarkName(attempt)].label;
  const by = attempt.ended_by === null || attempt.ended_by === 'WORKER' ? '' : ` by ${statusLabel(attempt.ended_by)}`;
  const exit = attempt.exit_kind === null ? '' : ` · ${exitText(attempt.exit_kind, attempt.exit_value)}`;
  return `${mark}${by}${exit}`;
}
