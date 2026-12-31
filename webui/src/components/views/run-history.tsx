// The history of a workflow run: its events on one axis, a lane for each kind,
// and below them each event in words.

import { useMemo, useState, type ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import { PagedList } from '@/components/views/read-states';
import { Key, type KeyItem } from '@/components/views/shared';
import { usePages } from '@/hooks/use-pages';
import { formatMilliseconds, formatTime } from '@/lib/format-duration';
import { historyRows, LANES, TONES, type HistoryRow, type Lane, type StepNames, type Tone } from '@/lib/run-history';
import { timePct, timeTicks, type TimeAxis } from '@/lib/run-timeline';
import { instantMs } from '@/lib/time-text';
import { cn } from '@/lib/utils';
import { changesWithNoEvent } from '@/lib/run-timers';
import { listHistory } from '@/services/api';
import type { HistoryEvent, WorkflowDetail } from '@/types/api';

const PAGE_EVENTS = 100;

const TONE_MARKS: Record<Tone, KeyItem> = {
  started: { label: 'started', color: 'var(--info)', shape: 'dot', hint: 'The run, a step or a wait began, or the run goes on.' },
  arrived: { label: 'arrived', color: 'var(--warning)', shape: 'dot', hint: 'A signal or a command came to the run.' },
  succeeded: { label: 'succeeded, taken', color: 'var(--success)', shape: 'dot', hint: 'A step or the run ended with a value, or a step took a signal.' },
  failed: { label: 'failed', color: 'var(--error)', shape: 'dot', hint: 'A step, a turn or the run ended with an error.' },
  stopped: { label: 'stopped', color: 'var(--cancelled)', shape: 'dot', hint: 'Cancelled, skipped, or not taken before the end.' },
  held: { label: 'held', color: 'var(--quarantine)', shape: 'dot', hint: 'The run is paused or quarantined.' },
  turn: { label: 'turn ended', color: 'var(--foreground)', shape: 'dot', hint: 'The code of the run gave its seat back.' },
  other: { label: 'other', color: 'var(--muted-foreground)', shape: 'dot', hint: 'An event that changes no work.' },
};

const STRIP = 'grid grid-cols-[5rem_minmax(0,1fr)]';
const ROW = 'grid grid-cols-[4.75rem_5.5rem_5.5rem_minmax(0,1fr)] items-baseline gap-x-4';

function Dot({ tone }: { tone: Tone }): ReactNode {
  return <span className="size-2 shrink-0 rounded-full" style={{ background: TONE_MARKS[tone].color }} aria-hidden />;
}

const sinceText = (row: HistoryRow, startMs: number): string => {
  const since = Math.max(row.atMs - startMs, 0);
  return since === 0 ? '0' : `+${formatMilliseconds(since)}`;
};

function Strip({ rows, lanes, axis }: { rows: HistoryRow[]; lanes: readonly Lane[]; axis: TimeAxis }): ReactNode {
  const ticks = timeTicks(axis);
  return (
    <div role="img" aria-label={`${rows.length} events over ${formatMilliseconds(axis.endMs - axis.startMs)}`}>
      <div className={cn(STRIP, 'h-4.5 font-mono text-10 text-muted-foreground')}>
        <span />
        <span className="relative mr-1">
          {ticks.map(({ sinceMs, pct }) => (
            <span key={sinceMs} className="absolute -translate-x-1/2 first:translate-x-0" style={{ left: `${pct}%` }}>
              {sinceMs === 0 ? '0' : formatMilliseconds(sinceMs)}
            </span>
          ))}
        </span>
      </div>
      {lanes.map(lane => (
        <div key={lane} data-lane={lane} className={cn(STRIP, 'h-5.5 items-center border-t border-hairline text-xs')}>
          <span className="text-muted-foreground">{lane}</span>
          <span className="relative mr-1 h-full">
            {ticks.map(({ sinceMs, pct }) => (
              <span key={sinceMs} className="absolute inset-y-0 w-px bg-hairline" style={{ left: `${pct}%` }} />
            ))}
            {rows.map((row, place) =>
              row.lane === lane ? (
                <Hint
                  key={place}
                  text={`${formatTime(new Date(row.atMs).toISOString())}, ${sinceText(row, axis.startMs)}: ${row.text}`}
                  className="absolute top-1/2 size-2.25 -translate-1/2 rounded-full ring-2 ring-background"
                  style={{ left: `${timePct(axis, row.atMs)}%`, background: TONE_MARKS[row.tone].color }}
                />
              ) : null
            )}
          </span>
        </div>
      ))}
    </div>
  );
}

function LaneChips({ rows, lanes, chosen, onChoose }: { rows: HistoryRow[]; lanes: readonly Lane[]; chosen: Lane | null; onChoose: (lane: Lane | null) => void }): ReactNode {
  return (
    <div className="flex flex-wrap gap-1.5" role="group" aria-label="Kinds of events">
      {lanes.map(lane => (
        <button
          key={lane}
          type="button"
          aria-pressed={chosen === lane}
          title={`Only the events of the kind: ${lane}`}
          onClick={() => onChoose(chosen === lane ? null : lane)}
          className={cn(
            'inline-flex h-6 items-center gap-1 rounded-full border border-hairline-strong px-2 text-xs focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-ring',
            chosen === lane ? 'bg-accent-surface ring-2 ring-ring' : 'hover:bg-surface-hover'
          )}
        >
          {lane}
          <span className="font-semibold tabular-nums">{rows.filter(row => row.lane === lane).length}</span>
        </button>
      ))}
    </div>
  );
}

function Rows({ rows, startMs }: { rows: HistoryRow[]; startMs: number }): ReactNode {
  return (
    <ol aria-label="Events">
      {rows.map((row, place) => (
        <li key={place} className={cn(ROW, 'min-h-6.5 border-t border-hairline py-1 text-13')}>
          <span className="font-mono text-xs tabular-nums">{formatTime(new Date(row.atMs).toISOString())}</span>
          <span className="text-right font-mono text-xs text-muted-foreground tabular-nums">{sinceText(row, startMs)}</span>
          <span className="text-muted-foreground">{row.lane}</span>
          <span className="flex min-w-0 items-baseline gap-2">
            <Dot tone={row.tone} />
            <span className="min-w-0 break-words">{row.text}</span>
          </span>
        </li>
      ))}
    </ol>
  );
}

/** The names of the steps that `detail` has. A step of an ended segment has none. */
const stepNames = ({ steps }: WorkflowDetail): StepNames =>
  new Map(
    steps.flatMap(step => {
      const name = step.node_id ?? step.published_name ?? step.name;
      return name === null ? [] : [[step.step_seq, name] as const];
    })
  );

export function RunHistory({ detail, nowMs }: { detail: WorkflowDetail; nowMs: number }): ReactNode {
  const { run } = detail;
  const [chosen, setChosen] = useState<Lane | null>(null);
  const runId = run.workflow_run_id;
  const pages = usePages<HistoryEvent>(['workflow-history', runId], { size: PAGE_EVENTS }, params => listHistory(runId, params), () => changesWithNoEvent(detail));
  const names = useMemo(() => stepNames(detail), [detail]);
  const rows = historyRows(pages.entries, names, instantMs);
  const lanes = LANES.filter(lane => rows.some(row => row.lane === lane));
  const shown = chosen === null ? rows : rows.filter(row => row.lane === chosen);
  const startMs = instantMs(run.started_at);
  // With more pages to load, the axis ends at the last event that is here.
  const lastMs = rows.at(-1)?.atMs ?? startMs;
  const endMs = pages.hasMore || run.ended_at !== null ? lastMs : Math.max(nowMs, lastMs);
  return (
    <section className="flex flex-col gap-3" aria-label="History">
      <PagedList pages={pages} noun="no event">
        <div className="flex flex-col gap-3">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <Key items={TONES.filter(tone => rows.some(row => row.tone === tone)).map(tone => TONE_MARKS[tone])} />
            <LaneChips rows={rows} lanes={lanes} chosen={chosen} onChoose={setChosen} />
          </div>
          <Strip rows={shown} lanes={chosen === null ? lanes : [chosen]} axis={{ startMs, endMs: Math.max(endMs, startMs + 1), cuts: [] }} />
          <Rows rows={shown} startMs={startMs} />
        </div>
      </PagedList>
    </section>
  );
}
