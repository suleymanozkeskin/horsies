// The load of a worker over time: its busy seats, its memory and its CPU, over
// an hour, a day or a week. A line ends where the worker wrote no snapshot.

import { useState, type PointerEvent, type ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';

import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group';
import { ReadPart } from '@/components/views/read-states';
import { Key, markStyle, type KeyItem } from '@/components/views/shared';
import { clockSecondTextFrom, dateLineText } from '@/lib/clock-text';
import { areaPath, axisTop, linePath, linesOf, middleMs, nearestPoint, sinceStart, xOf } from '@/lib/load-chart';
import { SNAPSHOT_REFRESH_MS } from '@/lib/refresh-timers';
import { instantMs } from '@/lib/time-text';
import { getWorkerHistory } from '@/services/api';
import { LOAD_WINDOWS, type LoadWindow } from '@/types/server-codes';
import type { LoadPoint, WorkerLoad } from '@/types/api';

const BYTES_PER_MIB = 1_048_576;
const MILLICORES_PER_PERCENT = 10;

const WINDOW_LABEL: Record<LoadWindow, string> = { HOUR: 'hour', DAY: 'day', WEEK: 'week' };

/** One line of a chart. */
interface Series extends KeyItem {
  valueOf: (point: LoadPoint) => number | null;
  /** `area` fills the space under the line. */
  mark: 'area' | 'line';
}

interface Chart {
  title: string;
  series: Series[];
  /** The text of a value of this chart. */
  textOf: (value: number) => string;
}

const countText = (value: number): string => String(Math.round(value * 10) / 10);

const CHARTS: Chart[] = [
  {
    title: 'seats',
    textOf: countText,
    series: [
      {
        label: 'busy, mean',
        color: 'var(--info)',
        mark: 'area',
        hint: 'The seats that held a running attempt or a running turn, as the mean of the time under the point.',
        valueOf: point => point.seats_busy_mean,
      },
      {
        label: 'busy, most',
        color: 'var(--info)',
        style: 'line',
        mark: 'line',
        hint: 'The most seats that were busy at once in the time under the point.',
        valueOf: point => point.seats_busy,
      },
      {
        label: 'claimed',
        color: 'var(--warning)',
        style: 'line',
        mark: 'line',
        hint: 'The attempts that the worker held and that waited for a seat.',
        valueOf: point => point.attempts_claimed,
      },
      {
        label: 'all seats',
        color: 'var(--muted-foreground)',
        style: 'dashed line',
        mark: 'line',
        hint: 'The seats that the worker has.',
        valueOf: point => point.seats,
      },
    ],
  },
  {
    title: 'memory',
    textOf: value => `${Math.round(value).toLocaleString()} MiB`,
    series: [
      {
        label: 'child processes',
        color: 'var(--success)',
        style: 'line',
        mark: 'line',
        hint: 'The resident memory of the child processes of the worker together.',
        valueOf: point => (point.children_memory_bytes === null ? null : point.children_memory_bytes / BYTES_PER_MIB),
      },
      {
        label: 'worker process',
        color: 'var(--foreground)',
        style: 'line',
        mark: 'line',
        hint: 'The resident memory of the worker process, without its child processes.',
        valueOf: point => (point.memory_bytes === null ? null : point.memory_bytes / BYTES_PER_MIB),
      },
    ],
  },
  {
    title: 'CPU',
    textOf: value => `${countText(value)}%`,
    series: [
      {
        label: 'child processes',
        color: 'var(--success)',
        style: 'line',
        mark: 'line',
        hint: 'The CPU time of the child processes of the worker together. 100% is one core.',
        valueOf: point => (point.children_cpu_millicores === null ? null : point.children_cpu_millicores / MILLICORES_PER_PERCENT),
      },
      {
        label: 'worker process',
        color: 'var(--foreground)',
        style: 'line',
        mark: 'line',
        hint: 'The CPU time of the worker process, without its child processes. 100% is one core.',
        valueOf: point => (point.cpu_millicores === null ? null : point.cpu_millicores / MILLICORES_PER_PERCENT),
      },
    ],
  },
];

/** The highest value that a chart draws; `null` when no snapshot has one. */
export function mostOf(chart: Chart, load: WorkerLoad): number | null {
  return load.points
    .flatMap(point => chart.series.map(series => series.valueOf(point)))
    .reduce<number | null>((most, value) => (value === null ? most : Math.max(most ?? 0, value)), null);
}

/** The values of a chart at one point, in words. */
function pointWords(chart: Chart, point: LoadPoint): string[] {
  return chart.series.map(series => {
    const value = series.valueOf(point);
    return `${series.label} ${value === null ? 'not measured' : chart.textOf(value)}`;
  });
}

function Lines({ chart, load, top }: { chart: Chart; load: WorkerLoad; top: number }): ReactNode {
  return (
    <svg viewBox="0 0 100 100" preserveAspectRatio="none" className="absolute inset-0 size-full" aria-hidden>
      {chart.series.map(series =>
        linesOf(load, series.valueOf).map((line, at) => (
          <g key={`${series.label} ${at}`} data-series={series.label}>
            {series.mark === 'area' && <path d={areaPath(line, top)} fill={series.color} opacity={0.3} />}
            {series.mark === 'line' && (
              <path
                d={linePath(line, top)}
                fill="none"
                stroke={series.color}
                strokeWidth={1.5}
                strokeDasharray={series.style === 'dashed line' ? '6 4' : undefined}
                vectorEffect="non-scaling-stroke"
              />
            )}
          </g>
        ))
      )}
    </svg>
  );
}

/** The values under the pointer, at their time. */
function Reading({ load, point, words }: { load: WorkerLoad; point: LoadPoint; words: readonly string[] }): ReactNode {
  const x = xOf(load, middleMs(load, point));
  return (
    <>
      <span className="absolute inset-y-0 w-px bg-tick" style={{ left: `${x}%` }} aria-hidden />
      <span
        className="pointer-events-none absolute top-1 z-10 flex flex-col rounded-md bg-popover px-2 py-1 text-11 whitespace-nowrap text-popover-foreground shadow-md"
        style={x > 60 ? { right: `${100 - x}%`, marginRight: 8 } : { left: `${x}%`, marginLeft: 8 }}
        role="status"
      >
        <span className="font-mono">{clockSecondTextFrom(instantMs(load.until), instantMs(point.from))}</span>
        {words.map(each => (
          <span key={each}>{each}</span>
        ))}
      </span>
    </>
  );
}

/** The place of the pointer over a chart, 0 to 100; `null` while it is not there. */
function usePointerPlace(): { x: number | null; follow: (event: PointerEvent<HTMLElement>) => void; leave: () => void } {
  const [x, setX] = useState<number | null>(null);
  const follow = (event: PointerEvent<HTMLElement>): void => {
    const box = event.currentTarget.getBoundingClientRect();
    setX(box.width === 0 ? null : ((event.clientX - box.left) / box.width) * 100);
  };
  return { x, follow, leave: () => setX(null) };
}

export function LoadChart({ chart, load }: { chart: Chart; load: WorkerLoad }): ReactNode {
  const { x, follow, leave } = usePointerPlace();
  const most = mostOf(chart, load);
  if (most === null) {
    return null;
  }
  const top = axisTop(most);
  const point = x === null ? null : nearestPoint(load, x);
  const latest = load.points.at(-1)!;
  return (
    <figure className="flex flex-col gap-1">
      <figcaption className="flex justify-between text-11 text-muted-foreground">
        <span className="font-semibold">{chart.title}</span>
        <span className="font-mono">{chart.textOf(top)}</span>
      </figcaption>
      <div
        className="relative h-24 border-y border-hairline"
        role="img"
        aria-label={`${chart.title}, latest: ${pointWords(chart, latest).join(', ')}`}
        onPointerMove={follow}
        onPointerLeave={leave}
      >
        <Lines chart={chart} load={load} top={top} />
        {point !== null && <Reading load={load} point={point} words={pointWords(chart, point)} />}
      </div>
      <Key items={chart.series} />
    </figure>
  );
}

const BUSY_SEATS: KeyItem = { label: 'busy seats', color: 'var(--info)', style: 'line', hint: 'The most seats that were busy at once in the time under a point.' };
const ALL_SEATS: KeyItem = { label: 'all', color: 'var(--muted-foreground)', style: 'dashed line', hint: 'The seats that the worker has.' };

/** The busy seats of one worker over the last hour or since its start, on an
 * axis that ends at all its seats. */
export function BusyChart({ load }: { load: WorkerLoad }): ReactNode {
  const { x, follow, leave } = usePointerPlace();
  const latest = load.points.at(-1);
  if (latest === undefined) {
    return <p className="text-11 text-muted-foreground">no load in the last hour</p>;
  }
  const top = Math.max(1, ...load.points.map(point => point.seats));
  const point = x === null ? null : nearestPoint(load, x);
  const untilMs = instantMs(load.until);
  return (
    <figure className="flex flex-col gap-0.5 text-10 text-muted-foreground">
      <Key items={[BUSY_SEATS, ALL_SEATS]} />
      <div className="mt-1 grid grid-cols-[auto_minmax(0,1fr)] gap-x-1.5 font-mono tabular-nums">
        <span className="flex flex-col justify-between text-right leading-none" aria-hidden>
          <span>{top.toLocaleString('en-US')}</span>
          <span>0</span>
        </span>
        <div
          className="relative h-12 border-b border-hairline-strong"
          role="img"
          aria-label={`busy seats, latest: ${latest.seats_busy} of ${latest.seats}`}
          onPointerMove={follow}
          onPointerLeave={leave}
        >
          <span className="absolute inset-x-0 top-0 h-0.5" style={markStyle(ALL_SEATS)} aria-hidden />
          <svg viewBox="0 0 100 100" preserveAspectRatio="none" className="absolute inset-0 size-full overflow-visible" aria-hidden>
            {linesOf(load, each => each.seats_busy).map((line, at) => (
              <path key={at} d={linePath(line, top)} fill="none" stroke={BUSY_SEATS.color} strokeWidth={1.5} vectorEffect="non-scaling-stroke" />
            ))}
          </svg>
          {point !== null && <Reading load={load} point={point} words={[`${point.seats_busy} of ${point.seats} busy`]} />}
        </div>
        <span />
        <span className="flex justify-between pt-0.5" aria-hidden>
          <span>{clockSecondTextFrom(untilMs, instantMs(load.from))}</span>
          <span>{clockSecondTextFrom(untilMs, untilMs)}</span>
        </span>
      </div>
    </figure>
  );
}

/** The start, the middle and the end of the window. */
function TimeAxis({ load }: { load: WorkerLoad }): ReactNode {
  const [fromMs, untilMs] = [instantMs(load.from), instantMs(load.until)];
  return (
    <div className="flex justify-between font-mono text-10 text-muted-foreground">
      {[fromMs, (fromMs + untilMs) / 2, untilMs].map(atMs => (
        <span key={atMs}>{clockSecondTextFrom(untilMs, atMs)}</span>
      ))}
    </div>
  );
}

export function WorkerLoadCharts({ load }: { load: WorkerLoad }): ReactNode {
  if (load.points.length === 0) {
    return <p className="text-sm text-muted-foreground">No snapshot in this {WINDOW_LABEL[load.window]}.</p>;
  }
  return (
    <div className="flex flex-col gap-3">
      <p className="text-xs text-muted-foreground">{dateLineText(instantMs(load.until))}</p>
      {CHARTS.map(chart => (
        <LoadChart key={chart.title} chart={chart} load={load} />
      ))}
      <TimeAxis load={load} />
    </div>
  );
}

/** The load of the worker `workerId`, with the choice of the window. */
export function WorkerLoadPanel({ workerId, startedAt }: { workerId: number; startedAt: string | null }): ReactNode {
  const [window, setWindow] = useState<LoadWindow>('HOUR');
  const query = useQuery({
    queryKey: ['worker-history', workerId, window],
    queryFn: () => getWorkerHistory(workerId, window),
    refetchInterval: SNAPSHOT_REFRESH_MS,
  });
  return (
    <div className="flex flex-col gap-2" aria-label={`Load of worker ${workerId}`} role="group">
      <ToggleGroup
        type="single"
        value={window}
        onValueChange={value => LOAD_WINDOWS.filter(each => each === value).forEach(setWindow)}
        aria-label="How far back"
        className="self-start"
      >
        {LOAD_WINDOWS.map(each => (
          <ToggleGroupItem key={each} value={each} size="sm">
            {WINDOW_LABEL[each]}
          </ToggleGroupItem>
        ))}
      </ToggleGroup>
      <ReadPart query={query}>{load => <WorkerLoadCharts load={sinceStart(load, startedAt)} />}</ReadPart>
    </div>
  );
}
