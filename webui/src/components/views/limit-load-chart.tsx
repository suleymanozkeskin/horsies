// The load of a run limit over time: the places of its keys above, the runs in
// line below, on one time axis with one pointer line.

import { useState, type KeyboardEvent, type PointerEvent, type ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import { Key, markStyle, type KeyItem } from '@/components/views/shared';
import { clockSecondTextFrom } from '@/lib/clock-text';
import { formatAxisTick, formatMilliseconds } from '@/lib/format-duration';
import { nearestPlace, type LoadLines } from '@/lib/limit-load';
import { areaPath, linePath, type ChartPoint } from '@/lib/load-chart';
import { timeTicks } from '@/lib/run-timeline';
import { cn } from '@/lib/utils';

export const HELD: KeyItem = { label: 'held', color: 'var(--info)', hint: 'Places whose holder may run.' };
export const COOLING: KeyItem = {
  label: 'cools down',
  color: 'var(--info)',
  style: 'hatched',
  hint: 'Places that no run may use yet: the cool-down of the limit is not over.',
};
const CEILING: KeyItem = {
  label: 'ceiling of the keys in use',
  color: 'var(--muted-foreground)',
  style: 'dashed line',
  hint: 'The most places that the keys in use at that time could give. After an operator lowers the bound, the held places can stand above it: a run keeps its place.',
};
export const IN_LINE: KeyItem = { label: 'in line', color: 'var(--warning)', hint: 'Runs that wait for a place.' };

/** The band between two lines, as the outline of a CSS shape. An SVG pattern
 * would stretch with the drawing, so the stripes are a CSS background. */
const bandShape = (upper: ChartPoint[], lower: ChartPoint[], top: number): string =>
  `polygon(${[...upper, ...[...lower].reverse()].map(({ x, value }) => `${x}% ${100 - (value / top) * 100}%`).join(', ')})`;

function Panel({ top, className, label, children }: { top: number; className: string; label: string; children: ReactNode }): ReactNode {
  return (
    <div className="grid grid-cols-[3rem_minmax(0,1fr)]">
      <div className={cn('flex flex-col justify-between pr-2 text-right font-mono text-10 leading-none text-muted-foreground', className)} aria-hidden>
        {[top, top / 2, 0].map(value => (
          <span key={value} className="-my-1">
            {value.toLocaleString('en-US')}
          </span>
        ))}
      </div>
      <svg viewBox="0 0 100 100" preserveAspectRatio="none" className={cn('w-full overflow-visible', className)} role="img" aria-label={label}>
        {[0, 50, 100].map(y => (
          <line key={y} x1="0" x2="100" y1={y} y2={y} stroke="var(--hairline)" vectorEffect="non-scaling-stroke" />
        ))}
        {children}
      </svg>
    </div>
  );
}

function PlacesPanel({ lines }: { lines: LoadLines }): ReactNode {
  const { held, taken, ceiling, placesTop } = lines;
  return (
    <div className="relative">
      <Panel top={placesTop} className="h-32" label="Places over time">
        <path d={areaPath(held, placesTop)} fill={HELD.color} />
        {/* A light line under the dashes keeps them visible on the held places. */}
        <path d={linePath(ceiling, placesTop)} fill="none" stroke="var(--background)" strokeWidth="3.5" vectorEffect="non-scaling-stroke" />
        <path d={linePath(ceiling, placesTop)} fill="none" stroke={CEILING.color} strokeWidth="1.5" strokeDasharray="4 3" vectorEffect="non-scaling-stroke" />
      </Panel>
      <span className="absolute inset-y-0 right-0 left-12" style={{ ...markStyle(COOLING), clipPath: bandShape(taken, held, placesTop) }} aria-hidden />
    </div>
  );
}

function LinePanel({ lines: { waiting, waitingTop } }: { lines: LoadLines }): ReactNode {
  return (
    <Panel top={waitingTop} className="h-20" label="Runs in line over time">
      <path d={areaPath(waiting, waitingTop)} fill={IN_LINE.color} opacity="0.16" />
      <path d={linePath(waiting, waitingTop)} fill="none" stroke={IN_LINE.color} strokeWidth="2" vectorEffect="non-scaling-stroke" />
    </Panel>
  );
}

/** The values at one point in time, beside the pointer line. */
function Pointer({ lines, place }: { lines: LoadLines; place: number }): ReactNode {
  const at = lines.held[place]!;
  const taken = lines.taken[place]!.value;
  const atMs = lines.startMs + ((lines.endMs - lines.startMs) * at.x) / 100;
  const rows: [KeyItem, number][] = [
    [HELD, at.value],
    [COOLING, taken - at.value],
    [CEILING, lines.ceiling[place]!.value],
    [IN_LINE, lines.waiting[place]!.value],
  ];
  return (
    <div className="pointer-events-none absolute inset-y-0 left-12 right-0" aria-live="polite">
      <span className="absolute inset-y-0 w-px bg-tick" style={{ left: `${at.x}%` }} aria-hidden />
      <div
        className={cn('glass-window absolute top-6 z-10 flex w-52 flex-col gap-1 rounded-lg p-2.5 text-xs', at.x > 60 ? '-translate-x-[calc(100%+8px)]' : 'translate-x-2')}
        style={{ left: `${at.x}%` }}
      >
        <span className="font-mono text-muted-foreground">{clockSecondTextFrom(lines.startMs, atMs)}</span>
        {rows.map(([item, value]) => (
          <span key={item.label} className="flex justify-between gap-3">
            {item.label}
            <b className="tabular-nums">{value.toLocaleString('en-US')}</b>
          </span>
        ))}
      </div>
    </div>
  );
}

/** `windowRuns`: how many task runs the load was read from. */
export function LimitLoadChart({ lines, windowRuns }: { lines: LoadLines; windowRuns: number }): ReactNode {
  const [place, setPlace] = useState<number | null>(null);
  const last = lines.held.length - 1;
  const follow = (event: PointerEvent<HTMLDivElement>): void => {
    const plot = event.currentTarget.querySelector('svg')!.getBoundingClientRect();
    setPlace(nearestPlace(lines.held, ((event.clientX - plot.left) / plot.width) * 100));
  };
  const step = (event: KeyboardEvent): void => {
    const by = event.key === 'ArrowLeft' ? -1 : event.key === 'ArrowRight' ? 1 : 0;
    if (by !== 0) {
      event.preventDefault();
      setPlace(Math.min(Math.max((place ?? last) + by, 0), last));
    }
  };
  return (
    <section className="flex flex-col gap-3" aria-label="Load over time">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h3 className="text-sm font-semibold">Places</h3>
        <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs">
          <Hint
text={`The time since the oldest of the newest ${windowRuns.toLocaleString('en-US')} task runs was sent. The runs that waited before it and still wait are in the line for the whole time. Workflow runs count too.`}
            className="font-semibold"
          >
            last {formatMilliseconds(lines.endMs - lines.startMs)}
          </Hint>
          <Key items={[HELD, COOLING, CEILING, IN_LINE]} />
        </div>
      </div>
      <div
        className="relative flex flex-col gap-4 focus-visible:outline-2 focus-visible:outline-ring"
        role="group"
        aria-label="Places and line over time. The arrow keys move along the time."
        tabIndex={0}
        onPointerMove={follow}
        onPointerLeave={() => setPlace(null)}
        onKeyDown={step}
        onBlur={() => setPlace(null)}
      >
        <PlacesPanel lines={lines} />
        <LinePanel lines={lines} />
        {place !== null && <Pointer lines={lines} place={Math.min(place, last)} />}
      </div>
      <div className="relative -mt-2 ml-12 h-4 font-mono text-10 text-muted-foreground" aria-hidden>
        {timeTicks({ startMs: lines.startMs, endMs: lines.endMs, cuts: [] }).map(({ sinceMs, pct }) => (
          <span key={sinceMs} className={cn('absolute whitespace-nowrap', pct > 1 && '-translate-x-1/2')} style={{ left: `${pct}%` }}>
            {sinceMs === 0 ? '0' : formatAxisTick(sinceMs)}
          </span>
        ))}
      </div>
    </section>
  );
}

/** The line of a limit over time, small. */
export function LineSpark({ lines: { waiting, waitingTop } }: { lines: LoadLines }): ReactNode {
  return (
    <svg viewBox="0 0 100 100" preserveAspectRatio="none" className="h-6 w-full overflow-visible" aria-hidden>
      <path d={areaPath(waiting, waitingTop)} fill={IN_LINE.color} opacity="0.18" />
      <path d={linePath(waiting, waitingTop)} fill="none" stroke={IN_LINE.color} strokeWidth="2" vectorEffect="non-scaling-stroke" />
    </svg>
  );
}
