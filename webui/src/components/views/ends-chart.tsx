// The ends of the newest runs over time: one stack for each part of the time
// of the window, with the counts of a stack in its tooltip.

import type { ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import type { KeyItem } from '@/components/views/shared';
import { clockSecondTextFrom } from '@/lib/clock-text';
import { instantMs } from '@/lib/time-text';
import { cn } from '@/lib/utils';
import type { EndsPart } from '@/types/api';

type EndField = 'completed' | 'failed' | 'cancelled' | 'deadline_passed';

/** The parts of a stack from the bottom up. */
const STACK: { field: EndField; item: KeyItem }[] = [
  { field: 'completed', item: { label: 'completed', color: 'var(--success)', hint: 'The run completed.' } },
  { field: 'failed', item: { label: 'failed', color: 'var(--error)', hint: 'The run failed after its last attempt.' } },
  { field: 'cancelled', item: { label: 'cancelled', color: 'var(--cancelled)', hint: 'The run was cancelled.' } },
  {
    field: 'deadline_passed',
    item: { label: 'deadline passed', color: 'var(--warning-dark)', hint: 'An attempt did not begin by its latest start.' },
  },
];

const totalOf = (part: EndsPart): number => STACK.reduce((sum, { field }) => sum + part[field], 0);

/** The entries of the key: only the ends that the chart has. */
export const endsKey = (ends: EndsPart[]): KeyItem[] =>
  STACK.filter(({ field }) => ends.some(part => part[field] > 0)).map(({ item }) => item);

/** Every fact of one stack in one line. */
export function partWords(part: EndsPart, baseMs: number): string {
  const counts = STACK.filter(({ field }) => part[field] > 0).map(({ field, item }) => `${part[field]} ${item.label}`);
  return `from ${clockSecondTextFrom(baseMs, instantMs(part.from))}: ${counts.length === 0 ? 'no run ended' : counts.join(', ')}`;
}

/** The labels under the chart: the first part, the middle and the last. */
function AxisLabels({ ends, baseMs }: { ends: EndsPart[]; baseMs: number }): ReactNode {
  const marks = [ends[0], ends[Math.floor(ends.length / 2)], ends.at(-1)];
  return (
    <div className="flex justify-between font-mono text-10 text-muted-foreground" aria-hidden>
      {marks.map((part, place) => (
        <span key={place}>{part === undefined ? '' : clockSecondTextFrom(baseMs, instantMs(part.from))}</span>
      ))}
    </div>
  );
}

export function EndsChart({ ends }: { ends: EndsPart[] }): ReactNode {
  const first = ends[0];
  if (first === undefined) {
    return null;
  }
  const baseMs = instantMs(first.from);
  const tallest = Math.max(...ends.map(totalOf), 1);
  return (
    <div className="flex min-w-0 flex-col gap-1">
      <div className="flex h-16 items-end gap-0.5 border-b border-hairline-strong" role="group" aria-label="Ended runs over time">
        {ends.map(part => {
          const words = partWords(part, baseMs);
          return (
            <Hint key={part.from} text={words} className="flex h-full min-w-0 flex-1 flex-col-reverse gap-0.5 hover:bg-surface-hover">
              <span className="sr-only">{words}</span>
              {STACK.filter(({ field }) => part[field] > 0).map(({ field, item }) => (
                <span
                  key={field}
                  className={cn('block min-h-[3px] w-full shrink-0', field === 'completed' && 'opacity-75')}
                  style={{ height: `${(part[field] / tallest) * 82}%`, background: item.color }}
                  aria-hidden
                />
              ))}
            </Hint>
          );
        })}
      </div>
      <AxisLabels ends={ends} baseMs={baseMs} />
    </div>
  );
}
