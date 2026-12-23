// The segments of a long durable function: how long each one was open. The
// steps of the current one stand in the timeline below.

import type { ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import { Key, type KeyItem } from '@/components/views/shared';
import { clockSecondTextFrom } from '@/lib/clock-text';
import { formatMilliseconds } from '@/lib/format-duration';
import type { SegmentSpan } from '@/lib/run-timeline';
import { cn } from '@/lib/utils';

/** The most segments in the drawing: the newest ones. */
const SHOWN_SEGMENTS = 22;

const EARLIER: KeyItem = { label: 'how long a segment was open', color: 'var(--muted-foreground)', hint: 'An ended segment. Its steps stay in the record and are not loaded here.' };
const CURRENT: KeyItem = { label: 'the current segment', color: 'var(--info)', hint: 'The segment whose steps stand below.' };

export function segmentWords({ segment, fromMs, toMs, isOpen }: SegmentSpan, baseMs: number): string {
  const time = `${formatMilliseconds(toMs - fromMs)}${isOpen ? ' so far' : ''}`;
  return `segment ${segment}: ${time}, ${clockSecondTextFrom(baseMs, fromMs)} to ${isOpen ? 'now' : clockSecondTextFrom(baseMs, toMs)}`;
}

export function Segments({ spans, baseMs }: { spans: SegmentSpan[]; baseMs: number }): ReactNode {
  const shown = spans.slice(-SHOWN_SEGMENTS);
  const longest = Math.max(...shown.map(({ fromMs, toMs }) => toMs - fromMs), 1);
  return (
    <div className="flex flex-col gap-2">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h3 className="text-sm font-semibold">
          Segments{' '}
          {spans.length > shown.length && <span className="font-normal text-muted-foreground">the newest {shown.length}</span>}
        </h3>
        <Key items={[EARLIER, CURRENT]} />
      </div>
      <ol className="flex gap-1 overflow-x-auto p-0.5" aria-label="Segments">
        {shown.map((span, place) => {
          const isCurrent = place === shown.length - 1;
          const words = segmentWords(span, baseMs);
          return (
            <li key={span.segment} className="max-w-20 min-w-11 flex-1" aria-current={isCurrent ? 'true' : undefined}>
              <Hint text={words} className={cn('flex flex-col items-center gap-1 rounded-lg p-1.5 text-10', isCurrent && 'bg-accent-surface ring-2 ring-ring')}>
                <span className="sr-only">{words}</span>
                <span className="flex h-14 w-full items-end justify-center border-b border-hairline-strong" aria-hidden>
                  <span
                    className={cn('block w-3/5 min-w-3 rounded-t-sm', !isCurrent && 'opacity-55')}
                    style={{ height: `${((span.toMs - span.fromMs) / longest) * 100}%`, background: isCurrent ? CURRENT.color : EARLIER.color }}
                  />
                </span>
                <span className="font-mono text-xs font-semibold" aria-hidden>
                  {span.segment}
                </span>
                <span className="font-mono text-muted-foreground" aria-hidden>
                  {formatMilliseconds(span.toMs - span.fromMs)}
                </span>
              </Hint>
            </li>
          );
        })}
      </ol>
    </div>
  );
}
