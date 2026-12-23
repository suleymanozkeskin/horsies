// The labels of a log axis over rows of bars, with the ticks between them.

import type { ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import { logMajorTicks, logMinorTicks, logPct, type LogDomain } from '@/lib/duration-axis';
import { formatAxisTick } from '@/lib/format-duration';

/** The space of the bars. The room at its right end is for the time after the
 * longest bar. */
export const TRACK = 'relative mr-16 block';

/** The axis of the bars under it. `what`: what a bar is, for its tooltip. A
 * `narrow` axis labels every second line, so that the labels do not touch. A
 * `flush` axis fills its place: its bars have no time after them. */
export function LogAxis({ domain, what, narrow = false, flush = false }: { domain: LogDomain; what: string; narrow?: boolean; flush?: boolean }): ReactNode {
  return (
    <Hint text={`${what} The axis is a log scale: each labeled line is far more than one step from the line before it.`}>
      <span className={`${flush ? 'relative block' : TRACK} h-6`} data-axis="duration">
        {logMinorTicks(domain).map(ms => (
          <span
            key={ms}
            className="absolute bottom-0 h-[3px] w-px bg-hairline-strong"
            style={{ left: `${logPct(ms, domain)}%` }}
          />
        ))}
        {logMajorTicks(domain).map((ms, place) => (
          <span key={ms} className="absolute bottom-0 h-[5px] w-px bg-tick" style={{ left: `${logPct(ms, domain)}%` }}>
            <span className="absolute bottom-2 left-0 -translate-x-1/2 font-mono text-10 whitespace-nowrap">
              {(!narrow || place % 2 === 1) && formatAxisTick(ms)}
            </span>
          </span>
        ))}
      </span>
    </Hint>
  );
}
