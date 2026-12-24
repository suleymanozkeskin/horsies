// The due work of the last 15 minutes: what waited for a seat, and what for a
// cap. The web server counts it at each interval, with no page open too; that
// is its one read that answers no request (`core/src/web/due_history.rs`). So
// the line is here when somebody opens the page to see what happened.

import type { ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import { WAIT_MARKS } from '@/components/views/queues-panel';
import { Key, markStyle, type KeyItem } from '@/components/views/shared';
import { usePointerPlace } from '@/hooks/use-pointer-place';
import { dueStretches, dueTop, layerOf, nearestDue, totalPoints, type DueAt } from '@/lib/due-history';
import { settingTime } from '@/lib/started-with';
import { wholeSeconds } from '@/lib/worker-health';
import type { DueHistory } from '@/types/api';

const LAYERS = ['cap', 'seat'] as const;

const ABOUT = 'The due tasks and turns of all queues that are not paused. The web server counts them, and its line is empty after its start.';

/** The line on top of the two layers. */
const ALL_DUE: KeyItem = { label: 'all due work', color: 'var(--foreground)', style: 'line', hint: 'The work that waits for a seat and the work that waits for the cap, together.' };

function Reading({ at }: { at: DueAt }): ReactNode {
  return (
    <>
      <span className="absolute inset-y-0 w-px bg-tick" style={{ left: `${at.x}%` }} aria-hidden />
      <span
        className="pointer-events-none absolute top-0 z-10 flex flex-col rounded-md bg-popover px-2 py-1 text-11 whitespace-nowrap text-popover-foreground shadow-md"
        style={at.x > 50 ? { right: `${100 - at.x}%`, marginRight: 8 } : { left: `${at.x}%`, marginLeft: 8 }}
        role="status"
      >
        <span>{wholeSeconds(at.ageMs)} ago</span>
        {LAYERS.map(layer => (
          <span key={layer} className="tabular-nums">
            <b className="font-mono">
              {at.pastLimit ? '≥' : ''}
              {at[layer].toLocaleString('en-US')}
            </b>{' '}
            {WAIT_MARKS[layer].label}
          </span>
        ))}
        <span className="tabular-nums">
          <b className="font-mono">
            {at.pastLimit ? '≥' : ''}
            {(at.seat + at.cap).toLocaleString('en-US')}
          </b>{' '}
          {ALL_DUE.label}
        </span>
      </span>
    </>
  );
}

function Stretch({ stretch, top }: { stretch: DueAt[]; top: number }): ReactNode {
  return (
    <>
      {LAYERS.map(layer => (
        <span
          key={layer}
          data-layer={layer}
          className="absolute inset-0 opacity-60"
          style={{ ...markStyle(WAIT_MARKS[layer]), clipPath: layerOf(stretch, layer, top) }}
          aria-hidden
        />
      ))}
      <svg viewBox="0 0 100 100" preserveAspectRatio="none" className="absolute inset-0 size-full overflow-visible" aria-hidden>
        <polyline points={totalPoints(stretch, top)} fill="none" stroke={ALL_DUE.color} strokeWidth={1.25} vectorEffect="non-scaling-stroke" />
      </svg>
    </>
  );
}

export function DueChart({ history }: { history: DueHistory }): ReactNode {
  const { x, follow, leave } = usePointerPlace();
  const stretches = dueStretches(history);
  const top = dueTop(stretches);
  const at = x === null ? null : nearestDue(stretches, x);
  const latest = stretches.at(-1)?.at(-1);
  const window = settingTime(history.window_ms);
  const words = latest === undefined ? 'no count yet' : `latest: ${latest.seat} wait for a seat, ${latest.cap} wait for the cap`;
  return (
    <figure className="flex min-w-0 flex-col gap-1">
      <figcaption className="flex flex-wrap items-center justify-between gap-x-4 gap-y-1">
        <Hint text={ABOUT} className="text-sm font-semibold">
          Due work, last {window}
        </Hint>
        <Key items={[ALL_DUE, WAIT_MARKS.seat, WAIT_MARKS.cap]} />
      </figcaption>
      <div className="grid grid-cols-[auto_minmax(0,1fr)] gap-x-1.5 font-mono text-10 text-muted-foreground tabular-nums">
        <span className="flex flex-col justify-between text-right leading-none" aria-hidden>
          <span>{top.toLocaleString('en-US')}</span>
          <span>0</span>
        </span>
        <div className="relative h-16 border-t border-b border-t-hairline border-b-hairline-strong" role="img" aria-label={`Due work of the last ${window}, ${words}`} onPointerMove={follow} onPointerLeave={leave}>
          {stretches.map(stretch => (
            <Stretch key={stretch[0]!.ageMs} stretch={stretch} top={top} />
          ))}
          {at !== null && <Reading at={at} />}
        </div>
        <span />
        <span className="flex justify-between pt-0.5" aria-hidden>
          {[1, 2 / 3, 1 / 3].map(share => (
            <span key={share}>{settingTime(history.window_ms * share)} ago</span>
          ))}
          <span>now</span>
        </span>
      </div>
    </figure>
  );
}
