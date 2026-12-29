// The model of a row of the schedules: what each fire became, and which of the
// coming fires have room on the axis. Pure.

import { nowPct, type NowAxis } from '@/lib/now-axis';
import { instantMs } from '@/lib/time-text';
import type { ScheduleFire } from '@/types/api';

/** What a fire became. */
export const FIRE_RESULTS = ['completed', 'open', 'quarantined', 'failed', 'cancelled', 'deadline passed', 'refused'] as const;
export type FireResult = (typeof FIRE_RESULTS)[number];

export function fireResult(fire: ScheduleFire): FireResult {
  if (fire.kind === 'REFUSED') {
    return 'refused';
  }
  const { run } = fire;
  if (run.kind === 'OPEN') {
    return run.state.startsWith('QUARANTINED') ? 'quarantined' : 'open';
  }
  switch (run.end_kind) {
    case 'COMPLETED':
      return 'completed';
    case 'FAILED':
      return 'failed';
    case 'CANCELLED':
      return 'cancelled';
    case 'DEADLINE_PASSED':
      return 'deadline passed';
  }
}

/** The least distance of two coming fires on the axis, in percent. */
const GAP_PCT = 1.35;

export interface ComingFires {
  drawn: { at: string; pct: number }[];
  /** Where the line of the fires without a mark starts. `null`: each has one. */
  restFromPct: number | null;
}

/** The coming fires that have room, the first one always. */
export function comingFires(nextFires: string[], axis: NowAxis, nowMs: number): ComingFires {
  const drawn: ComingFires['drawn'] = [];
  for (const at of nextFires) {
    const distance = instantMs(at) - nowMs;
    const pct = nowPct(axis, Math.max(distance, 1));
    const last = drawn.at(-1);
    if (last !== undefined && (distance > axis.endMs || pct - last.pct < GAP_PCT)) {
      return { drawn, restFromPct: last.pct };
    }
    drawn.push({ at, pct });
  }
  return { drawn, restFromPct: null };
}
