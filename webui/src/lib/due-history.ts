// The line of the due work over the last minutes. A chart is 100 wide and 100
// high, whatever its size on the screen. Pure.

import { axisTop } from '@/lib/load-chart';
import type { DueHistory } from '@/types/api';

export interface DueAt {
  /** The place in time, 0 to 100; 100 is now. */
  x: number;
  ageMs: number;
  seat: number;
  cap: number;
  pastLimit: boolean;
}

/** The counts in stretches. A failed count ends a stretch: it is no zero. */
export function dueStretches({ window_ms: windowMs, points }: DueHistory): DueAt[][] {
  const stretches: DueAt[][] = [];
  let open: DueAt[] | null = null;
  for (const { age_ms: ageMs, due } of points) {
    if (due === null) {
      open = null;
      continue;
    }
    if (open === null) {
      open = [];
      stretches.push(open);
    }
    open.push({
      x: Math.max(100 - (ageMs / windowMs) * 100, 0),
      ageMs,
      seat: due.waits_for_seat,
      cap: due.waits_for_cap,
      pastLimit: due.past_limit,
    });
  }
  return stretches;
}

/** The top of the axis: a round number that holds the most due work. */
export const dueTop = (stretches: readonly DueAt[][]): number => axisTop(Math.max(0, ...stretches.flat().map(({ seat, cap }) => seat + cap)));

const round = (value: number): number => Math.round(value * 100) / 100;
const heightOf = (value: number, top: number): number => round(100 - (value / top) * 100);

/** The top line of a stretch: all its due work. */
export const totalPoints = (stretch: readonly DueAt[], top: number): string =>
  stretch.map(({ x, seat, cap }) => `${round(x)},${heightOf(seat + cap, top)}`).join(' ');

/** The outline of one layer as a CSS polygon. The work that waits for a cap lies
 * at the bottom, and the work that waits for a seat on top of it. */
export function layerOf(stretch: readonly DueAt[], layer: 'cap' | 'seat', top: number): string {
  const upper = stretch.map(({ x, seat, cap }) => `${round(x)}% ${heightOf(layer === 'cap' ? cap : cap + seat, top)}%`);
  const lower = [...stretch].reverse().map(({ x, cap }) => `${round(x)}% ${heightOf(layer === 'cap' ? 0 : cap, top)}%`);
  return `polygon(${[...upper, ...lower].join(', ')})`;
}

/** The count nearest to the place `x`; `null` for an empty line. */
export function nearestDue(stretches: readonly DueAt[][], x: number): DueAt | null {
  return stretches.flat().reduce<DueAt | null>((nearest, at) => (nearest === null || Math.abs(at.x - x) < Math.abs(nearest.x - x) ? at : nearest), null);
}
