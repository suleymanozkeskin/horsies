// The model of the Limits page: the lines of the load of a limit over time,
// and the words and the filter of a key. Pure: no React, no DOM, no clock.

import type { QueryParams } from '@/lib/http';
import { axisTop, type ChartPoint } from '@/lib/load-chart';
import { instantMs } from '@/lib/time-text';
import type { LimitKeyText, LimitLoadPoint, RunLimit } from '@/types/api';

// ---- the load over time ----

/** The lines of the load, each value at its place in time, 0 to 100. */
export interface LoadLines {
  startMs: number;
  endMs: number;
  held: ChartPoint[];
  /** The places held and cooling together: the top of the band of cooling. */
  taken: ChartPoint[];
  ceiling: ChartPoint[];
  waiting: ChartPoint[];
  placesTop: number;
  waitingTop: number;
}

const most = (line: ChartPoint[]): number => line.reduce((top, { value }) => Math.max(top, value), 0);

/** The lines of `points`, which are in time order. `null`: no point, or only
 * one, and one instant makes no line. */
export function loadLines(points: LimitLoadPoint[]): LoadLines | null {
  const first = points[0];
  const last = points.at(-1);
  if (first === undefined || last === undefined || instantMs(last.at) <= instantMs(first.at)) {
    return null;
  }
  const startMs = instantMs(first.at);
  const endMs = instantMs(last.at);
  const line = (valueOf: (point: LimitLoadPoint) => number): ChartPoint[] =>
    points.map(point => ({ x: ((instantMs(point.at) - startMs) / (endMs - startMs)) * 100, value: valueOf(point) }));
  const taken = line(point => point.held + point.cooling);
  const ceiling = line(point => point.ceiling);
  const waiting = line(point => point.waiting);
  return {
    startMs,
    endMs,
    held: line(point => point.held),
    taken,
    ceiling,
    waiting,
    placesTop: axisTop(Math.max(most(taken), most(ceiling))),
    waitingTop: axisTop(most(waiting)),
  };
}

/** The place in `line` nearest to `x`, 0 to 100. */
export const nearestPlace = (line: ChartPoint[], x: number): number =>
  line.reduce((nearest, point, place) => (Math.abs(point.x - x) < Math.abs(line[nearest]!.x - x) ? place : nearest), 0);

// ---- the keys ----

/** Why the page cannot show the text of a key. */
const NOT_SHOWN_WORDS: Record<Extract<LimitKeyText, { kind: 'NOT_SHOWN' }>['reason'], string> = {
  NO_RUN_OF_THE_KEY: 'The record holds no run of this key any more.',
  INPUT_TOO_LARGE: 'The input of its run is larger than the page reads.',
  INPUT_NOT_READABLE: 'The value codec of this app does not read the input of its run.',
  VALUE_NOT_IN_INPUT: 'The input of its run does not hold the key field.',
};

/** The name of a key, and what stands behind it when the name does not say it. */
export function keyWords(key: LimitKeyText): { name: string; hint: string | null } {
  switch (key.kind) {
    case 'WHOLE_LIMIT':
      return { name: 'every run', hint: 'The limit has one key for all of its runs.' };
    case 'SHOWN':
      return { name: String(key.value), hint: null };
    case 'CREATING_RUN':
      return { name: 'one creating run', hint: 'The key is the run that created the limited runs.' };
    case 'NOT_SHOWN':
      return { name: 'not shown', hint: NOT_SHOWN_WORDS[key.reason] };
  }
}

/** The filter that lists the runs of a key. `null`: the server filters by the
 * value of a key, and the page does not have it. */
export function keyFilter(key: LimitKeyText): QueryParams | null {
  switch (key.kind) {
    case 'WHOLE_LIMIT':
      return { key: 'EVERY_KEY' };
    case 'SHOWN':
      return typeof key.value === 'string'
        ? { key: 'INPUT_VALUE', value_text: key.value }
        : { key: 'INPUT_VALUE', value_int: key.value };
    case 'CREATING_RUN':
    case 'NOT_SHOWN':
      return null;
  }
}

/** A count that can have stopped early: then it is the least that is true. */
export const countWords = (count: number, { capped }: RunLimit): string => `${capped ? '≥ ' : ''}${count.toLocaleString('en-US')}`;

/** The limits, the longest line first, then by name. */
export const byLine = (limits: RunLimit[]): RunLimit[] =>
  [...limits].sort((a, b) => b.waiting - a.waiting || a.name.localeCompare(b.name));
