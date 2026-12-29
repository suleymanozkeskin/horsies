// The geometry of the charts of a worker's load. A chart is 100 wide and 100
// high, whatever its size on the screen. Pure: no React, no DOM.

import { instantMs } from '@/lib/time-text';
import type { LoadPoint, WorkerLoad } from '@/types/api';

const MS_PER_SECOND = 1_000;

/** One point of a line: its place in time, 0 to 100, and its value. */
export interface ChartPoint {
  x: number;
  value: number;
}

/** `load` with a window that starts no earlier than the worker did, so a young
 * worker fills its chart. `startedAt`: `null` when its start is not known. */
export function sinceStart(load: WorkerLoad, startedAt: string | null): WorkerLoad {
  const isYounger = startedAt !== null && instantMs(startedAt) > instantMs(load.from) && instantMs(startedAt) < instantMs(load.until);
  return isYounger ? { ...load, from: startedAt } : load;
}

/** The place of a time in the window of `load`, 0 to 100. */
export function xOf(load: WorkerLoad, epochMs: number): number {
  const fromMs = instantMs(load.from);
  return ((epochMs - fromMs) / (instantMs(load.until) - fromMs)) * 100;
}

/** The middle of the bucket of a point, in epoch ms. */
export const middleMs = (load: WorkerLoad, point: LoadPoint): number =>
  instantMs(point.from) + (load.bucket_seconds * MS_PER_SECOND) / 2;

/** The lines of one number over time. A line ends where the worker wrote no
 * snapshot, or where no snapshot has the number: a gap is no zero. */
export function linesOf(load: WorkerLoad, valueOf: (point: LoadPoint) => number | null): ChartPoint[][] {
  const lines: ChartPoint[][] = [];
  let line: ChartPoint[] = [];
  let lastMs: number | null = null;
  for (const point of load.points) {
    const value = valueOf(point);
    const atMs = middleMs(load, point);
    const isApart = lastMs !== null && atMs - lastMs > load.gap_after_seconds * MS_PER_SECOND;
    if (value === null || isApart) {
      line = [];
    }
    if (value !== null) {
      if (line.length === 0) {
        lines.push(line);
      }
      line.push({ x: xOf(load, atMs), value });
      lastMs = atMs;
    }
  }
  return lines;
}

/** The top of an axis that holds `most`: a round number, 1, 2 or 5 times a
 * power of ten, and at least 1. */
export function axisTop(most: number): number {
  if (most <= 1) {
    return 1;
  }
  const power = 10 ** Math.floor(Math.log10(most));
  return [1, 2, 5, 10].map(step => step * power).find(top => top >= most)!;
}

const round = (value: number): number => Math.round(value * 100) / 100;

/** The path of a line under an axis that ends at `top`. A line of one point is
 * a short dash, so it is seen. */
export function linePath(line: readonly ChartPoint[], top: number): string {
  const places = line.map(({ x, value }) => `${round(x)} ${round(100 - (Math.min(value, top) / top) * 100)}`);
  return places.length === 1 ? `M${places[0]} h0.4` : `M${places.join(' L')}`;
}

/** The path of the area under a line, down to zero. */
export function areaPath(line: readonly ChartPoint[], top: number): string {
  const [first, last] = [line[0]!, line[line.length - 1]!];
  return `${linePath(line, top)} L${round(last.x)} 100 L${round(first.x)} 100 Z`;
}

/** The point nearest to the place `x`, 0 to 100; `null` for no point. */
export function nearestPoint(load: WorkerLoad, x: number): LoadPoint | null {
  let nearest: LoadPoint | null = null;
  let least = Number.POSITIVE_INFINITY;
  for (const point of load.points) {
    const distance = Math.abs(xOf(load, middleMs(load, point)) - x);
    if (distance < least) {
      nearest = point;
      least = distance;
    }
  }
  return nearest;
}
