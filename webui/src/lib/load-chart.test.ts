import { describe, expect, it } from 'vitest';

import { areaPath, axisTop, linePath, linesOf, nearestPoint, xOf } from '@/lib/load-chart';
import { instantMs } from '@/lib/time-text';
import { workerLoad } from '@/test/server-views';
import type { WorkerLoad } from '@/types/api';

/** Snapshots in the buckets 0, 2, 100 and 102 of an hour of 240 buckets. */
const LOAD: WorkerLoad = workerLoad;

describe('the lines of a chart', () => {
  it('end where the worker wrote no snapshot', () => {
    const lines = linesOf(LOAD, point => point.seats_busy);
    expect(lines.map(line => line.map(({ value }) => value))).toEqual([
      [2, 5],
      [7, 0],
    ]);
  });

  it('leave a value out that no snapshot measured: it is no zero', () => {
    expect(linesOf(LOAD, point => point.memory_bytes).map(line => line.map(({ value }) => value))).toEqual([
      [1_000_000],
      [3_000_000, 2_000_000],
    ]);
    expect(linesOf(LOAD, point => point.children_memory_bytes)).toEqual([]);
  });

  it('stand at the middle of their bucket', () => {
    const [first, second] = linesOf(LOAD, point => point.seats_busy)[0]!;
    // Each of the 240 buckets is 100/240 of the width.
    expect(first!.x).toBeCloseTo((0.5 / 240) * 100, 6);
    expect(second!.x).toBeCloseTo((2.5 / 240) * 100, 6);
    expect([xOf(LOAD, instantMs(LOAD.from)), xOf(LOAD, instantMs(LOAD.until))]).toEqual([0, 100]);
  });
});

describe('the paths', () => {
  it('put zero at the bottom and the top of the axis at the top', () => {
    const line = [
      { x: 0, value: 0 },
      { x: 50, value: 5 },
      { x: 100, value: 10 },
    ];
    expect(linePath(line, 10)).toBe('M0 100 L50 50 L100 0');
    expect(areaPath(line, 10)).toBe('M0 100 L50 50 L100 0 L100 100 L0 100 Z');
  });

  it('draw a dash for one point alone', () => {
    expect(linePath([{ x: 20, value: 5 }], 10)).toBe('M20 50 h0.4');
  });
});

describe('the axis', () => {
  it('ends at a round number that holds the highest value', () => {
    expect([0, 0.4, 1, 1.5, 7, 14, 23, 64, 100, 1_900].map(axisTop)).toEqual([1, 1, 1, 2, 10, 20, 50, 100, 100, 2_000]);
  });
});

describe('the point under the pointer', () => {
  it('is the nearest one, also over a gap', () => {
    const busyAt = (x: number): number | undefined => nearestPoint(LOAD, x)?.seats_busy;
    expect([busyAt(0), busyAt(1.2), busyAt(15), busyAt(30), busyAt(100)]).toEqual([2, 5, 5, 7, 0]);
    expect(nearestPoint({ ...LOAD, points: [] }, 10)).toBeNull();
  });
});
