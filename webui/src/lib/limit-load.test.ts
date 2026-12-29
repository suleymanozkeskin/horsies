import { describe, expect, it } from 'vitest';

import { byLine, countWords, keyFilter, keyWords, loadLines, nearestPlace } from '@/lib/limit-load';
import { runLimits } from '@/test/fixtures';
import { limitKeys } from '@/test/server-views';
import type { LimitLoadPoint } from '@/types/api';

const at = (seconds: number): string => new Date(Date.parse('2026-12-23T10:00:00Z') + seconds * 1_000).toISOString();
const point = (seconds: number, held: number, cooling: number, waiting: number, ceiling: number): LimitLoadPoint => ({ at: at(seconds), held, cooling, waiting, ceiling });

describe('the lines of the load', () => {
  it('place each value in time, with the cooling places on top of the held ones', () => {
    const lines = loadLines([point(0, 1, 2, 0, 4), point(5, 2, 1, 30, 6), point(20, 3, 0, 7, 8)])!;
    expect(lines.held).toEqual([{ x: 0, value: 1 }, { x: 25, value: 2 }, { x: 100, value: 3 }]);
    expect(lines.taken.map(({ value }) => value)).toEqual([3, 3, 3]);
    expect([lines.placesTop, lines.waitingTop]).toEqual([10, 50]);
  });

  it('are none for no time: no point, or one instant', () => {
    expect(loadLines([])).toBeNull();
    expect(loadLines([point(0, 1, 0, 0, 1)])).toBeNull();
    expect(loadLines([point(0, 1, 0, 0, 1), point(0, 2, 0, 0, 2)])).toBeNull();
  });

  it('give the point nearest to the pointer', () => {
    const { held } = loadLines([point(0, 1, 0, 0, 1), point(5, 1, 0, 0, 1), point(20, 1, 0, 0, 1)])!;
    expect([0, 12, 13, 60, 70, 100].map(x => nearestPlace(held, x))).toEqual([0, 0, 1, 1, 2, 2]);
  });
});

describe('a key', () => {
  it('has a name, and says why its text is not shown', () => {
    expect(limitKeys.keys.map(({ key }) => keyWords(key).name)).toEqual([
      'acme',
      '42',
      'every run',
      'one creating run',
      'not shown',
      'not shown',
      'not shown',
      'not shown',
    ]);
    const hints = limitKeys.keys.slice(4).map(({ key }) => keyWords(key).hint);
    expect(new Set(hints).size).toBe(4);
  });

  it('lists its runs by its value, and has no filter without one', () => {
    expect(limitKeys.keys.map(({ key }) => keyFilter(key))).toEqual([
      { key: 'INPUT_VALUE', value_text: 'acme' },
      { key: 'INPUT_VALUE', value_int: 42 },
      { key: 'EVERY_KEY' },
      null,
      null,
      null,
      null,
      null,
    ]);
  });
});

describe('the list of limits', () => {
  it('has the longest line first, then the name', () => {
    const [first] = runLimits;
    const of = (name: string, waiting: number) => ({ ...first!, name, waiting });
    expect(byLine([of('b', 1), of('c', 9), of('a', 1)]).map(({ name }) => name)).toEqual(['c', 'a', 'b']);
  });

  it('says that a count that stopped early is the least', () => {
    const [first] = runLimits;
    expect(countWords(1_200, first!)).toBe('1,200');
    expect(countWords(1_200, { ...first!, capped: true })).toBe('≥ 1,200');
  });
});
