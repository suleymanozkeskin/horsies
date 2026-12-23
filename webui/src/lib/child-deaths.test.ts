import { describe, expect, it } from 'vitest';

import { deathsPerSquare, signalWords, squaresOf } from '@/lib/child-deaths';

describe('the squares of the deaths', () => {
  it('has one for each death while they fit', () => {
    expect(deathsPerSquare(0)).toBe(1);
    expect(deathsPerSquare(20)).toBe(1);
    expect(squaresOf(3, 1)).toBe(3);
  });

  it('has one scale for every row when a row has more', () => {
    expect(deathsPerSquare(21)).toBe(2);
    expect(squaresOf(21, 2)).toBe(11);
    expect(squaresOf(1, 2)).toBe(1);
  });
});

describe('the words of a signal', () => {
  it('names the usual ones', () => {
    expect([6, 9, 11, 15].map(signalWords)).toEqual(['aborted', 'killed', 'memory fault', 'asked to end']);
    expect(signalWords(31)).toBeNull();
  });
});
