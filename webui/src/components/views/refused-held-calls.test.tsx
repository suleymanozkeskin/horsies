// The tile of the refused held calls: its counts, its colours by the kind of a
// refusal, and its words with nothing to show.

import { cleanup, render, screen, within } from '@testing-library/react';
import { afterEach, describe, expect, it } from 'vitest';

import { codeWords, RefusedHeldCallsTile } from '@/components/views/refused-held-calls';
import type { RefusedCallCode } from '@/types/api';

const HOUR_SECONDS = 3_600;
const FULL: RefusedCallCode = { code: 'RUN_LIMIT_FULL', kind: 'REASON', calls: 12 };
const WRONG: RefusedCallCode = { code: 'INPUT_REFUSED', kind: 'INVALID_CALL', calls: 4 };
const DEPLOY: RefusedCallCode = { code: 'QUEUE_NOT_REGISTERED', kind: 'DEPLOY', calls: 1 };

const show = (codes: RefusedCallCode[]): HTMLElement => {
  render(<RefusedHeldCallsTile refused={{ window_seconds: HOUR_SECONDS, by_code: codes }} />);
  return screen.getByLabelText('Held calls refused');
};
const colorOf = (tile: HTMLElement, kind: string): string | undefined => tile.querySelector<HTMLElement>(`[data-kind="${kind}"]`)?.style.background;

afterEach(cleanup);

describe('the tile of the refused held calls', () => {
  it('has one bar for each code, in the order of the server, and the total of the window', () => {
    const tile = show([FULL, WRONG, DEPLOY]);
    expect(within(tile).getByText('17 in the last 1h')).toBeTruthy();
    expect(within(tile).getAllByRole('listitem').map(row => row.textContent)).toEqual(['RUN_LIMIT_FULL12', 'INPUT_REFUSED4', 'QUEUE_NOT_REGISTERED1']);
  });

  it('has the colour of an error only for a wrong call and a wrong deploy', () => {
    const tile = show([FULL, WRONG, DEPLOY]);
    expect(colorOf(tile, 'REASON')).toBe('var(--info)');
    expect(colorOf(tile, 'INVALID_CALL')).toBe('var(--error-dark)');
    expect(colorOf(tile, 'DEPLOY')).toBe('var(--error-dark)');
    expect(codeWords(WRONG)).toBe(
      '4 calls had this code. The transaction committed, and Perennial did not carry out the call. The call itself is wrong: correct the code that makes it.'
    );
  });

  it('says that no call was refused, with no list', () => {
    const tile = show([]);
    expect(within(tile).getByText('none in the last 1h')).toBeTruthy();
    expect(within(tile).queryByRole('list')).toBeNull();
  });

  it('writes a window that the read made shorter in whole seconds', () => {
    render(<RefusedHeldCallsTile refused={{ window_seconds: 3_723.4, by_code: [FULL] }} />);
    expect(screen.getByText('12 in the last 1h 2m 3s')).toBeTruthy();
  });

  it('counts the codes that it does not show in one line', () => {
    const many = Array.from({ length: 8 }, (_, place): RefusedCallCode => ({ code: `CODE_${place}`, kind: 'REASON', calls: 10 - place }));
    const tile = show(many);
    expect(within(tile).getAllByRole('listitem')).toHaveLength(6);
    expect(tile.textContent).toContain('2 more codes, 7 calls');
  });
});
