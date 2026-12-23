import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { oldestWaitMs } from '@/components/views/run-limits-view';
import { instantMs } from '@/lib/time-text';
import { runLimits } from '@/test/fixtures';
import { calledUrls, stubServer, type Answers } from '@/test/render';
import { renderPage } from '@/test/render-page';
import { limitKeys, limitLoad, limitRunsPage, noLimitKeys, noLimitLoad } from '@/test/server-views';

const page = (entries: unknown[]) => ({ entries, next_cursor: null, has_more: false });
const [first] = runLimits;
const [example] = limitLoad.limits;
const earlier = { at: limitLoad.oldest_sent_at, held: 3, cooling: 1, waiting: 6, ceiling: 8 };
const load = { ...limitLoad, limits: [{ ...example, name: 'per_customer', points: [earlier, { ...earlier, at: limitLoad.as_of, waiting: 9 }] }] };

function renderLimits(changes: Answers = {}) {
  const server = stubServer({
    '/run-limits': page(runLimits),
    '/run-limits/load': load,
    '/run-limits/per_customer/keys': limitKeys,
    '/run-limits/per_customer/runs': limitRunsPage,
    '/run-limits/burst/keys': noLimitKeys,
    ...changes,
  });
  renderPage('/run-limits');
  return server;
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('the limits page', () => {
  it('opens the limit with the longest line, with its numbers', async () => {
    renderLimits();
    const numbers = await screen.findByRole('group', { name: 'Numbers of the limit' });
    await within(numbers).findByText('86.0ms');
    expect(numbers.textContent).toContain('4open per customer');
    expect(numbers.textContent).toContain(`${first!.waiting}in line`);
    // This limit has no cool-down, so it has no number for one.
    expect(numbers.textContent).not.toContain('cool-down');
  });

  it('shows another limit at a click, and says when no key is in use', async () => {
    renderLimits();
    fireEvent.click(await screen.findByRole('button', { name: /^burst/ }));
    const detail = await screen.findByRole('region', { name: 'Limit burst' });
    expect(await within(detail).findByText('no key in use')).toBeTruthy();
    expect(within(detail).getByRole('group', { name: 'Numbers of the limit' }).textContent).toContain('1m 0.0scool-down');
  });

  it('draws the load over time and says which runs it counts', async () => {
    renderLimits();
    const chart = await screen.findByRole('region', { name: 'Load over time' });
    expect(within(chart).getByText(/^last \d/).getAttribute('aria-description')).toContain('the newest 5,000 task runs');
    expect(screen.getByText(/^40 task runs, 3 workflow runs since /)).toBeTruthy();
    const time = within(chart).getByRole('group');
    fireEvent.keyDown(time, { key: 'ArrowRight' });
    expect(time.textContent).toContain('in line9');
    fireEvent.keyDown(time, { key: 'ArrowLeft' });
    expect(time.textContent).toContain('in line6');
  });

  it('says so when no task run of the window has the limit', async () => {
    renderLimits();
    fireEvent.click(await screen.findByRole('button', { name: /^burst/ }));
    expect(await screen.findByText('no run of this limit in the time of the newest 5,000 task runs')).toBeTruthy();
    expect(screen.queryByRole('region', { name: 'Load over time' })).toBeNull();
  });

  it('has no chart for a limit with no load', async () => {
    renderLimits({ '/run-limits/load': noLimitLoad });
    await screen.findByRole('region', { name: 'Busiest keys' });
    expect(screen.queryByRole('region', { name: 'Load over time' })).toBeNull();
  });

  it('opens a key with its holders and its line, and warns of a quarantined holder', async () => {
    const server = renderLimits();
    fireEvent.click(await screen.findByRole('button', { name: 'acme' }));
    const sheet = within(await screen.findByRole('dialog', { name: 'acme' }));
    // guarantee: E05p
    expect((await sheet.findByRole('note')).textContent).toBe('limit place held by a quarantined run');
    await waitFor(() => {
      const runs = calledUrls(server).filter(url => url.includes('/run-limits/per_customer/runs'));
      expect(runs.some(url => url.includes('role=HOLDS_PLACE') && url.includes('value_text=acme'))).toBe(true);
      expect(runs.some(url => url.includes('role=WAITS_FOR_PLACE') && url.includes('value_text=acme'))).toBe(true);
    });
  });

  it('has no button for a key whose value it does not know, and lists all runs', async () => {
    const server = renderLimits();
    const keys = within(await screen.findByRole('region', { name: 'Busiest keys' }));
    expect(keys.getAllByRole('button').map(button => button.textContent)).toEqual(['acme', '42', 'every run']);
    fireEvent.click(screen.getByRole('button', { name: 'All runs' }));
    expect(await screen.findByRole('dialog', { name: 'every key' })).toBeTruthy();
    expect(calledUrls(server).some(url => url.includes('key=EVERY_KEY'))).toBe(true);
  });
});

describe('the oldest wait', () => {
  it('is that of the first run in line of any key', () => {
    const since = limitKeys.keys.flatMap(entry => (entry.waits_since === null ? [] : [instantMs(entry.waits_since)]));
    expect(oldestWaitMs(limitKeys)).toBe(instantMs(limitKeys.as_of) - Math.min(...since));
    expect(oldestWaitMs({ ...limitKeys, keys: [] })).toBeNull();
    expect(oldestWaitMs(noLimitKeys)).toBeNull();
    expect(oldestWaitMs(undefined)).toBeNull();
  });
});
