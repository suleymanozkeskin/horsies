import { screen, waitFor, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { fireWords } from '@/components/views/schedules-view';
import { calledUrls, stubServer } from '@/test/render';
import { renderPage } from '@/test/render-page';
import { actingMeta, scheduleFires, schedulePage } from '@/test/server-views';

const noFires = { entries: [], next_cursor: null, has_more: false };
const answers = {
  '/meta': actingMeta,
  '/schedules': { ...schedulePage, next_cursor: null, has_more: false },
  '/schedules/nightly_report/fires': noFires,
  '/schedules/customer_digest/fires': scheduleFires,
};

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('the schedules page', () => {
  it('shows each schedule with its coming fires, and a paused one without', async () => {
    const server = stubServer(answers);
    renderPage('/schedules');
    const rows = within(await screen.findByRole('list', { name: 'Schedules' })).getAllByRole('listitem');
    expect(rows).toHaveLength(2);
    const [firing, paused] = [within(rows[0]!), within(rows[1]!)];
    expect(firing.getAllByRole('img', { name: /^fires at/ }).length).toBeGreaterThan(0);
    expect(paused.queryAllByRole('img', { name: /^fires at/ })).toEqual([]);
    expect(paused.getByText('paused')).toBeTruthy();
    expect(paused.getByText('1 skipped')).toBeTruthy();
    expect(await paused.findByRole('button', { name: 'Resume' })).toBeTruthy();
    expect(await firing.findByRole('button', { name: 'Pause' })).toBeTruthy();
    // One list holds the schedules of the code and those of the app.
    expect(calledUrls(server).some(url => url.includes('owner='))).toBe(false);
  });

  it('opens the run of a fire, and has no link for a refused one', async () => {
    const server = stubServer(answers);
    renderPage('/schedules');
    const links = await screen.findAllByRole('link', { name: /open its run$/ });
    expect(links.map(link => link.getAttribute('href'))).toEqual(
      [...scheduleFires.entries].reverse().flatMap(fire => (fire.kind === 'FIRED' ? [`/runs/${fire.run_id}`] : []))
    );
    expect(screen.getByRole('img', { name: /refused, run limit full, 2 fire times skipped before it$/ })).toBeTruthy();
    await waitFor(() => expect(calledUrls(server).filter(url => url.includes('/fires?since='))).toHaveLength(2));
  });

  it('says when a fire came by a command', () => {
    const words = scheduleFires.entries.flatMap(fire => (fire.kind === 'FIRED' ? [fireWords({ ...fire, fired_by: 'COMMAND' })] : []));
    expect(words[0]).toMatch(/: fired by a command, nightly_report open$/);
  });

  it('has a short word for no schedule', async () => {
    stubServer({ '/meta': actingMeta, '/schedules': noFires });
    renderPage('/schedules');
    expect(await screen.findByText('no schedule')).toBeTruthy();
  });
});
