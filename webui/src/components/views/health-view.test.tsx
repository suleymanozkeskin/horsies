import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { HealthView } from '@/components/views/health-view';
import { FEED_EVENTS_KEY, type FollowedFeed } from '@/hooks/use-feed-stream';
import { withEvents } from '@/lib/feed-events';
import { health, healthChecks } from '@/test/fixtures';
import { stubServer } from '@/test/render';
import { feedGroup } from '@/test/server-views';

function renderHealth(feed?: FollowedFeed) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  if (feed !== undefined) {
    client.setQueryData(FEED_EVENTS_KEY, feed);
  }
  return render(
    <QueryClientProvider client={client}>
      <HealthView />
    </QueryClientProvider>
  );
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('the health page', () => {
  it('has a tile for each check with its words, the failing one first', async () => {
    stubServer({ '/health': health });
    renderHealth();
    expect(await screen.findByLabelText('Feed readers: failing')).toBeTruthy();
    const tiles = within(screen.getByRole('list', { name: 'Health checks' })).getAllByRole('listitem');
    expect(tiles).toHaveLength(healthChecks.length);
    expect(tiles[0]?.textContent).toContain('reader audit is 900 positions behind');
    expect(screen.getByText('1 failing')).toBeTruthy();
    const passing = healthChecks.filter(check => check.status === 'PASSING');
    expect(screen.getAllByRole('img', { name: 'passing' })).toHaveLength(passing.length);
  });

  it('has the refused held calls as a fact beside the checks, never as a failing one', async () => {
    const checks = healthChecks.filter(check => check.status === 'PASSING');
    stubServer({ '/health': { ...health, checks } });
    renderHealth();
    const tile = await screen.findByLabelText('Held calls refused');
    expect(within(tile).getByText('RUN_LIMIT_FULL')).toBeTruthy();
    expect(within(screen.getByRole('list', { name: 'Health checks' })).getAllByRole('listitem')).toHaveLength(checks.length);
    expect(screen.queryByText(/failing/)).toBeNull();
  });

  it('has its tiles when a check fails and the read answers 503', async () => {
    vi.stubGlobal('fetch', vi.fn(async () => new Response(JSON.stringify(health), { status: 503 })));
    renderHealth();
    expect(await screen.findByLabelText('Feed readers: failing')).toBeTruthy();
    expect(screen.queryByRole('alert')).toBeNull();
  });

  it.each([
    { status: 500, code: 'READ_FAILED' },
    { status: 503, code: 'DATABASE_UNREACHABLE' },
  ])('shows the failure of a read that answers $status with $code, and no tile', async ({ status, code }) => {
    vi.stubGlobal('fetch', vi.fn(async () => new Response(JSON.stringify({ code, detail: 'broken' }), { status })));
    renderHealth();
    expect(await screen.findByRole('alert')).toBeTruthy();
    expect(screen.queryAllByRole('listitem')).toEqual([]);
  });
});

describe('the feed on the health page', () => {
  it('has a row for each kind of event that the page received', () => {
    stubServer({ '/health': health });
    renderHealth({ sinceMs: Date.parse(feedGroup.sequenced_at) - 5_000, events: withEvents([], feedGroup.events) });
    const kinds = new Set(feedGroup.events.map(event => event.kind));
    const rows = within(screen.getByRole('list', { name: 'Feed events by kind' })).getAllByRole('listitem');
    expect(rows).toHaveLength(kinds.size);
    expect(screen.getByRole('img', { name: /^task sent: \d+ events$/ })).toBeTruthy();
  });

  it('says when no event came yet, and when the page does not follow the feed', () => {
    stubServer({ '/health': health });
    const { unmount } = renderHealth({ sinceMs: Date.now(), events: [] });
    expect(screen.getByText('no event yet')).toBeTruthy();
    unmount();
    renderHealth();
    expect(screen.getByText('the page does not follow the feed yet')).toBeTruthy();
  });
});
