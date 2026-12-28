import { createMemoryHistory, RouterProvider } from '@tanstack/react-router';
import { screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { AppShell, UnservedCount } from '@/components/app-shell';
import { createPageRouter } from '@/routes/router';
import { meta } from '@/test/fixtures';
import { calledUrls, renderWithQueries, stubServer } from '@/test/render';
import { fleetNow } from '@/test/server-views';

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('the boot gates of the shell', () => {
  it('stops with its own screen for an absent schema', async () => {
    stubServer({ '/meta': { ...meta, schema: { state: 'ABSENT', version: null, expected_version: 1 } } });
    renderWithQueries(<AppShell />);
    expect(await screen.findByText('No Perennial schema')).toBeTruthy();
  });

  it('shows the code of a failed probe, never an empty-schema screen', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => new Response(JSON.stringify({ code: 'DATABASE_UNAVAILABLE', detail: 'down' }), { status: 503 }))
    );
    renderWithQueries(<AppShell />);
    // The meta query retries a failure twice before the shell shows it.
    expect(await screen.findByText('DATABASE_UNAVAILABLE: down')).toBeTruthy();
    expect(screen.queryByText('No Perennial schema')).toBeNull();
  });

  it('has a screen for each schema state that differs', async () => {
    for (const [state, version, title] of [
      ['LEDGER_EMPTY', null, 'Schema has no version'],
      ['NEWER', 2, 'Schema is newer than this build'],
      ['OLDER', 0, 'Schema is older than this build'],
    ] as const) {
      stubServer({ '/meta': { ...meta, schema: { state, version, expected_version: 1 } } });
      const { unmount } = renderWithQueries(<AppShell />);
      expect(await screen.findByText(title)).toBeTruthy();
      unmount();
    }
  });

  it('shows the authorization verdict as its own screen', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => new Response(JSON.stringify({ code: 'NOT_AUTHORIZED', detail: 'Not authorized.' }), { status: 403 }))
    );
    renderWithQueries(<AppShell />);
    expect(await screen.findByText('Not authorized')).toBeTruthy();
  });
});

describe('the link of the top bar to the start page', () => {
  it('has the name of the product, because its pictures have no text', async () => {
    stubServer({ '/meta': meta, '/fleet': fleetNow });
    // jsdom has no matchMedia, which the theme toggle reads.
    vi.stubGlobal('matchMedia', () => ({ matches: true, addEventListener: () => undefined, removeEventListener: () => undefined }));
    const router = createPageRouter({ shell: AppShell, history: createMemoryHistory({ initialEntries: ['/health'] }) });
    renderWithQueries(<RouterProvider router={router} />);
    const link = await screen.findByRole('link', { name: 'Perennial' });
    expect(link.getAttribute('href')).toBe('/');
    expect([...link.querySelectorAll('svg')].map(picture => picture.closest('[aria-hidden]') !== null)).toEqual([true, true]);
  });
});

describe('the count on the tab of the workers', () => {
  it('counts the queues that no worker takes work from', async () => {
    stubServer({ '/fleet': fleetNow });
    renderWithQueries(<UnservedCount />);
    expect((await screen.findByTitle(/^No worker takes the work of/)).textContent).toMatch(/^2unserved queues$/);
  });

  it('shows nothing while each queue has a worker', async () => {
    const server = stubServer({ '/fleet': { ...fleetNow, coverage: { kind: 'READ', value: { ...fleetNow.coverage.value, classes: [] } } } });
    renderWithQueries(<UnservedCount />);
    await waitFor(() => expect(calledUrls(server)).toHaveLength(1));
    expect(screen.queryByTitle(/No worker/)).toBeNull();
  });
});
