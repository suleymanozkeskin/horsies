import { screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { AppShell } from '@/components/app-shell';
import { meta } from '@/test/fixtures';
import { renderWithQueries, stubServer } from '@/test/render';

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('the boot gates of the shell', () => {
  it('stops with its own screen for an absent schema', async () => {
    stubServer({ '/meta': { ...meta, schema: { state: 'ABSENT', version: null, expected_version: 1 } } });
    renderWithQueries(<AppShell />);
    expect(await screen.findByText('No horsies schema')).toBeTruthy();
  });

  it('shows the code of a failed probe, never an empty-schema screen', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => new Response(JSON.stringify({ code: 'DATABASE_UNAVAILABLE', detail: 'down' }), { status: 503 }))
    );
    renderWithQueries(<AppShell />);
    // The meta query retries a failure twice before the shell shows it.
    expect(await screen.findByText('DATABASE_UNAVAILABLE: down', {}, { timeout: 6000 })).toBeTruthy();
    expect(screen.queryByText('No horsies schema')).toBeNull();
  }, 10000);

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
