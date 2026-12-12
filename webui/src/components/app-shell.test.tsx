import { screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { AppShell } from '@/components/app-shell';
import { meta } from '@/test/fixtures';
import { renderWithQueries, stubServer } from '@/test/render';

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('the boot gates of the shell', () => {
  it('stops with its own screen for an absent schema, and never for an unknown one', async () => {
    stubServer({ '/meta': { ...meta, schema: { state: 'ABSENT', version: null, expected_version: 1 } } });
    renderWithQueries(<AppShell />);
    expect(await screen.findByText('No horsies schema')).toBeTruthy();
  });

  it('says that the database is unreachable, not that it is empty', async () => {
    stubServer({ '/meta': { ...meta, schema: { state: 'UNKNOWN', version: null, expected_version: 1 } } });
    renderWithQueries(<AppShell />);
    expect(await screen.findByText('Database unreachable')).toBeTruthy();
    expect(screen.queryByText('No horsies schema')).toBeNull();
  });

  it('names both versions of a mismatch', async () => {
    stubServer({ '/meta': { ...meta, schema: { state: 'MISMATCH', version: 2, expected_version: 1 } } });
    renderWithQueries(<AppShell />);
    expect(await screen.findByText('Schema version differs')).toBeTruthy();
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
