import { focusManager, QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { act, renderHook } from '@testing-library/react';
import type { ReactNode } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { usePages } from '@/hooks/use-pages';
import { LIVE_LIST_REFRESH_MS } from '@/lib/refresh-timers';

interface Entry {
  live: boolean;
}

beforeEach(() => {
  vi.useFakeTimers();
});

afterEach(() => {
  focusManager.setFocused(undefined);
  vi.useRealTimers();
});

/** The reads of a list of `entries`: at once, and after three timer times. */
async function readsOf(entries: Entry[]): Promise<number> {
  const read = vi.fn(async () => ({ entries, next_cursor: null, has_more: false }));
  const client = new QueryClient();
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={client}>{children}</QueryClientProvider>
  );
  const { unmount } = renderHook(() => usePages<Entry>(['tasks'], {}, read, entry => entry.live), {
    wrapper,
  });
  await act(() => vi.advanceTimersByTimeAsync(3 * LIVE_LIST_REFRESH_MS + 100));
  unmount();
  return read.mock.calls.length;
}

describe('the timer of a list', () => {
  it('reads again while an entry shows a live run', async () => {
    expect(await readsOf([{ live: false }, { live: true }])).toBe(4);
  });

  it('is off for a list of ended runs and for an empty list', async () => {
    expect(await readsOf([{ live: false }])).toBe(1);
    expect(await readsOf([])).toBe(1);
  });

  it('stops while the page is hidden', async () => {
    focusManager.setFocused(false);

    expect(await readsOf([{ live: true }])).toBe(1);
  });
});
