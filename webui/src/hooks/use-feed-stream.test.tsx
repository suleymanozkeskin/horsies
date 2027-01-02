import { QueryClient, QueryClientProvider, useQuery } from '@tanstack/react-query';
import { act, renderHook, waitFor } from '@testing-library/react';
import type { ReactNode } from 'react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { FAILURE_RETRY_MS, useFeedStream } from '@/hooks/use-feed-stream';
import type { TopicKey } from '@/lib/feed-concerns';
import { LOST_FEED_REFRESH_MS } from '@/lib/refresh-timers';

afterEach(() => {
  vi.unstubAllGlobals();
});

const GROUP = {
  position: 'fp_2',
  sequenced_at: '2026-12-12T10:00:00.000000Z',
  events: [
    {
      kind: 'TASK_RUN_ENDED',
      subject: 'tr_1',
      other: null,
      code: 1,
      detail: 0,
      number: 0,
      at: '2026-12-12T10:00:00.000000Z',
    },
  ],
};

function wrapperOf(client: QueryClient) {
  return ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={client}>{children}</QueryClientProvider>
  );
}

describe('the feed stream', () => {
  it('starts at the current position, then asks after it and reads again what a group concerns', async () => {
    const urls: string[] = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        urls.push(url);
        const text = url.includes('after=fp_1')
          ? `retry: 60000\nid: fp_2\nevent: group\ndata: ${JSON.stringify(GROUP)}\n\n`
          : 'retry: 1\nid: fp_1\nevent: position\ndata: {"position":"fp_1"}\n\n';
        return new Response(text, { status: 200 });
      })
    );
    const client = new QueryClient();
    client.setQueryData(['tasks'], 'old');
    client.setQueryData(['workflows'], 'kept');
    client.setQueryData(['meta'], 'kept');
    const refreshed = vi.spyOn(client, 'invalidateQueries');

    const { result } = renderHook(() => useFeedStream(true), { wrapper: wrapperOf(client) });

    await waitFor(() => expect(refreshed).toHaveBeenCalledTimes(1));
    expect(result.current).toEqual({ kind: 'following' });
    expect(urls[0]).not.toContain('after');
    expect(urls[1]).toContain('after=fp_1');
    const readAgain = (key: TopicKey) => client.getQueryState(key)?.isInvalidated;
    expect(readAgain(['tasks'])).toBe(true);
    expect(readAgain(['workflows'])).toBe(false);
    expect(readAgain(['meta'])).toBe(false);
  });

  it('starts again from the current position after a 409 and reports retrying', async () => {
    const urls: string[] = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        urls.push(url);
        return new Response(JSON.stringify({ code: 'FEED_GAP', detail: 'dropped' }), { status: 409 });
      })
    );
    const { result } = renderHook(() => useFeedStream(true), {
      wrapper: wrapperOf(new QueryClient()),
    });

    await waitFor(() => expect(result.current.kind).toBe('retrying'));
    expect(urls).toHaveLength(1);
  });

  it('reads every answer that the feed drives after a 409, once the new position is known', async () => {
    vi.useFakeTimers();
    try {
      let asked = 0;
      vi.stubGlobal(
        'fetch',
        vi.fn(async () => {
          asked += 1;
          return asked === 1
            ? new Response(JSON.stringify({ code: 'FEED_GAP', detail: 'dropped' }), { status: 409 })
            : new Response('retry: 60000\nid: fp_9\nevent: position\ndata: {"position":"fp_9"}\n\n', { status: 200 });
        })
      );
      const client = new QueryClient();
      const keys: TopicKey[] = [['quarantines'], ['tasks'], ['workflow', 'wr_1'], ['meta'], ['names']];
      keys.forEach(key => client.setQueryData(key, 'old'));
      const isOld = (key: TopicKey) => client.getQueryState(key)?.isInvalidated;
      renderHook(() => useFeedStream(true), { wrapper: wrapperOf(client) });

      await act(() => vi.advanceTimersByTimeAsync(100));
      expect(keys.map(isOld)).toEqual([false, false, false, false, false]);
      await act(() => vi.advanceTimersByTimeAsync(FAILURE_RETRY_MS));

      expect(asked).toBe(2);
      expect(keys.map(isOld)).toEqual([true, true, true, false, false]);
    } finally {
      vi.useRealTimers();
    }
  });

  it('reads a list with no live run on a timer while the feed is away, and stops when it is back', async () => {
    vi.useFakeTimers();
    try {
      let isAway = true;
      vi.stubGlobal(
        'fetch',
        vi.fn(async () =>
          isAway ? new Response('down', { status: 503 }) : new Response('retry: 60000\nid: fp_1\nevent: position\ndata: {"position":"fp_1"}\n\n', { status: 200 })
        )
      );
      const client = new QueryClient();
      const read = vi.fn(async () => 'none');
      renderHook(
        () => {
          useQuery({ queryKey: ['quarantines'], queryFn: read });
          return useFeedStream(true);
        },
        { wrapper: wrapperOf(client) }
      );

      await act(() => vi.advanceTimersByTimeAsync(100));
      expect(read).toHaveBeenCalledTimes(1);
      await act(() => vi.advanceTimersByTimeAsync(2 * LOST_FEED_REFRESH_MS));
      expect(read).toHaveBeenCalledTimes(3);
      isAway = false;
      await act(() => vi.advanceTimersByTimeAsync(FAILURE_RETRY_MS));
      const readWhenBack = read.mock.calls.length;
      await act(() => vi.advanceTimersByTimeAsync(3 * LOST_FEED_REFRESH_MS));
      expect(read).toHaveBeenCalledTimes(readWhenBack);
    } finally {
      vi.useRealTimers();
    }
  });

  it('asks nothing while it is off', () => {
    const fetchStub = vi.fn();
    vi.stubGlobal('fetch', fetchStub);

    renderHook(() => useFeedStream(false), { wrapper: wrapperOf(new QueryClient()) });

    expect(fetchStub).not.toHaveBeenCalled();
  });
});
