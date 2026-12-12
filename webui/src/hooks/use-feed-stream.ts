// The live feed of the page: asks `GET /api/events` window after window and
// refreshes the lists at once when groups arrive. The lists also refresh by
// their own interval, so a stopped stream makes the page slower, not wrong.

import { useEffect, useState } from 'react';

import { useQueryClient } from '@tanstack/react-query';

import { parseWindow } from '@/lib/feed-window';
import { ApiError, apiGetText } from '@/lib/http';

/** The wait after a failed window, in milliseconds. */
export const FAILURE_RETRY_MS = 5_000;

/** Whether the page follows the feed. */
export type StreamState = 'starting' | 'following' | 'retrying';

/** The cache keys that a group never changes. */
const KEPT_KEYS: ReadonlySet<unknown> = new Set(['meta']);

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise(resolve => {
    const timer = setTimeout(resolve, ms);
    signal.addEventListener('abort', () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

export function useFeedStream(enabled: boolean): StreamState {
  const client = useQueryClient();
  const [state, setState] = useState<StreamState>('starting');
  useEffect(() => {
    if (!enabled) {
      return;
    }
    const controller = new AbortController();
    const { signal } = controller;
    const follow = async (): Promise<void> => {
      let after: string | null = null;
      while (!signal.aborted) {
        let waitMs = FAILURE_RETRY_MS;
        try {
          const text = await apiGetText('/events', { after }, signal);
          const window = parseWindow(text);
          after = window.lastPosition ?? after;
          waitMs = window.retryMs;
          setState('following');
          if (window.groups.length > 0) {
            await client.invalidateQueries({
              predicate: query => !KEPT_KEYS.has(query.queryKey[0]),
            });
          }
        } catch (error) {
          if (signal.aborted) {
            return;
          }
          // A position the feed no longer holds (above it, or dropped):
          // start again from the current position.
          if (error instanceof ApiError && error.status === 409) {
            after = null;
          }
          setState('retrying');
        }
        await sleep(waitMs, signal);
      }
    };
    void follow();
    return () => controller.abort();
  }, [client, enabled]);
  return state;
}
