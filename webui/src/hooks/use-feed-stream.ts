// The live feed of the page: asks `GET /api/events` window after window and
// reads again the answers that the events of a window concern. A fact with no
// event has a slow timer (`refresh-timers.ts`), so a stopped stream makes the
// page slower, not wrong.

import { useEffect, useState } from 'react';

import { useQueryClient } from '@tanstack/react-query';

import { concerns } from '@/lib/feed-concerns';
import { parseWindow } from '@/lib/feed-window';
import { ApiError, apiGetText } from '@/lib/http';

/** The wait after a failed window, in milliseconds. */
export const FAILURE_RETRY_MS = 5_000;

/** Whether the page follows the feed. */
export type StreamState = 'starting' | 'following' | 'retrying';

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
          const events = window.groups.flatMap(group => group.events);
          if (events.length > 0) {
            await client.invalidateQueries({
              predicate: query => events.some(event => concerns(query.queryKey, event)),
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
