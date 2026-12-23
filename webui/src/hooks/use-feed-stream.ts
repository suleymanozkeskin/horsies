// The live feed of the page: asks `GET /api/events` window after window and
// reads again the answers that the events of a window concern. A fact with no
// event has a slow timer (`refresh-timers.ts`), so a stopped stream makes the
// page slower, not wrong.

import { useEffect, useState } from 'react';

import { useQueryClient } from '@tanstack/react-query';

import { concerns, type TopicKey } from '@/lib/feed-concerns';
import { withEvents, type KeptEvent } from '@/lib/feed-events';
import { parseWindow } from '@/lib/feed-window';
import { ApiError, apiGetText } from '@/lib/http';

/** The wait after a failed window, in milliseconds. */
export const FAILURE_RETRY_MS = 5_000;

/** The kept answer that holds the events of the feed that the page received. */
export const FEED_EVENTS_KEY = ['feed-events'] as const satisfies TopicKey;

export interface FollowedFeed {
  /** When the page began to follow the feed. */
  sinceMs: number;
  events: KeptEvent[];
}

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
    // No view reads these events until the page that shows them is open.
    client.setQueryDefaults(FEED_EVENTS_KEY, { gcTime: Number.POSITIVE_INFINITY, staleTime: Number.POSITIVE_INFINITY });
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
          client.setQueryData<FollowedFeed>(FEED_EVENTS_KEY, feed => ({
            sinceMs: feed?.sinceMs ?? Date.now(),
            events: withEvents(feed?.events ?? [], events),
          }));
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
