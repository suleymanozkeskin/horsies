// The live feed of the page: asks `GET /api/events` window after window and
// reads again the answers that the events of a window concern. A fact with no
// event has a slow timer (`refresh-timers.ts`). While the stream does not
// answer, a timer reads every answer that it drives, and after a position that
// the feed no longer holds the page reads them once, because the events
// between the two positions do not come. So a stopped stream makes the page
// slower, not wrong.

import { useEffect, useState } from 'react';

import { focusManager, useQueryClient, type QueryClient } from '@tanstack/react-query';

import { concerns, followsTheFeed, type TopicKey } from '@/lib/feed-concerns';
import { withEvents, type KeptEvent } from '@/lib/feed-events';
import { parseWindow } from '@/lib/feed-window';
import { ApiError, apiGetText } from '@/lib/http';
import { LOST_FEED_REFRESH_MS } from '@/lib/refresh-timers';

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
export type StreamState =
  | { kind: 'starting' }
  | { kind: 'following' }
  /** The last window failed with `error`. */
  | { kind: 'retrying'; error: unknown };

/** Reads every answer again that the feed drives. */
const readAllAgain = (client: QueryClient): Promise<void> => client.invalidateQueries({ predicate: query => followsTheFeed(query.queryKey) });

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
  const [state, setState] = useState<StreamState>({ kind: 'starting' });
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
      let hasMissedEvents = false;
      while (!signal.aborted) {
        let waitMs = FAILURE_RETRY_MS;
        try {
          const text = await apiGetText('/events', { after }, signal);
          const window = parseWindow(text);
          after = window.lastPosition ?? after;
          waitMs = window.retryMs;
          setState(now => (now.kind === 'following' ? now : { kind: 'following' }));
          const events = window.groups.flatMap(group => group.events);
          client.setQueryData<FollowedFeed>(FEED_EVENTS_KEY, feed => ({
            sinceMs: feed?.sinceMs ?? Date.now(),
            events: withEvents(feed?.events ?? [], events),
          }));
          if (hasMissedEvents) {
            // The new position is known, so an event after this read comes with a window.
            hasMissedEvents = false;
            await readAllAgain(client);
          } else if (events.length > 0) {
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
            hasMissedEvents = true;
          }
          setState({ kind: 'retrying', error });
        }
        await sleep(waitMs, signal);
      }
    };
    void follow();
    return () => controller.abort();
  }, [client, enabled]);
  const isAway = state.kind === 'retrying';
  useEffect(() => {
    if (!isAway) {
      return;
    }
    const timer = setInterval(() => {
      // As the timers of the queries: none in a hidden page.
      if (focusManager.isFocused()) {
        void readAllAgain(client);
      }
    }, LOST_FEED_REFRESH_MS);
    return () => clearInterval(timer);
  }, [client, isAway]);
  return state;
}
