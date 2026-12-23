// The newest feed events that the page received, and their counts over time.
// Pure.

import { instantMs } from '@/lib/time-text';
import type { FeedEvent, FeedEventKind } from '@/types/api';
import { FEED_EVENT_KINDS } from '@/types/server-codes';

/** How many events the page keeps. Engine tuning: more events make a longer
 * view and take more memory; the pages are right with any number. */
export const KEPT_EVENTS = 5_000;

/** What the page keeps of an event. */
export interface KeptEvent {
  kind: FeedEventKind;
  atMs: number;
}

/** `kept` with the events of one more window, without the oldest ones past
 * `KEPT_EVENTS`. */
export const withEvents = (kept: KeptEvent[], events: FeedEvent[]): KeptEvent[] =>
  [...kept, ...events.map(({ kind, at }) => ({ kind, atMs: instantMs(at) }))].slice(-KEPT_EVENTS);

/** The counts of one kind, one for each equal part of the time. */
export interface KindCounts {
  kind: FeedEventKind;
  total: number;
  parts: number[];
}

/** The counts of each kind that has an event between the two times, the most
 * frequent kind first. */
export function countsByKind(events: KeptEvent[], fromMs: number, untilMs: number, partCount: number): KindCounts[] {
  const wholeMs = Math.max(untilMs - fromMs, 1);
  const inside = events.filter(({ atMs }) => atMs >= fromMs && atMs <= untilMs);
  return FEED_EVENT_KINDS.flatMap(kind => {
    const own = inside.filter(event => event.kind === kind);
    const parts = Array.from({ length: partCount }, () => 0);
    for (const { atMs } of own) {
      parts[Math.min(Math.floor(((atMs - fromMs) / wholeMs) * partCount), partCount - 1)]! += 1;
    }
    return own.length === 0 ? [] : [{ kind, total: own.length, parts }];
  }).sort((a, b) => b.total - a.total);
}
