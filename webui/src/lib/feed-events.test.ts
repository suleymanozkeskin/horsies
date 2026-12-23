import { describe, expect, it } from 'vitest';

import { countsByKind, KEPT_EVENTS, withEvents, type KeptEvent } from '@/lib/feed-events';
import { feedGroup } from '@/test/server-views';
import type { FeedEventKind } from '@/types/api';

const at = (kind: FeedEventKind, ...times: number[]): KeptEvent[] => times.map(atMs => ({ kind, atMs }));

describe('the kept events of the feed', () => {
  it('are the newest ones, in their order', () => {
    const old = at('TASK_RUN_SENT', ...Array.from({ length: KEPT_EVENTS }, (_, place) => place));
    const kept = withEvents(old, feedGroup.events);
    expect(kept).toHaveLength(KEPT_EVENTS);
    expect(kept[0]?.atMs).toBe(feedGroup.events.length);
    expect(kept.at(-1)?.kind).toBe(feedGroup.events.at(-1)?.kind);
  });
});

describe('the counts of the feed', () => {
  it('stand by kind, the most frequent first, one for each part of the time', () => {
    const events = [...at('TASK_RUN_SENT', 0, 99), ...at('TASK_RUN_ENDED', 10, 60, 100)];
    expect(countsByKind(events, 0, 100, 2)).toEqual([
      { kind: 'TASK_RUN_ENDED', total: 3, parts: [1, 2] },
      { kind: 'TASK_RUN_SENT', total: 2, parts: [1, 1] },
    ]);
  });

  it('leave out an event outside the time, and are none for no event', () => {
    expect(countsByKind(at('TASK_RUN_SENT', 5, 500), 10, 100, 2)).toEqual([]);
    expect(countsByKind([], 0, 0, 2)).toEqual([]);
  });
});
