import { describe, expect, it } from 'vitest';

import { DEFAULT_RETRY_MS, parseWindow } from '@/lib/feed-window';

const GROUP = {
  position: 'fp_1',
  sequenced_at: '2026-12-12T10:00:00.000000Z',
  events: [{ kind: 'TASK_RUN_SENT', subject: 'a', other: null, code: 1, detail: 1, number: 1, at: '2026-12-12T10:00:00.000000Z' }],
};

describe('an event window', () => {
  it('has its groups, its last position and its retry', () => {
    const text = `retry: 100\nid: fp_1\nevent: group\ndata: ${JSON.stringify(GROUP)}\n\nid: fp_2\nevent: group\ndata: ${JSON.stringify({ ...GROUP, position: 'fp_2' })}\n\n`;

    const window = parseWindow(text);

    expect(window.groups.map(group => group.position)).toEqual(['fp_1', 'fp_2']);
    expect(window.lastPosition).toBe('fp_2');
    expect(window.retryMs).toBe(100);
  });

  it('is a position and no group when the stream starts', () => {
    const window = parseWindow('retry: 100\nid: fp_9\nevent: position\ndata: {"position":"fp_9"}\n\n');

    expect(window.groups).toEqual([]);
    expect(window.lastPosition).toBe('fp_9');
  });

  it('is an idle window with only a comment and its retry', () => {
    const window = parseWindow('retry: 1000\n: no group after fp_9\n\n');

    expect(window).toEqual({ groups: [], lastPosition: null, retryMs: 1000 });
  });

  it('keeps the default retry when the text names none', () => {
    expect(parseWindow('').retryMs).toBe(DEFAULT_RETRY_MS);
  });
});
