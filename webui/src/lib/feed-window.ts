// The text of one event window of `GET /api/events`: the server-sent event
// form, finished by the server after its first groups or its wait.

import type { FeedGroup } from '@/types/api';

/** The `retry:` that a window without one asks for, in milliseconds. */
export const DEFAULT_RETRY_MS = 1_000;

export interface FeedWindow {
  /** The groups of the window, in position order. */
  groups: FeedGroup[];
  /** The last `id:` of the window: the position to ask after next. */
  lastPosition: string | null;
  /** How long to wait before the next window. */
  retryMs: number;
}

interface Frame {
  id: string | null;
  event: string | null;
  data: string | null;
  retry: number | null;
}

function parseFrame(block: string): Frame {
  const frame: Frame = { id: null, event: null, data: null, retry: null };
  for (const line of block.split('\n')) {
    if (line.startsWith(':')) {
      continue;
    }
    const split = line.indexOf(': ');
    if (split < 0) {
      continue;
    }
    const field = line.slice(0, split);
    const value = line.slice(split + 2);
    switch (field) {
      case 'id':
        frame.id = value;
        break;
      case 'event':
        frame.event = value;
        break;
      case 'data':
        frame.data = value;
        break;
      case 'retry': {
        const parsed = Number(value);
        frame.retry = Number.isInteger(parsed) && parsed >= 0 ? parsed : null;
        break;
      }
      default:
        break;
    }
  }
  return frame;
}

/** The groups, the last position and the retry of one window text. */
export function parseWindow(text: string): FeedWindow {
  const window: FeedWindow = { groups: [], lastPosition: null, retryMs: DEFAULT_RETRY_MS };
  for (const block of text.split('\n\n')) {
    const frame = parseFrame(block);
    if (frame.retry !== null) {
      window.retryMs = frame.retry;
    }
    if (frame.id !== null) {
      window.lastPosition = frame.id;
    }
    if (frame.event === 'group' && frame.data !== null) {
      window.groups.push(JSON.parse(frame.data) as FeedGroup);
    }
  }
  return window;
}
