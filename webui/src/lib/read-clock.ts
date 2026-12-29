// The time of an answer, on the clock of the database. Pure.

import { instantMs } from '@/lib/time-text';

/** The two times that an age needs. Both are on the clock of the database, so
 * a wrong clock of the browser changes no age. */
export interface ReadClock {
  /** When the database gave the answer. A fact of the answer is judged at this
   * time: what happened later is not in it. */
  readMs: number;
  /** Now. A countdown and a time that goes on use it. */
  nowMs: number;
}

/** `receivedMs` and `nowMs` are on the clock of the browser. */
export function readClock(databaseTime: string, receivedMs: number, nowMs: number): ReadClock {
  const readMs = instantMs(databaseTime);
  return { readMs, nowMs: readMs + Math.max(nowMs - receivedMs, 0) };
}
