// The slow timers of the page. The events of the feed drive every answer
// (`feed-concerns.ts`). A timer adds a read only for a fact that the feed has
// no event for, and only while the page is visible: the query client stops a
// timer in a hidden page.

/**
 * Workers, health, the fleet and the pauses: a worker snapshot, a health check
 * and a pause of a queue have no event.
 *
 * Engine tuning. The server keeps its reading of the fleet for 15 s, so a
 * shorter time reads the same answer again, and a longer one shows an older
 * one. No answer depends on it: each one says how old it is or is read whole.
 */
export const SNAPSHOT_REFRESH_MS = 15_000;

/**
 * The detail of a live run: a claim and a begin of an attempt have no event.
 *
 * Engine tuning. A longer time shows the begin of an attempt later; a shorter
 * one sends the statements of a detail more often. The end of the run comes by
 * an event, so it does not wait for this time.
 */
export const LIVE_DETAIL_REFRESH_MS = 2_000;

/**
 * A list that shows a live run: a claim, a begin and a place taken under a run
 * limit have no event.
 *
 * Engine tuning. A longer time shows a begin later; a shorter one reads the
 * pages of the list more often. A run that is sent or ends comes by an event.
 */
export const LIVE_LIST_REFRESH_MS = 10_000;

/** The timer of an answer that shows a live run: `false` is no timer. */
export function whileLive(live: boolean, everyMs: number): number | false {
  return live ? everyMs : false;
}
