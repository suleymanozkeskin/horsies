// Read the event feed of a scenario from a position that is registered before the events happen.

import assert from "node:assert/strict";

import * as H from "../../../perennial/src/index.ts";
import { isInstant } from "../../../perennial/src/engine/value_kinds.ts";

/** How long one read waits for an event; the sequencer moves events every 100 ms. */
const FEED_WAIT = H.Duration.milliseconds(500);

/** The `maxLag` of the reader: far above any scenario that reads it. */
const FEED_READER_LAG = H.Duration.minutes(10);

/** Register the reader `name` at the end of the feed; gives its position. */
export async function watchFeed(app: H.Perennial, name: string): Promise<H.FeedPosition> {
  const registered = await app.feed.register(name, { start: "NOW", maxLag: FEED_READER_LAG });

  assert.equal(registered.kind, "READER_REGISTERED", JSON.stringify(registered));

  if (registered.kind !== "READER_REGISTERED") {
    throw new Error(JSON.stringify(registered));
  }

  return registered.position;
}

/** Every event after `after`, window by window, until one read answers empty. */
export async function feedSince(app: H.Perennial, name: string, after: H.FeedPosition): Promise<H.FeedEvent[]> {
  const events: H.FeedEvent[] = [];
  let position = after;

  for (;;) {
    const window = await app.feed.acknowledgeAndRead(name, { acknowledgeTo: position, maxWait: FEED_WAIT });

    if (window.kind === "FEED_EMPTY") {
      return events;
    }

    assert.equal(window.kind, "FEED_WINDOW", JSON.stringify(window));

    if (window.kind !== "FEED_WINDOW") {
      throw new Error(JSON.stringify(window));
    }

    events.push(...window.events.map((item) => item.event));
    position = window.lastPosition;
  }
}

/** An event, or a list of events, with each id as its text, so that two reads of one record compare equal. */
export function comparable(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(comparable);
  }

  if (value === null || typeof value !== "object" || isInstant(value)) {
    return value;
  }

  if ("toText" in value && typeof value.toText === "function") {
    return (value as { toText(): string }).toText();
  }

  return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, comparable(item)]));
}
