// An event carries an instant as whole nanoseconds since the epoch. That is above the integers that a `number` holds, so a
// plain `JSON.parse` rounds it, and the instant can read as another one.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { WireEncodeError, WireEncoder, parseExactJson, parseWireJson } from "../../perennial/src/_catalog/wire_common.ts";
import { decodeFeedEventJson, decodeWorkflowRunEventRaw } from "../../perennial/src/engine/subsurfaces.ts";
import { decodeFeedEventFromJson } from "../../perennial/src/engine/wire_convert.ts";
import { Instant } from "../../perennial/src/engine/value_kinds.ts";

const FIRST = BigInt(Date.parse("2026-12-24T19:59:36.433Z")) * 1_000n;

/** 1,000 instants in a row, one microsecond apart. */
const INSTANTS = Array.from({ length: 1_000 }, (_, index) => Instant.fromEpochMicroseconds(FIRST + BigInt(index)));

/** The wire text of an end request whose window ends at `instant`. */
function endRequestText(instant: Instant): string {
  return `["FeedNotice",["WorkflowRun",["EndRequested","0192f6a1-7b3c-7d4e-8f00-0123456789ab",${instant.epochMicroseconds}000,["Given","stop"]]]]`;
}

const READERS: Readonly<Record<string, (text: string) => unknown>> = {
  "the history of a run": (text) => decodeWorkflowRunEventRaw(parseWireJson(new TextEncoder().encode(text), "history")),
  "a notice": decodeFeedEventJson,
  "a page of the feed": decodeFeedEventFromJson,
};

describe("the instant of an event", () => {
  for (const [name, read] of Object.entries(READERS)) {
    test(`is exact in ${name}`, () => {
      for (const instant of INSTANTS) {
        const event = read(endRequestText(instant));

        assert.ok(typeof event === "object" && event !== null && "windowEndsAt" in event, JSON.stringify(event));
        assert.deepEqual(event.windowEndsAt, instant);
      }
    });
  }
});

describe("parseExactJson", () => {
  test("keeps an integer outside the safe range exact, and gives every other value as JSON.parse does", () => {
    assert.deepEqual(parseExactJson("[1798142376433000000,-1798142376433000001]"), [1798142376433000000n, -1798142376433000001n]);

    const other = '{"safe":9007199254740991,"float":0.12345678901234567,"exponent":1e300,"text":"1798142376433000000","none":null}';

    assert.deepEqual(parseExactJson(other), JSON.parse(other));
  });

  test("the writer of the wire refuses such an integer", () => {
    assert.throws(() => new WireEncoder().finish({ value: 1n }), WireEncodeError);
  });
});
