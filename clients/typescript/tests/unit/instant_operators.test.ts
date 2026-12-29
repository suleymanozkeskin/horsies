// The operators on two instants: `<` compares the times, `-` gives microseconds as a `bigint`, and `===` compares the
// objects.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Instant } from "../../perennial/src/index.ts";

const EARLIER = Instant.fromEpochMicroseconds(1_798_142_376_433_020n);
const LATER = Instant.fromEpochMicroseconds(1_798_142_376_433_021n);

describe("the operators on two instants", () => {
  test("an order compares the times, one microsecond apart", () => {
    assert.equal(EARLIER < LATER, true);
    assert.equal(LATER > EARLIER, true);
    assert.equal(LATER <= EARLIER, false);
    assert.equal(EARLIER >= LATER, false);
  });

  test("a difference is a bigint of microseconds, and a number in the same sum throws", () => {
    // SAFETY: the compiler refuses arithmetic on two instants; a program with no type check gets this answer.
    const [later, earlier] = [LATER as unknown as bigint, EARLIER as unknown as bigint];

    assert.equal(later - earlier, 1n);

    // SAFETY: the compiler refuses a sum of a bigint and a number; a program with no type check gets this answer.
    assert.throws(() => later + (1_000 as unknown as bigint), TypeError);
  });

  test("=== compares the objects, and equals compares the times", () => {
    const same = Instant.fromEpochMicroseconds(EARLIER.epochMicroseconds);

    assert.equal(EARLIER === same, false);
    assert.equal(EARLIER.equals(same), true);
    assert.equal(EARLIER.equals(LATER), false);
  });

  test("a text of an instant is its stored form", () => {
    assert.equal(`${LATER}`, "2026-12-24T19:59:36.433021Z");
    assert.equal(String(LATER), LATER.toJSON());
  });
});
