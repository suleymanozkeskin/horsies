// A run or a step failed with an error code that the definition of the reader does not declare: a newer worker added the
// error, or a newer reader removed it. The value is in the database and is right; the reader needs another deployment to
// read it. So the reason is `DEPLOY_ERROR` with `RUN_ERROR_CODE_UNKNOWN` and the code in its detail, never a failure of
// Perennial with a code that no catalog lists.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { decodeDeclaredOrSystemErrorOutcome } from "../../perennial/src/engine/app.ts";
import { defineError, defineTask } from "../../perennial/src/engine/definitions.ts";
import { makeValueUnreadable } from "../../perennial/src/engine/results.ts";
import { decodeSchemaBytes, h, reviveFailedStep } from "../../perennial/src/engine/schema.ts";
import { Duration } from "../../perennial/src/engine/units.ts";
import { Instant } from "../../perennial/src/engine/value_kinds.ts";

const NEW_CODE = "CARD_EXPIRED";
const DETAIL = "the stored error code 'CARD_EXPIRED' is not declared by the definition of this reader";
const DECLINED = defineError("DECLINED", h.object({ note: h.string() }));
const ENDED_AT = Instant.fromDate(new Date("2026-12-01T00:00:00Z"));

const charge = defineTask({
  name: "charge",
  input: h.none(),
  output: h.int(),
  errors: [DECLINED],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(5),
});

const bytes = (text: string): Uint8Array => new TextEncoder().encode(text);

describe("an error code that the definition of the reader does not declare", () => {
  for (const [name, data] of [
    ["with no data", null],
    ["with data", bytes('{"why":"x"}')],
  ] as const) {
    test(`stored ${name}, gives a read the reason RUN_ERROR_CODE_UNKNOWN with the code`, () => {
      const decoded = decodeDeclaredOrSystemErrorOutcome(NEW_CODE, "a text", data, [DECLINED], ENDED_AT, false, "WAIT", undefined);

      assert.ok(!decoded.ok, JSON.stringify(decoded));
      assert.deepEqual(makeValueUnreadable("WAIT", decoded.error), {
        kind: "DEPLOY_ERROR",
        code: "RUN_ERROR_CODE_UNKNOWN",
        retry: "AFTER_DEPLOYMENT_CHANGE",
        subject: { call: "WAIT" },
        detail: DETAIL,
      });
    });
  }

  test("in an end that the core gave no time, is the same failure and no broken fact of the core", () => {
    const decoded = reviveFailedStep("a site", NEW_CODE, undefined, undefined, [DECLINED], { endedAt: undefined, cancelCause: undefined, deadlineCause: undefined });

    assert.deepEqual(decoded, { ok: false, error: { kind: "ERROR_CODE_NOT_DECLARED", code: NEW_CODE, message: DETAIL } });
  });

  test("in the outcome of a node that a body takes as its input, makes the input unreadable", () => {
    const outcome = { kind: "ERR", error_code: NEW_CODE, ended_at: ENDED_AT.toJSON() };
    const decoded = decodeSchemaBytes(h.nodeOutcome(charge), bytes(JSON.stringify(outcome)));

    assert.ok(!decoded.ok, JSON.stringify(decoded));
    assert.equal(decoded.error.message, DETAIL);
  });

  test("is an ENCODED_ERROR for a ref made from an id alone, which knows no declaration", () => {
    const decoded = decodeDeclaredOrSystemErrorOutcome(NEW_CODE, null, bytes('{"why":"x"}'), [], ENDED_AT, true, "WAIT", undefined);

    assert.ok(decoded.ok, JSON.stringify(decoded));
    // SAFETY: the outcome of a failed run is an object with a `kind`.
    assert.equal((decoded.value as { readonly kind: string }).kind, "ENCODED_ERROR");
  });
});

describe("another stored value that does not fit the declared type of the reader", () => {
  test("gives a read the reason RUN_VALUE_UNREADABLE", () => {
    const decoded = decodeDeclaredOrSystemErrorOutcome("DECLINED", null, bytes('{"note":3}'), [DECLINED], ENDED_AT, false, "WAIT", undefined);

    assert.ok(!decoded.ok, JSON.stringify(decoded));
    assert.equal(makeValueUnreadable("WAIT", decoded.error).code, "RUN_VALUE_UNREADABLE");
  });
});
