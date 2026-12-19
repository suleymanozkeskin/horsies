// Tests of the harness: one check of each module must fail on a planted bad value.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Duration } from "../../../horsies/src/index.ts";

import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";

describe("scenario harness checks fail on planted bad values", () => {
  test("harness: waitUntil fails when its read never gives a value", async () => {
    await assert.rejects(
      async () => {
        await harness.waitUntil(async () => null, {
          bound: Duration.milliseconds(50),
          what: "planted bad read",
        });
      },
      /planted bad read: not reached/,
    );
  });

  test("ledger and invariants: a planted bad body start fails checkBodyStarts", async () => {
    await harness.withScenario("selftest_ledger", async ({ url }) => {
      const previous = process.env["DATABASE_URL"];

      process.env["DATABASE_URL"] = url;

      try {
        await ledger.recordStart("planted", "bad", { operationKey: "op", attempt: 1, fencingToken: 1 });
      } finally {
        if (previous === undefined) {
          delete process.env["DATABASE_URL"];
        } else {
          process.env["DATABASE_URL"] = previous;
        }
      }

      await assert.rejects(
        async () => {
          await invariants.checkBodyStarts(url, { "expected:key": 1 });
        },
        /body starts/,
      );
      await assert.rejects(
        async () => {
          await invariants.checkEffectsOnce(url, { expected: new Set(["key"]) });
        },
        /effects/,
      );
    });
  });

  test("invariants: a planted attempt that began before its claim fails checkAttemptSequence", () => {
    assert.throws(
      () => {
        invariants.checkAttemptSequence(
          [
            {
              kind: "ENDED",
              number: 1,
              worker: "worker" as never,
              claims: 1,
              claimedAt: new Date(2_000),
              beganAt: new Date(1_000),
              end: { kind: "ATTEMPT_COMPLETED", endedAt: new Date(3_000) },
              text: "ENDED COMPLETED",
            },
          ],
          { subject: "planted attempt" },
        );
      },
      /before its claim/u,
    );
  });

  test("mix: a planted open attempt fails attemptEndTime", () => {
    assert.throws(
      () => {
        mix.attemptEndTime({
          kind: "OPEN",
          number: 1,
          worker: "worker" as never,
          claims: 1,
          claimedAt: new Date(),
          text: "OPEN",
        });
      },
      /ENDED|not ended/u,
    );
  });
});
