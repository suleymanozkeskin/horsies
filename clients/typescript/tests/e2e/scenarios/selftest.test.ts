// Tests of the harness: one check of each module must fail on a planted bad value.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Duration, type WorkerId } from "../../../horsies/src/index.ts";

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

  test("harness: a wall-clock jump does not end waitUntil before its monotonic bound", async () => {
    const realNow = Date.now;
    let calls = 0;
    let reads = 0;

    Date.now = () => {
      calls += 1;

      return calls === 1 ? 0 : 10_000_000;
    };

    try {
      await harness.waitUntil(
        async () => {
          reads += 1;

          return reads >= 2 ? "ready" : undefined;
        },
        { bound: Duration.seconds(3), what: "planted wall-clock jump" },
      );
    } finally {
      Date.now = realNow;
    }
  });

  test("harness: a failed ps is an error, not an empty process table", () => {
    assert.throws(
      () => {
        harness.parseProcessTable({
          status: 1,
          signal: null,
          stdout: "",
          stderr: "ps: planted failure",
        });
      },
      /ps failed: status 1.*planted failure/u,
    );
  });

  test("harness: a signal exit has the negative signal status, never 0", () => {
    const status = harness.exitStatus(null, "SIGKILL");

    assert.equal(status, -9);
    assert.notEqual(status, 0);
    assert.throws(
      () => {
        harness.exitStatus(null, null);
      },
      /neither a code nor a signal/u,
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
          await invariants.checkBodyStarts(url, { [invariants.pairKey("expected", "key")]: 1 });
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

  test("invariants: checkRecordedOrigin fails on a planted root origin", () => {
    const recorded = "G:0:SentByCaller()|SentByCaller()";

    invariants.checkRecordedOrigin(recorded, {
      origin: "SentByCaller()",
      rootOrigin: "SentByCaller()",
      subject: "planted",
    });
    assert.throws(
      () => {
        invariants.checkRecordedOrigin(recorded, {
          origin: "SentByCaller()",
          rootOrigin: "RerunOf(source=tr_planted)",
          subject: "planted",
        });
      },
      /recorded origin .* root origin/u,
    );
  });

  test("invariants: equal attempt numbers fail checkAttemptSequence", () => {
    const worker = { toText: () => "worker" } as WorkerId;

    assert.throws(
      () => {
        invariants.checkAttemptSequence(
          [
            {
              kind: "ENDED",
              number: 1,
              worker,
              claims: 1,
              claimedAt: new Date(1_000),
              beganAt: new Date(1_000),
              end: { kind: "ATTEMPT_COMPLETED", endedAt: new Date(2_000) },
              text: "ENDED COMPLETED",
            },
            {
              kind: "ENDED",
              number: 1,
              worker,
              claims: 1,
              claimedAt: new Date(2_000),
              beganAt: new Date(2_000),
              end: { kind: "ATTEMPT_COMPLETED", endedAt: new Date(3_000) },
              text: "ENDED COMPLETED",
            },
          ],
          { subject: "planted" },
        );
      },
      /follows attempt/u,
    );
  });

  test("ledger: a stale write is refused and checkRefusals fails on a missing refusal", async () => {
    await harness.withScenario("selftest_refusals", async ({ url }) => {
      const later = { operationKey: "planted-op", attempt: 2, fencingToken: 2 };
      const stale = { operationKey: "planted-op", attempt: 1, fencingToken: 1 };

      await ledger.applyEffectAt(url, "ship", "A", later);
      await ledger.applyEffectAt(url, "ship", "A", stale);
      const refused = await invariants.checkRefusals(url, [["ship", "A", 1]]);

      assert.equal(refused.length, 1);
      await assert.rejects(
        async () => {
          await invariants.checkRefusals(url, [["ship", "A", 2]]);
        },
        /refused stale writes differ/u,
      );
    });
  });
});
