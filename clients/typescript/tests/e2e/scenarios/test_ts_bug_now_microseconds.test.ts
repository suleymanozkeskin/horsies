// Regression test of the TypeScript difference that DUR-04 found: `ctx.now()` gives the recorded time of the database as
// an `Instant` with the microseconds that the core records (a `Date` keeps milliseconds only); the body reads it again
// on the replay after its sleep and returns it.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  Retention,
  RunDeadline,
  TestRuntime,
  defineDurableFunction,
  h,
  implement,
  ok,
} from "../../../perennial/src/index.ts";
import { withTempDatabase } from "../../support/pg.ts";

const CLOCK = defineDurableFunction({
  name: "ts_bug_now_clock",
  version: 1,
  input: h.none(),
  output: h.object({ first: h.instant() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
});

const DEFINITIONS = Definitions({
  tasks: [],
  workflows: [
    implement(CLOCK, async (ctx) => {
      // A Date here fails the `h.instant()` output: the run does not complete.
      const first = await ctx.now();

      // A sleep ends the wake-up; the next wake-up replays the recorded time.
      await ctx.sleep(Duration.milliseconds(1));

      return ok({ first });
    }),
  ],
});

describe("ctx.now()", () => {
  test("gives an Instant with the recorded microseconds", async () => {
    await withTempDatabase("ts_bug_now", async (url) => {
      const created = await TestRuntime.create(DEFINITIONS, { url });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      const runtime = created.value;

      try {
        const started = await runtime.app.start(CLOCK, null);

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        for (let round = 0; round < 3; round += 1) {
          const idle = await runtime.runUntilIdle({ maxItems: 100 });

          assert.equal(idle.kind, "OK", JSON.stringify(idle));

          const advanced = await runtime.clock.advance(Duration.seconds(1));

          assert.equal(advanced.kind, "OK", JSON.stringify(advanced));
        }

        const outcome = await runtime.app.wait(started.run, { maxWait: Duration.seconds(5) });

        assert.equal(outcome.kind, "COMPLETED", JSON.stringify(outcome));

        if (outcome.kind === "COMPLETED") {
          assert.equal(typeof outcome.value.first.epochMicroseconds, "bigint", JSON.stringify(outcome));
        }
      } finally {
        await runtime.close();
      }
    });
  }, 60_000);
});
