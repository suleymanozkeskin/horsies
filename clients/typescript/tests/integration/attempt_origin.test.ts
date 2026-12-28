// The body of a failed task run that is rerun, on the test runtime, reads the same origin as the state of the run:
// the run that it reruns. A rerun starts a new tree, so its root origin is that same run and not the first run of its
// chain. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { Definitions, defineError, defineTask, implement, Retention } from "../../perennial/src/engine/definitions.ts";
import { err } from "../../perennial/src/engine/results.ts";
import { h } from "../../perennial/src/engine/schema.ts";
import { TestRuntime } from "../../perennial/src/engine/test_runtime.ts";
import { Duration } from "../../perennial/src/engine/units.ts";
import { withTempDatabase } from "../support/pg.ts";
import { assertDone } from "../support/outcomes.ts";

requireDevAddon();

interface SeenOrigin {
  readonly origin: string;
  readonly rootOrigin: string;
}

const Boom = defineError("ORIGIN_BOOM");

const Probe = defineTask({
  name: "origin_probe",
  input: h.object({ n: h.int() }),
  output: h.int(),
  errors: [Boom],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: Retention.days(7),
});

describe("the origin that the body of a rerun reads", () => {
  test("a rerun names its direct source as its origin and as its root origin, and so does a rerun of a rerun", async () => {
    const seen: SeenOrigin[] = [];

    const body = implement(Probe, async (attempt) => {
      const text = (origin: typeof attempt.origin): string => (origin.kind === "RERUN_OF" ? `RERUN_OF:${origin.source.toText()}` : origin.kind);

      seen.push({ origin: text(attempt.origin), rootOrigin: text(attempt.rootOrigin) });

      return err(Boom());
    });

    await withTempDatabase("att_origin", async (url) => {
      const created = await TestRuntime.create(Definitions({ tasks: [body] }), { url });

      assert.equal(created.kind, "OK");

      if (created.kind !== "OK") {
        throw new Error("unreachable");
      }

      const rt = created.value;

      try {
        const sent = await rt.app.send(Probe, { n: 1 });

        assert.equal(sent.kind, "SENT");

        if (sent.kind !== "SENT") {
          return;
        }

        assertDone(await rt.runUntilIdle({ maxItems: 200 }));

        const first = await rt.app.rerun(sent.run, { reason: "one" });

        assert.equal(first.kind, "RERUN");

        if (first.kind !== "RERUN") {
          return;
        }

        assertDone(await rt.runUntilIdle({ maxItems: 200 }));

        const second = await rt.app.rerun(first.run, { reason: "two" });

        assert.equal(second.kind, "RERUN");
        assertDone(await rt.runUntilIdle({ maxItems: 200 }));

        const ofSent = `RERUN_OF:${sent.run.id.toText()}`;
        const ofFirst = `RERUN_OF:${first.run.id.toText()}`;

        assert.deepEqual(seen, [
          { origin: "SENT_BY_CALLER", rootOrigin: "SENT_BY_CALLER" },
          { origin: ofSent, rootOrigin: ofSent },
          { origin: ofFirst, rootOrigin: ofFirst },
        ]);
      } finally {
        await rt.close();
      }
    });
  });
});
