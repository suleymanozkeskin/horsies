// The data of a declared error that a body returns reaches the caller with every field, whatever the name of the field, on
// the test runtime. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  Definitions,
  Duration,
  Retention,
  RunDeadline,
  TestRuntime,
  defineDurableFunction,
  defineError,
  defineTask,
  err,
  h,
  implement,
} from "../../perennial/src/index.ts";
import { assertDone, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

/** The bound of a test that creates a test runtime on a fresh database (the default of bun is 5 s). */
const TEST_TIMEOUT_MS = 120_000;
const RETENTION = Retention.days(1);

const FIELDS = { ok: h.bool(), value: h.int(), error: h.string(), message: h.string() };
const REQUIRED = defineError("FIELDS_REQUIRED", h.object(FIELDS));
const OPTIONAL = defineError("FIELDS_OPTIONAL", h.object({ ok: h.optional(h.bool()), note: h.string() }));

const declining = defineTask({
  name: "fields_task",
  input: h.object({ which: h.enumOf(["REQUIRED", "OPTIONAL"]) }),
  output: h.none(),
  errors: [REQUIRED, OPTIONAL],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: RETENTION,
});

const decliningFlow = defineDurableFunction({
  name: "fields_flow",
  version: 1,
  input: h.object({ which: h.enumOf(["REQUIRED", "OPTIONAL"]) }),
  output: h.none(),
  errors: [REQUIRED, OPTIONAL],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: RETENTION,
});

const REQUIRED_DATA = { ok: false, value: 7, error: "the text of the field", message: "the text of the message" };
const OPTIONAL_DATA = { ok: true, note: "kept" };

const declared = (which: "REQUIRED" | "OPTIONAL") =>
  which === "REQUIRED" ? err(REQUIRED(REQUIRED_DATA)) : err(OPTIONAL(OPTIONAL_DATA));

const DEFINITIONS = Definitions({
  tasks: [implement(declining, async (_attempt, input) => declared(input.which))],
  workflows: [implement(decliningFlow, async (_ctx, input) => declared(input.which))],
});

describe("the data of a declared error", () => {
  test("a field named ok reaches the caller, from a task and from a durable function", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withTempDatabase("error_fields", async (url) => {
      const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

      try {
        for (const [which, code, data] of [
          ["REQUIRED", "FIELDS_REQUIRED", REQUIRED_DATA],
          ["OPTIONAL", "FIELDS_OPTIONAL", OPTIONAL_DATA],
        ] as const) {
          const sent = assertOk(await rt.app.send(declining, { which }));
          const started = assertOk(await rt.app.start(decliningFlow, { which }));

          assertDone(await rt.runUntilIdle({ maxItems: 50 }));

          for (const end of [
            await rt.app.wait(sent.run, { maxWait: Duration.seconds(5) }),
            await rt.app.wait(started.run, { maxWait: Duration.seconds(5) }),
          ]) {
            assert.deepEqual({ ...end }, { kind: code, ...data });
          }
        }
      } finally {
        await rt.close();
      }
    });
  });
});
