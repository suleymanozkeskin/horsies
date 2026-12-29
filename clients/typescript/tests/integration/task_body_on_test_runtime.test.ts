// The body of a task on the test runtime: the end-of-body rule, `publish` and the outcomes of `TestRuntime`.
// Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { Definitions, defineTask, definePublishedValue, implement, Retention, Retry } from "../../perennial/src/engine/definitions.ts";
import { err, ok } from "../../perennial/src/engine/results.ts";
import { h } from "../../perennial/src/engine/schema.ts";
import { TestRuntime } from "../../perennial/src/engine/test_runtime.ts";
import { Duration } from "../../perennial/src/engine/units.ts";
import { ignoreOutcome } from "../../perennial/src/api/outcomes.ts";
import type { TaskResult } from "../../perennial/src/engine/types.ts";
import { withTempDatabase } from "../support/pg.ts";
import { assertDone } from "../support/outcomes.ts";

requireDevAddon();

const Progress = definePublishedValue({ name: "progress", value: h.int() });

const Work = defineTask({
  name: "work",
  input: h.object({ mode: h.string() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: Retention.days(7),
  published: [Progress],
});

const WORK_BODY = implement(Work, async (attempt, input): Promise<TaskResult<number>> => {
  // An input that fails the schema: the call is refused at the boundary, so `NOT_SENT` needs no wire answer.
  const failed = async () => attempt.app.send(Work, { mode: 7 as never });

  switch (input.mode) {
    case "clean":
      return ok(1);
    case "unlooked":
      // eslint-disable-next-line perennial/no-dropped-result -- the test drops the outcome on purpose
      await failed();

      return ok(2);
    case "looked": {
      const outcome = await failed();

      return outcome.kind === "NOT_SENT" ? ok(3) : ok(4);
    }

    case "ignored":
      ignoreOutcome(await failed());

      return ok(5);
    case "returned":
      return (await failed()) as unknown as TaskResult<number>;
    case "maybe_unlooked":
      // The test arms a lost reply, so this send is a MAYBE_SENT that the body drops on purpose.
      // eslint-disable-next-line perennial/no-dropped-result -- the test drops the outcome on purpose
      await attempt.app.send(Work, { mode: "clean" });

      return ok(7);
    case "maybe_after_failed_unlooked":
      // eslint-disable-next-line perennial/no-dropped-result -- the test drops the outcome on purpose
      await failed();
      // eslint-disable-next-line perennial/no-dropped-result -- the test drops the outcome on purpose
      await attempt.app.send(Work, { mode: "clean" });

      return ok(8);
    case "maybe_looked": {
      const sent = await attempt.app.send(Work, { mode: "clean" });

      return sent.kind === "MAYBE_SENT" ? ok(9) : ok(10);
    }

    case "publish": {
      const nothing: void = await attempt.publish(Progress, 7);
      assert.equal(nothing, undefined);

      return ok(6);
    }

    case "worker":
      return ok("kind" in attempt.worker && attempt.worker.kind === "RAN_ON_TEST_RUNTIME" ? 11 : 12);

    default:
      return err({ kind: "UNUSED" }) as unknown as TaskResult<number>;
  }
});

/** The code and the detail of the system failure of a `NOT_COMPLETED` answer text of `runMode`. */
function failureOf(text: string): { readonly code: string; readonly detail: string } {
  const answer = JSON.parse(text) as { readonly reason?: { readonly kind?: string; readonly code?: string; readonly detail?: string } };

  assert.equal(answer.reason?.kind, "BUILT_IN_FAILURE", text);

  return { code: String(answer.reason?.code), detail: String(answer.reason?.detail) };
}

async function runMode(
  mode: string,
  options: { readonly loseReplyOfBodySend: boolean } = { loseReplyOfBodySend: false },
): Promise<{ readonly kind: string; readonly text: string }> {
  return withTempDatabase(`att_${mode}`, async (url) => {
    const created = await TestRuntime.create(Definitions({ tasks: [WORK_BODY] }), { url });

    assert.equal(created.kind, "OK");

    if (created.kind !== "OK") {
      throw new Error("unreachable");
    }

    const rt = created.value;

    try {
      const sent = (await rt.app.send(Work, { mode })) as unknown as { readonly run: never };

      if (options.loseReplyOfBodySend) {
        rt.loseNextReply("SEND");
      }

      const ran = await rt.runUntilIdle({ maxItems: 200 });

      assert.equal(ran.kind, "OK");
      const answer = (await rt.app.wait(sent.run, { maxWait: Duration.seconds(5) })) as unknown as Record<string, unknown>;

      return { kind: String(answer["kind"]), text: JSON.stringify(answer, (_k, v) => (typeof v === "bigint" ? String(v) : v)) };
    } finally {
      await rt.close();
    }
  });
}

describe("task body on the test runtime", () => {
  test("a body with no failed outcome completes", async () => {
    assert.match((await runMode("clean")).text, /"value":1/);
  });

  test("a failed outcome that the body never looked at ends the run as UNHANDLED_FAILED_OUTCOME", async () => {
    const result = await runMode("unlooked");

    assert.equal(result.kind, "NOT_COMPLETED");
    const failure = failureOf(result.text);

    assert.equal(failure.code, "UNHANDLED_FAILED_OUTCOME", result.text);
    assert.equal(failure.detail, "the code did not look at the failed outcome NOT_SENT of the call app.send");
  });

  test("a Maybe outcome that the body never looked at ends the run as UNHANDLED_MAYBE_OUTCOME", async () => {
    const result = await runMode("maybe_unlooked", { loseReplyOfBodySend: true });

    assert.equal(result.kind, "NOT_COMPLETED");
    assert.match(result.text, /UNHANDLED_MAYBE_OUTCOME/);
    assert.match(result.text, /the code did not look at the Maybe outcome MAYBE_SENT of the call/);
    assert.doesNotMatch(result.text, /UNHANDLED_FAILED_OUTCOME/);
  });

  test("a Maybe that nobody looked at wins over a certain failure that nobody looked at", async () => {
    const result = await runMode("maybe_after_failed_unlooked", { loseReplyOfBodySend: true });

    assert.equal(result.kind, "NOT_COMPLETED");
    assert.match(result.text, /UNHANDLED_MAYBE_OUTCOME/);
    assert.match(result.text, /the code did not look at the Maybe outcome MAYBE_SENT of the call/);
  });

  test("a Maybe outcome that the body read the kind of does not end the run", async () => {
    assert.match((await runMode("maybe_looked", { loseReplyOfBodySend: true })).text, /"value":9/);
  });

  test("a failed outcome that the body read the kind of does not end the run", async () => {
    assert.match((await runMode("looked")).text, /"value":3/);
  });

  test("ignore(outcome) does not end the run", async () => {
    assert.match((await runMode("ignored")).text, /"value":5/);
  });

  test("a returned failed outcome ends the run as FAILED_OUTCOME_RETURNED with the typed cause", async () => {
    const result = await runMode("returned");

    assert.equal(result.kind, "NOT_COMPLETED");

    const answer = JSON.parse(result.text) as {
      readonly reason: {
        readonly kind: string;
        readonly detail?: string;
        readonly cause: { readonly kind: string; readonly code: string };
      };
    };

    assert.equal(answer.reason.kind, "FAILED_OUTCOME_RETURNED", result.text);
    assert.match(String(answer.reason.detail), /^the code returned the failed outcome NOT_SENT \([A-Z_]+\) of the call app\.send$/);
    assert.equal(answer.reason.cause.kind, "FAILED_OUTCOME");
    assert.equal(answer.reason.cause.code, "INPUT_REFUSED");
  });

  test("an attempt of the test runtime names the test runtime as its worker", async () => {
    assert.match((await runMode("worker")).text, /"value":11/);
  });

  test("publish gives no outcome and the run goes on", async () => {
    assert.match((await runMode("publish")).text, /"value":6/);
  });
});

describe("TestRuntime outcomes", () => {
  test("create gives Err with INVALID_CONFIG for a retry policy that names no code", async () => {
    await withTempDatabase("att_cfg", async (url) => {
      const Dup = defineTask({
        name: "dup",
        input: h.none(),
        output: h.none(),
        execution: "SHARED_ASYNC",
        timeout: Duration.seconds(30),
        retry: Retry.fixed({ maxAttempts: 2, delay: Duration.seconds(1), on: [] }),
        retention: Retention.days(7),
      });

      const body = implement(Dup, async (): Promise<TaskResult<null>> => ok(null));
      const created = await TestRuntime.create(Definitions({ tasks: [body] }), { url });

      assert.equal(created.kind, "ERR");

      if (created.kind === "ERR") {
        assert.equal(created.error.kind, "INVALID_CONFIG");
        assert.ok(created.error.problems.length >= 1);
      }
    });
  });

  test("runUntilIdle gives Err with ITEM_LIMIT_REACHED and the clock gives Ok", async () => {
    await withTempDatabase("att_rt", async (url) => {
      const created = await TestRuntime.create(Definitions({ tasks: [WORK_BODY] }), { url });

      assert.equal(created.kind, "OK");

      if (created.kind !== "OK") {
        return;
      }

      const rt = created.value;

      try {
        const now = await rt.clock.now();

        assert.equal(now.kind, "OK");
        const advanced = await rt.clock.advance(Duration.seconds(1));

        assert.equal(advanced.kind, "OK");
        assertDone(await rt.app.send(Work, { mode: "clean" }));
        const limited = await rt.runUntilIdle({ maxItems: 1 });

        assert.equal(limited.kind, "ERR");

        if (limited.kind === "ERR") {
          assert.equal(limited.error.kind, "ITEM_LIMIT_REACHED");
        }

        const stepped = await rt.runNext();

        assert.equal(stepped.kind === "OK" || stepped.kind === "ERR", true);
      } finally {
        await rt[Symbol.asyncDispose]();
      }
    });
  });
});
