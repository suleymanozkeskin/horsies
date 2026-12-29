// What a send does with the queue, the priority, the retention and the size of its input, on the test runtime: the
// queue and the priority of the task reach the run, a queue or a retention that no worker registered is a deploy refusal,
// an input over the stored limit of 8 MiB is a deploy refusal and one at the limit is sent, and a `Date` before 1970 is
// a refused delay. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { Definitions, defineTask, implement, Queue, Retention } from "../../perennial/src/index.ts";
import { taskRunIdToUuid } from "../../perennial/src/engine/ids.ts";
import { ok } from "../../perennial/src/engine/results.ts";
import { h } from "../../perennial/src/engine/schema.ts";
import { TestRuntime } from "../../perennial/src/engine/test_runtime.ts";
import { Duration } from "../../perennial/src/engine/units.ts";
import { withTempDatabase } from "../support/pg.ts";
import type { Instant } from "../../perennial/src/index.ts";

requireDevAddon();

const ROUTED = Queue("old_route_q", { priority: 40 });
const STORED_INPUT_LIMIT_BYTES = 8 * 1024 * 1024;

/** The stored input of a text is the text plus 3 bytes (measured: a text of 20,000,000 bytes is stored as 20,000,003). */
const STORED_EXTRA_BYTES = 3;

const Echo = defineTask({
  name: "old_route_echo",
  input: h.string(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retention: Retention.days(1),
  queue: ROUTED,
});

type Answer = { readonly kind: string; readonly run?: never; readonly reason?: { readonly kind: string; readonly code: string } };

async function withRuntime<T>(label: string, fn: (runtime: TestRuntime) => Promise<T>): Promise<T> {
  return withTempDatabase(label, async (url) => {
    const created = await TestRuntime.create(Definitions({ tasks: [implement(Echo, async (_attempt, input) => ok(input))] }), { url });

    assert.equal(created.kind, "OK");

    if (created.kind !== "OK") {
      throw new Error("the test runtime was not created");
    }

    try {
      return await fn(created.value);
    } finally {
      await created.value.close();
    }
  });
}

async function sendWith(runtime: TestRuntime, input: string, options: Record<string, unknown> = {}): Promise<Answer> {
  return (await runtime.app.send(Echo, input, options as never)) as unknown as Answer;
}

describe("the queue and the priority of a send", () => {
  test("a send with no options goes to the queue of the task with the priority of that queue", async () => {
    await withRuntime("oldroute1", async (runtime) => {
      const sent = await sendWith(runtime, "x");

      assert.equal(sent.kind, "SENT");

      const state = (await runtime.app.state(sent.run as never)) as unknown as { readonly value: { readonly queue: unknown; readonly priority: number } };

      assert.deepEqual(state.value.queue, { kind: "ON_QUEUE", name: "old_route_q" });
      assert.equal(state.value.priority, 40);
    });
  });

  test("an explicit priority replaces the priority of the queue on the run", async () => {
    await withRuntime("oldroute2", async (runtime) => {
      const sent = await sendWith(runtime, "x", { priority: 7 });
      const state = (await runtime.app.state(sent.run as never)) as unknown as { readonly value: { readonly priority: number } };

      assert.equal(state.value.priority, 7);
    });
  });

  test("a queue that no worker registered is NOT_SENT with the deploy refusal QUEUE_NOT_REGISTERED", async () => {
    await withRuntime("oldroute3", async (runtime) => {
      const refused = await sendWith(runtime, "x", { queue: Queue("old_route_unknown", { priority: 5 }) });

      assert.equal(refused.kind, "NOT_SENT");
      assert.deepEqual([refused.reason?.kind, refused.reason?.code], ["DEPLOY_ERROR", "QUEUE_NOT_REGISTERED"]);
    });
  });
});

const Unlisted = defineTask({
  name: "old_route_unlisted",
  input: h.string(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retention: Retention.days(1),
});

describe("a refused send", () => {
  test("a task that the definitions do not list is NOT_SENT, and the answer does not hold the input text", async () => {
    await withRuntime("oldroute10", async (runtime) => {
      const refused = (await runtime.app.send(Unlisted, "SECRET-INPUT-TEXT")) as unknown as Answer;

      assert.equal(refused.kind, "NOT_SENT");
      assert.equal(JSON.stringify(refused).includes("SECRET-INPUT-TEXT"), false);
    });
  });

  test("a send refused for its priority does not hold the input text in the answer", async () => {
    await withRuntime("oldroute11", async (runtime) => {
      const refused = await sendWith(runtime, "SECRET-INPUT-TEXT", { priority: 0 });

      assert.equal(refused.kind, "NOT_SENT");
      assert.equal(JSON.stringify(refused).includes("SECRET-INPUT-TEXT"), false);
    });
  });
});

describe("the retention of a send", () => {
  test("a retention that no worker registered is NOT_SENT with RETENTION_CLASS_NOT_REGISTERED, for days and for forever", async () => {
    await withRuntime("oldroute4", async (runtime) => {
      for (const retention of [Retention.days(400), Retention.forever()]) {
        const refused = await sendWith(runtime, "x", { retention });

        assert.equal(refused.kind, "NOT_SENT");
        assert.deepEqual([refused.reason?.kind, refused.reason?.code], ["DEPLOY_ERROR", "RETENTION_CLASS_NOT_REGISTERED"]);
      }
    });
  });

  test("the retention of the task, given again as an option, is sent", async () => {
    await withRuntime("oldroute5", async (runtime) => {
      assert.equal((await sendWith(runtime, "x", { retention: Retention.days(1) })).kind, "SENT");
    });
  });
});

describe("the size of the input of a send", () => {
  test("a stored input of exactly 8 MiB is sent and one byte more is VALUE_OVER_REGISTERED_LIMIT", async () => {
    await withRuntime("oldroute6", async (runtime) => {
      const atLimit = await sendWith(runtime, "x".repeat(STORED_INPUT_LIMIT_BYTES - STORED_EXTRA_BYTES));
      const over = await sendWith(runtime, "x".repeat(STORED_INPUT_LIMIT_BYTES - STORED_EXTRA_BYTES + 1));

      assert.equal(atLimit.kind, "SENT");
      assert.equal(over.kind, "NOT_SENT");
      assert.deepEqual([over.reason?.kind, over.reason?.code], ["DEPLOY_ERROR", "VALUE_OVER_REGISTERED_LIMIT"]);
    });
  });

  test("the limit counts UTF-8 bytes: a text of 2-byte characters over the limit in bytes and under it in characters is refused", async () => {
    await withRuntime("oldroute7", async (runtime) => {
      const characters = STORED_INPUT_LIMIT_BYTES / 2;
      const refused = await sendWith(runtime, "é".repeat(characters));

      assert.equal(refused.kind, "NOT_SENT");
      assert.equal(refused.reason?.code, "VALUE_OVER_REGISTERED_LIMIT");
    });
  });
});

describe("the delay of a send as a Date", () => {
  test("a Date before 1970 is NOT_SENT with INVALID_CALL TIME_BEFORE_MINIMUM", async () => {
    await withRuntime("oldroute8", async (runtime) => {
      const refused = await sendWith(runtime, "x", { delay: new Date(-1e11) });

      assert.equal(refused.kind, "NOT_SENT");
      assert.deepEqual([refused.reason?.kind, refused.reason?.code], ["INVALID_CALL", "TIME_BEFORE_MINIMUM"]);
    });
  });

  test("a Date a few seconds ahead is sent and the run is not due before it", async () => {
    await withRuntime("oldroute9", async (runtime) => {
      const due = new Date(Date.now() + 60_000);
      const sent = await sendWith(runtime, "x", { delay: due });
      // SAFETY: the run was just sent, so the read finds its state; the last assertion fails when it has no due time.
      const state = (await runtime.app.state(sent.run as never)) as unknown as { readonly value: { readonly dueAt: Instant } };

      assert.equal(sent.kind, "SENT");
      assert.equal(state.value.dueAt.toDate().getTime(), due.getTime());
    });
  });
});

describe("the id of a run that a send writes", () => {
  test("the id of a sent run is a lower-case UUID of version 7, and two sends give two ids", async () => {
    await withRuntime("run_id", async (runtime) => {
      const first = await runtime.app.send(Echo, "a");
      const second = await runtime.app.send(Echo, "b");

      assert.equal(first.kind, "SENT");
      assert.equal(second.kind, "SENT");

      if (first.kind === "SENT" && second.kind === "SENT") {
        const firstId = taskRunIdToUuid(first.run.id);

        assert.match(firstId, /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/u);
        assert.notEqual(firstId, taskRunIdToUuid(second.run.id));
      }
    });
  });
});
