// An app that is built from bare definitions sends its task, and a test runtime refuses bare definitions.

import assert from "node:assert/strict";
import { test } from "node:test";

import { Definitions, defineTask, Duration, h, Perennial, implement, ok, TestRuntime } from "../../perennial/src/index.ts";
import { withTempDatabase } from "../support/pg.ts";

const greet = defineTask({ name: "bare_greet", input: h.string(), output: h.string(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10) });

test("a test runtime refuses a definition with no body", async () => {
  await withTempDatabase("bare_rt", async (url) => {
    const created = await TestRuntime.create(Definitions({ tasks: [greet] }), { url });

    assert.equal(created.kind, "ERR");
    assert.match(JSON.stringify(created), /IMPLEMENTATION_NOT_LISTED/);
  });
});

test("an app built from a bare definition sends the task", async () => {
  await withTempDatabase("bare_send", async (url) => {
    // The worker of the database registers the task; the test runtime stands for it.
    const worker = await TestRuntime.create(Definitions({ tasks: [implement(greet, async (_attempt, input) => ok(input))] }), { url });

    assert.equal(worker.kind, "OK", JSON.stringify(worker));
    const created = Perennial.create(Definitions({ tasks: [greet] }), { database: { url } });

    assert.equal(created.kind, "OK", JSON.stringify(created));

    if (created.kind !== "OK" || worker.kind !== "OK") {
      return;
    }

    try {
      const sent = await created.value.send(greet, "hello");

      assert.equal(sent.kind, "SENT", JSON.stringify(sent));
    } finally {
      await created.value.close();
      await worker.value.close();
    }
  });
});
