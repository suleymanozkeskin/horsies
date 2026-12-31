import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Definitions, Duration, h, implement, ok, TestRuntime, WebAccess, defineTask } from "../../perennial/src/index.ts";
import { withTempDatabase } from "../support/pg.ts";

const TASK = defineTask({ name: "web_rt_task", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(30) });
const DEFINITIONS = Definitions({ tasks: [implement(TASK, async (_attempt, input) => ok(input))] });

describe("the web UI of a test runtime app", () => {
  test("serves the normal app routes on the test runtime", async () => {
    await withTempDatabase("web_rt", async (databaseUrl) => {
      const created = await TestRuntime.create(DEFINITIONS, { url: databaseUrl });

      assert.ok(created.kind === "OK", JSON.stringify(created));

      try {
        const webUi = created.value.app.ops.webUi({ access: WebAccess.checkedBy(async () => ok("VIEW_AND_COMMAND")), allowCommands: false });

        const response = await webUi.handle({
          method: "GET",
          path: "/api/meta",
          headers: new Map(),
          body: new Uint8Array(),
        });

        assert.equal(response.status, 200);
        assert.ok(response.body.byteLength > 0);
      } finally {
        await created.value.close();
      }
    });
  });
});
