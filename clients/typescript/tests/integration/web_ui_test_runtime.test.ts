import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Definitions, Duration, h, implement, ok, TestRuntime, defineTask } from "../../horsies/src/index.ts";
import { withTempDatabase } from "../support/pg.ts";

const TASK = defineTask({ name: "web_rt_task", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(30) });
const DEFINITIONS = Definitions({ tasks: [implement(TASK, async (_attempt, input) => ok(input))] });

describe("the web UI of a test runtime app", () => {
  test("refuses each request with status 501 and a closed code, never a throw", async () => {
    await withTempDatabase("web_rt", async (databaseUrl) => {
      const created = await TestRuntime.create(DEFINITIONS, { url: databaseUrl });

      assert.ok(created.kind === "OK", JSON.stringify(created));

      try {
        const webUi = created.value.app.ops.webUi({ allowCommands: false });
        const response = await webUi.handle({ method: "GET", path: "/", headers: new Map(), body: new Uint8Array() });

        assert.equal(response.status, 501);
        assert.equal(JSON.parse(new TextDecoder().decode(response.body)).code, "WEB_UI_NOT_ON_TEST_RUNTIME");
      } finally {
        await created.value.close();
      }
    });
  });
});
