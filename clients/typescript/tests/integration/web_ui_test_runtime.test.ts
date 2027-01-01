import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Definitions, Duration, h, implement, ok, Perennial, TestRuntime, WebAccess, defineTask } from "../../perennial/src/index.ts";
import { withTempDatabase } from "../support/pg.ts";

const TASK = defineTask({ name: "web_rt_task", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(30) });
/** The checks of `/api/health`, as far as the test reads them. */
interface HealthAnswer {
  readonly checks: readonly { readonly name: string; readonly status: string }[];
}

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

  // A run waits and no worker serves it, so the check `UNSERVED_ROUTES` fails.
  test("answers 503 on the health route, with its checks, when one fails", async () => {
    await withTempDatabase("web_health", async (databaseUrl) => {
      const installed = await TestRuntime.create(DEFINITIONS, { url: databaseUrl });

      assert.ok(installed.kind === "OK", JSON.stringify(installed));
      await installed.value.close();

      const created = Perennial.create(DEFINITIONS, { database: { url: databaseUrl } });

      assert.ok(created.kind === "OK", JSON.stringify(created));

      const app = created.value;

      try {
        const webUi = app.ops.webUi({ access: WebAccess.checkedBy(async () => ok("VIEW")), allowCommands: false });

        const health = async (): Promise<{ status: number; failing: readonly string[] }> => {
          const answer = await webUi.handle({ method: "GET", path: "/api/health", headers: new Map(), body: new Uint8Array() });
          // SAFETY: the health route answers this shape; another one fails the assertions below.
          const { checks } = JSON.parse(new TextDecoder().decode(answer.body)) as HealthAnswer;

          return { status: answer.status, failing: checks.filter((check) => check.status === "FAILING").map((check) => check.name) };
        };

        assert.deepEqual(await health(), { status: 200, failing: [] });

        const sent = await app.send(TASK, 1);

        assert.equal(sent.kind, "SENT");
        assert.deepEqual(await health(), { status: 503, failing: ["UNSERVED_ROUTES"] });
      } finally {
        await app.close();
      }
    });
  });
});
