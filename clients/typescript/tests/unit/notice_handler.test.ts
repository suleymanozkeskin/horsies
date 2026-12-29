// One call of a notice handler (`app.ops.onNotice`): a handler that throws and an `async` handler whose promise rejects
// are failures of the handler, which the core counts and logs. Neither leaves an unhandled rejection behind.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { runNoticeHandler } from "../../perennial/src/engine/subsurfaces.ts";
import type { FeedEvent } from "../../perennial/src/index.ts";

/** The wire text of a task run that the app sent. */
const SENT_EVENT = JSON.stringify([
  "FeedNotice",
  ["TaskRun", ["Sent", "0192f6a1-7b3c-7d4e-8f00-0123456789ab", "send_email", ["SentByCaller"]]],
]);

describe("one call of a notice handler", () => {
  test("a handler that returns has handled the event", async () => {
    const seen: string[] = [];

    const answer = await runNoticeHandler((event) => {
      seen.push(event.kind);
    }, SENT_EVENT);

    assert.deepEqual(answer, { ok: true });
    assert.deepEqual(seen, ["TASK_RUN_SENT_EVENT"]);
  });

  test("an async handler has handled the event when its promise ends", async () => {
    let ended = false;

    const answer = await runNoticeHandler(async () => {
      await new Promise((resolve) => setTimeout(resolve, 5));
      ended = true;
    }, SENT_EVENT);

    assert.deepEqual(answer, { ok: true });
    assert.equal(ended, true);
  });

  const failing: Readonly<Record<string, (event: FeedEvent) => void | Promise<void>>> = {
    "a handler that throws": () => {
      throw new Error("the handler failed");
    },
    "an async handler that rejects": async () => {
      await Promise.resolve();

      throw new Error("the handler failed");
    },
  };

  for (const [name, handler] of Object.entries(failing)) {
    test(`${name} answers its error`, async () => {
      assert.deepEqual(await runNoticeHandler(handler, SENT_EVENT), { ok: false, message: "the handler failed" });
    });
  }
});
