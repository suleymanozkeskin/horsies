// The close of a test runtime while a body runs: the close waits for the body, and a call that the body then makes is
// refused as a call on a closed runtime. So the body ends, and the close ends. Needs the addon
// (PERENNIAL_NATIVE_ADDON_PATH) and the test database.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Definitions, defineTask, Duration, h, type Perennial, implement, ok, Retention, Retry, TestRuntime } from "../../perennial/src/index.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { withTempDatabase } from "../support/pg.ts";
import { assertOk } from "../support/outcomes.ts";

requireDevAddon();

/** Far above the time of a close, far below the limit of the test. */
const CLOSE_BOUND_MS = 10_000;
const OPTIONS = { execution: "SHARED_ASYNC", timeout: Duration.seconds(30), retry: Retry.none(), retention: Retention.days(1) } as const;
const QUICK = defineTask({ name: "quick", input: h.none(), output: h.none(), ...OPTIONS });
const SENDS_LATER = defineTask({ name: "sends_later", input: h.none(), output: h.none(), ...OPTIONS });

/** A promise and the function that resolves it. */
function gate(): { readonly opened: Promise<void>; readonly open: () => void } {
  let open = (): void => undefined;

  const opened = new Promise<void>((resolve) => {
    open = resolve;
  });

  return { opened, open: () => open() };
}

async function within<T>(milliseconds: number, work: Promise<T>, late: string): Promise<T | string> {
  const { opened, open } = gate();
  const timer = setTimeout(open, milliseconds);

  try {
    return await Promise.race([work, opened.then(() => late)]);
  } finally {
    clearTimeout(timer);
  }
}

describe("the close of a test runtime while a body runs", () => {
  test("ends, and refuses a call that the body makes after the close began", async () => {
    await withTempDatabase("close_running_body", async (databaseUrl) => {
      const bodyRuns = gate();
      const bodyGoesOn = gate();
      let app: Perennial | undefined;
      let callOfBody = "no call";

      const definitions = Definitions({
        tasks: [
          implement(QUICK, async () => ok(null)),
          implement(SENDS_LATER, async () => {
            bodyRuns.open();
            await bodyGoesOn.opened;
            callOfBody = await (app?.send(QUICK, null) ?? Promise.reject(new Error("the test set no app"))).then(
              (outcome) => outcome.kind,
              (cause: unknown) => String(cause),
            );

            return ok(null);
          }),
        ],
      });

      const runtime = assertOk(await TestRuntime.create(definitions, { url: databaseUrl }));

      app = runtime.app;
      assert.equal((await app.send(SENDS_LATER, null)).kind, "SENT");

      const running = runtime.runUntilIdle({ maxItems: 50 });

      await bodyRuns.opened;

      const closing = runtime.close().then(() => "closed");

      assert.equal(await within(300, closing, "waits for the body"), "waits for the body");
      bodyGoesOn.open();

      assert.equal(await within(CLOSE_BOUND_MS, closing, "the close still waits"), "closed");
      assert.match(callOfBody, /the client was used after it was closed/u);
      assert.equal((await running).kind, "OK");
    });
  });
});
