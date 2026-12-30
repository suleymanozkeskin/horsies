// A call of the core whose wait ended while the JavaScript thread was busy: its function never starts. Needs the addon
// (PERENNIAL_NATIVE_ADDON_PATH) with the cargo feature `test-probes`.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { wrapBodyCallback, wrapNativeCallback } from "../../perennial/src/engine/bridge.ts";
import { envelopeValue } from "../../perennial/src/native/call/envelope.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { probeAddon } from "../support/callback_probe.ts";

requireDevAddon();

/** How long the core waits for the answer, and how long the thread is busy meanwhile. */
const WAIT_MS = 50;
const BUSY_MS = 600;

function holdTheThread(milliseconds: number): void {
  const until = performance.now() + milliseconds;

  while (performance.now() < until) {
    // The test holds the JavaScript thread on purpose.
  }
}

/** Calls a wrapped function through the core, holds this thread for `busyMs`, and gives the end of the call and
 * whether the function ran. */
async function callOf(busyMs: number, millis: number): Promise<{ readonly end: string; readonly ran: boolean }> {
  let ran = false;

  const ending = probeAddon().probeCallback(
    wrapNativeCallback<string, string>(() => {
      ran = true;

      return "answer";
    }),
    "ping",
    { kind: "within", millis },
  );

  holdTheThread(busyMs);

  const end = envelopeValue(await ending).kind;

  // The thread takes a queued call in this time.
  await new Promise((resolve) => setTimeout(resolve, 200));

  return { end, ran };
}

describe("a call of the core into the package", () => {
  test("does not start its function after the core ended the call", async () => {
    assert.deepEqual(await callOf(BUSY_MS, WAIT_MS), { end: "noAnswer", ran: false });
  });

  test("runs its function after a busy time of the thread that ends inside the wait", async () => {
    assert.deepEqual(await callOf(BUSY_MS, 30_000), { end: "answered", ran: true });
  });

  test("does not start a body that the core ended while it waited for its turn", async () => {
    const ran: string[] = [];

    const call = (name: string, millis: number, code: () => void) =>
      probeAddon().probeCallback(
        wrapBodyCallback<string, string>(() => {
          ran.push(name);
          code();

          return name;
        }),
        "ping",
        { kind: "within", millis },
      );

    const waiting: ReturnType<typeof call>[] = [];

    // The first body has the turn and holds the thread: the two calls that it makes come while it runs.
    const first = await call("first", 30_000, () => {
      waiting.push(call("ended", WAIT_MS, () => undefined), call("last", 30_000, () => undefined));
      holdTheThread(BUSY_MS);
    });

    assert.equal(envelopeValue(first).kind, "answered");
    assert.deepEqual((await Promise.all(waiting)).map((end) => envelopeValue(end).kind), ["noAnswer", "answered"]);
    assert.deepEqual(ran, ["first", "last"]);
  });
});
