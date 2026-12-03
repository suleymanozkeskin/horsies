// The end path of the run of an `ISOLATED` child: the same latch, work count and stop rule as a shared async run. The
// child asks the core for its latch (`bodyReturned`) before it writes anything: the core reports the latch to the
// worker (`isolated_end_path`), so the worker stops the deadline of the run there. A stop that came first means no
// walk; an operator cancel in the walk ends it at the next slice; the stored text is the text of the walk.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { createHorsies, type Horsies } from "../../../horsies/src/app.ts";
import { type ChildModeDeps, runChildMode } from "../../../horsies/src/child/host.ts";
import { OutageTolerance } from "../../../horsies/src/config/outage-tolerance.ts";
import type { ChildPost } from "../../../horsies/src/native/child/addon.ts";
import { DATABASE_URL, fakeEnvironment } from "../app/support.ts";
import { unusedSeatHost } from "../seats/support.ts";
import { ping } from "../worker/support.ts";
import { FakeChildNative, settled } from "./child-native.ts";
import { RUN_TASK_ID } from "./support.ts";

const CHILD_ARGUMENTS = ["--horsies-child", "3", "4242"] as const;

class Ended extends Error {}

function deps(native: FakeChildNative): ChildModeDeps {
  return {
    native,
    events: { onSignal: () => undefined, onUncaught: () => undefined, onRejection: () => undefined },
    timer: () => () => undefined,
    culprit: { kind: "none" },
    settlement: { returned: () => undefined, threw: () => undefined },
    hostname: "host-1",
    seats: unusedSeatHost(),
    writeLine: () => undefined,
    wait: async () => undefined,
    logRecords: async () => undefined,
    exit: () => {
      throw new Ended("the child ended");
    },
    reportDefect: () => undefined,
  };
}

function appReturning(value: number): Horsies {
  const environment = fakeEnvironment({ start: { argumentAfterScript: "--horsies-child", seatIsolate: false } });

  const created = createHorsies(
    {
      database: { databaseUrl: DATABASE_URL },
      databaseOutageTolerance: OutageTolerance.none(),
      idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
      tasks: [ping],
    },
    environment,
  );

  const app = created.ok ? created.value : assert.fail("the test app was refused");

  app.implement(ping, async (_input, { ok }) => ok(value));

  return app;
}

function runPost(runKey: bigint): ChildPost {
  return { kind: "runBody", runKey, taskName: "ping", inputJson: '{"n":1}', taskId: RUN_TASK_ID, attempt: 1, maxRetries: 0, facts: { kind: "notRecorded" } };
}

/** Serve an isolated child, post one run, and give the fake addon once the run settled. */
async function isolatedRun(prepare: (native: FakeChildNative) => void): Promise<FakeChildNative> {
  const native = new FakeChildNative();

  prepare(native);

  const running = runChildMode(appReturning(7), CHILD_ARGUMENTS, deps(native));

  await settled();
  // The core runs the start hooks before it posts a run: hook 0 gives the start facts.
  native.serves[0]?.hook(1n, { index: 0, facts: { kind: "isolated" } });
  await settled();
  native.serves[0]?.post(runPost(1n));
  await settled();
  native.endServe(0);
  await running.then(
    () => assert.fail("the process did not end"),
    (cause: unknown) => assert.ok(cause instanceof Ended),
  );

  return native;
}

describe("the end path of an isolated run", () => {
  test("the child asks for the latch before it writes a piece, and a deadline after the return keeps the result", async () => {
    const native = await isolatedRun(() => undefined);
    const latch = native.calls.indexOf("bodyReturned");
    const firstPiece = native.calls.indexOf("appendResultPiece");

    assert.ok(latch >= 0);
    assert.ok(firstPiece > latch, `the latch came at ${String(latch)}, the first piece at ${String(firstPiece)}`);
    // The core has no deadline for the run after the latch; the child reads none: the walk goes on to its end.
    assert.deepEqual(native.values, [[1n, "7"]]);
    assert.ok(native.works.length >= 1);
  });

  test("a latch that lost to a stop: no walk and no work call, and the run settles with no result text", async () => {
    const native = await isolatedRun((fake) => {
      fake.latch = { kind: "alreadyStopped", cause: "OPERATOR" };
    });

    assert.ok(native.calls.includes("bodyReturned"));
    assert.equal(native.calls.includes("appendResultPiece"), false);
    assert.equal(native.calls.includes("endPathWork"), false);
    assert.deepEqual(native.values, []);
  });

  test("an operator cancel in the end path ends the walk at its next slice: no result text is kept", async () => {
    const native = await isolatedRun((fake) => {
      fake.step = { kind: "stopped", cause: "OPERATOR" };
    });

    assert.equal(native.works.length, 1);
    assert.deepEqual(native.values, []);
  });

  test("the stored text is the text of the walk: the same text with a latch as without a slice", async () => {
    const native = await isolatedRun(() => undefined);
    const pieces = native.appended.map(([, piece]) => piece).join("");

    assert.equal(pieces, "7");
    assert.deepEqual(native.values, [[1n, pieces]]);
  });
});
