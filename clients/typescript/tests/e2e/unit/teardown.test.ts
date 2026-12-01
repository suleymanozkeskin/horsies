// The end of a test of the end-to-end suite (`support/teardown.ts`) and the group kill of its processes
// (`support/process.ts`): every end step runs after a step that throws, a body failure stays the failure of the test,
// and a `node --test` process whose test failed while its end threw still exits by itself. No database.

import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { describe, test } from "node:test";
import { fileURLToPath } from "node:url";

import { killGroupOf } from "../support/process.ts";
import { runTeardown, runThenEnd, settle, type TeardownStep } from "../support/teardown.ts";

/** The longest wait for the fixture process to exit: it holds no wait of its own. */
const FIXTURE_EXIT_BOUND_MS = 30_000;

/** How long the event loop is held so that an ended child is not reaped yet. */
const UNREAPED_HOLD_MS = 500;

const FIXTURE: string = fileURLToPath(new URL("teardown-exit-fixture.ts", import.meta.url));

/** A step named `subject` that appends `subject` to `ran`, then returns or throws as `outcome` says. */
function step(subject: string, ran: string[], outcome: "returns" | "throws"): TeardownStep {
  return {
    subject,
    run: async () => {
      ran.push(subject);

      switch (outcome) {
        case "returns":
          return;
        case "throws":
          throw new Error(`${subject} failed`);
      }
    },
  };
}

describe("the end of a test", () => {
  test("a teardown whose steps all return runs each in order and gives no failure", async () => {
    const ran: string[] = [];

    assert.deepEqual(await runTeardown([step("stop", ran, "returns"), step("close", ran, "returns")]), []);
    assert.deepEqual(ran, ["stop", "close"]);
  });

  test("a step that throws does not stop the steps after it; each failure names its step", async () => {
    const ran: string[] = [];
    const failures = await runTeardown([step("stop", ran, "throws"), step("close", ran, "returns"), step("drop", ran, "throws")]);

    assert.deepEqual(ran, ["stop", "close", "drop"]);
    assert.deepEqual(
      failures.map((failure) => failure.subject),
      ["stop", "drop"],
    );
  });

  test("settle gives returned for a call that returns and threw with the cause for one that throws", async () => {
    const cause = new Error("thrown");

    assert.deepEqual(await settle(Promise.resolve()), { kind: "returned" });
    assert.deepEqual(await settle(Promise.reject(cause)), { kind: "threw", cause });
  });

  test("a body that returns with an end that returns passes", async () => {
    await runThenEnd("passes", async () => undefined, async () => []);
  });

  test("a body that returns with an end step that threw fails with the step", async () => {
    await assert.rejects(
      runThenEnd("end fails", async () => undefined, async () => runTeardown([step("drop", [], "throws")])),
      /end fails: the end of the test failed:\ndrop: Error: drop failed/,
    );
  });

  test("a body that throws stays the failure of the test, also when the end threw", async () => {
    const cause = new Error("the body failed");
    const ran: string[] = [];

    await assert.rejects(
      runThenEnd(
        "body fails",
        async () => {
          throw cause;
        },
        async () => runTeardown([step("stop", ran, "throws"), step("close", ran, "returns")]),
      ),
      (thrown) => thrown === cause,
    );
    assert.deepEqual(ran, ["stop", "close"]);
  });

  test("a node --test process whose test failed while an end step threw exits by itself", () => {
    // A `node --test` parent gives its file processes `NODE_TEST_CONTEXT`; the fixture runs as a test run of its own.
    const { NODE_TEST_CONTEXT: _parentContext, ...env } = process.env;

    const ran = spawnSync("node", ["--test", "--test-reporter=tap", FIXTURE], {
      encoding: "utf8",
      env,
      timeout: FIXTURE_EXIT_BOUND_MS,
      killSignal: "SIGKILL",
    });

    assert.equal(ran.error, undefined, `the fixture did not run: ${String(ran.error)}`);
    assert.equal(ran.signal, null, `the fixture did not exit within ${String(FIXTURE_EXIT_BOUND_MS)} ms: an end step left its socket open`);
    assert.equal(ran.status, 1, `the fixture's test fails with its body's failure:\n${ran.stdout}`);
    assert.match(ran.stdout, /the body fails/);
  });
});

describe("the group kill of a test process", () => {
  test("a live group gets the signal", async () => {
    const child = spawn("sleep", ["30"], { detached: true, stdio: "ignore" });
    const pid = child.pid;

    assert.ok(pid !== undefined, "sleep did not start");

    const exited = new Promise((resolve) => child.once("exit", resolve));

    assert.deepEqual(killGroupOf(pid), { kind: "sent" });
    await exited;
  });

  test("a group whose only member ended and is not reaped: macOS refuses the signal, Linux sends it", () => {
    const child = spawn("true", [], { detached: true, stdio: "ignore" });
    const pid = child.pid;

    assert.ok(pid !== undefined, "true did not start");
    // The event loop does not run while this thread waits: the ended child stays unreaped.
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, UNREAPED_HOLD_MS);

    assert.deepEqual(killGroupOf(pid), process.platform === "darwin" ? { kind: "onlyEndedMembers" } : { kind: "sent" });
  });

  test("a group with no process gets nothing", async () => {
    const child = spawn("true", [], { detached: true, stdio: "ignore" });
    const pid = child.pid;

    assert.ok(pid !== undefined, "true did not start");
    // The exit event comes after the reap: no process has the group id then.
    await new Promise((resolve) => child.once("exit", resolve));

    assert.deepEqual(killGroupOf(pid), { kind: "groupEnded" });
  });
});
