// The facts that a live worker reports about itself: claimed attempts, tasks without a body, and its child processes.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import { DRAIN_LIMIT, NEIGHBOUR, PAST_TIMEOUT, QUICK, SHARED, SLOW, definitionsOf } from "./programs/worker_facts.ts";

const SNAPSHOT_BOUND = H.Duration.seconds(75);

async function workerFacts(app: H.Perennial): Promise<readonly H.WorkerFacts[]> {
  const health = await app.ops.health();

  // Before the first worker installed the schema there is no worker to name.
  if (health.kind === "NOT_READ" && health.reason.kind === "DEPLOY_ERROR" && health.reason.code === "DATABASE_SCHEMA_OBJECT_MISSING") {
    return [];
  }

  assert.ok(health.kind === "FOUND", JSON.stringify(health));

  return health.value.workers.filter((worker): worker is H.WorkerFacts => worker.kind === "WORKER_FACTS");
}

async function factsUntil(app: H.Perennial, met: (facts: H.WorkerFacts) => boolean, what: string): Promise<H.WorkerFacts> {
  return await harness.waitUntil(async () => (await workerFacts(app)).find(met), { bound: SNAPSHOT_BOUND, what });
}

async function untilTaskState(app: H.Perennial, run: H.TaskRunRef<{ seconds: number }, { seconds: number }, never>, code: string): Promise<void> {
  await harness.waitUntil(
    async () => {
      const found = await app.state(run);

      assert.ok(found.kind === "FOUND", JSON.stringify(found));

      return found.value.state.kind === "OPEN" && found.value.state.code === code ? true : undefined;
    },
    { bound: H.Duration.seconds(30), what: `the run ${code}` },
  );
}

async function sent<R>(app: H.Perennial, send: () => Promise<{ readonly kind: string; readonly run?: R }>): Promise<R> {
  const answer = await harness.whenRangeOpen(send);

  assert.ok(answer.kind === "SENT" && answer.run !== undefined, JSON.stringify(answer));

  return answer.run;
}

describe("the facts of a live worker", () => {
  test("adp_08_the_snapshot_counts_the_attempt_that_the_worker_claimed_and_did_not_begin", async () => {
    await harness.withScenario("adp08_claimed", async ({ url, workers }) => {
      await harness.openApp(definitionsOf("claimed"), url, async (app) => {
        workers.start("worker_facts_claimed:shared_async", { name: "w1" });
        await factsUntil(app, (facts) => facts.childProcessCount > 0, "the worker serving");
        // 55 s: under the 60 s timeout of the task, and above the about 30 s between two worker snapshots.
        await sent(app, () => app.send(SLOW, { seconds: 55 }));
        const waiting = await sent(app, () => app.send(SLOW, { seconds: 0.1 }));

        // The precondition: the second run is claimed and not begun, so it waits in the claim-ahead place.
        await untilTaskState(app, waiting, "CLAIMED");
        const facts = await factsUntil(app, (found) => found.attemptsRunning === 1, "the first run in a snapshot");

        // guarantee: O6
        assert.equal(facts.attemptsClaimed, 1, `claimed attempts of the snapshot: ${JSON.stringify(facts)}`);
      });
    });
  }, 180_000);

  test("adp_08_a_worker_without_the_body_of_a_task_reports_it_and_the_run_waits_for_a_worker_that_has_the_body", async () => {
    await harness.withScenario("adp08_without_body", async ({ url, workers }) => {
      await harness.openApp(definitionsOf("full"), url, async (app) => {
        // The first worker registers every task, then stops.
        const full = workers.start("worker_facts_full:shared_async", { name: "w1" });

        await factsUntil(app, (facts) => facts.childProcessCount > 0, "the first worker serving");
        assert.equal(await full.terminate(), 0, full.logTail());
        workers.start("worker_facts_without_quick:shared_async", { name: "w2" });
        const run = await sent(app, () => app.send(QUICK, { seconds: 0.1 }));
        const facts = await factsUntil(app, (found) => found.tasksWithoutBodyCount > 0, "the released task in a snapshot");

        // guarantee: O6
        assert.deepEqual([facts.tasksWithoutBody, facts.tasksWithoutBodyCount], [["wf_isolated_quick"], 1], `tasks without a body: ${JSON.stringify(facts)}`);
        const health = await app.ops.health();

        assert.ok(health.kind === "FOUND", JSON.stringify(health));
        const missing = health.value.checks.filter((check) => check.name === "TASK_BODY_MISSING");

        // guarantee: O6
        assert.deepEqual(missing.map((check) => check.status), ["FAILING"], JSON.stringify(health.value.checks));
        assert.ok(missing[0]?.detail.includes("wf_isolated_quick"), JSON.stringify(missing));
        const state = await app.state(run);

        // The run is released, not failed: it waits for a worker that has the body.
        assert.ok(state.kind === "FOUND" && state.value.state.kind === "OPEN", JSON.stringify(state));
        // A worker with the body joins, and the worker without it goes on: the run ends with its first attempt.
        workers.start("worker_facts_full:shared_async", { name: "w3" });
        const ended = await app.wait(run, { maxWait: H.Duration.seconds(60) });

        assert.equal(ended.kind, "COMPLETED", JSON.stringify(ended));
        const attempts = await app.attempts(run);

        assert.ok(attempts.kind === "FOUND" && attempts.value.length === 1, JSON.stringify(attempts));
      });
    });
  }, 240_000);

  test("adp_08_the_snapshot_shows_each_child_process_with_its_occupants", async () => {
    await harness.withScenario("adp08_children", async ({ url, workers }) => {
      await harness.openApp(definitionsOf("split"), url, async (app) => {
        workers.start("worker_facts_split:shared_async", { name: "w1" });
        await factsUntil(app, (facts) => facts.childProcessCount > 0, "the worker serving");
        await sent(app, () => app.send(SHARED, { seconds: 55 }));
        const facts = await factsUntil(app, (found) => found.attemptsRunning === 1, "the running task in a snapshot");
        const shared = facts.childProcesses.filter((child) => child.execution === "SHARED_ASYNC");
        const isolated = facts.childProcesses.filter((child) => child.execution === "ISOLATED");

        // guarantee: O6
        assert.deepEqual(shared.map((child) => child.occupants).sort(), [0, 1], `occupants of the serving shared children: ${JSON.stringify(facts.childProcesses)}`);
        // guarantee: O6
        assert.deepEqual(isolated.map((child) => child.occupants), [0], `occupants of the child processes: ${JSON.stringify(facts.childProcesses)}`);

        for (const child of facts.childProcesses) {
          // guarantee: O6
          assert.deepEqual([child.state, child.stuck, child.drain], ["SERVING", 0, { kind: "NO_DRAIN_CLOCK" }], JSON.stringify(child));
        }

        const fleet = await app.ops.webUi({ access: H.WebAccess.checkedBy(async () => H.ok("VIEW_AND_COMMAND")), allowCommands: false }).handle({
          method: "GET",
          path: "/metrics",
          headers: new Map<string, string>(),
          body: new Uint8Array(),
        });

        assert.equal(fleet.status, 200, new TextDecoder().decode(fleet.body).slice(0, 500));

        const inUse = new TextDecoder()
          .decode(fleet.body)
          .split("\n")
          .filter((line) => line.startsWith("perennial_fleet_seats_in_use{"))
          .sort();

        // The fleet gauge counts the seats from the occupants of the snapshots: one busy shared async seat.
        // guarantee: O6
        assert.deepEqual(
          inUse,
          [
            'perennial_fleet_seats_in_use{execution="ISOLATED"} 0',
            'perennial_fleet_seats_in_use{execution="SHARED_ASYNC"} 1',
            'perennial_fleet_seats_in_use{execution="SHARED_THREAD"} 0',
          ],
          `fleet seats in use: ${JSON.stringify(inUse)}`,
        );
      });
    });
  }, 180_000);

  test("adp_08_the_snapshot_shows_a_draining_child_with_its_stuck_run_and_its_drain_clock", async () => {
    await harness.withScenario("adp08_drain", async ({ url, workers }) => {
      await harness.openApp(definitionsOf("drain"), url, async (app) => {
        workers.start("worker_facts_drain:shared_thread", { name: "w1" });
        await factsUntil(app, (facts) => facts.childProcessCount > 0, "the worker serving");
        // Both sleeps pass the drain limit, so both runs are on the child for the whole drain.
        const seconds = harness.durationMs(DRAIN_LIMIT) / 1000 + 30;
        const held = await sent(app, () => app.send(NEIGHBOUR, { seconds }));

        await untilTaskState(app, held, "RUNNING");
        await sent(app, () => app.send(PAST_TIMEOUT, { seconds }));

        const facts = await factsUntil(
          app,
          (found) => found.childProcesses.some((child) => child.state === "DRAINING" && child.occupants === 2),
          "the draining child in a snapshot",
        );

        const draining = facts.childProcesses.filter((child) => child.state === "DRAINING");

        // guarantee: O6
        assert.deepEqual(draining.map((child) => child.execution), ["SHARED_THREAD"], JSON.stringify(facts.childProcesses));
        const child = draining[0] as H.ChildProcessFacts;

        // guarantee: O6
        assert.deepEqual([child.occupants, child.stuck], [2, 1], JSON.stringify(child));
        // guarantee: O6
        assert.ok(child.drain.kind === "RUNNING", `drain clock of the draining child: ${JSON.stringify(child)}`);
        const clock = child.drain.deadline.toDate().getTime() - child.drain.startedAt.toDate().getTime();

        // guarantee: O6
        assert.ok(Math.abs(clock - harness.durationMs(DRAIN_LIMIT)) < 1_000, JSON.stringify(child.drain));
      });
    });
  }, 240_000);
});
