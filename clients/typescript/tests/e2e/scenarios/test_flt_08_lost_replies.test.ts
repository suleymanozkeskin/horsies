// Scenario FLT-08: lost replies of write calls on the test runtime.

import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";
import { describe, test } from "node:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import { Nudge, program, type Program } from "./programs/lost_replies.ts";

const IDLE_STEPS = 2000;
const DRIVE_ROUNDS = 6;
const CLOCK_ADVANCE = H.Duration.seconds(60);
const LIST_PAGE = 1000;
const ZERO_WAIT = H.Duration.microseconds(0);

async function withTestRuntime<T>(
  prog: Program,
  url: string,
  body: (rt: H.TestRuntime) => Promise<T>,
  options: { readonly giveUpAfter?: H.Duration } = {},
): Promise<T> {
  const previous = process.env["DATABASE_URL"];

  process.env["DATABASE_URL"] = url;

  let runtime: H.TestRuntime | undefined;

  try {
    const created = await H.TestRuntime.create(prog.definitions, { url, ...options });

    // guarantee: P8-11
    assert.equal(created.kind, "OK", JSON.stringify(created));

    if (created.kind !== "OK") {
      throw new Error(JSON.stringify(created));
    }

    runtime = created.value;

    return await body(runtime);
  } finally {
    if (runtime !== undefined) {
      await runtime.close();
    }

    if (previous === undefined) {
      delete process.env["DATABASE_URL"];
    } else {
      process.env["DATABASE_URL"] = previous;
    }
  }
}

async function driveUntilEnded(rt: H.TestRuntime, runs: readonly invariants.AnyWorkflowRunRef[]): Promise<void> {
  let openRuns: invariants.AnyWorkflowRunRef[] = [...runs];

  for (let round = 0; round < DRIVE_ROUNDS; round += 1) {
    const idle = await rt.runUntilIdle({ maxItems: IDLE_STEPS });

    // guarantee: S4
    assert.equal(idle.kind, "OK", JSON.stringify(idle));
    openRuns = [];

    for (const run of runs) {
      const waited = await invariants.waitWorkflow(rt.app, run, ZERO_WAIT);

      if (waited.kind === "STILL_OPEN") {
        openRuns.push(run);
      }
    }

    if (openRuns.length === 0) {
      return;
    }

    const advanced = await rt.clock.advance(CLOCK_ADVANCE);

    // guarantee: P8-8
    assert.equal(advanced.kind, "OK", JSON.stringify(advanced));
  }

  assert.fail(
    `runs not ended after ${String(DRIVE_ROUNDS)} rounds: ${JSON.stringify(openRuns.map((run) => run.id.toText()))}`,
  );
}

async function listedTaskRuns(app: H.Perennial): Promise<H.TaskRunId[]> {
  const found = await app.ops.listRuns(H.RunFilter.openTaskRuns(), { pageSize: LIST_PAGE });

  assert.equal(found.kind, "FOUND", JSON.stringify(found));

  if (found.kind !== "FOUND") {
    throw new Error(JSON.stringify(found));
  }

  const ids: H.TaskRunId[] = [];

  for (const row of found.value.items) {
    assert.equal(row.kind, "TASK", JSON.stringify(row));

    if (row.kind === "TASK") {
      ids.push(row.runId);
    }
  }

  return ids;
}

async function listedWorkflowRuns(app: H.Perennial): Promise<H.WorkflowRunId[]> {
  const ids = new Map<string, H.WorkflowRunId>();

  for (const filter of [H.RunFilter.openWorkflowRuns(), H.RunFilter.endedWorkflowRuns({ children: "INCLUDED" })]) {
    const found = await app.ops.listRuns(filter, { pageSize: LIST_PAGE });

    assert.equal(found.kind, "FOUND", JSON.stringify(found));

    if (found.kind !== "FOUND") {
      throw new Error(JSON.stringify(found));
    }

    for (const row of found.value.items) {
      assert.equal(row.kind, "WORKFLOW", JSON.stringify(row));

      if (row.kind === "WORKFLOW") {
        ids.set(row.runId.toText(), row.runId);
      }
    }
  }

  return [...ids.values()];
}

function assertUniqueIds(ids: readonly H.TaskRunId[]): void {
  for (let left = 0; left < ids.length; left += 1) {
    for (let right = left + 1; right < ids.length; right += 1) {
      const first = helpersH.must(ids[left], `missing id ${String(left)}`);
      const second = helpersH.must(ids[right], `missing id ${String(right)}`);

      assert.ok(!invariants.isSameId(first, second), `repeated run id ${first.toText()}`);
    }
  }
}

describe("FLT-08 lost replies", () => {
  test("flt_08_a_reply_lost_once_is_repaired_in_the_call_and_each_call_makes_one_run", { timeout: 120_000 }, async () => {
    const prog = program();

    await harness.withScenario("flt08_reply", async ({ url }) => {
      await withTestRuntime(prog, url, async (rt) => {
        const app = rt.app;
        const taskIds: H.TaskRunId[] = [];
        const workflowRuns: invariants.AnyWorkflowRunRef[] = [];

        const collector = await app.start(prog.collector, { label: "collector" });

        assert.equal(collector.kind, "STARTED", JSON.stringify(collector));

        if (collector.kind !== "STARTED") {
          throw new Error(JSON.stringify(collector));
        }

        workflowRuns.push(collector.run);

        // Each write call loses the reply of its first commit once; the call repairs it and answers the success.
        rt.loseNextReply("SEND");
        const sent = await app.send(prog.echo, { label: "send" });

        assert.equal(sent.kind, "SENT", JSON.stringify(sent));

        if (sent.kind !== "SENT") {
          throw new Error(JSON.stringify(sent));
        }

        taskIds.push(sent.run.id);

        rt.loseNextReply("SEND");
        const keyed = await app.sendKeyed(prog.echo, { label: "keyed" }, { key: H.Once.forever("flt08-send-keyed") });

        assert.equal(keyed.kind, "SENT", JSON.stringify(keyed));

        if (keyed.kind !== "SENT") {
          throw new Error(JSON.stringify(keyed));
        }

        taskIds.push(keyed.run.id);

        rt.loseNextReply("SEND_BATCH");
        const batch = await app.sendBatch(prog.echo, [{ input: { label: "b1" } }, { input: { label: "b2" } }]);

        assert.equal(batch.kind, "BATCH_SENT", JSON.stringify(batch));

        if (batch.kind !== "BATCH_SENT" || batch.answers.length !== 2) {
          throw new Error(JSON.stringify(batch));
        }

        taskIds.push(...batch.answers.map((answer) => answer.run.id));

        // A repaired start answers that this call started the run, not that a run of an earlier start exists.
        rt.loseNextReply("START");
        const quick = await app.start(prog.quick, { label: "quick" });

        // guarantee: D19p
        assert.equal(quick.kind, "STARTED", `a repaired start names an earlier start: ${JSON.stringify(quick)}`);

        if (quick.kind !== "STARTED") {
          throw new Error(JSON.stringify(quick));
        }

        workflowRuns.push(quick.run);

        rt.loseNextReply("START");
        const graph = await app.start(prog.oneNode, { label: "graph" });

        // guarantee: D19p
        assert.equal(graph.kind, "STARTED", `a repaired start of a graph names an earlier start: ${JSON.stringify(graph)}`);

        if (graph.kind !== "STARTED") {
          throw new Error(JSON.stringify(graph));
        }

        workflowRuns.push(graph.run);

        rt.loseNextReply("START");
        const startKey = H.Once.forever("flt08-start-keyed");
        const startedKeyed = await app.startKeyed(prog.quick, { label: "quick-keyed" }, { key: startKey });

        // guarantee: D19p
        assert.equal(startedKeyed.kind, "STARTED", `a repaired keyed start names an earlier start: ${JSON.stringify(startedKeyed)}`);

        if (startedKeyed.kind !== "STARTED") {
          throw new Error(JSON.stringify(startedKeyed));
        }


        // The same keyed start made later is another call: it names the run of the earlier one.
        // Every call of a name has an arm of its own, so a call that lost no reply leaves an arm, and the end of the
        // runtime reports it.
        rt.loseNextReply("START");
        const later = await app.startKeyed(prog.quick, { label: "quick-keyed" }, { key: startKey });

        assert.ok(
          later.kind === "ALREADY_STARTED" && invariants.isSameId(later.run.id, startedKeyed.run.id),
          JSON.stringify(later),
        );
        workflowRuns.push(startedKeyed.run);

        rt.loseNextReply("START_BATCH");

        const startedBatch = await app.startBatch(prog.quick, [
          { input: { label: "q1" } },
          { input: { label: "q2" } },
        ]);

        assert.equal(startedBatch.kind, "BATCH_STARTED", JSON.stringify(startedBatch));

        if (startedBatch.kind !== "BATCH_STARTED" || startedBatch.answers.length !== 2) {
          throw new Error(JSON.stringify(startedBatch));
        }

        // guarantee: D19p
        assert.deepEqual(
          startedBatch.answers.map((answer) => answer.kind),
          ["STARTED", "STARTED"],
          `a repaired batch names earlier starts: ${JSON.stringify(startedBatch)}`,
        );
        workflowRuns.push(...startedBatch.answers.map((answer) => answer.run));

        rt.loseNextReply("SIGNAL");
        const firstSignal = await app.signal(collector.run, Nudge, { note: "first" });

        assert.equal(firstSignal.kind, "SIGNALED", JSON.stringify(firstSignal));

        rt.loseNextReply("SIGNAL");
        const secondSignal = await app.signal(collector.run, Nudge, { note: "second" }, { dedupKey: "flt08-second" });

        assert.equal(secondSignal.kind, "SIGNALED", JSON.stringify(secondSignal));

        rt.loseNextReply("SIGNAL");
        const repeated = await app.signal(collector.run, Nudge, { note: "second" }, { dedupKey: "flt08-second" });

        assert.equal(repeated.kind, "SIGNALED", JSON.stringify(repeated));

        if (repeated.kind === "SIGNALED") {
          assert.equal(repeated.sent.delivery, "DUPLICATE", JSON.stringify(repeated));
        }

        // One run per call: the runs that the answers name are exactly the runs that exist.
        assertUniqueIds(taskIds);
        assert.equal(taskIds.length, 4, JSON.stringify(taskIds.map((id) => id.toText())));
        assert.ok(
          helpersH.sameIdSet(await listedTaskRuns(app), taskIds),
          "a call made a run that its answer does not name, or none",
        );
        assert.ok(
          helpersH.sameIdSet(await listedWorkflowRuns(app), workflowRuns.map((run) => run.id)),
          "a start made another run than its answer names",
        );

        await driveUntilEnded(rt, workflowRuns);

        // outcome_everywhere, effects_once, bodies_bounded, signals_once, no_stuck_run.
        for (const run of workflowRuns) {
          const waited = await invariants.waitWorkflow(app, run, ZERO_WAIT);

          await invariants.checkWorkflowEnd(app, run, "COMPLETED", waited);
          const startedEvents = invariants.eventsOf(await invariants.history(app, run), "WORKFLOW_RUN_STARTED_EVENT");

          assert.equal(startedEvents.length, 1, `${run.id.toText()}: ${String(startedEvents.length)} start events`);
        }

        assert.deepEqual(
          await invariants.waitWorkflow(app, collector.run, ZERO_WAIT),
          { kind: "COMPLETED", value: { label: "collector" } },
        );
        assert.deepEqual(
          await invariants.waitWorkflow(app, graph.run, ZERO_WAIT),
          { kind: "COMPLETED", value: { label: "graph" } },
        );
        const labels = ["send", "keyed", "b1", "b2", "graph"];

        await invariants.checkEffectsOnce(url, { echo: new Set(labels) });
        await helpersH.checkBodyStarts(url, labels.map((label) => ({ body: "echo", key: label, count: 1 })));
        const events = await invariants.history(app, collector.run);
        const accepted = invariants.eventsOf(events, "SIGNAL_ACCEPTED_EVENT");

        assert.equal(accepted.length, 2, `the duplicate or a repaired signal was accepted twice: ${JSON.stringify(accepted)}`);
        assert.equal(invariants.eventsOf(events, "SIGNAL_CONSUMED_EVENT").length, 2);
        await invariants.checkNoStuckRun(app);
      });
    });
  });

  test("flt_08_a_lost_reply_after_the_commit_gives_the_maybe_outcome_and_the_repair_keeps_the_run", { timeout: 120_000 }, async () => {
    const prog = program();

    await harness.withScenario("flt08_maybe", async ({ url }) => {
      await withTestRuntime(prog, url, async (rt) => {
        const app = rt.app;
        const point = "AFTER_SEND_COMMIT" as const;

        // An unkeyed send: only `repeat` repairs it, and a second repair answers the same run.
        rt.crashAt(point);
        const lostSend = await app.send(prog.echo, { label: "m-send" });

        assert.equal(lostSend.kind, "MAYBE_SENT", JSON.stringify(lostSend));

        if (lostSend.kind !== "MAYBE_SENT") {
          throw new Error(JSON.stringify(lostSend));
        }

        assert.equal(lostSend.reason.kind, "LOST_REPLY", JSON.stringify(lostSend));
        assert.equal(lostSend.reason.retry, "ONLY_AS_REPEAT", JSON.stringify(lostSend));
        const repaired = await app.repeat(lostSend);

        assert.equal(repaired.kind, "SENT", JSON.stringify(repaired));

        if (repaired.kind !== "SENT") {
          throw new Error(JSON.stringify(repaired));
        }

        assert.ok(invariants.isSameId(repaired.run.id, lostSend.run.id), JSON.stringify(repaired));
        const again = await app.repeat(lostSend);

        assert.equal(again.kind, "SENT", JSON.stringify(again));

        if (again.kind !== "SENT") {
          throw new Error(JSON.stringify(again));
        }

        assert.ok(invariants.isSameId(again.run.id, lostSend.run.id), JSON.stringify(again));

        // A keyed send: the same call again repairs it, and so does `repeat`.
        rt.crashAt(point);
        const key = H.Once.forever("flt08-m-keyed");
        const lostKeyed = await app.sendKeyed(prog.echo, { label: "m-keyed" }, { key });

        assert.equal(lostKeyed.kind, "MAYBE_KEYED_SENT", JSON.stringify(lostKeyed));

        if (lostKeyed.kind !== "MAYBE_KEYED_SENT") {
          throw new Error(JSON.stringify(lostKeyed));
        }

        assert.equal(lostKeyed.reason.kind, "LOST_REPLY", JSON.stringify(lostKeyed));
        assert.equal(lostKeyed.reason.retry, "SAME_CALL_AGAIN", JSON.stringify(lostKeyed));
        const keyedAgain = await app.sendKeyed(prog.echo, { label: "m-keyed" }, { key });

        // A reply lost before the commit made no run, one lost after it did.
        if (keyedAgain.kind !== "SENT" && keyedAgain.kind !== "ALREADY_SENT") {
          throw new Error(JSON.stringify(keyedAgain));
        }

        assert.ok(invariants.isSameId(keyedAgain.run.id, lostKeyed.run.id), JSON.stringify(keyedAgain));

        const repeatedKeyed = await app.repeat(lostKeyed);

        if (repeatedKeyed.kind !== "SENT" && repeatedKeyed.kind !== "ALREADY_SENT") {
          throw new Error(JSON.stringify(repeatedKeyed));
        }

        assert.ok(invariants.isSameId(repeatedKeyed.run.id, lostKeyed.run.id), JSON.stringify(repeatedKeyed));

        // An unkeyed start of a durable function and of a graph: `repeat`, twice.
        rt.crashAt(point);
        const lostStart = await app.start(prog.quick, { label: "m-quick" });

        assert.equal(lostStart.kind, "MAYBE_STARTED", JSON.stringify(lostStart));

        if (lostStart.kind !== "MAYBE_STARTED") {
          throw new Error(JSON.stringify(lostStart));
        }

        assert.equal(lostStart.reason.kind, "LOST_REPLY", JSON.stringify(lostStart));
        const started = await app.repeat(lostStart);

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          throw new Error(JSON.stringify(started));
        }

        assert.ok(invariants.isSameId(started.run.id, lostStart.run.id), JSON.stringify(started));
        const startedAgain = await app.repeat(lostStart);

        assert.equal(startedAgain.kind, "STARTED", JSON.stringify(startedAgain));

        if (startedAgain.kind !== "STARTED") {
          throw new Error(JSON.stringify(startedAgain));
        }

        assert.ok(invariants.isSameId(startedAgain.run.id, lostStart.run.id), JSON.stringify(startedAgain));

        rt.crashAt(point);
        const lostGraph = await app.start(prog.oneNode, { label: "m-graph" });

        assert.equal(lostGraph.kind, "MAYBE_STARTED", JSON.stringify(lostGraph));

        if (lostGraph.kind !== "MAYBE_STARTED") {
          throw new Error(JSON.stringify(lostGraph));
        }

        const graphStarted = await app.repeat(lostGraph);

        assert.equal(graphStarted.kind, "STARTED", JSON.stringify(graphStarted));

        if (graphStarted.kind !== "STARTED") {
          throw new Error(JSON.stringify(graphStarted));
        }

        assert.ok(invariants.isSameId(graphStarted.run.id, lostGraph.run.id), JSON.stringify(graphStarted));
        const graphAgain = await app.repeat(lostGraph);

        assert.equal(graphAgain.kind, "STARTED", JSON.stringify(graphAgain));

        if (graphAgain.kind !== "STARTED") {
          throw new Error(JSON.stringify(graphAgain));
        }

        assert.ok(invariants.isSameId(graphAgain.run.id, lostGraph.run.id), JSON.stringify(graphAgain));

        // A keyed start: the same call again, and `repeat`.
        rt.crashAt(point);
        const startKey = H.Once.forever("flt08-m-start-keyed");
        const lostKeyedStart = await app.startKeyed(prog.quick, { label: "m-quick-keyed" }, { key: startKey });

        assert.equal(lostKeyedStart.kind, "MAYBE_KEYED_STARTED", JSON.stringify(lostKeyedStart));

        if (lostKeyedStart.kind !== "MAYBE_KEYED_STARTED") {
          throw new Error(JSON.stringify(lostKeyedStart));
        }

        const keyedStartAgain = await app.startKeyed(prog.quick, { label: "m-quick-keyed" }, { key: startKey });

        // A reply lost before the commit made no run, one lost after it did.
        if (keyedStartAgain.kind !== "STARTED" && keyedStartAgain.kind !== "ALREADY_STARTED") {
          throw new Error(JSON.stringify(keyedStartAgain));
        }

        assert.ok(invariants.isSameId(keyedStartAgain.run.id, lostKeyedStart.run.id), JSON.stringify(keyedStartAgain));

        const repeatedKeyedStart = await app.repeat(lostKeyedStart);

        if (repeatedKeyedStart.kind !== "STARTED" && repeatedKeyedStart.kind !== "ALREADY_STARTED") {
          throw new Error(JSON.stringify(repeatedKeyedStart));
        }

        assert.ok(
          invariants.isSameId(repeatedKeyedStart.run.id, lostKeyedStart.run.id),
          JSON.stringify(repeatedKeyedStart),
        );

        // No call made a second run: the existing runs are exactly the runs of the Maybe outcomes.
        const workflowRuns: invariants.AnyWorkflowRunRef[] = [lostStart.run, lostGraph.run, lostKeyedStart.run];

        assert.ok(
          helpersH.sameIdSet(await listedTaskRuns(app), [lostSend.run.id, lostKeyed.run.id]),
          JSON.stringify((await listedTaskRuns(app)).map((id) => id.toText())),
        );
        assert.ok(
          helpersH.sameIdSet(await listedWorkflowRuns(app), workflowRuns.map((run) => run.id)),
          JSON.stringify((await listedWorkflowRuns(app)).map((id) => id.toText())),
        );

        await driveUntilEnded(rt, workflowRuns);

        for (const run of workflowRuns) {
          const waited = await invariants.waitWorkflow(app, run, ZERO_WAIT);

          await invariants.checkWorkflowEnd(app, run, "COMPLETED", waited);
          const startedEvents = invariants.eventsOf(await invariants.history(app, run), "WORKFLOW_RUN_STARTED_EVENT");

          assert.equal(startedEvents.length, 1, `${run.id.toText()}: ${String(startedEvents.length)} start events`);
        }

        const labels = ["m-send", "m-keyed", "m-graph"];

        await invariants.checkEffectsOnce(url, { echo: new Set(labels) });
        await helpersH.checkBodyStarts(url, labels.map((label) => ({ body: "echo", key: label, count: 1 })));
        await invariants.checkNoStuckRun(app);
      });
    });
  });

  // The app is created with the client setting `giveUpAfter` of 2 s: the Maybe outcome comes when that bound passes,
  // not at the 5 s default of the client.
  test("flt_08_repro_a_reply_lost_until_give_up_gives_the_maybe_outcome", { timeout: 120_000 }, async () => {
    const prog = program();

    await harness.withScenario("flt08_give_up", async ({ url }) => {
      await withTestRuntime(
        prog,
        url,
        async (rt) => {
          rt.loseReplyUntilGiveUp("SEND");

          const began = performance.now();

          const lost = await rt.app.send(prog.echo, { label: "until-give-up" });

          const elapsedMs = performance.now() - began;

          assert.equal(lost.kind, "MAYBE_SENT", JSON.stringify(lost));
          assert.equal(lost.reason?.kind, "LOST_REPLY", JSON.stringify(lost));
          assert.ok(
            elapsedMs < 3_000,
            `send honored giveUpAfter=2s only after ${String(Math.round(elapsedMs))} ms`,
          );
        },
        { giveUpAfter: H.Duration.seconds(2) },
      );
    });
  });

  test("flt_08_repro_the_stored_text_of_a_send_reads_back_and_repeats_with_the_same_run", { timeout: 120_000 }, async () => {
    const prog = program();

    await harness.withScenario("flt08_parse_send", async ({ url }) => {
      await withTestRuntime(prog, url, async (rt) => {
        rt.crashAt("AFTER_SEND_COMMIT");
        const lost = await rt.app.send(prog.echo, { label: "parse-send" });

        assert.equal(lost.kind, "MAYBE_SENT", JSON.stringify(lost));

        if (lost.kind !== "MAYBE_SENT") {
          throw new Error(JSON.stringify(lost));
        }

        const parsed = prog.echo.parseLostSend(lost.toText());

        assert.equal(parsed.kind, "OK", JSON.stringify(parsed));

        if (parsed.kind !== "OK") {
          throw new Error(JSON.stringify(parsed));
        }

        const repeated = await rt.app.repeat(parsed.value);

        assert.equal(repeated.kind, "SENT", JSON.stringify(repeated));

        if (repeated.kind === "SENT") {
          assert.ok(invariants.isSameId(repeated.run.id, lost.run.id), JSON.stringify(repeated));
        }
      });
    });
  });

  test("flt_08_repro_the_stored_text_of_a_start_durable_reads_back_and_repeats_with_the_same_run", { timeout: 120_000 }, async () => {
    const prog = program();

    await harness.withScenario("flt08_parse_durable", async ({ url }) => {
      await withTestRuntime(prog, url, async (rt) => {
        rt.crashAt("AFTER_SEND_COMMIT");
        const lost = await rt.app.start(prog.quick, { label: "parse-durable" });

        assert.equal(lost.kind, "MAYBE_STARTED", JSON.stringify(lost));

        if (lost.kind !== "MAYBE_STARTED") {
          throw new Error(JSON.stringify(lost));
        }

        const parsed = prog.quick.parseLostStart(lost.toText());

        assert.equal(parsed.kind, "OK", JSON.stringify(parsed));

        if (parsed.kind !== "OK") {
          throw new Error(JSON.stringify(parsed));
        }

        const repeated = await rt.app.repeat(parsed.value);

        assert.equal(repeated.kind, "STARTED", JSON.stringify(repeated));

        if (repeated.kind === "STARTED") {
          assert.ok(invariants.isSameId(repeated.run.id, lost.run.id), JSON.stringify(repeated));
        }
      });
    });
  });

  test("flt_08_repro_the_stored_text_of_a_start_graph_reads_back_and_repeats_with_the_same_run", { timeout: 120_000 }, async () => {
    const prog = program();

    await harness.withScenario("flt08_parse_graph", async ({ url }) => {
      await withTestRuntime(prog, url, async (rt) => {
        rt.crashAt("AFTER_SEND_COMMIT");
        const lost = await rt.app.start(prog.oneNode, { label: "parse-graph" });

        assert.equal(lost.kind, "MAYBE_STARTED", JSON.stringify(lost));

        if (lost.kind !== "MAYBE_STARTED") {
          throw new Error(JSON.stringify(lost));
        }

        const parsed = prog.oneNode.parseLostStart(lost.toText());

        assert.equal(parsed.kind, "OK", JSON.stringify(parsed));

        if (parsed.kind !== "OK") {
          throw new Error(JSON.stringify(parsed));
        }

        const repeated = await rt.app.repeat(parsed.value);

        assert.equal(repeated.kind, "STARTED", JSON.stringify(repeated));

        if (repeated.kind === "STARTED") {
          assert.ok(invariants.isSameId(repeated.run.id, lost.run.id), JSON.stringify(repeated));
        }
      });
    });
  });
});
