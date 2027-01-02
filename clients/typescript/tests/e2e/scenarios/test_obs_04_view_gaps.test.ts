// Scenario OBS-04: the web UI run views over HTTP on live workers: the segment fill warning, the run key, the
// wake-up turns and mismatch diff, and the wait line of a parent and of a quarantined run that holds a limit place.

import assert from "node:assert/strict";
import { test } from "bun:test";
import { Client } from "pg";

import * as H from "../../../perennial/src/index.ts";
import { workflowRunIdToUuid } from "../../../perennial/src/engine/ids.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import {
  BUILD_VARIABLE,
  FIRST_BUILD,
  REORDERED_BUILD,
  Decision,
  program as claimProgram,
} from "./programs/claim_flow.ts";
import * as obs from "./programs/web_ui.ts";

const WEB_UI_LOCATOR = "web_ui:shared_async";
const ONE_SEAT_LOCATOR = "web_ui_one_seat:shared_async";
const CLAIM_LOCATOR = "claim_flow:shared_async";

type JsonObject = Record<string, unknown>;

type WebUi = ReturnType<H.Perennial["ops"]["webUi"]>;

function jsonObject(value: unknown, subject: string): JsonObject {
  assert.ok(
    typeof value === "object" && value !== null && !Array.isArray(value),
    `${subject}: expected a JSON object, got ${JSON.stringify(value)}`,
  );

  return value as JsonObject;
}

function jsonList(value: unknown, subject: string): readonly unknown[] {
  assert.ok(Array.isArray(value), `${subject}: expected a JSON array, got ${JSON.stringify(value)}`);

  return value as readonly unknown[];
}

async function getJson(web: WebUi, path: string): Promise<JsonObject> {
  const response = await web.handle({
    method: "GET",
    path,
    headers: new Map<string, string>(),
    body: new Uint8Array(),
  });

  assert.equal(
    response.status,
    200,
    `${path}: status ${String(response.status)} ${new TextDecoder().decode(response.body).slice(0, 500)}`,
  );
  const contentType = [...response.headers.entries()].find(([name]) => name.toLowerCase() === "content-type")?.[1] ?? "";

  assert.ok(contentType.startsWith("application/json"), `${path}: content-type ${contentType}`);

  return jsonObject(JSON.parse(new TextDecoder().decode(response.body)), path);
}

async function workerIdOf(url: string, pid: number): Promise<number> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    const found = await client.query("SELECT worker_id FROM perennial.perennial_workers WHERE pid = $1", [pid]);

    assert.equal(found.rows.length, 1, `worker of pid ${String(pid)}: ${JSON.stringify(found.rows)}`);

    return Number((found.rows[0] as { readonly worker_id: unknown }).worker_id);
  } finally {
    await client.end();
  }
}

function stepBoundPlus(seconds: number): H.Duration {
  return H.Duration.milliseconds(harness.durationMs(harness.STEP_BOUND) + seconds * 1_000);
}

test("obs_04_durable_detail_warns_near_the_segment_fill_level", async () => {
  await harness.withScenario("obs04_segment_fill", async ({ url, workers }) => {
    const prog = obs.program();
    const worker = workers.start(WEB_UI_LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      const started = await harness.whenRangeOpen(() => app.start(prog.segment, { label: "segment" }));

      assert.equal(started.kind, "STARTED", JSON.stringify(started));

      if (started.kind !== "STARTED") {
        throw new Error(JSON.stringify(started));
      }

      const end = await helpers.waitForEnd(app, started.run, { bound: stepBoundPlus(0) });

      assert.equal(end.kind, "COMPLETED", JSON.stringify(end));

      const detail = await getJson(
        app.ops.webUi({ access: H.WebAccess.checkedBy(async () => H.ok("VIEW_AND_COMMAND")), allowCommands: false }),
        `/api/workflows/${workflowRunIdToUuid(started.run.id)}`,
      );

      const run = jsonObject(detail["run"], "run");
      const warningRaw = run["segment_fill_warning"];

      assert.ok(
        typeof warningRaw === "object" && warningRaw !== null && !Array.isArray(warningRaw),
        `the durable run view carries no segment fill warning: ${JSON.stringify(detail)}`,
      );
      const warning = jsonObject(warningRaw, "segment fill warning");

      // guarantee: D52p
      assert.ok(
        warning["segment"] === 1 && warning["steps_used"] === 4 && warning["step_limit"] === 4,
        JSON.stringify(warning),
      );
    });
  });
}, 240_000);

test("obs_04_durable_detail_warns_at_the_fill_level_and_not_below_it", async () => {
  await harness.withScenario("obs04_fill_level", async ({ url, workers }) => {
    const prog = obs.program();
    const worker = workers.start(WEB_UI_LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      const warnings: unknown[] = [];

      for (const [label, definition] of [["below", prog.segmentBelow], ["at", prog.segmentAt]] as const) {
        const run = await helpersH.startWorkflow(app, definition, { label });
        const end = await helpers.waitForEnd(app, run, { bound: stepBoundPlus(0) });

        assert.equal(end.kind, "COMPLETED", JSON.stringify(end));
        const detail = await getJson(app.ops.webUi({ access: H.WebAccess.checkedBy(async () => H.ok("VIEW_AND_COMMAND")), allowCommands: false }), `/api/workflows/${workflowRunIdToUuid(run.id)}`);

        warnings.push(jsonObject(detail["run"], "run")["segment_fill_warning"] ?? undefined);
      }

      // guarantee: D52p
      assert.equal(warnings[0], undefined, `segment fill warning at the level: ${JSON.stringify(warnings)}`);
      const warning = jsonObject(warnings[1], "segment fill warning");

      // guarantee: D52p
      assert.deepEqual([warning["segment"], warning["steps_used"], warning["step_limit"]], [1, 4, 5], `segment fill warning at the level: ${JSON.stringify(warning)}`);
    });
  });
}, 240_000);

/** The time in milliseconds from which a worker may claim the wake-up. */
function dueMs(wakeUp: JsonObject): number {
  const text = wakeUp["due_at"];

  assert.ok(typeof text === "string", JSON.stringify(wakeUp));

  return Date.parse(text);
}

test("obs_04_durable_view_names_the_wake_up_state", async () => {
  await harness.withScenario("obs04_wake_up_state", async ({ url, workers }) => {
    const prog = obs.program();
    const worker = workers.start(ONE_SEAT_LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      const web = app.ops.webUi({ access: H.WebAccess.checkedBy(async () => H.ok("VIEW_AND_COMMAND")), allowCommands: false });

      const wakeUpOf = async (run: { readonly id: H.WorkflowRunId }): Promise<JsonObject | undefined> => {
        const detail = await getJson(web, `/api/workflows/${workflowRunIdToUuid(run.id)}`);
        const raw = jsonObject(detail["run"], "run")["wake_up"];

        return raw === null || raw === undefined ? undefined : jsonObject(raw, "wake-up");
      };

      const sleeper = await helpersH.startWorkflow(app, prog.sleeper, { label: "c" });

      await harness.waitUntil(
        async () => {
          const wakeUp = await wakeUpOf(sleeper);
          const halfTheSleep = Date.now() + harness.durationMs(obs.SLEEPER_SLEEP) / 2;

          return wakeUp?.["queue_state"] === "WAITING" && dueMs(wakeUp) > halfTheSleep ? true : undefined;
        },
        { bound: harness.STEP_BOUND, what: "the sleeper waiting for its due time" },
      );
      const held = await helpersH.startWorkflow(app, prog.held, { label: "a" });

      await harness.waitUntil(
        async () => ((await ledger.bodyStarts(url, "obs04_held")).length > 0 ? true : undefined),
        { bound: harness.STEP_BOUND, what: "the held run inside its inline step" },
      );
      const queued = await helpersH.startWorkflow(app, prog.child, { label: "b" });
      const running = await wakeUpOf(held);

      // guarantee: E05p
      assert.equal(running?.["queue_state"], "CLAIMED", `wake-up of the held run: ${JSON.stringify(running)}`);
      // guarantee: E05p
      assert.equal(running?.["worker_id"], await workerIdOf(url, worker.pid), `wake-up of the held run: ${JSON.stringify(running)}`);
      const waiting = await wakeUpOf(queued);

      // guarantee: E05p
      assert.equal(waiting?.["queue_state"], "WAITING", JSON.stringify(waiting));
      // The queued run is due: it waits for the seat only.
      // guarantee: E05p
      assert.ok(waiting !== undefined && dueMs(waiting) <= Date.now(), `due time of the queued run: ${JSON.stringify(waiting)}`);
      const parked = await wakeUpOf(sleeper);

      // The sleeping run waits as well, and its due time is the end of its sleep.
      // guarantee: E05p
      assert.equal(parked?.["queue_state"], "WAITING", JSON.stringify(parked));
      const dueText = parked?.["due_at"];

      assert.ok(typeof dueText === "string", JSON.stringify(parked));
      const client = new Client({ connectionString: url });

      await client.connect();

      try {
        // The database compares the two times, so the check keeps the microseconds that a `Date` drops.
        const row = await client.query<{ readonly same: boolean }>(
          "SELECT due_at = $2::timestamptz AS same FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1 AND step_seq = 1",
          [workflowRunIdToUuid(sleeper.id), dueText],
        );

        // guarantee: E05p
        assert.deepEqual(row.rows, [{ same: true }], `due time of the sleeping run: ${dueText}`);
      } finally {
        await client.end();
      }

      await ledger.openGate(url, obs.HELD_GATE);

      for (const run of [held, queued]) {
        const end = await helpers.waitForEnd(app, run, { bound: stepBoundPlus(0) });

        assert.equal(end.kind, "COMPLETED", JSON.stringify(end));
      }

      const cancelled = await app.cancel(sleeper, { runningSteps: "STOP_RUNNING_STEPS", reason: "obs04 end" });

      assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
      await helpers.waitForEnd(app, sleeper, { bound: stepBoundPlus(0) });
      await invariants.checkNoStuckRun(app);
    });
  });
}, 240_000);

test("obs_04_workflow_detail_shows_the_run_key", async () => {
  await harness.withScenario("obs04_run_key", async ({ url, workers }) => {
    const prog = obs.program();
    const worker = workers.start(WEB_UI_LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      const web = app.ops.webUi({ access: H.WebAccess.checkedBy(async () => H.ok("VIEW_AND_COMMAND")), allowCommands: false });
      const key = H.Once("obs04-run-key", { keep: H.Duration.hours(1) });

      const started = await harness.whenRangeOpen(() =>
        app.startKeyed(prog.child, { label: "keyed" }, { key })
      );

      assert.equal(started.kind, "STARTED", JSON.stringify(started));

      if (started.kind !== "STARTED") {
        throw new Error(JSON.stringify(started));
      }

      const end = await helpers.waitForEnd(app, started.run, { bound: stepBoundPlus(0) });

      assert.equal(end.kind, "COMPLETED", JSON.stringify(end));
      const detail = await getJson(web, `/api/workflows/${workflowRunIdToUuid(started.run.id)}`);
      const run = jsonObject(detail["run"], "run");

      // guarantee: E02p
      assert.ok(
        run["idempotency_key"] === "obs04-run-key" && run["idempotency_key_erased"] === false,
        JSON.stringify(run),
      );

      const graphKey = H.Once("obs04-graph-key", { keep: H.Duration.hours(1) });

      const graphStarted = await harness.whenRangeOpen(() =>
        app.startKeyed(prog.graph, { label: "keyed-graph" }, { key: graphKey })
      );

      assert.equal(graphStarted.kind, "STARTED", JSON.stringify(graphStarted));

      if (graphStarted.kind !== "STARTED") {
        throw new Error(JSON.stringify(graphStarted));
      }

      const graphId = workflowRunIdToUuid(graphStarted.run.id);

      const graphWaiting = async (): Promise<true | undefined> => {
        const detailNow = await getJson(web, `/api/workflows/${graphId}`);
        const steps = jsonList(detailNow["steps"], "steps");

        return steps.some(
          (step) => typeof step === "object" && step !== null && (step as JsonObject)["node_id"] === "approval",
        )
          ? true
          : undefined;
      };

      await harness.waitUntil(graphWaiting, {
        bound: harness.STEP_BOUND,
        what: "the keyed graph run waiting at approval",
      });
      const active = await getJson(web, `/api/workflows/${graphId}`);
      const activeRun = jsonObject(active["run"], "active run");

      // guarantee: E02p
      assert.ok(
        activeRun["idempotency_key"] === "obs04-graph-key" && activeRun["state"] === "ACTIVE",
        JSON.stringify(activeRun),
      );
      const sent = await app.signal(graphStarted.run, obs.Go, { label: "keyed-graph" }, { matchKey: "keyed-graph" });

      assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));
      const graphEnd = await helpers.waitForEnd(app, graphStarted.run, { bound: stepBoundPlus(10) });

      assert.deepEqual(graphEnd, { kind: "COMPLETED", value: { label: "keyed-graph" } }, JSON.stringify(graphEnd));
      const finished = await getJson(web, `/api/workflows/${graphId}`);
      const finishedRun = jsonObject(finished["run"], "finished run");

      // guarantee: E02p
      assert.ok(
        finishedRun["idempotency_key"] === "obs04-graph-key" && finishedRun["end_kind"] === "COMPLETED",
        JSON.stringify(finishedRun),
      );
    });
  });
}, 240_000);

test("obs_04_durable_detail_shows_recorded_steps_wake_up_turns_and_mismatch_diff", async () => {
  await harness.withScenario("obs04_claim_view", async ({ url, workers }) => {
    const first = claimProgram("shared_async", FIRST_BUILD);
    const worker = workers.start(CLAIM_LOCATOR, { name: "build1", env: { [BUILD_VARIABLE]: String(FIRST_BUILD) } });

    await harness.openApp(first.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      const started = await harness.whenRangeOpen(() => app.start(first.claimFlow, { claimId: "R7" }));

      assert.equal(started.kind, "STARTED", JSON.stringify(started));

      if (started.kind !== "STARTED") {
        throw new Error(JSON.stringify(started));
      }

      const run = started.run;

      await helpersH.waitSuspendedIn(app, run, "WAIT_FOR_FIRST", { what: "R7 waiting for its decision" });
      await helpers.waitBodyKeys(url, "review", new Set(["R7"]));
      const firstId = await workerIdOf(url, worker.pid);

      await worker.terminate();

      const second = workers.start(CLAIM_LOCATOR, {
        name: "build2",
        env: { [BUILD_VARIABLE]: String(REORDERED_BUILD) },
      });

      await helpersH.liveWorkerId(app, second.pid);
      const secondId = await workerIdOf(url, second.pid);
      const sent = await app.signal(run, Decision, { adjuster: "e04p" }, { matchKey: "R7" });

      assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));
      const held = await helpersH.waitQuarantined(app, run, { what: "R7 quarantined by the reordered build" });

      assert.equal(held.reason, "JOURNAL_MISMATCH", JSON.stringify(held));

      const detail = await getJson(
        app.ops.webUi({ access: H.WebAccess.checkedBy(async () => H.ok("VIEW_AND_COMMAND")), allowCommands: false }),
        `/api/workflows/${workflowRunIdToUuid(run.id)}`,
      );

      const runView = jsonObject(detail["run"], "run");
      const steps = jsonList(detail["steps"], "steps").map((item) => jsonObject(item, "step"));
      const seqs = steps.map((step) => Number(step["step_seq"]));
      const kinds = steps.map((step) => step["kind"]);

      // guarantee: E04p
      assert.ok(
        seqs.every((seq, index) => index === 0 || seq >= (seqs[index - 1] ?? seq))
          && kinds[0] === "QUEUED_TASK"
          && kinds[1] === "QUEUED_TASK"
          && kinds[2] === "QUEUED_TASK",
        JSON.stringify(steps),
      );
      // guarantee: E04p
      assert.ok(kinds.includes("WAIT_FOR_FIRST"), JSON.stringify(steps));
      const detailText = runView["quarantine_detail"];

      // guarantee: E04p
      assert.ok(
        runView["quarantine_reason"] === "JOURNAL_MISMATCH" && typeof detailText === "string",
        JSON.stringify(runView),
      );

      if (typeof detailText !== "string") {
        throw new Error(JSON.stringify(runView));
      }

      // guarantee: E04p
      // guarantee: D31p
      assert.ok(
        detailText.includes("step 2") && detailText.includes("ver02_assess") && detailText.includes("ver02_review"),
        detailText,
      );

      const wakeUps = jsonList(detail["wake_ups"], "wake_ups").map((item) => jsonObject(item, "wake-up turn"));

      // guarantee: E04p
      assert.ok(
        wakeUps.length > 0
          && wakeUps.every(
            (turn) => "worker_id" in turn && "ended_how" in turn && "exit_kind" in turn && "exit_value" in turn,
          ),
        JSON.stringify(wakeUps),
      );
      const lastTurn = helpersH.must(wakeUps[wakeUps.length - 1], "missing last wake-up turn");

      // guarantee: E04p
      assert.ok(
        lastTurn["ended_how"] === "QUARANTINED_WORKFLOW_RUN" && lastTurn["worker_id"] === secondId,
        JSON.stringify(wakeUps),
      );
      // guarantee: E04p
      assert.ok(
        wakeUps.some((turn) => (turn["ended_how"] === "SUSPENDED" || turn["ended_how"] === "RE_ARMED") && turn["worker_id"] === firstId),
        JSON.stringify(wakeUps),
      );
      const cancelled = await app.cancel(run, { runningSteps: "STOP_RUNNING_STEPS", reason: "scenario end" });

      assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
    });
  });
}, 240_000);

test("obs_04_a_parent_waiting_on_a_quarantined_child_names_that_wait", async () => {
  await harness.withScenario("obs04_wait_quarantined_child", async ({ url, workers }) => {
    const prog = obs.program();
    const worker = workers.start(WEB_UI_LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      const web = app.ops.webUi({ access: H.WebAccess.checkedBy(async () => H.ok("VIEW_AND_COMMAND")), allowCommands: false });
      const started = await harness.whenRangeOpen(() => app.start(prog.waitBad, { label: "wait-bad" }));

      assert.equal(started.kind, "STARTED", JSON.stringify(started));

      if (started.kind !== "STARTED") {
        throw new Error(JSON.stringify(started));
      }

      let childId: string | undefined;

      const childQuarantined = async (): Promise<true | undefined> => {
        const detail = await getJson(web, `/api/workflows/${workflowRunIdToUuid(started.run.id)}`);
        const steps = detail["steps"];

        if (!Array.isArray(steps)) {
          return undefined;
        }

        for (const raw of steps) {
          const step = jsonObject(raw, "step");

          if (step["node_id"] !== "bad") {
            continue;
          }

          const candidate = step["child_workflow_run_id"];

          if (typeof candidate !== "string") {
            return undefined;
          }

          const child = await getJson(web, `/api/workflows/${candidate}`);

          if (jsonObject(child["run"], "child run")["state"] === "QUARANTINED") {
            childId = candidate;

            return true;
          }
        }

        return undefined;
      };

      await harness.waitUntil(childQuarantined, {
        bound: harness.STEP_BOUND,
        what: "the child quarantined",
      });
      assert.ok(childId !== undefined, "the quarantined child run id was not read");

      const quarantinedChildId = String(childId);
      const detail = await getJson(web, `/api/workflows/${workflowRunIdToUuid(started.run.id)}`);
      const run = jsonObject(detail["run"], "run");

      assert.equal(run["state"], "ACTIVE", JSON.stringify(run));
      const wait = run["wait_summary"];

      // guarantee: E05p
      assert.ok(
        typeof wait === "string" && wait.includes("quarantined child"),
        `the parent run view has no wait-in-words on its quarantined child: ${JSON.stringify(run)}`,
      );

      const child = await getJson(web, `/api/workflows/${quarantinedChildId}`);
      const childRun = jsonObject(child["run"], "child run");

      // guarantee: E05p
      assert.equal(
        childRun["limit_place_warning"],
        "limit place held by a quarantined run",
        JSON.stringify(childRun),
      );

      const holders = await getJson(
        web,
        `/api/run-limits/${obs.LIMIT_NAME}/runs?role=HOLDS_PLACE&key=EVERY_KEY`,
      );

      const entries = jsonList(holders["entries"], "entries").map((item) => jsonObject(item, "entry"));

      const matching = entries.filter(
        (entry) => jsonObject(entry["run"], "entry run")["run_id"] === quarantinedChildId,
      );

      // guarantee: E05p
      assert.ok(
        matching.length === 1 && matching[0]?.["line"] === "limit place held by a quarantined run",
        JSON.stringify(holders),
      );

      const cancelled = await app.cancel(started.run, { runningSteps: "STOP_RUNNING_STEPS", reason: "scenario end" });

      assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
    });
  });
}, 240_000);
