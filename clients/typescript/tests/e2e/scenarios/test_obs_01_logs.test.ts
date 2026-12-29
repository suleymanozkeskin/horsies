// Scenario OBS-01: JSON log lines of a live worker name the task run, its step, the wake-up and the worker.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "bun:test";

import { taskRunIdToUuid } from "../../../perennial/src/engine/ids.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import { heldProgram, program } from "./programs/observed_logs.ts";

const LOCATOR = "observed_logs:shared_async";
const HELD_LOCATOR = "observed_logs:isolated";
const QUIET_LOCATOR = "observed_quiet_logs:shared_async";
const LABEL = "e13p";
const CLEAN_EXIT = 0;
const WORKER_LOGGER = "perennial.worker";
const BOOT_LINE_START = "worker boot: ";

/** The boot line that is no step: it names the stop grace that the process supervisor has to give. */
const STOP_GRACE_LINE_START = "worker boot: a graceful stop takes at most ";

/** The steps of a worker boot, in their order. The worker logs one line for each step. */
const BOOT_STEPS = [
  "memory_fit",
  "database_start",
  "connection_fit",
  "registration",
  "beat_runtime",
  "partition_coverage",
  "app_outbox_relays",
  "notices",
  "children",
  "serving",
] as const;

type JsonLine = Record<string, unknown>;

function jsonLinesOf(worker: harness.WorkerProcess): JsonLine[] {
  const lines: JsonLine[] = [];

  for (const line of readFileSync(worker.logPath, "utf8").split(/\r?\n/u)) {
    if (line.startsWith("{")) {
      lines.push(JSON.parse(line) as JsonLine);
    }
  }

  return lines;
}

function linesWith(lines: readonly JsonLine[], field: string, value: string): JsonLine[] {
  return lines.filter((line) => line[field] === value);
}

test("obs_01_json_log_lines_name_the_task_run_and_the_worker_in_the_api_text_form", async () => {
  await harness.withScenario("obs01_logs", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      const workerId = await helpersH.liveWorkerId(app, worker.pid);
      const started = await harness.whenRangeOpen(() => app.start(prog.duty, { label: LABEL }));

      assert.equal(started.kind, "STARTED", JSON.stringify(started));

      if (started.kind !== "STARTED") {
        return;
      }

      const end = await helpers.waitForEnd(app, started.run, { bound: harness.STEP_BOUND });

      // guarantee: E13p
      assert.deepEqual(end, { kind: "COMPLETED", value: { label: LABEL, timedOut: true } }, JSON.stringify(end));

      const steps = await invariants.steps(app, started.run);
      const taskSteps = steps.filter((step) => step.kind === "TASK");

      assert.equal(taskSteps.length, 1, JSON.stringify(steps));
      const taskStep = helpersH.must(taskSteps[0], "missing task step");
      const taskRun = invariants.taskRunIdOfStep(taskStep);
      const taskText = taskRun.toText();
      const workerText = workerId.toText();

      const drained = await app.ops.drainWorker(workerId, { reason: "e13p log fields" });

      assert.equal(drained.kind, "APPLIED", JSON.stringify(drained));
      const exitCode = await worker.waitForExit(harness.WORKER_STOP_BOUND_MS);

      assert.equal(exitCode, CLEAN_EXIT, `${String(exitCode)}: ${worker.logTail()}`);

      const lines = jsonLinesOf(worker);
      const taskLines = linesWith(lines, "task_run_id", taskText);
      const workerLines = linesWith(lines, "worker_id", workerText);

      // guarantee: E13p
      assert.ok(
        taskText.startsWith("tr_") && taskText !== taskRunIdToUuid(taskRun),
        taskText,
      );
      // guarantee: E13p
      assert.ok(workerText.startsWith("wk_"), workerText);
      // guarantee: E13p
      assert.ok(taskLines.length > 0, JSON.stringify(lines.filter((line) => line["task_run_id"] !== undefined)));
      const timeoutLines = taskLines.filter((line) => String(line["message"] ?? "").includes("timeout"));

      assert.ok(timeoutLines.length > 0, JSON.stringify(taskLines));
      const timeoutLine = helpersH.must(timeoutLines[0], "missing timeout line");

      // guarantee: E13p
      assert.ok(
        timeoutLine["task_run_id"] === taskText && timeoutLine["attempt"] === 1,
        JSON.stringify(timeoutLine),
      );
      // guarantee: E13p
      assert.equal(timeoutLine["workflow_run_id"], started.run.id.toText(), JSON.stringify(timeoutLine));
      // guarantee: E13p
      assert.equal(timeoutLine["step_seq"], taskStep.number, JSON.stringify(timeoutLine));
      // guarantee: E13p
      assert.ok(workerLines.length > 0, JSON.stringify(lines.filter((line) => line["worker_id"] !== undefined)));
      const drainLines = workerLines.filter((line) => String(line["message"] ?? "").includes("drain"));

      assert.ok(drainLines.length > 0, JSON.stringify(workerLines));
      const drainLine = helpersH.must(drainLines[0], "missing drain line");

      // guarantee: E13p
      assert.equal(drainLine["worker_id"], workerText, JSON.stringify(drainLine));

      const bootLines = lines.filter((line) => String(line["message"] ?? "").startsWith(BOOT_LINE_START));

      const stepLines = bootLines.filter((line) => !String(line["message"]).startsWith(STOP_GRACE_LINE_START));

      assert.equal(bootLines.length - stepLines.length, 1, JSON.stringify(bootLines));
      assert.deepEqual(
        stepLines.map((line) => line["message"]),
        BOOT_STEPS.map((step) => `${BOOT_LINE_START}${step}`),
        JSON.stringify(bootLines),
      );
      assert.ok(bootLines.every((line) => line["logger"] === WORKER_LOGGER), JSON.stringify(bootLines));
      assert.deepEqual(await worker.leakedChildren(), [], `w1 left child processes: ${JSON.stringify(await worker.leakedChildren())}`);
    });
  });
}, 180_000);

test("obs_01_the_log_line_of_a_wake_up_names_its_run_and_its_generation", async () => {
  await harness.withScenario("obs01_wake_up_log", async ({ url, workers }) => {
    const prog = heldProgram();
    const worker = workers.start(HELD_LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      const started = await harness.whenRangeOpen(() => app.start(prog.held, { label: LABEL }));

      assert.equal(started.kind, "STARTED", JSON.stringify(started));

      if (started.kind !== "STARTED") {
        return;
      }

      const run = started.run;

      await helpersH.waitQuarantined(app, run, { what: "the run whose wake-up did not stop to be quarantined" });
      const wakeUps = invariants.eventsOf(await invariants.history(app, run), "WAKE_UP_ENDED_EVENT");

      assert.equal(wakeUps.length, 1, String(wakeUps.length));
      const wakeUp = helpersH.must(wakeUps[0], "missing wake-up event");

      assert.equal(wakeUp.endedHow, "STUCK_CHILD_KILLED", wakeUp.endedHow);

      const runLines = linesWith(jsonLinesOf(worker), "workflow_run_id", run.id.toText());

      const stuckLines = runLines.filter((line) =>
        String(line["message"] ?? "").includes("did not stop within its cancel grace"));

      // guarantee: E13p
      assert.equal(stuckLines.length, 1, JSON.stringify(runLines));
      const stuckLine = helpersH.must(stuckLines[0], "missing wake-up line");

      // guarantee: E13p
      assert.equal(stuckLine["wake_up_generation"], wakeUp.generation, JSON.stringify(stuckLine));
      assert.ok(stuckLine["step_seq"] === null && stuckLine["task_run_id"] === null, JSON.stringify(stuckLine));
    });
  });
}, 180_000);

test("obs_01_a_threshold_of_the_program_stays_in_the_worker_and_in_its_children", async () => {
  await harness.withScenario("obs01_quiet_log", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(QUIET_LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      const workerId = await helpersH.liveWorkerId(app, worker.pid);
      const started = await harness.whenRangeOpen(() => app.start(prog.duty, { label: LABEL }));

      assert.equal(started.kind, "STARTED", JSON.stringify(started));

      if (started.kind !== "STARTED") {
        return;
      }

      await helpers.waitForEnd(app, started.run, { bound: harness.STEP_BOUND });
      const drained = await app.ops.drainWorker(workerId, { reason: "quiet log" });

      assert.equal(drained.kind, "APPLIED", JSON.stringify(drained));
      assert.equal(await worker.waitForExit(harness.WORKER_STOP_BOUND_MS), CLEAN_EXIT, worker.logTail());

      const lines = jsonLinesOf(worker);

      // The first test is the control: with no threshold of the program the worker writes INFO lines.
      assert.deepEqual(lines.filter((line) => line["level"] === "INFO"), []);
    });
  });
}, 180_000);
