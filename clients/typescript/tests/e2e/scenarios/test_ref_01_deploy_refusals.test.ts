// Scenario REF-01: deployment refusals that depend on what the live workers registered.
//
// A worker of a build registers a subset of the definitions of the producer app. Each call to an unregistered target
// answers its exact `DeployError` code and writes nothing; a worker whose build conflicts with a registered definition
// is refused at registration and writes nothing.

import assert from "node:assert/strict";
import { test } from "bun:test";
import { Client } from "pg";

import * as harness from "./harness.ts";
import * as helpersH from "./helpers_h.ts";
import {
  ABSENT_LIMIT,
  ABSENT_QUEUE,
  ABSENT_RETENTION,
  ABSENT_SCHEDULE,
  ABSENT_WORKFLOW_NAME,
  KNOWN_WORKFLOW_NAME,
  PATTERN,
  UTC,
  program,
} from "./programs/deploy_refusals.ts";

const SUBSET_LOCATOR = "deploy_refusals_subset:shared_async";
const CONFLICT_LOCATOR = "deploy_refusals_conflict:shared_async";
const WORKER_EXIT_BOUND_MS = 60_000;
const DEPLOYMENT_PROBLEM_EXIT_CODE = 3;

const TABLES = [
  "perennial_task_runs",
  "perennial_workflow_runs",
  "perennial_schedule_definitions",
  "perennial_schedule_names",
  "perennial_workers",
] as const;

async function counts(url: string): Promise<Record<string, number>> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    const result: Record<string, number> = {};

    for (const table of TABLES) {
      const row = await client.query(`SELECT count(*)::int AS n FROM perennial.${table}`);
      const value = row.rows[0] as { readonly n?: unknown } | undefined;

      assert.ok(value !== undefined, `no count row of ${table}`);
      result[table] = Number(value.n);
    }

    return result;
  } finally {
    await client.end();
  }
}

function deployError(outcome: unknown, code: string, subject: string): true {
  const value = outcome as { readonly kind?: unknown; readonly reason?: unknown };
  const kinds = ["NOT_SENT", "NOT_STARTED", "NOT_APPLIED", "NOT_READ", "SCHEDULE_NOT_CREATED"];

  assert.ok(
    typeof value.kind === "string" && kinds.includes(value.kind),
    `${subject}: ${JSON.stringify(outcome)}`,
  );
  const reason = value.reason as { readonly kind?: unknown; readonly code?: unknown } | undefined;

  assert.ok(
    reason !== undefined && reason.kind === "DEPLOY_ERROR" && reason.code === code,
    `${subject}: ${JSON.stringify(outcome)}`,
  );

  return true;
}

test("ref_01_calls_to_unregistered_targets_answer_their_exact_code_and_write_nothing", async () => {
  await harness.withScenario("ref01_deploy_refusals", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(SUBSET_LOCATOR, { name: "subset" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      const before = await counts(url);

      deployError(
        await app.send(prog.absentTask, { label: "absent-task" }),
        "TASK_NOT_REGISTERED",
        "send absent task",
      );
      deployError(
        await app.send(prog.knownTask, { label: "absent-queue" }, { queue: ABSENT_QUEUE }),
        "QUEUE_NOT_REGISTERED",
        "send to absent queue",
      );
      deployError(
        await app.send(prog.knownTask, { label: "absent-retention" }, { retention: ABSENT_RETENTION }),
        "RETENTION_CLASS_NOT_REGISTERED",
        "send absent retention",
      );

      const absentWorkflow = await app.start(prog.absentFlow, { label: "absent-flow" });

      // guarantee: D40p
      assert.equal(
        deployError(absentWorkflow, "WORKFLOW_VERSION_NOT_REGISTERED", "start absent workflow"),
        true,
      );
      deployError(
        await app.start(prog.knownFlow, { label: "flow-retention" }, { retention: ABSENT_RETENTION }),
        "RETENTION_CLASS_NOT_REGISTERED",
        "start absent retention",
      );

      deployError(await app.queues.state(ABSENT_QUEUE.name), "QUEUE_NOT_REGISTERED", "queue state");
      deployError(
        await app.queues.pause(ABSENT_QUEUE.name, { reason: "ref01" }),
        "QUEUE_NOT_REGISTERED",
        "queue pause",
      );

      deployError(await app.limits.state(ABSENT_LIMIT), "RUN_LIMIT_NOT_REGISTERED", "limit state");
      deployError(
        await app.limits.setMaxOpen(ABSENT_LIMIT, { maxOpen: 2, reason: "ref01" }),
        "RUN_LIMIT_NOT_REGISTERED",
        "limit setMaxOpen",
      );
      deployError(
        await app.limits.listRuns(ABSENT_LIMIT, { pageSize: 10 }),
        "RUN_LIMIT_NOT_REGISTERED",
        "limit listRuns",
      );

      deployError(await app.schedules.state(ABSENT_SCHEDULE), "SCHEDULE_NOT_REGISTERED", "schedule state");
      deployError(
        await app.schedules.pause(ABSENT_SCHEDULE, { reason: "ref01" }),
        "SCHEDULE_NOT_REGISTERED",
        "schedule pause",
      );

      const scheduleCreate = await app.schedules.create({
        name: "ref01_data_schedule",
        target: prog.absentTask,
        input: { label: "absent-target" },
        pattern: PATTERN,
        timezone: UTC,
        catchUp: 1,
        reason: "ref01",
      });

      // guarantee: SC12
      assert.equal(
        deployError(scheduleCreate, "SCHEDULE_TARGET_NOT_REGISTERED", "schedule create"),
        true,
      );

      deployError(
        await app.ops.registeredWorkflow(ABSENT_WORKFLOW_NAME),
        "NAME_NEVER_REGISTERED",
        "registered workflow name",
      );
      deployError(
        await app.ops.registeredWorkflow(KNOWN_WORKFLOW_NAME, { version: 2 }),
        "WORKFLOW_VERSION_NOT_REGISTERED",
        "registered workflow version",
      );

      const found = await app.ops.registeredWorkflow(KNOWN_WORKFLOW_NAME);

      assert.equal(found.kind, "FOUND", JSON.stringify(found));
      assert.deepEqual(
        found.kind === "FOUND" ? found.value.versions.map((version) => version.version) : [],
        [1],
        JSON.stringify(found),
      );
      const after = await counts(url);

      // guarantee: S19
      assert.deepEqual(after, before, `${JSON.stringify(after)} != ${JSON.stringify(before)}`);
    });

    const beforeConflict = await counts(url);
    const conflict = workers.start(CONFLICT_LOCATOR, { name: "conflict" });
    const code = await conflict.waitForExit(WORKER_EXIT_BOUND_MS);

    assert.equal(code, DEPLOYMENT_PROBLEM_EXIT_CODE, `${String(code)}: ${conflict.logTail()}`);
    const lines = conflict.logTail().split(/\r?\n/u);

    assert.ok(
      lines.some((line) => line.startsWith("perennial worker refused [VERSION_DEFINITION_CONFLICT]")),
      lines.join("\n"),
    );
    const afterConflict = await counts(url);

    assert.deepEqual(afterConflict, beforeConflict, `${JSON.stringify(afterConflict)} != ${JSON.stringify(beforeConflict)}`);
  });
}, 120_000);
