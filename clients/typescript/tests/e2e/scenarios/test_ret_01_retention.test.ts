// Scenario RET-01: retention under a running live worker with the test clock moved past the class periods.
//
// A short task and workflow class drop their fact leaves and replay their keys inside the keep window; a forever class
// keeps its rows and has no range row; an open child keeps its workflow family range pinned, health reports it and the
// purge of the pinned leaf keeps the whole tree of the child; a reader transaction leaves the detach pending at its
// bound while the worker sends, claims and ends tasks and a new reader reads. A second test reads each record inside and
// past its class period: the default period, a longer period, forever.

import assert from "node:assert/strict";
import { test } from "bun:test";
import { Client } from "pg";

import * as H from "../../../perennial/src/index.ts";
import { taskRunIdToUuid, workflowRunIdToUuid } from "../../../perennial/src/engine/ids.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { Go, KEY_KEEP, program, type Program, type RetIn, type RetOut } from "./programs/retention.ts";
import { program as periodsProgram, type PeriodIn, type PeriodOut } from "./programs/retention_periods.ts";

const LOCATOR = "retention:shared_async";
const PERIODS_LOCATOR = "retention_periods:shared_async";
const RETENTION_CHECK_BOUND = H.Duration.seconds(90);

// The default retention of the public promise (spec/model/definitions.toml, `default_retention`).
const DEFAULT_PERIOD_DAYS = 7;

// `perennial_retention_classes.kind` of a class with a period (forever is 2).
const PERIOD_CLASS_KIND = 1;

// The ranges of one pass detach and drop one after the other; this is far above the time of the few ranges of the test.
const DROP_PASS_SETTLE_MS = 2_000;

// The lock timeout of a partition detach (`DETACH_STATEMENT_TIMEOUT_MICROS` of the core).
const DETACH_LOCK_TIMEOUT_MS = 5_000;

// The time from the end of a lock wait until a poll reads it, on a loaded host.
const DETACH_END_MARGIN_MS = 2_000;

// A send, or an end write, that waits behind the detach waits for up to the 5 s lock timeout. This bound is well below
// that, and well above a send-to-end time of a task with an empty body (below 1 s).
const NOT_DELAYED_BOUND_MS = 2_000;

// The send times after the first read of the waiting detach: all three are inside its 5 s lock timeout.
const SEND_OFFSETS_MS = [0, 1_000, 2_000] as const;
const READER_LOCK_TIMEOUT = "500ms";

// A purge pass runs at most once in 60 s, at the end of a maintenance pass that runs every 30 s.
const PURGE_BOUND = H.Duration.seconds(150);

async function withClient<T>(url: string, body: (client: Client) => Promise<T>): Promise<T> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    return await body(client);
  } finally {
    await client.end();
  }
}

async function classOf(url: string, table: string, runUuid: string): Promise<number> {
  return await withClient(url, async (client) => {
    const row = await client.query(`SELECT retention_class_id FROM perennial.${table} WHERE id = $1`, [runUuid]);

    assert.ok(row.rows.length > 0, `${table} ${runUuid}`);

    return Number((row.rows[0] as { readonly retention_class_id: unknown }).retention_class_id);
  });
}

async function rangeOf(url: string, table: string, runUuid: string): Promise<readonly [number, number]> {
  const classId = await classOf(url, table, runUuid);

  return await withClient(url, async (client) => {
    const row = await client.query(
      "SELECT range_id FROM perennial.perennial_partition_ranges "
        + "WHERE retention_class_id = $1 AND lower_id <= $2::uuid AND $2::uuid < upper_id",
      [classId, runUuid],
    );

    assert.ok(row.rows.length > 0, `${table} ${runUuid} class ${String(classId)}`);

    return [classId, Number((row.rows[0] as { readonly range_id: unknown }).range_id)];
  });
}

async function rangeState(url: string, rangeId: number): Promise<readonly [number, boolean]> {
  return await withClient(url, async (client) => {
    const row = await client.query(
      "SELECT state, purged_at IS NOT NULL AS purged FROM perennial.perennial_partition_ranges WHERE range_id = $1",
      [rangeId],
    );

    assert.ok(row.rows.length > 0, String(rangeId));
    const found = row.rows[0] as { readonly state: unknown; readonly purged: unknown };

    return [Number(found.state), Boolean(found.purged)];
  });
}

/** The class, the period, the state and the times of a range beside the database time: what decides its drop. */
async function rangeFacts(url: string, rangeId: number): Promise<string> {
  return await withClient(url, async (client) => {
    const row = await client.query(
      "SELECT r.retention_class_id, c.period_days, r.state, perennial.perennial_uuid_time(r.lower_id)::text AS lower_at,"
        + " perennial.perennial_uuid_time(r.upper_id)::text AS upper_at, r.closed_at::text, r.purged_at::text,"
        + " r.dropped_at::text, perennial.perennial_now()::text AS database_time"
        + " FROM perennial.perennial_partition_ranges r JOIN perennial.perennial_retention_classes c USING (retention_class_id)"
        + " WHERE r.range_id = $1",
      [rangeId],
    );

    assert.ok(row.rows.length > 0, String(rangeId));

    return `range ${String(rangeId)}: ${JSON.stringify(row.rows[0])}`;
  });
}

async function rowsOf(url: string, table: string, runUuid: string): Promise<number> {
  return await withClient(url, async (client) => {
    const row = await client.query(`SELECT count(*)::int AS n FROM perennial.${table} WHERE id = $1`, [runUuid]);

    assert.ok(row.rows.length > 0, table);

    return Number((row.rows[0] as { readonly n: unknown }).n);
  });
}

async function leafNames(url: string, pattern: string): Promise<Set<string>> {
  return await withClient(url, async (client) => {
    const rows = await client.query(
      "SELECT c.relname FROM pg_inherits i "
        + "JOIN pg_class c ON c.oid = i.inhrelid "
        + "JOIN pg_namespace n ON n.oid = c.relnamespace "
        + "WHERE n.nspname = 'perennial' AND c.relname LIKE $1",
      [pattern],
    );

    return new Set(rows.rows.map((row) => String((row as { readonly relname: unknown }).relname)));
  });
}

async function leafOfRow(url: string, table: string, runUuid: string): Promise<string> {
  return await withClient(url, async (client) => {
    const row = await client.query(`SELECT tableoid::regclass::text AS name FROM perennial.${table} WHERE id = $1`, [runUuid]);

    assert.ok(row.rows.length > 0, table);
    const name = String((row.rows[0] as { readonly name: unknown }).name);

    return name.slice(name.indexOf(".") + 1);
  });
}

async function detachPending(url: string, leafName: string): Promise<boolean> {
  return await withClient(url, async (client) => {
    const row = await client.query(
      "SELECT coalesce(bool_or(i.inhdetachpending), false) AS pending FROM pg_inherits i "
        + "JOIN pg_class c ON c.oid = i.inhrelid "
        + "JOIN pg_namespace n ON n.oid = c.relnamespace "
        + "WHERE n.nspname = 'perennial' AND c.relname = $1",
      [leafName],
    );

    assert.ok(row.rows.length > 0, leafName);

    return Boolean((row.rows[0] as { readonly pending: unknown }).pending);
  });
}

async function retentionRows(url: string, classId: number): Promise<readonly [number, number | null]> {
  return await withClient(url, async (client) => {
    const row = await client.query(
      "SELECT kind, period_days FROM perennial.perennial_retention_classes WHERE retention_class_id = $1",
      [classId],
    );

    assert.ok(row.rows.length > 0, String(classId));
    const found = row.rows[0] as { readonly kind: unknown; readonly period_days: unknown };

    return [Number(found.kind), found.period_days === null || found.period_days === undefined ? null : Number(found.period_days)];
  });
}

async function foreverRangeCount(url: string, classId: number): Promise<number> {
  return await withClient(url, async (client) => {
    const row = await client.query(
      "SELECT count(*)::int AS n FROM perennial.perennial_partition_ranges WHERE retention_class_id = $1",
      [classId],
    );

    return Number((row.rows[0] as { readonly n: unknown }).n);
  });
}

/** One detach statement of a task run leaf that waits for a lock, as the server shows it. */
interface DetachRequest {
  readonly key: string;
  readonly classId: number;
}

/** The detach statements of task run leaves that have a lock request in `pg_locks` that is not granted. */
async function waitingDetaches(url: string): Promise<DetachRequest[]> {
  return await withClient(url, async (client) => {
    const rows = await client.query(
      "SELECT a.pid, a.query_start::text AS started, a.query FROM pg_stat_activity a "
        + "WHERE a.datname = current_database() AND a.query LIKE '%perennial_task_runs_c%DETACH PARTITION%' "
        + "AND EXISTS (SELECT 1 FROM pg_locks l WHERE l.pid = a.pid AND NOT l.granted)",
    );

    const found: DetachRequest[] = [];

    for (const row of rows.rows as { readonly pid: unknown; readonly started: unknown; readonly query: unknown }[]) {
      const parent = /perennial_task_runs_c(\d+) DETACH PARTITION/.exec(String(row.query));

      if (parent !== null) {
        found.push({ key: `${String(row.pid)} ${String(row.started)}`, classId: Number(parent[1]) });
      }
    }

    return found;
  });
}

async function detachWaits(url: string, request: DetachRequest): Promise<boolean> {
  return (await waitingDetaches(url)).some((waiting) => waiting.key === request.key);
}

/** The count of task run rows as a new session reads it, or the lock refusal of the server. */
async function readTaskRunsUnderALockTimeout(url: string): Promise<number | string> {
  return await withClient(url, async (client) => {
    await client.query(`SET lock_timeout = '${READER_LOCK_TIMEOUT}'`);

    try {
      const row = await client.query("SELECT count(*)::int AS n FROM perennial.perennial_task_runs");

      return Number((row.rows[0] as { readonly n: unknown }).n);
    } catch (refused) {
      // 55P03 is `lock_not_available`.
      if ((refused as { readonly code?: unknown }).code !== "55P03") {
        throw refused;
      }

      return String(refused);
    }
  });
}

async function sleep(milliseconds: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, milliseconds));
}

/** Send the quick task `afterMs` after this call, and give the time from the send to the end of its run. */
async function sendToEnd(
  app: H.Perennial,
  prog: Program,
  label: string,
  retention: H.Retention,
  afterMs: number,
): Promise<number> {
  await sleep(afterMs);
  const began = performance.now();
  const sent = await app.send(prog.quickTask, { label }, { retention });

  assert.equal(sent.kind, "SENT", JSON.stringify(sent));

  if (sent.kind !== "SENT") {
    throw new Error(JSON.stringify(sent));
  }

  const end = await helpers.waitForEnd(app, sent.run, { bound: harness.STEP_BOUND });

  assert.deepEqual(end, { kind: "COMPLETED", value: { label } satisfies RetOut }, JSON.stringify(end));

  return performance.now() - began;
}

/** Open the gate of the probe body, and give the time from the gate to the end of its run. */
async function openProbeToEnd(app: H.Perennial, url: string, probeRun: H.TaskRunRef<RetIn, RetOut, never>): Promise<number> {
  const began = performance.now();

  await ledger.openGate(url, "ret01_probe");
  const end = await helpers.waitForEnd(app, probeRun, { bound: harness.STEP_BOUND });

  assert.deepEqual(end, { kind: "COMPLETED", value: { label: "during-detach" } }, JSON.stringify(end));

  return performance.now() - began;
}

async function rowGone(url: string, table: string, runUuid: string): Promise<true | undefined> {
  return (await rowsOf(url, table, runUuid)) === 0 ? true : undefined;
}

class ReaderHold {
  private readonly connection: Client;

  private constructor(connection: Client) {
    this.connection = connection;
  }

  static async open(url: string, table: string): Promise<ReaderHold> {
    const connection = new Client({ connectionString: url });

    await connection.connect();
    await connection.query("SET idle_in_transaction_session_timeout = '0'");
    await connection.query("BEGIN");
    await connection.query(`SELECT count(*) FROM perennial.${table}`);

    return new ReaderHold(connection);
  }

  async release(): Promise<void> {
    await this.connection.query("COMMIT");
    await this.connection.end();
  }
}

async function stateIs(url: string, rangeId: number, wanted: number): Promise<true | undefined> {
  return (await rangeState(url, rangeId))[0] === wanted ? true : undefined;
}

async function familyClosed(url: string, rangeId: number): Promise<true | undefined> {
  const state = (await rangeState(url, rangeId))[0];

  return state === 2 || state === 4 ? true : undefined;
}

test("ret_01_short_classes_drop_keyed_replay_pinned_projects_and_a_forever_class_survive_under_a_live_worker", async () => {
  await harness.withScenario("ret01_retention", async ({ url, workers }) => {
    const prog = program();
    const created = await H.TestRuntime.create(prog.definitions, { url });

    assert.equal(created.kind, "OK", JSON.stringify(created));

    if (created.kind !== "OK") {
      return;
    }

    const rt = created.value;
    let worker: harness.WorkerProcess | undefined;

    try {
      const app = rt.app;
      const when = H.Once("ret01-key", { keep: KEY_KEEP });

      const keyed = await harness.whenRangeOpen(() =>
        app.startKeyed(prog.keyedFlow, { label: "keyed" }, { key: when })
      );

      assert.equal(keyed.kind, "STARTED", JSON.stringify(keyed));

      if (keyed.kind !== "STARTED") {
        return;
      }

      const keyedRun = keyed.run;
      const shortSent = await harness.whenRangeOpen(() => app.send(prog.shortTask, { label: "short" }));

      assert.equal(shortSent.kind, "SENT", JSON.stringify(shortSent));

      if (shortSent.kind !== "SENT") {
        return;
      }

      const shortRun = shortSent.run;
      const foreverSent = await harness.whenRangeOpen(() => app.send(prog.foreverTask, { label: "forever" }));

      assert.equal(foreverSent.kind, "SENT", JSON.stringify(foreverSent));

      if (foreverSent.kind !== "SENT") {
        return;
      }

      const foreverRun = foreverSent.run;
      const parentStarted = await harness.whenRangeOpen(() => app.start(prog.parent, { label: "family" }));

      assert.equal(parentStarted.kind, "STARTED", JSON.stringify(parentStarted));

      if (parentStarted.kind !== "STARTED") {
        return;
      }

      const parentRun = parentStarted.run;
      const loneStarted = await harness.whenRangeOpen(() => app.start(prog.loneFlow, { label: "lone" }));

      assert.equal(loneStarted.kind, "STARTED", JSON.stringify(loneStarted));

      if (loneStarted.kind !== "STARTED") {
        return;
      }

      const loneRun = loneStarted.run;
      const idle = await rt.runUntilIdle({ maxItems: 1_000 });

      assert.equal(idle.kind, "OK", JSON.stringify(idle));
      assert.deepEqual(
        await helpers.waitForEnd(app, loneRun, { bound: harness.STEP_BOUND }),
        { kind: "COMPLETED", value: { label: "lone" } },
      );
      assert.deepEqual(
        await helpers.waitForEnd(app, keyedRun, { bound: harness.STEP_BOUND }),
        { kind: "COMPLETED", value: { label: "keyed" } },
      );
      assert.deepEqual(
        await helpers.waitForEnd(app, shortRun, { bound: harness.STEP_BOUND }),
        { kind: "COMPLETED", value: { label: "short" } },
      );
      assert.deepEqual(
        await helpers.waitForEnd(app, foreverRun, { bound: harness.STEP_BOUND }),
        { kind: "COMPLETED", value: { label: "forever" } },
      );
      assert.deepEqual(
        await helpers.waitForEnd(app, parentRun, { bound: harness.STEP_BOUND }),
        { kind: "COMPLETED", value: { label: "family" } },
      );

      const liveWorker = workers.start(LOCATOR, { name: "w1" });

      worker = liveWorker;
      await helpersH.liveWorkerId(app, liveWorker.pid);
      const probeSent = await harness.whenRangeOpen(() => app.send(prog.probeTask, { label: "during-detach" }));

      assert.equal(probeSent.kind, "SENT", JSON.stringify(probeSent));

      if (probeSent.kind !== "SENT") {
        return;
      }

      await harness.waitUntil(
        async () => {
          const starts = await ledger.bodyStarts(url, "ret01_probe");

          return starts.some((start) => start.key === "during-detach") ? true : undefined;
        },
        { bound: harness.STEP_BOUND, what: "the probe task body standing at its gate" },
      );

      const taskWhen = H.Once("ret01-task-key", { keep: KEY_KEEP });

      const keyedTaskSent = await harness.whenRangeOpen(() =>
        app.sendKeyed(prog.keyedTask, { label: "keyed-task" }, { key: taskWhen })
      );

      assert.ok(keyedTaskSent.kind === "SENT", JSON.stringify(keyedTaskSent));

      if (keyedTaskSent.kind !== "SENT") {
        return;
      }

      const keyedTaskRun = keyedTaskSent.run;

      assert.deepEqual(
        await helpers.waitForEnd(app, keyedTaskRun, { bound: harness.STEP_BOUND }),
        { kind: "COMPLETED", value: { label: "keyed-task" } },
      );

      const heldChild = await harness.waitUntil(
        async () => {
          const listed = await app.ops.listRuns(H.RunFilter.openWorkflowRuns({ workflow: prog.hold }), { pageSize: 10 });

          if (listed.kind !== "FOUND" || listed.value.items.length === 0) {
            return undefined;
          }

          const first = listed.value.items[0];

          assert.ok(first !== undefined, "no run in the list");
          assert.equal(first.kind, "WORKFLOW", JSON.stringify(first));

          if (first.kind !== "WORKFLOW") {
            return undefined;
          }

          return prog.hold.ref(first.runId as H.WorkflowRunId);
        },
        { bound: harness.STEP_BOUND, what: "the held child run" },
      );

      await harness.waitUntil(
        async () => {
          const state = await app.state(heldChild);

          return state.kind === "FOUND" && state.value.state.kind === "OPEN" ? true : undefined;
        },
        { bound: harness.STEP_BOUND, what: "the held child open" },
      );

      const shortUuid = taskRunIdToUuid(shortRun.id);
      const foreverUuid = taskRunIdToUuid(foreverRun.id);
      const keyedUuid = workflowRunIdToUuid(keyedRun.id);
      const parentUuid = workflowRunIdToUuid(parentRun.id);
      const childUuid = workflowRunIdToUuid(heldChild.id);

      const taskLeaf = await leafOfRow(url, "perennial_task_runs", shortUuid);
      const [taskClass, taskRange] = await rangeOf(url, "perennial_task_runs", shortUuid);
      const [keyedClass, keyedRange] = await rangeOf(url, "perennial_workflow_runs", keyedUuid);
      const [familyClass, familyRange] = await rangeOf(url, "perennial_workflow_runs", parentUuid);
      const [childClass, childRange] = await rangeOf(url, "perennial_workflow_runs", childUuid);
      const foreverClass = await classOf(url, "perennial_task_runs", foreverUuid);

      const loneUuid = workflowRunIdToUuid(loneRun.id);
      const keyedTaskUuid = taskRunIdToUuid(keyedTaskRun.id);

      assert.deepEqual(await rangeOf(url, "perennial_task_runs", keyedTaskUuid), [taskClass, taskRange]);
      assert.deepEqual(await rangeOf(url, "perennial_workflow_runs", loneUuid), [familyClass, familyRange]);
      // guarantee: H9
      assert.ok(childClass === familyClass && childRange === familyRange, `${String(familyRange)} ${String(childRange)}`);
      assert.deepEqual(await retentionRows(url, familyClass), [1, 1]);
      assert.deepEqual(await retentionRows(url, keyedClass), [1, 2]);
      assert.deepEqual(await retentionRows(url, foreverClass), [2, null]);
      assert.ok((await leafNames(url, `perennial_task_runs_c${String(taskClass)}_%`)).has(taskLeaf), taskLeaf);

      const advanced = await rt.clock.advance(H.Duration.days(2));

      assert.equal(advanced.kind, "OK", JSON.stringify(advanced));
      await harness.waitUntil(() => stateIs(url, taskRange, 2), {
        bound: RETENTION_CHECK_BOUND,
        what: "the short task range closed",
      });
      await harness.waitUntil(() => stateIs(url, keyedRange, 2), {
        bound: RETENTION_CHECK_BOUND,
        what: "the keyed two-day class range closed",
      });
      const familyState = (await rangeState(url, familyRange))[0];

      assert.ok(familyState === 1 || familyState === 5, String(familyState));
      const health = await app.ops.health();

      assert.equal(health.kind, "FOUND", JSON.stringify(health));

      if (health.kind !== "FOUND") {
        return;
      }

      const pinned = health.value.checks.find((check) => check.name === "PINNED_RANGES");

      assert.ok(pinned !== undefined, JSON.stringify(health.value.checks));
      // guarantee: H3
      assert.ok(
        pinned.status === "PASSING" && pinned.detail.includes("ranges are pinned (limit 64)"),
        JSON.stringify(pinned),
      );
      // guarantee: H3
      assert.ok(pinned.detail.includes("the oldest open run that pins one is"), JSON.stringify(pinned));

      const reader = await ReaderHold.open(url, "perennial_task_runs");

      try {
        const advancedMore = await rt.clock.advance(H.Duration.days(15));

        assert.equal(advancedMore.kind, "OK", JSON.stringify(advancedMore));

        const request = await harness.waitUntil(async () => (await waitingDetaches(url))[0], {
          bound: RETENTION_CHECK_BOUND,
          what: "a detach of a task run leaf that waits for a lock",
        });

        const seen = performance.now();
        const read = await readTaskRunsUnderALockTimeout(url);

        // guarantee: H2
        assert.ok(typeof read === "number", `a new reader was blocked beside the waiting detach: ${String(read)}`);

        const listed = await Promise.race([
          app.ops.listRuns(H.RunFilter.openTaskRuns(), { pageSize: 10 }),
          sleep(NOT_DELAYED_BOUND_MS).then(() => undefined),
        ]);

        assert.equal(listed?.kind, "FOUND", JSON.stringify(listed));

        // The sends go into the class whose leaf the detach takes out, while its lock request is in the queue.
        const [, periodDays] = await retentionRows(url, request.classId);

        assert.ok(periodDays !== null, JSON.stringify(request));
        const detachedClass = H.Retention.days(periodDays);

        assert.ok(await detachWaits(url, request), "the detach request left the queue before the sends");

        const [probeTime, ...sendTimes] = await Promise.all([
          openProbeToEnd(app, url, probeSent.run),
          ...SEND_OFFSETS_MS.map((after, number) =>
            sendToEnd(app, prog, `quick-${String(number)}`, detachedClass, after)
          ),
        ]);

        // guarantee: H2
        assert.ok(
          Math.max(...sendTimes) < NOT_DELAYED_BOUND_MS,
          `a send, claim or end waited on the detach: ${JSON.stringify(sendTimes)}`,
        );
        assert.ok(probeTime < NOT_DELAYED_BOUND_MS, `the end write of the probe waited on the detach: ${String(probeTime)}`);

        const left = DETACH_LOCK_TIMEOUT_MS + DETACH_END_MARGIN_MS - (performance.now() - seen);

        await harness.waitUntil(async () => ((await detachWaits(url, request)) ? undefined : true), {
          bound: H.Duration.milliseconds(Math.max(0, Math.round(left))),
          what: "the end of the detach wait at its lock timeout",
        });
        // guarantee: H2
        assert.equal(await detachWaits(url, request), false, "the detach still waits after its lock timeout");
        await harness.waitUntil(() => stateIs(url, taskRange, 3), {
          bound: RETENTION_CHECK_BOUND,
          what: "the task range marked detaching",
        });
        // guarantee: H2
        assert.equal(await detachPending(url, taskLeaf), true, "the timed-out detach is pending");
        // The range waits for its detach, and its leaf still holds the row: nothing deletes rows one by one.
        // guarantee: H1
        assert.equal(await rowsOf(url, taskLeaf, shortUuid), 1, "the row left its leaf before the detach");
      } finally {
        await reader.release();
      }

      // The purge of the pinned workflow leaf removes the ended tree without a child, row by row. The tree of the
      // parent has an open child, so its ended root stays past its period.
      await harness.waitUntil(() => rowGone(url, "perennial_workflow_runs", loneUuid), {
        bound: PURGE_BOUND,
        what: "the ended lone run purged from the pinned leaf",
      });
      // guarantee: H1
      assert.equal(await rowsOf(url, "perennial_workflow_runs", loneUuid), 0, "the ended lone run is in the pinned leaf");
      // guarantee: H9
      assert.equal(await rowsOf(url, "perennial_workflow_runs", parentUuid), 1, "the parent of an open child was purged");
      const parentState = await app.state(parentRun);

      assert.equal(parentState.kind, "FOUND", JSON.stringify(parentState));

      if (parentState.kind !== "FOUND") {
        return;
      }

      assert.ok(
        parentState.value.state.kind === "ENDED" && parentState.value.state.end === "COMPLETED",
        JSON.stringify(parentState),
      );
      const childState = await app.state(heldChild);

      assert.ok(childState.kind === "FOUND" && childState.value.state.kind === "OPEN", JSON.stringify(childState));

      const sentGo = await app.signal(heldChild, Go, { label: "family" }, { matchKey: "family" });

      assert.equal(sentGo.kind, "SIGNALED", JSON.stringify(sentGo));
      assert.deepEqual(
        await helpers.waitForEnd(app, heldChild, { bound: harness.STEP_BOUND }),
        { kind: "COMPLETED", value: { label: "family" } },
      );
      await harness.waitUntil(() => stateIs(url, taskRange, 4), {
        bound: RETENTION_CHECK_BOUND,
        what: "the short task range dropped",
      });
      await harness.waitUntil(() => stateIs(url, keyedRange, 4), {
        bound: RETENTION_CHECK_BOUND,
        what: "the keyed workflow range dropped",
      });
      await harness.waitUntil(() => familyClosed(url, familyRange), {
        bound: RETENTION_CHECK_BOUND,
        what: "the workflow family range closed after the child ended",
      });
      assert.equal((await rangeState(url, familyRange))[0], 2, JSON.stringify(await rangeState(url, familyRange)));

      assert.equal(await rowsOf(url, "perennial_task_runs", shortUuid), 0);
      // guarantee: H1
      assert.ok(!(await leafNames(url, `perennial_task_runs_c${String(taskClass)}_%`)).has(taskLeaf), taskLeaf);
      assert.equal(await rowsOf(url, "perennial_task_runs", foreverUuid), 1);
      assert.equal(await foreverRangeCount(url, foreverClass), 0);
      // guarantee: H14
      assert.equal(await rowsOf(url, "perennial_task_runs", foreverUuid), 1);
      assert.equal(await rowsOf(url, "perennial_workflow_runs", keyedUuid), 0);

      const replay = await harness.whenRangeOpen(() =>
        app.startKeyed(prog.keyedFlow, { label: "keyed" }, { key: when })
      );

      // guarantee: S9
      assert.ok(
        replay.kind === "ALREADY_STARTED"
        && invariants.isSameId(replay.run.id, keyedRun.id),
        JSON.stringify(replay),
      );

      // The same for a keyed task send: the task record left history with its leaf.
      assert.equal(await rowsOf(url, "perennial_task_runs", keyedTaskUuid), 0);

      const taskReplay = await harness.whenRangeOpen(() =>
        app.sendKeyed(prog.keyedTask, { label: "keyed-task" }, { key: taskWhen })
      );

      // guarantee: S9
      assert.ok(
        taskReplay.kind === "ALREADY_SENT"
        && invariants.isSameId(taskReplay.run.id, keyedTaskRun.id),
        `the keyed task send did not replay: ${JSON.stringify(taskReplay)}`,
      );
      assert.deepEqual(
        (await ledger.bodyStarts(url, "ret01_keyed_task")).map((start) => start.key),
        ["keyed-task"],
      );

      const exitCode = await liveWorker.terminate();

      assert.equal(exitCode, 0, `${String(exitCode)}: ${liveWorker.logTail()}`);
      assert.deepEqual(await liveWorker.leakedChildren(), []);
    } finally {
      if (worker !== undefined && worker.alive()) {
        await worker.terminate();
      }

      await rt.close();
    }
  });
}, 600_000);

/** Wait until the range is dropped, then let the pass that dropped it reach its other ranges. */
async function dropPassDropped(url: string, rangeId: number, what: string): Promise<void> {
  await harness.waitUntil(() => stateIs(url, rangeId, 4), { bound: RETENTION_CHECK_BOUND, what });
  await sleep(DROP_PASS_SETTLE_MS);
}

test("ret_01_each_record_lives_its_class_period_after_its_range_closes_and_a_forever_record_stays", async () => {
  await harness.withScenario("ret01_periods", async ({ url, workers }) => {
    const prog = periodsProgram();
    const created = await H.TestRuntime.create(prog.definitions, { url });

    assert.equal(created.kind, "OK", JSON.stringify(created));

    if (created.kind !== "OK") {
      return;
    }

    const rt = created.value;
    let worker: harness.WorkerProcess | undefined;

    try {
      const app = rt.app;

      const sendTask = async (task: H.TaskDefinition<PeriodIn, PeriodOut, never>, label: string) => {
        const sent = await harness.whenRangeOpen(() => app.send(task, { label }));

        assert.equal(sent.kind, "SENT", JSON.stringify(sent));

        if (sent.kind !== "SENT") {
          throw new Error(JSON.stringify(sent));
        }

        return sent.run;
      };

      const defaultRun = await sendTask(prog.defaultTask, "default");
      const twoDayRun = await sendTask(prog.twoDayTask, "two");
      const monthRun = await sendTask(prog.monthTask, "month");
      const twentyFiveDayRun = await sendTask(prog.twentyFiveDayTask, "twenty-five");
      const foreverRun = await sendTask(prog.foreverTask, "forever");
      const started = await harness.whenRangeOpen(() => app.start(prog.monthFlow, { label: "flow" }));

      assert.equal(started.kind, "STARTED", JSON.stringify(started));

      if (started.kind !== "STARTED") {
        return;
      }

      const flowRun = started.run;
      const idle = await rt.runUntilIdle({ maxItems: 1_000 });

      assert.equal(idle.kind, "OK", JSON.stringify(idle));

      for (
        const [run, label] of [
          [defaultRun, "default"],
          [twoDayRun, "two"],
          [monthRun, "month"],
          [twentyFiveDayRun, "twenty-five"],
          [foreverRun, "forever"],
        ] as const
      ) {
        assert.deepEqual(
          await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND }),
          { kind: "COMPLETED", value: { label } },
        );
      }

      assert.deepEqual(
        await helpers.waitForEnd(app, flowRun, { bound: harness.STEP_BOUND }),
        { kind: "COMPLETED", value: { label: "flow" } },
      );

      const defaultUuid = taskRunIdToUuid(defaultRun.id);
      const monthUuid = taskRunIdToUuid(monthRun.id);
      const foreverUuid = taskRunIdToUuid(foreverRun.id);
      const flowUuid = workflowRunIdToUuid(flowRun.id);
      // An unset retention takes a class with a period, not forever.
      const defaultClass = await classOf(url, "perennial_task_runs", defaultUuid);

      // guarantee: H14
      assert.equal((await retentionRows(url, defaultClass))[0], PERIOD_CLASS_KIND, "an unset retention is not a period class");
      const [, defaultRange] = await rangeOf(url, "perennial_task_runs", defaultUuid);
      const [, twoDayRange] = await rangeOf(url, "perennial_task_runs", taskRunIdToUuid(twoDayRun.id));
      const [, monthRange] = await rangeOf(url, "perennial_task_runs", monthUuid);
      const [, twentyFiveDayRange] = await rangeOf(url, "perennial_task_runs", taskRunIdToUuid(twentyFiveDayRun.id));
      const [, flowRange] = await rangeOf(url, "perennial_workflow_runs", flowUuid);

      const liveWorker = workers.start(PERIODS_LOCATOR, { name: "w1" });

      worker = liveWorker;
      await helpersH.liveWorkerId(app, liveWorker.pid);

      const advance = async (days: number) => {
        const advanced = await rt.clock.advance(H.Duration.days(days));

        assert.equal(advanced.kind, "OK", JSON.stringify(advanced));
      };

      // Three days: every range with a period is past its upper id and closes, and each record is 3 days old. A range is
      // dropped a period after that close. A purge may delete the rows of a closed range a period after their end, so
      // each read of a record that stays comes at an age inside its period.
      await advance(3);

      for (const rangeId of [defaultRange, twoDayRange, monthRange, twentyFiveDayRange, flowRange]) {
        await harness.waitUntil(() => stateIs(url, rangeId, 2), {
          bound: RETENTION_CHECK_BOUND,
          what: `range ${String(rangeId)} closed`,
        });
      }

      // Age 6, 3 days after the close: the 2-day range drops. The default record is inside its 7 days.
      await advance(3);
      await dropPassDropped(url, twoDayRange, "the 2-day range dropped");
      // guarantee: H1
      assert.equal(
        await rowsOf(url, "perennial_task_runs", defaultUuid),
        1,
        `the default record left inside 7 days: ${await rangeFacts(url, defaultRange)}`,
      );

      // Age 11, 8 days after the close: past the default period.
      await advance(5);
      await harness.waitUntil(() => stateIs(url, defaultRange, 4), {
        bound: RETENTION_CHECK_BOUND,
        what: "the range of the default record dropped after 7 days",
      });
      // guarantee: H1
      assert.equal(
        await rowsOf(url, "perennial_task_runs", defaultUuid),
        0,
        `the default record is there after 7 days: ${await rangeFacts(url, defaultRange)}`,
      );
      // guarantee: H14
      assert.equal(await rowsOf(url, "perennial_task_runs", foreverUuid), 1, "the forever record left");

      // Age 29, 26 days after the close: the 25-day range drops. The 30-day task and workflow records are inside theirs.
      await advance(18);
      await dropPassDropped(url, twentyFiveDayRange, "the 25-day range dropped");
      // guarantee: H1
      assert.equal(
        await rowsOf(url, "perennial_task_runs", monthUuid),
        1,
        `a 30-day task record left inside 30 days: ${await rangeFacts(url, monthRange)}`,
      );
      assert.equal((await rangeState(url, monthRange))[0], 2, await rangeFacts(url, monthRange));
      // guarantee: H9
      assert.equal(
        await rowsOf(url, "perennial_workflow_runs", flowUuid),
        1,
        `a 30-day workflow run left inside 30 days: ${await rangeFacts(url, flowRange)}`,
      );
      assert.equal((await rangeState(url, flowRange))[0], 2, await rangeFacts(url, flowRange));
      // guarantee: H14
      assert.equal(await rowsOf(url, "perennial_task_runs", foreverUuid), 1, "the forever record left");
      // The record of the unset retention had the default class of 7 days.
      assert.deepEqual(await retentionRows(url, defaultClass), [PERIOD_CLASS_KIND, DEFAULT_PERIOD_DAYS]);

      const exitCode = await liveWorker.terminate();

      assert.equal(exitCode, 0, `${String(exitCode)}: ${liveWorker.logTail()}`);
      assert.deepEqual(await liveWorker.leakedChildren(), []);
    } finally {
      if (worker !== undefined && worker.alive()) {
        await worker.terminate();
      }

      await rt.close();
    }
  });
}, 600_000);
