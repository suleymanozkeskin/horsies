// The send and the workflow start under faults, with a built addon and a database. No worker runs.
//
// - A reply that the server committed and the client never read (a proxy drops it): `app.resend` and
//   `app.resendStart` give the first send's task and the first start's workflow, and the database holds one row.
// - A resend that a dropped history partition refuses (SQLSTATE `55H01`) is `ENQUEUE_FAILED` and retryable; the resend
//   after the partition is created again gives the first send's task.
// - A send that fails its contract writes no row.
// - Concurrent starts of one workflow id write one workflow.
//
// Runs only where a built addon exists (`HORSIES_NATIVE_ADDON_PATH`) and `HORSIES_TEST_DATABASE_URL` names a
// throwaway PostgreSQL server that the role may create databases on.

import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { describe, test } from "node:test";

import {
  defineTask,
  type Horsies,
  type TaskSendError,
  WorkflowId,
} from "../../../horsies/src/index.ts";
import type { RetryableSendError } from "../../../horsies/src/send/errors.ts";
import { appCoreHandle } from "../../../horsies/src/app/core-access.ts";
import { appInternals } from "../../../horsies/src/app/internals.ts";
import { requireDevAddon } from "../../../horsies/src/native/dev-addon.ts";
import type { TaskHandle } from "../../../horsies/src/read/handle.ts";
import { h } from "../../../horsies/src/wire/public.ts";
import type { Result } from "../../../horsies/src/wire/result.ts";
import {
  createDatabase,
  dropDatabase,
  openDatabaseSession,
  type ServerSettings,
  serverSettings,
  settingsRefusedText,
  type TestDatabase,
} from "../../e2e/support/database.ts";
import type { PostgresSession } from "../../e2e/support/postgres/client.ts";
import { postgresErrorText } from "../../e2e/support/postgres/client.ts";
import { closeApp, sentApp, sentTask, sentWorkflow } from "./sent-support.ts";
import { type ReplyLossProxy, startReplyLossProxy } from "./reply-loss-proxy.ts";

// The addon of these tests is the dev build that HORSIES_NATIVE_ADDON_PATH names.
void requireDevAddon();

/** The SQL text that the core's send statement holds. The proxy drops the reply of the turn that executes it. */
const SEND_STATEMENT_FRAGMENT = "horsies_enqueue_task";

/** The SQL text that the core's workflow start statement holds. */
const START_STATEMENT_FRAGMENT = "horsies_workflow_start";

/** The starts that run at once in the concurrent-start tests: more than the 5 connections of the test pool. */
const CONCURRENT_STARTS = 8;

/** A task that the apps of the tests do not list. */
const unlistedTask = defineTask({ name: "send_fault_unlisted_probe", input: { n: h.int() }, output: h.int() });

type World = {
  readonly server: ServerSettings;
  readonly database: TestDatabase;
  readonly session: PostgresSession;
};

let world: World;

/** The first value of the first row of `sql`, as a number. Fails the test on a database error. */
async function countOf(subject: string, sql: string): Promise<number> {
  const rows = await world.session.query(sql);

  if (!rows.ok) {
    assert.fail(`${subject}: ${postgresErrorText(rows.error)}`);
  }

  const value = rows.value.rows[0]?.[0];

  const count = Number(value ?? Number.NaN);

  assert.ok(Number.isInteger(count), `${subject}: the count is an integer`);

  return count;
}

/** The number of tasks of `taskId` in the live table and in history. */
async function taskRowsOf(taskId: string): Promise<number> {
  const live = await countOf("live task rows", `SELECT count(*) FROM horsies_tasks WHERE id = '${taskId}'`);
  const history = await countOf("history task rows", `SELECT count(*) FROM horsies_task_history WHERE task_id = '${taskId}'`);

  return live + history;
}

/** The number of workflow rows of `workflowId`. */
async function workflowRowsOf(workflowId: string): Promise<number> {
  return countOf("workflow rows", `SELECT count(*) FROM horsies_workflows WHERE id = '${workflowId}'`);
}

/** The app of the test database; its pool connects to `port` on 127.0.0.1 when `port` is given. */
function appOnPort(port: number | undefined): Horsies {
  const url = new URL(world.database.url);

  if (port !== undefined) {
    url.hostname = "127.0.0.1";
    url.port = String(port);
  }

  return sentApp(url.toString(), "keep");
}

/** The proxy in front of the test server, and the app that connects through it. */
async function proxiedApp(): Promise<{ readonly proxy: ReplyLossProxy; readonly app: Horsies }> {
  const target = new URL(world.database.url);

  assert.ok(target.port !== "", "HORSIES_TEST_DATABASE_URL names a port");

  const proxy = await startReplyLossProxy({ host: target.hostname, port: Number(target.port) });

  return { proxy, app: appOnPort(proxy.port) };
}

function newWorkflowId(): WorkflowId {
  const parsed = WorkflowId.parse(randomUUID());

  assert.ok(parsed.ok, "a random UUID is a workflow id");

  return parsed.value;
}

/** The retryable error of a failed send, or the failed test. */
function enqueueFailedOf<O, E extends string>(sent: Result<TaskHandle<O, E>, TaskSendError<O, E>>): RetryableSendError<O, E> {
  assert.ok(!sent.ok, "the send lost its reply, so it has no handle");

  const { error } = sent;

  assert.ok(error.code === "ENQUEUE_FAILED", `the send error is ENQUEUE_FAILED: ${error.code}`);
  assert.ok(error.retryable, "the lost reply is retryable");

  return error;
}

/** Runs `body` on a new empty database with the schema installed, then drops the database. */
async function withWorld(body: () => Promise<void>): Promise<void> {
  const settings = serverSettings((name) => process.env[name]);

  if (!settings.ok) {
    assert.fail(settingsRefusedText(settings.error));
  }

  const created = await createDatabase(settings.value);

  if (!created.ok) {
    assert.fail(`the new database was not created: ${JSON.stringify(created.error)}`);
  }

  const opened = await openDatabaseSession(settings.value, created.value.name);

  if (!opened.ok) {
    assert.fail(`the session was not opened: ${postgresErrorText(opened.error)}`);
  }

  world = { server: settings.value, database: created.value, session: opened.value };

  try {
    // The schema is installed through the direct URL, so the proxy of a test sees only its sends and starts.
    const direct = appOnPort(undefined);

    assert.equal((await appCoreHandle(appInternals(direct).core).installSchema()).kind, "installed");
    await closeApp(direct);
    await body();
  } finally {
    await world.session.close();

    const dropped = await dropDatabase(world.server, world.database.name);

    assert.ok(dropped.ok, `the database ${world.database.name} was not dropped`);
  }
}

describe("a send whose reply is lost after the commit", () => {
  test("the resend gives the first send's task, and horsies_tasks holds one row", async () =>
    withWorld(async () => {
      const { proxy, app } = await proxiedApp();

      try {
        proxy.dropReplyOfNext(SEND_STATEMENT_FRAGMENT);

        const lost = enqueueFailedOf(await app.send(sentTask, { n: 1 }));

        assert.equal(proxy.droppedCount(), 1, "the proxy dropped one reply");
        assert.equal(await taskRowsOf(lost.taskId), 1, "the server committed the first send");

        const resent = await app.resend(lost);

        assert.ok(resent.ok, `the resend gives a handle: ${resent.ok ? "" : resent.error.code}`);
        assert.equal(resent.value.taskId, lost.taskId);
        assert.equal(await taskRowsOf(lost.taskId), 1, "the resend writes no second row");
        assert.equal(await countOf("rows of the input", `SELECT count(*) FROM horsies_tasks WHERE task_name = '${sentTask.name}' AND id = '${lost.taskId}'`), 1);
      } finally {
        await closeApp(app);
        await proxy.stop();
      }
    }),
  );
});

/** The SQL text of the name of tomorrow's history partition of the default class `standard_30d`. */
const TOMORROWS_LEAF_SQL =
  "SELECT horsies_history_leaf_name('standard_30d', date_trunc('day', now(), 'UTC') + interval '1 day')";

/** Runs `sql` on the session of the test. Fails the test on a database error. */
async function execute(subject: string, sql: string): Promise<void> {
  const rows = await world.session.query(sql);

  if (!rows.ok) {
    assert.fail(`${subject}: ${postgresErrorText(rows.error)}`);
  }
}

/** The first value of the first row of `sql`, as text. Fails the test on a database error. */
async function textOf(subject: string, sql: string): Promise<string> {
  const rows = await world.session.query(sql);

  if (!rows.ok) {
    assert.fail(`${subject}: ${postgresErrorText(rows.error)}`);
  }

  const value = rows.value.rows[0]?.[0];

  if (value === undefined || value === null) {
    assert.fail(`${subject}: the statement gave no text value`);
  }

  return value;
}

describe("a resend that a dropped history partition refuses", () => {
  test("is ENQUEUE_FAILED with the retryable 55H01, and the resend after the partition is created again gives the first send's task", async () =>
    withWorld(async () => {
      const { proxy, app } = await proxiedApp();

      try {
        proxy.dropReplyOfNext(SEND_STATEMENT_FRAGMENT);

        const lost = enqueueFailedOf(await app.send(sentTask, { n: 1 }));
        const leaf = await textOf("the name of tomorrow's partition", TOMORROWS_LEAF_SQL);

        await execute("drop tomorrow's partition out of band", `DROP TABLE ${leaf}`);

        const refused = await app.resend(lost);

        assert.ok(!refused.ok, "the resend met the dropped partition");

        const { error } = refused;

        assert.ok(error.code === "ENQUEUE_FAILED", `the refusal is ENQUEUE_FAILED: ${error.code}`);
        assert.ok(error.retryable, "the refusal is retryable");

        const { cause } = error;

        assert.ok(
          cause.kind === "coreFailure" && cause.failure === "server" && cause.sqlstate === "55H01" && cause.retryable,
          `the cause is the retryable server error 55H01: ${JSON.stringify(cause)}`,
        );

        await execute(
          "create tomorrow's partition again",
          "SELECT horsies_create_history_leaf('standard_30d', date_trunc('day', now(), 'UTC') + interval '1 day')",
        );

        const resent = await app.resend(lost);

        assert.ok(resent.ok, `the resend gives a handle: ${resent.ok ? "" : resent.error.code}`);
        assert.equal(resent.value.taskId, lost.taskId);
        assert.equal(await taskRowsOf(lost.taskId), 1, "the resends write no second row");
      } finally {
        await closeApp(app);
        await proxy.stop();
      }
    }),
  );
});

describe("a send that breaks its contract", () => {
  /** The number of task rows of every name, live and history. */
  async function allTaskRows(): Promise<number> {
    const live = await countOf("live task rows", "SELECT count(*) FROM horsies_tasks");
    const history = await countOf("history task rows", "SELECT count(*) FROM horsies_task_history");

    return live + history;
  }

  test("is refused with VALIDATION_FAILED and leaves zero rows in horsies_tasks", async () =>
    withWorld(async () => {
      const app = appOnPort(undefined);

      try {
        const before = await allTaskRows();

        // SAFETY: a JavaScript caller can pass a value that the static type refuses; the send must refuse it.
        const wrongType = await app.send(sentTask, { n: "one" } as never);
        // SAFETY: as above, a missing field.
        const missingField = await app.send(sentTask, {} as never);
        // SAFETY: as above, a positional form of the input.
        const positional = await app.send(sentTask, [1] as never);
        const unlisted = await app.send(unlistedTask, { n: 1 });
        const badOption = await app.send(sentTask, { n: 1 }, { delaySeconds: -1 });
        const outcomes = [wrongType, missingField, positional, unlisted, badOption].map((sent) => (sent.ok ? "sent" : sent.error.code));

        assert.deepEqual(outcomes, Array.from({ length: 5 }, () => "VALIDATION_FAILED"));
        assert.equal(await allTaskRows(), before, "no refused send wrote a row");
        assert.equal(await countOf("live task rows", "SELECT count(*) FROM horsies_tasks"), 0);
      } finally {
        await closeApp(app);
      }
    }),
  );
});

describe("a workflow start whose reply is lost after the commit", () => {
  test("resendStart gives the first start's workflow, and horsies_workflows holds one row", async () =>
    withWorld(async () => {
      const { proxy, app } = await proxiedApp();

      try {
        const workflowId = newWorkflowId();

        proxy.dropReplyOfNext(START_STATEMENT_FRAGMENT);

        const lost = await app.start(sentWorkflow, { who: "lost" }, { workflowId });

        assert.ok(!lost.ok && lost.error.code === "ENQUEUE_FAILED", `the start lost its reply: ${lost.ok ? "started" : lost.error.code}`);
        assert.equal(proxy.droppedCount(), 1, "the proxy dropped one reply");
        assert.equal(await workflowRowsOf(workflowId), 1, "the server committed the first start");

        const resent = await app.resendStart(lost.error);

        assert.ok(resent.ok, `the resend gives a handle: ${resent.ok ? "" : resent.error.code}`);
        assert.equal(resent.value.workflowId, workflowId);
        assert.equal(await workflowRowsOf(workflowId), 1, "the resend writes no second workflow");
      } finally {
        await closeApp(app);
        await proxy.stop();
      }
    }),
  );
});

describe("concurrent starts of one workflow id", () => {
  test("with one command give the one workflow to every caller, and write one row", async () =>
    withWorld(async () => {
      const app = appOnPort(undefined);

      try {
        const workflowId = newWorkflowId();

        const starts = await Promise.all(
          Array.from({ length: CONCURRENT_STARTS }, () => app.start(sentWorkflow, { who: "same" }, { workflowId })),
        );

        assert.deepEqual(
          starts.map((started) => (started.ok ? started.value.workflowId : started.error.code)),
          Array.from({ length: CONCURRENT_STARTS }, () => workflowId),
        );
        assert.equal(await workflowRowsOf(workflowId), 1);
        assert.equal(await countOf("node rows", `SELECT count(*) FROM horsies_workflow_tasks WHERE workflow_id = '${workflowId}'`), 1);
      } finally {
        await closeApp(app);
      }
    }),
  );

  test("with two commands give one workflow, and the other command gets WORKFLOW_COMMAND_CONFLICT", async () =>
    withWorld(async () => {
      const app = appOnPort(undefined);

      try {
        const workflowId = newWorkflowId();

        const starts = await Promise.all(
          Array.from({ length: CONCURRENT_STARTS }, (_unused, index) =>
            app.start(sentWorkflow, { who: index % 2 === 0 ? "even" : "odd" }, { workflowId }),
          ),
        );

        const refusals = starts.flatMap((started) => (started.ok ? [] : [started.error.code]));
        const handles = starts.filter((started) => started.ok).length;

        assert.ok(handles >= CONCURRENT_STARTS / 2, `the winner's command has ${String(CONCURRENT_STARTS / 2)} handles: ${String(handles)}`);
        assert.ok(
          refusals.every((code) => code === "WORKFLOW_COMMAND_CONFLICT"),
          `each refusal is WORKFLOW_COMMAND_CONFLICT: ${refusals.join(",")}`,
        );
        assert.equal(handles + refusals.length, CONCURRENT_STARTS);
        assert.equal(await workflowRowsOf(workflowId), 1);
        assert.equal(await countOf("node rows", `SELECT count(*) FROM horsies_workflow_tasks WHERE workflow_id = '${workflowId}'`), 1);
      } finally {
        await closeApp(app);
      }
    }),
  );
});
