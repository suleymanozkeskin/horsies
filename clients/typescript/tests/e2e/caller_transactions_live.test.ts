// Live-worker e2e tests of the calls in a caller transaction (node-postgres, postgres.js; the outbox form).
//
// One live worker serves the file. A commit makes the call happen exactly once (one run, one execution marker); a
// rollback makes it never happen (no run, no marker, no outbox row). A held call is read by `app.callAnswer`, and the
// stored text of a held call reads back (`DeferredCall.parse`) and gives the same answer with refs that carry the
// definition of their runs.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { closeSync, existsSync, mkdtempSync, openSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, test } from "node:test";

import { Client } from "pg";

import {
  DeferredCall,
  DurableRunRef,
  Duration,
  Horsies,
  ignore,
  Once,
  TaskRunRef,
  type CallerTransaction,
} from "../../horsies/src/index.ts";
import {
  APP_DATABASE_NAME,
  DEFINITIONS,
  GO,
  TX_EFFECT,
  TX_FAIL,
  TX_FLOW,
  TX_FLOW_FAIL,
  TX_GRAPH,
  TX_WAIT,
  type EffectInput,
} from "../support/caller_tx_defs.ts";
import { taskRunIdToUuid, workflowRunIdToUuid } from "../../horsies/src/engine/ids.ts";
import { adminDatabaseUrl, createTestDatabase, testDatabasePrefix } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;


/** A run of `TX_FLOW`. */
type StartedFlowRun = DurableRunRef<EffectInput, { readonly out: string }, never>;

const ANSWER_WAIT_MS = 30_000;
const RUN_WAIT = Duration.seconds(20);
const POLL_PAUSE_MS = 200;
const WORKER_LIVE_WAIT_MS = 30_000;
const WORKER_STOP_WAIT_MS = 20_000;

/** The claim poll of a worker (`CLAIM_POLL_INTERVAL` of the core): its claim turns drain every owed notice at least this often. */
const CLAIM_POLL_MS = 5_000;

/** A held call that the relay notice of its commit wakes is applied well before the claim poll: half of it. */
const NOTICE_APPLY_BOUND_MS = CLAIM_POLL_MS / 2;

/** The answer poll of the apply-time test: short against its bound. */
const APPLY_POLL_PAUSE_MS = 20;

/** The check interval of the recovery turn of a worker (the core's default `check_interval_micros`,
 * `core/src/core/config/recovery.rs`): its first full recovery turn, which relays every queued held command, comes one
 * interval after it serves. */
const RECOVERY_CHECK_INTERVAL_MS = 30_000;

const WORKER_SCRIPT = path.resolve(import.meta.dirname, "caller_tx_worker.ts");

interface LiveEnv {
  readonly dbUrl: string;
  readonly appDbUrl: string;
  readonly markerDir: string;
}

let env: LiveEnv | undefined;

function liveEnv(): LiveEnv {
  assert.ok(env !== undefined, "the live environment is not open");

  return env;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function newApp(live: LiveEnv): Horsies {
  const created = Horsies.create(DEFINITIONS, {
    database: { url: live.dbUrl },
    appDatabases: [
      { name: APP_DATABASE_NAME, url: live.appDbUrl, relayWake: { kind: "POLL", every: Duration.milliseconds(100) } },
    ],
  });

  assert.equal(created.kind, "OK", JSON.stringify(created));

  // SAFETY: the kind is "OK", asserted above.
  return (created as { readonly value: Horsies }).value;
}

/** Repeats a write that the core answered with a `LATER` reason (a worker that has just become live may not have opened the id ranges of today). */
async function untilWritten<O extends { readonly kind: string }>(call: () => Promise<O>): Promise<O> {
  const deadline = Date.now() + ANSWER_WAIT_MS;
  let outcome = await call();

  // SAFETY: the test reads the reason of a failed write by the field that the kind names.
  while ((outcome as { readonly reason?: { readonly retry?: string } }).reason?.retry === "LATER" && Date.now() < deadline) {
    await sleep(POLL_PAUSE_MS);
    outcome = await call();
  }

  return outcome;
}

/** Waits for the worker, then runs one task and one workflow: a new worker opens the id ranges of today with the first
 * runs, and a call in a caller transaction needs an open range. */
async function waitForLiveWorker(app: Horsies, exited: () => boolean, markerDir: string): Promise<void> {
  const deadline = Date.now() + WORKER_LIVE_WAIT_MS;
  let live = false;

  while (!live && Date.now() < deadline) {
    assert.ok(!exited(), "the worker exited before it was live");

    const health = await app.ops.health();

    live = health.kind === "FOUND" && health.value.workers.some((worker) => worker.state === "LIVE");

    if (!live) {
      await sleep(POLL_PAUSE_MS);
    }
  }

  assert.ok(live, `the worker was not live within ${String(WORKER_LIVE_WAIT_MS)} ms`);

  const warm = { label: "warm-up", markerDir };
  const sent = await untilWritten(() => app.send(TX_EFFECT, warm));
  const started = await untilWritten(() => app.start(TX_FLOW, warm));

  assert.equal(sent.kind, "SENT");
  assert.equal(started.kind, "STARTED");

  if (sent.kind === "SENT") {
    ignore(await app.wait(sent.run, { maxWait: RUN_WAIT }));
  }
}

/** A database of this run; `drop` ends its sessions and drops it. */
async function createDatabase(label: string): Promise<{ readonly url: string; readonly drop: () => Promise<void> }> {
  const name = `${testDatabasePrefix()}${label}_${String(Date.now())}_${String(Math.floor(Math.random() * 1_000_000))}`;
  const admin = new Client({ connectionString: adminDatabaseUrl() });

  await admin.connect();

  try {
    await createTestDatabase(admin, name);
  } finally {
    await admin.end();
  }

  const parsed = new URL(adminDatabaseUrl());

  parsed.pathname = `/${name}`;

  return {
    url: parsed.toString(),
    drop: async (): Promise<void> => {
      const dropper = new Client({ connectionString: adminDatabaseUrl() });

      await dropper.connect();

      try {
        await dropper.query("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()", [name]);
        await dropper.query(`DROP DATABASE IF EXISTS "${name}"`);
      } finally {
        await dropper.end();
      }
    },
  };
}

/** Installs the outbox table of a fresh app database with the one horsies call. */
async function installOutboxViaCall(live: LiveEnv): Promise<void> {
  const app = newApp(live);

  try {
    const outcome = await app.ops.installOutbox(APP_DATABASE_NAME);

    assert.equal(outcome.kind, "OUTBOX_INSTALLED", JSON.stringify(outcome));
  } finally {
    await app.close();
  }
}

/** A worker process of the caller-transaction app. */
interface WorkerProcess {
  /** Whether the process exited. */
  readonly exited: () => boolean;
  /** Stops the process: SIGTERM, then SIGKILL after the stop wait. */
  readonly stop: () => Promise<void>;
}

/** The file where the notice handler of the worker writes one line for each refused held call. */
function refusedCallsPath(live: LiveEnv): string {
  return path.join(live.markerDir, "refused-calls.log");
}

function refusedCallLines(): string[] {
  const file = refusedCallsPath(liveEnv());

  return existsSync(file) ? readFileSync(file, "utf8").split("\n").filter((line) => line !== "") : [];
}

/** Starts the worker process of `live`; its output goes to `logPath` (a pipe that nobody reads wedges the worker).
 * With `withAppDatabase` false the worker serves the horsies database only, to install its schema. */
function spawnWorker(live: LiveEnv, logPath: string, withAppDatabase = true): WorkerProcess {
  const logFd = openSync(logPath, "w");

  const child = spawn(process.execPath, [WORKER_SCRIPT], {
    env: {
      ...process.env,
      HORSIES_E2E_DB_URL: live.dbUrl,
      HORSIES_E2E_APP_DB_URL: withAppDatabase ? live.appDbUrl : "",
      HORSIES_E2E_REFUSED_CALLS: refusedCallsPath(live),
    },
    stdio: ["ignore", logFd, logFd],
  });

  let exited = false;

  const gone = new Promise<void>((resolve) => {
    child.once("exit", () => {
      exited = true;
      resolve();
    });
  });

  return {
    exited: () => exited,
    stop: async (): Promise<void> => {
      if (!exited) {
        child.kill("SIGTERM");
        await Promise.race([gone, sleep(WORKER_STOP_WAIT_MS)]);
      }

      if (!exited) {
        child.kill("SIGKILL");
        await gone;
      }

      closeSync(logFd);
    },
  };
}

let stopWorker: (() => Promise<void>) | undefined;
let dropDatabases: (() => Promise<void>) | undefined;

before(async () => {
  const main = await createDatabase("ctx_main");
  const appDatabase = await createDatabase("ctx_app");

  dropDatabases = async (): Promise<void> => {
    await main.drop();
    await appDatabase.drop();
  };

  const markerDir = mkdtempSync(path.join(tmpdir(), "horsies-caller-tx-"));
  const live = { dbUrl: main.url, appDbUrl: appDatabase.url, markerDir };

  // A worker without an app database installs the horsies schema, so the application installs the outbox table
  // before the worker that serves the app database starts.
  const schemaWorker = spawnWorker(live, path.join(markerDir, "schema-worker.log"), false);
  const schemaProbe = newApp(live);

  try {
    await waitForLiveWorker(schemaProbe, schemaWorker.exited, markerDir);
  } finally {
    await schemaProbe.close();
    await schemaWorker.stop();
  }

  await installOutboxViaCall(live);
  const worker = spawnWorker(live, path.join(markerDir, "worker.log"));

  stopWorker = async (): Promise<void> => {
    await worker.stop();
    rmSync(markerDir, { recursive: true, force: true });
  };

  const probe = newApp(live);

  try {
    await waitForLiveWorker(probe, worker.exited, markerDir);
  } finally {
    await probe.close();
  }

  env = live;
});

after(async () => {
  await stopWorker?.();
  await dropDatabases?.();
});

// --- Reading the world: markers, runs, outbox rows

function markers(label: string, live: LiveEnv = liveEnv()): string[] {
  return readdirSync(live.markerDir)
    .filter((name) => name.startsWith(`${label}.`))
    .sort();
}

async function countRows(url: string, sql: string, params: readonly unknown[]): Promise<number> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    const result = await client.query(sql, [...params]);

    return Number((result.rows[0] as { readonly n: string | number }).n);
  } finally {
    await client.end();
  }
}

function taskRunRows(runId: string): Promise<number> {
  return countRows(liveEnv().dbUrl, "SELECT count(*)::int AS n FROM horsies.horsies_task_runs WHERE id = $1", [runId]);
}

function workflowRunRows(runId: string): Promise<number> {
  return countRows(liveEnv().dbUrl, "SELECT count(*)::int AS n FROM horsies.horsies_workflow_runs WHERE id = $1", [runId]);
}

function outboxRows(): Promise<number> {
  return countRows(liveEnv().appDbUrl, "SELECT count(*)::int AS n FROM public.horsies_app_outbox", []);
}

interface Pending {
  readonly kind: "CALL_NOT_COMMITTED_YET" | "CALL_NOT_YET_APPLIED" | "CALL_NOT_COMMITTED";
}

function isPending(answer: { readonly kind: string }): answer is Pending {
  return (
    answer.kind === "CALL_NOT_COMMITTED_YET" || answer.kind === "CALL_NOT_YET_APPLIED" || answer.kind === "CALL_NOT_COMMITTED"
  );
}

/** The answer of a held call, once horsies applied it. */
async function answerOf<A extends { readonly kind: string }>(read: () => Promise<A>, what: string): Promise<A> {
  const deadline = Date.now() + ANSWER_WAIT_MS;
  let answer = await read();

  while (isPending(answer)) {
    assert.ok(Date.now() < deadline, `${what}: still ${answer.kind} after ${String(ANSWER_WAIT_MS)} ms`);
    await sleep(POLL_PAUSE_MS);
    answer = await read();
  }

  return answer;
}

/** Parses the stored text of a held call and fails the test when the text is not a held call. */
function parseHeldCall(text: string): DeferredCall {
  const parsed = DeferredCall.parse(text);

  assert.equal(parsed.kind, "OK", JSON.stringify(parsed));

  if (parsed.kind !== "OK") {
    assert.fail(`the stored text did not parse as a held call: ${JSON.stringify(parsed)}`);
  }

  return parsed.value;
}

async function until(read: () => number, wanted: number, what: string): Promise<void> {
  const deadline = Date.now() + ANSWER_WAIT_MS;

  while (read() !== wanted) {
    assert.ok(Date.now() < deadline, `${what}: ${String(read())} markers, wanted ${String(wanted)}`);
    await sleep(POLL_PAUSE_MS);
  }
}

function effect(label: string): EffectInput {
  return { label, markerDir: liveEnv().markerDir };
}

function onceOf(label: string): ReturnType<typeof Once> {
  return Once(`key-${label}`, { keep: Duration.days(1) });
}

class RollBack extends Error {}

type Form = "horsies" | "outbox";

const FORMS: readonly Form[] = ["horsies", "outbox"];

/** Runs `call` in a caller transaction of `form` on the databases of `live`, then commits (the body returns) or rolls
 * back (the body throws). */
async function inTransaction<T>(
  app: Horsies,
  form: Form,
  commit: boolean,
  call: (tx: CallerTransaction<Client>) => Promise<T>,
  live: LiveEnv = liveEnv(),
): Promise<T> {
  const client = new Client({ connectionString: form === "horsies" ? live.dbUrl : live.appDbUrl });
  const results: T[] = [];

  await client.connect();

  try {
    const body = async (tx: CallerTransaction<Client>): Promise<string> => {
      results.push(await call(tx));

      if (!commit) {
        throw new RollBack("roll back");
      }

      return "done";
    };

    try {
      const outcome =
        form === "horsies"
          ? await app.inTransaction(client, (tx) => body(tx))
          : // SAFETY: the outbox transaction has the calls of the caller transaction that these tests make; each gives a held outcome.
            await app.inTransaction(client, { database: APP_DATABASE_NAME }, (tx) =>
              body(tx as unknown as CallerTransaction<Client>),
            );

      assert.equal(outcome.kind, commit ? "COMMITTED" : "ROLLED_BACK", JSON.stringify(outcome));
    } catch (error) {
      assert.ok(!commit && error instanceof RollBack, `unexpected failure of the transaction: ${String(error)}`);
    }
  } finally {
    await client.end();
  }

  assert.equal(results.length, 1);

  // SAFETY: the body pushed its result before it returned or threw.
  return results[0] as T;
}

/** The calls without a key of a transaction of `form`. The horsies form applies them in the transaction; the outbox form
 * has only calls that are held until the commit. */
function unkeyedCalls(tx: CallerTransaction<Client>, form: Form): CallerTransaction<Client>["now"] {
  switch (form) {
    case "horsies":
      return tx.now;
    case "outbox":
      // SAFETY: `inTransaction` gives the outbox transaction in this form; its `afterCommit` has the same calls without a key.
      return tx.afterCommit as unknown as CallerTransaction<Client>["now"];
  }
}

function asOutcome(value: unknown): { readonly kind: string; readonly [key: string]: any } {
  // SAFETY: the tests read the outcome fields that the kind names.
  return value as { readonly kind: string; readonly [key: string]: any };
}

describe("installOutbox on a fresh app database", () => {
  test("creates the outbox table once, reports it current, refuses an old table with the action to take, and refuses an unknown name", async () => {
    const appDatabase = await createDatabase("ctx_install_app");
    const markerDir = mkdtempSync(path.join(tmpdir(), "horsies-install-outbox-"));
    const live = { dbUrl: liveEnv().dbUrl, appDbUrl: appDatabase.url, markerDir };

    try {
      const app = newApp(live);

      try {
        const first = await app.ops.installOutbox(APP_DATABASE_NAME);

        assert.equal(first.kind, "OUTBOX_INSTALLED", JSON.stringify(first));
        assert.equal(await countRows(appDatabase.url, "SELECT count(*)::int AS n FROM public.horsies_app_outbox", []), 0);
        const second = await app.ops.installOutbox(APP_DATABASE_NAME);

        assert.equal(second.kind, "OUTBOX_ALREADY_CURRENT", JSON.stringify(second));
        const unknown = await app.ops.installOutbox("not_declared");

        assert.equal(unknown.kind, "OUTBOX_NOT_INSTALLED", JSON.stringify(unknown));

        if (unknown.kind === "OUTBOX_NOT_INSTALLED") {
          assert.equal(unknown.reason.kind, "INVALID_CALL", JSON.stringify(unknown.reason));
          assert.equal((unknown.reason as { readonly code?: string }).code, "APP_DATABASE_NOT_IN_CONFIG");
        }

        const conn = new Client({ connectionString: appDatabase.url });

        await conn.connect();

        try {
          await conn.query("DROP TABLE public.horsies_app_outbox");
          await conn.query(
            "CREATE TABLE public.horsies_app_outbox (command_id uuid PRIMARY KEY, kind smallint NOT NULL)",
          );
        } finally {
          await conn.end();
        }

        const old = await app.ops.installOutbox(APP_DATABASE_NAME);

        assert.equal(old.kind, "OUTBOX_NOT_INSTALLED", JSON.stringify(old));

        if (old.kind === "OUTBOX_NOT_INSTALLED") {
          assert.equal(old.reason.kind, "DEPLOY_ERROR", JSON.stringify(old.reason));
          assert.equal((old.reason as { readonly code?: string }).code, "APP_DATABASE_OUTBOX_SCHEMA_OLD");
          assert.match((old.reason as { readonly detail?: string }).detail ?? "", /pre-1\.0.*drop.*install_outbox/);
        }
      } finally {
        await app.close();
      }
    } finally {
      await appDatabase.drop();
      rmSync(markerDir, { recursive: true, force: true });
    }
  });
});

describe("caller transactions on a live worker", () => {
  for (const form of FORMS) {
    for (const keyed of [false, true]) {
      test(`send, ${keyed ? "keyed" : "unkeyed"}, on the ${form} form: a commit runs once, a rollback never exists`, { timeout: TEST_TIMEOUT_MS }, async () => {
        const app = newApp(liveEnv());

        try {
          for (const commit of [true, false]) {
            const label = `send-${form}-${keyed ? "keyed" : "unkeyed"}-${commit ? "commit" : "rollback"}`;

            const outcome = asOutcome(
              await inTransaction(
                app,
                form,
                commit,
                (tx): Promise<unknown> =>
                  keyed ? tx.afterCommit.sendKeyed(TX_EFFECT, effect(label), { key: onceOf(label) }) : unkeyedCalls(tx, form).send(TX_EFFECT, effect(label)),
              ),
            );

            if (commit) {
              let run: TaskRunRef<EffectInput, { readonly done: string }, never> = outcome["run"];

              if (outcome.kind === "SENT_ON_COMMIT") {
                assert.ok(form === "horsies" && !keyed);
              } else {
                assert.equal(outcome.kind, "SEND_HELD");
                assert.equal(outcome["call"].kind, keyed ? "SEND_KEYED" : "SEND");

                const answer = asOutcome(await answerOf(() => app.callAnswer(outcome["call"]), `callAnswer of ${label}`));

                assert.equal(answer.kind, "SENT");
                assert.equal(answer["alreadySent"], false);
                assert.equal(answer["run"].id.toText(), run.id.toText());
                assert.equal(answer["run"].taskName, TX_EFFECT.name);
                run = answer["run"];
              }

              const done = await app.wait(run, { maxWait: RUN_WAIT });

              assert.deepEqual(done.kind === "COMPLETED" ? done.value : done, { done: label });
              assert.equal(await taskRunRows(taskRunIdToUuid(run.id)), 1);
              assert.equal(markers(label).length, 1);
            } else {
              const run = outcome["run"];

              assert.equal(await taskRunRows(taskRunIdToUuid(run.id)), 0);
              assert.equal(markers(label).length, 0);

              if (form === "outbox") {
                assert.equal(await outboxRows(), 0);
              }

              if (outcome.kind === "SEND_HELD") {
                const answer = asOutcome(await app.callAnswer(outcome["call"]));

                assert.ok(
                  answer.kind === "CALL_NOT_COMMITTED" || answer.kind === "CALL_NOT_COMMITTED_YET",
                  JSON.stringify(answer),
                );
              }
            }
          }
        } finally {
          await app.close();
        }
      });
    }
  }

  test("a keyed send in two committed transactions runs once, and the second answer says already sent", { timeout: TEST_TIMEOUT_MS }, async () => {
    const app = newApp(liveEnv());
    const label = "send-keyed-twice";

    try {
      const call = (tx: CallerTransaction<Client>): Promise<unknown> =>
        tx.afterCommit.sendKeyed(TX_EFFECT, effect(label), { key: onceOf(label) });

      const first = asOutcome(await inTransaction(app, "horsies", true, call));
      const firstAnswer = asOutcome(await answerOf(() => app.callAnswer(first["call"]), "first call"));

      assert.equal(firstAnswer.kind, "SENT");
      assert.equal(firstAnswer["alreadySent"], false);

      const second = asOutcome(await inTransaction(app, "horsies", true, call));
      const secondAnswer = asOutcome(await answerOf(() => app.callAnswer(second["call"]), "second call"));

      assert.equal(secondAnswer.kind, "SENT");
      assert.equal(secondAnswer["alreadySent"], true);
      assert.equal(secondAnswer["run"].id.toText(), firstAnswer["run"].id.toText());
      await app.wait(firstAnswer["run"], { maxWait: RUN_WAIT });
      assert.equal(markers(label).length, 1);
    } finally {
      await app.close();
    }
  });

  test("a keyed send with another input answers a key conflict that names the run of the key", { timeout: TEST_TIMEOUT_MS }, async () => {
    const app = newApp(liveEnv());
    const label = "send-key-conflict";

    try {
      const first = asOutcome(
        await inTransaction(app, "horsies", true, (tx) => tx.afterCommit.sendKeyed(TX_EFFECT, effect(label), { key: onceOf(label) })),
      );

      const firstAnswer = asOutcome(await answerOf(() => app.callAnswer(first["call"]), "first call"));

      assert.equal(firstAnswer.kind, "SENT");

      const other = `${label}-other`;

      const second = asOutcome(
        await inTransaction(app, "horsies", true, (tx) => tx.afterCommit.sendKeyed(TX_EFFECT, effect(other), { key: onceOf(label) })),
      );

      const answer = asOutcome(await answerOf(() => app.callAnswer(second["call"]), "second call"));

      assert.equal(answer.kind, "KEY_CONFLICT");
      assert.equal(answer["run"].id.toText(), firstAnswer["run"].id.toText());
      assert.equal(markers(other).length, 0);
    } finally {
      await app.close();
    }
  });

  for (const form of FORMS) {
    test(`a held send, batch and signal refused at their apply on the ${form} form each reach the notice handler once, with the id of the held call`, { timeout: TEST_TIMEOUT_MS }, async () => {
      const app = newApp(liveEnv());
      const label = `send-refused-notice-${form}`;
      const other = effect(`${label}-other`);

      try {
        const ended = asOutcome(await app.start(TX_WAIT, effect(label)));

        assert.equal(ended.kind, "STARTED");

        const released = asOutcome(await app.signal(ended["run"], GO, { note: label }, { matchKey: label }));

        assert.equal(released.kind, "SIGNALED");
        assert.equal(asOutcome(await app.wait(ended["run"], { maxWait: RUN_WAIT })).kind, "COMPLETED");

        const applied = asOutcome(
          await inTransaction(app, form, true, (tx) => tx.afterCommit.sendKeyed(TX_EFFECT, effect(label), { key: onceOf(label) })),
        );

        const appliedAnswer = asOutcome(await answerOf(() => app.callAnswer(applied["call"]), "the applied call"));

        assert.equal(appliedAnswer.kind, "SENT");

        const send = asOutcome(
          await inTransaction(app, form, true, (tx) => tx.afterCommit.sendKeyed(TX_EFFECT, other, { key: onceOf(label) })),
        );

        const batch = asOutcome(
          await inTransaction(app, form, true, (tx) =>
            tx.afterCommit.sendBatchKeyed(TX_EFFECT, [
              { input: other, key: onceOf(`${label}-free`) },
              { input: other, key: onceOf(label) },
            ]),
          ),
        );

        const signal = asOutcome(
          await inTransaction(app, form, true, (tx) => tx.afterCommit.signal(ended["run"], GO, { note: "late" }, { matchKey: label })),
        );

        assert.deepEqual([send.kind, batch.kind, signal.kind], ["SEND_HELD", "SEND_BATCH_HELD", "SIGNAL_HELD"]);

        const task = { kind: "TASK", name: TX_EFFECT.name };
        const flow = { kind: "WORKFLOW_OF_ANY_VERSION", name: TX_WAIT.name };

        const linesOf = (callId: string): unknown[] =>
          refusedCallLines()
            .map((line) => JSON.parse(line) as { readonly callId: string })
            .filter((line) => line.callId === callId);

        for (const [held, facts] of [
          [send, { run: send["run"].id.toText(), verb: "SEND", definition: task, item: "WHOLE_CALL", code: "KEY_CONFLICT" }],
          [batch, { run: "RUNS_OF_BATCH", verb: "SEND_BATCH", definition: task, item: 1, code: "KEY_CONFLICT" }],
          [signal, { run: ended["run"].id.toText(), verb: "SIGNAL", definition: flow, item: "WHOLE_CALL", code: "RUN_ALREADY_ENDED" }],
        ] as const) {
          const callId: string = held["call"].id;

          ignore(await answerOf(() => app.callAnswer(held["call"]), `the refused call ${callId}`));
          await until(() => linesOf(callId).length, 1, `the notice of the refused call ${callId}`);
          assert.deepEqual(linesOf(callId), [{ callId, ...facts }]);
          assert.equal(parseHeldCall(held["call"].toText()).id, callId);
        }

        assert.deepEqual(linesOf(applied["call"].id), []);
      } finally {
        await app.close();
      }
    });
  }

  for (const form of FORMS) {
    for (const keyed of [false, true]) {
      test(`sendBatch, ${keyed ? "keyed" : "unkeyed"}, on the ${form} form: a commit runs each item once, a rollback none`, { timeout: TEST_TIMEOUT_MS }, async () => {
        const app = newApp(liveEnv());

        try {
          for (const commit of [true, false]) {
            const base = `batch-${form}-${keyed ? "keyed" : "unkeyed"}-${commit ? "commit" : "rollback"}`;
            const labels = [0, 1, 2].map((index) => `${base}-${String(index)}`);

            const outcome = asOutcome(
              await inTransaction(
                app,
                form,
                commit,
                (tx): Promise<unknown> =>
                  keyed
                    ? tx.afterCommit.sendBatchKeyed(
                        TX_EFFECT,
                        labels.map((label) => ({ input: effect(label), key: onceOf(label) })),
                      )
                    : unkeyedCalls(tx, form).sendBatch(
                        TX_EFFECT,
                        labels.map((label) => ({ input: effect(label) })),
                      ),
              ),
            );

            let runs: TaskRunRef<EffectInput, { readonly done: string }, never>[] = outcome["runs"];

            if (commit && outcome.kind === "SEND_BATCH_HELD") {
              assert.equal(outcome["call"].kind, keyed ? "SEND_BATCH_KEYED" : "SEND_BATCH");

              const answer = asOutcome(await answerOf(() => app.callAnswer(outcome["call"]), `callAnswer of ${base}`));

              assert.equal(answer.kind, "BATCH_SENT");
              assert.deepEqual(
                answer["answers"].map((sent: { readonly run: { readonly id: { readonly toText: () => string } } }) =>
                  sent.run.id.toText(),
                ),
                runs.map((run) => run.id.toText()),
              );
              runs = answer["answers"].map((sent: { readonly run: TaskRunRef<EffectInput, { readonly done: string }, never> }) => sent.run);
            } else if (commit) {
              assert.equal(outcome.kind, "BATCH_SENT_ON_COMMIT");
              assert.ok(form === "horsies" && !keyed);
            }

            for (const [index, run] of runs.entries()) {
              const label = labels[index] ?? "";

              if (commit) {
                ignore(await app.wait(run, { maxWait: RUN_WAIT }));
                assert.equal(await taskRunRows(taskRunIdToUuid(run.id)), 1);
                assert.equal(markers(label).length, 1);
              } else {
                assert.equal(await taskRunRows(taskRunIdToUuid(run.id)), 0);
                assert.equal(markers(label).length, 0);
              }
            }

            if (!commit && form === "outbox") {
              assert.equal(await outboxRows(), 0);
            }
          }
        } finally {
          await app.close();
        }
      });
    }
  }

  for (const form of FORMS) {
    for (const graph of [false, true]) {
      for (const keyed of [false, true]) {
        test(`start, ${graph ? "graph" : "durable"}, ${keyed ? "keyed" : "unkeyed"}, on the ${form} form: a commit runs once, a rollback never exists`, { timeout: TEST_TIMEOUT_MS }, async () => {
          const app = newApp(liveEnv());

          try {
            for (const commit of [true, false]) {
              const label = `start-${form}-${graph ? "graph" : "durable"}-${keyed ? "keyed" : "unkeyed"}-${commit ? "commit" : "rollback"}`;

              const outcome = asOutcome(
                await inTransaction(app, form, commit, (tx): Promise<unknown> => {
                  if (graph) {
                    return keyed
                      ? tx.afterCommit.startKeyed(TX_GRAPH, effect(label), { key: onceOf(label) })
                      : unkeyedCalls(tx, form).start(TX_GRAPH, effect(label));
                  }

                  return keyed
                    ? tx.afterCommit.startKeyed(TX_FLOW, effect(label), { key: onceOf(label) })
                    : unkeyedCalls(tx, form).start(TX_FLOW, effect(label));
                }),
              );

              const written = form === "horsies" && !keyed;

              assert.equal(outcome.kind, written ? "STARTED_ON_COMMIT" : "START_HELD");

              let run = outcome["run"];

              if (written) {
                // The commit alone decides whether the run exists: no relay applies the start.
                assert.equal(await workflowRunRows(workflowRunIdToUuid(run.id)), commit ? 1 : 0);
              } else {
                assert.equal(outcome["call"].kind, keyed ? "START_KEYED" : "START");
              }

              if (commit && !written) {
                const answer = asOutcome(await answerOf(() => app.callAnswer(outcome["call"]), `callAnswer of ${label}`));

                assert.equal(answer.kind, "STARTED");
                assert.equal(answer["alreadyStarted"], false);
                assert.equal(answer["run"].id.toText(), run.id.toText());
                run = answer["run"];
              }

              assert.equal(run.form, graph ? "GRAPH" : "DURABLE_FUNCTION");
              assert.equal(run.workflowName, graph ? TX_GRAPH.name : TX_FLOW.name);

              if (commit) {
                assert.equal(asOutcome(await app.wait(run, { maxWait: RUN_WAIT })).kind, "COMPLETED");
                assert.equal(await workflowRunRows(workflowRunIdToUuid(run.id)), 1);
                assert.equal(markers(label).length, 1);
              } else {
                assert.equal(await workflowRunRows(workflowRunIdToUuid(run.id)), 0);
                assert.equal(markers(label).length, 0);

                if (form === "outbox") {
                  assert.equal(await outboxRows(), 0);
                }
              }
            }
          } finally {
            await app.close();
          }
        });
      }
    }
  }

  for (const form of FORMS) {
    for (const keyed of [false, true]) {
      test(`startBatch, ${keyed ? "keyed" : "unkeyed"}, on the ${form} form: a commit runs each workflow once, a rollback none`, { timeout: TEST_TIMEOUT_MS }, async () => {
        const app = newApp(liveEnv());

        try {
          for (const commit of [true, false]) {
            const base = `startbatch-${form}-${keyed ? "keyed" : "unkeyed"}-${commit ? "commit" : "rollback"}`;
            const labels = [0, 1].map((index) => `${base}-${String(index)}`);

            const outcome = asOutcome(
              await inTransaction(
                app,
                form,
                commit,
                (tx): Promise<unknown> =>
                  keyed
                    ? tx.afterCommit.startBatchKeyed(
                        TX_FLOW,
                        labels.map((label) => ({ input: effect(label), key: onceOf(label) })),
                      )
                    : unkeyedCalls(tx, form).startBatch(
                        TX_FLOW,
                        labels.map((label) => ({ input: effect(label) })),
                      ),
              ),
            );

            const written = form === "horsies" && !keyed;
            const runs: StartedFlowRun[] = outcome["runs"];
            const rows = async () => await Promise.all(runs.map((run) => workflowRunRows(workflowRunIdToUuid(run.id))));

            assert.equal(outcome.kind, written ? "BATCH_STARTED_ON_COMMIT" : "START_BATCH_HELD");

            if (written) {
              // The commit alone decides whether the runs exist: no relay applies the batch.
              assert.deepEqual(await rows(), commit ? [1, 1] : [0, 0]);
            } else {
              assert.equal(outcome["call"].kind, keyed ? "START_BATCH_KEYED" : "START_BATCH");
            }

            if (commit && !written) {
              const answer = asOutcome(await answerOf(() => app.callAnswer(outcome["call"]), `callAnswer of ${base}`));

              assert.equal(answer.kind, "BATCH_STARTED");
              assert.deepEqual(
                answer["answers"].map((started: { readonly run: StartedFlowRun }) => started.run.id.toText()),
                runs.map((run) => run.id.toText()),
              );
            }

            for (const [index, run] of runs.entries()) {
              const label = labels[index] ?? "";

              if (commit) {
                assert.equal(asOutcome(await app.wait(run, { maxWait: RUN_WAIT })).kind, "COMPLETED");
                assert.equal(markers(label).length, 1);
              } else {
                assert.equal(await workflowRunRows(workflowRunIdToUuid(run.id)), 0);
                assert.equal(markers(label).length, 0);
              }
            }
          }
        } finally {
          await app.close();
        }
      });
    }
  }

  for (const form of FORMS) {
    test(`signal on the ${form} form: a commit reaches the waiting run once, a rollback never arrives`, { timeout: TEST_TIMEOUT_MS }, async () => {
      const app = newApp(liveEnv());

      try {
        for (const commit of [true, false]) {
          const label = `signal-${form}-${commit ? "commit" : "rollback"}`;
          const started = asOutcome(await app.start(TX_WAIT, effect(label)));

          assert.equal(started.kind, "STARTED");
          await until(() => markers(label).length, 1, `the waiting flow ${label}`);

          const note = `note-${label}`;

          const held = asOutcome(
            await inTransaction(app, form, commit, (tx) => tx.afterCommit.signal(started["run"], GO, { note }, { matchKey: label })),
          );

          assert.equal(held.kind, "SIGNAL_HELD");
          assert.equal(held["call"].kind, "SIGNAL");

          if (commit) {
            const answer = asOutcome(await answerOf(() => app.callAnswer(held["call"]), `callAnswer of ${label}`));

            assert.equal(answer.kind, "SIGNALED");
          } else {
            const answer = asOutcome(await app.callAnswer(held["call"]));

            assert.ok(answer.kind === "CALL_NOT_COMMITTED" || answer.kind === "CALL_NOT_COMMITTED_YET", JSON.stringify(answer));

            const state = asOutcome(await app.state(started["run"]));

            assert.equal(state.kind, "FOUND");
            assert.notEqual(state["value"].state.kind, "RUN_ENDED");

            if (form === "outbox") {
              assert.equal(await outboxRows(), 0);
            }

            assert.equal(asOutcome(await app.signal(started["run"], GO, { note }, { matchKey: label })).kind, "SIGNALED");
          }

          const done = asOutcome(await app.wait(started["run"], { maxWait: RUN_WAIT }));

          assert.equal(done.kind, "COMPLETED");
          assert.deepEqual(done["value"], { out: note });
        }
      } finally {
        await app.close();
      }
    });

    test(`signalOrStart on the ${form} form: the first commit starts with the signal, a rollback does neither`, { timeout: TEST_TIMEOUT_MS }, async () => {
      const app = newApp(liveEnv());

      try {
        const rolled = `sos-${form}-rollback`;

        const held = asOutcome(
          await inTransaction(app, form, false, (tx) =>
            tx.afterCommit.signalOrStart(TX_WAIT, effect(rolled), GO, { note: "never" }, { key: onceOf(rolled), matchKey: rolled }),
          ),
        );

        assert.equal(held.kind, "SIGNAL_OR_START_HELD");
        assert.equal(await workflowRunRows(workflowRunIdToUuid(held["run"].id)), 0);
        assert.equal(markers(rolled).length, 0);

        const label = `sos-${form}-commit`;
        const note = `note-${label}`;

        const first = asOutcome(
          await inTransaction(app, form, true, (tx) =>
            tx.afterCommit.signalOrStart(TX_WAIT, effect(label), GO, { note }, { key: onceOf(label), matchKey: label }),
          ),
        );

        assert.equal(first.kind, "SIGNAL_OR_START_HELD");

        const answer = asOutcome(await answerOf(() => app.callAnswer(first["call"]), `callAnswer of ${label}`));

        assert.equal(answer.kind, "STARTED_WITH_SIGNAL");
        assert.equal(answer["run"].id.toText(), first["run"].id.toText());

        const done = asOutcome(await app.wait(answer["run"], { maxWait: RUN_WAIT }));

        assert.equal(done.kind, "COMPLETED");
        assert.deepEqual(done["value"], { out: note });
        assert.equal(markers(label).length, 1);
      } finally {
        await app.close();
      }
    });
  }

  for (const form of FORMS) {
    for (const keyed of [false, true]) {
      for (const workflow of [false, true]) {
        test(`rerun of a failed ${workflow ? "workflow" : "task"} run, ${keyed ? "keyed" : "unkeyed"}, on the ${form} form: a commit makes one new run, a rollback none`, { timeout: TEST_TIMEOUT_MS }, async () => {
          const app = newApp(liveEnv());

          try {
            for (const commit of [true, false]) {
              const label = `rerun-${form}-${workflow ? "workflow" : "task"}-${keyed ? "keyed" : "unkeyed"}-${commit ? "commit" : "rollback"}`;
              const source = asOutcome(workflow ? await app.start(TX_FLOW_FAIL, effect(label)) : await app.send(TX_FAIL, effect(label)));

              assert.ok(source.kind === "STARTED" || source.kind === "SENT", JSON.stringify(source));
              assert.equal(asOutcome(await app.wait(source["run"], { maxWait: RUN_WAIT })).kind, "TX_FAILURE");

              const before = markers(label).length;

              assert.equal(before, 1);

              const outcome = asOutcome(
                await inTransaction(app, form, commit, (tx): Promise<unknown> => {
                  const options = { reason: "again" };

                  return keyed
                    ? tx.afterCommit.rerunKeyed(source["run"], { ...options, key: onceOf(label) })
                    : unkeyedCalls(tx, form).rerun(source["run"], options);
                }),
              );

              let newRun = outcome["run"];

              if (outcome.kind === "RERUN_HELD") {
                assert.equal(outcome["call"].kind, keyed ? "RERUN_KEYED" : "RERUN");

                if (commit) {
                  const answer = asOutcome(await answerOf(() => app.callAnswer(outcome["call"]), `callAnswer of ${label}`));

                  assert.equal(answer.kind, "RERUN");
                  assert.equal(answer["alreadyRerun"], false);
                  assert.equal(answer["run"].id.toText(), newRun.id.toText());
                  newRun = answer["run"];
                }
              } else {
                assert.equal(outcome.kind, "RERUN_ON_COMMIT");
                assert.ok(form === "horsies" && !keyed);
              }

              const rows = workflow
                ? await workflowRunRows(workflowRunIdToUuid(newRun.id))
                : await taskRunRows(taskRunIdToUuid(newRun.id));

              if (commit) {
                assert.equal(rows, 1);
                await app.wait(newRun, { maxWait: RUN_WAIT });
                await until(() => markers(label).length, before + 1, `markers of ${label}`);
              } else {
                assert.equal(rows, 0);
                assert.equal(markers(label).length, before);
              }
            }
          } finally {
            await app.close();
          }
        });
      }
    }
  }

  for (const workflow of [false, true]) {
    test(`rerun of an id-only ${workflow ? "workflow" : "task"} ref in an app-outbox transaction locates by id and applies at the relay`, { timeout: TEST_TIMEOUT_MS }, async () => {
      const app = newApp(liveEnv());

      try {
        const label = `rerun-outbox-by-id-${workflow ? "workflow" : "task"}`;
        const source = asOutcome(workflow ? await app.start(TX_FLOW_FAIL, effect(label)) : await app.send(TX_FAIL, effect(label)));

        assert.ok(source.kind === "STARTED" || source.kind === "SENT", JSON.stringify(source));
        assert.equal(asOutcome(await app.wait(source["run"], { maxWait: RUN_WAIT })).kind, "TX_FAILURE");

        const before = markers(label).length;

        assert.equal(before, 1);

        const outcome = asOutcome(
          await inTransaction(app, "outbox", true, (tx): Promise<unknown> => {
            if (workflow) {
              return unkeyedCalls(tx, "outbox").rerun(DurableRunRef.ofId(source["run"].id), { reason: "id-only-outbox" });
            }

            return unkeyedCalls(tx, "outbox").rerun(TaskRunRef.ofId(source["run"].id), { reason: "id-only-outbox" });
          }),
        );

        assert.equal(outcome.kind, "RERUN_HELD", JSON.stringify(outcome));
        assert.equal(outcome["call"].kind, "RERUN");

        const newRun = outcome["run"];
        const answer = asOutcome(await answerOf(() => app.callAnswer(outcome["call"]), `callAnswer of ${label}`));

        assert.equal(answer.kind, "RERUN");
        assert.equal(answer["alreadyRerun"], false);
        assert.equal(answer["run"].id.toText(), newRun.id.toText());

        const rows = workflow
          ? await workflowRunRows(workflowRunIdToUuid(newRun.id))
          : await taskRunRows(taskRunIdToUuid(newRun.id));

        assert.equal(rows, 1);
        await app.wait(newRun, { maxWait: RUN_WAIT });
        await until(() => markers(label).length, before + 1, `markers of ${label}`);
      } finally {
        await app.close();
      }
    });
  }

  for (const form of FORMS) {
    test(`the stored text of a held call gives the same answer in another app, on the ${form} form`, { timeout: TEST_TIMEOUT_MS }, async () => {
      const app = newApp(liveEnv());
      const other = newApp(liveEnv());

      try {
        const taskLabel = `text-${form}-task`;
        const flowLabel = `text-${form}-flow`;
        const graphLabel = `text-${form}-graph`;

        const sent = asOutcome(
          await inTransaction(app, form, true, (tx) => tx.afterCommit.sendKeyed(TX_EFFECT, effect(taskLabel), { key: onceOf(taskLabel) })),
        );

        const flow = asOutcome(
          await inTransaction(app, form, true, (tx) => tx.afterCommit.startKeyed(TX_FLOW, effect(flowLabel), { key: onceOf(flowLabel) })),
        );

        const graph = asOutcome(await inTransaction(app, form, true, (tx) => tx.afterCommit.startKeyed(TX_GRAPH, effect(graphLabel), { key: onceOf(graphLabel) })));

        const parsedSend = parseHeldCall(sent["call"].toText());
        const parsedFlow = parseHeldCall(flow["call"].toText());
        const parsedGraph = parseHeldCall(graph["call"].toText());

        if (parsedSend.kind !== "SEND_KEYED") {
          assert.fail(`the stored send call is ${parsedSend.kind}, not SEND_KEYED`);
        }

        if (parsedFlow.kind !== "START_KEYED") {
          assert.fail(`the stored flow call is ${parsedFlow.kind}, not START_KEYED`);
        }

        if (parsedGraph.kind !== "START_KEYED") {
          assert.fail(`the stored graph call is ${parsedGraph.kind}, not START_KEYED`);
        }

        const sendAnswer = asOutcome(await answerOf(() => other.callAnswer(parsedSend), "send text"));

        assert.equal(sendAnswer.kind, "SENT");
        assert.equal(sendAnswer["run"].id.toText(), sent["run"].id.toText());
        assert.equal(sendAnswer["run"].taskName, TX_EFFECT.name);

        const flowAnswer = asOutcome(await answerOf(() => other.callAnswer(parsedFlow), "flow text"));

        assert.equal(flowAnswer.kind, "STARTED");
        assert.equal(flowAnswer["run"].form, "DURABLE_FUNCTION");
        assert.equal(flowAnswer["run"].workflowName, TX_FLOW.name);
        assert.equal(flowAnswer["run"].workflowVersion, TX_FLOW.version);

        const graphAnswer = asOutcome(await answerOf(() => other.callAnswer(parsedGraph), "graph text"));

        assert.equal(graphAnswer.kind, "STARTED");
        assert.equal(graphAnswer["run"].form, "GRAPH");
        assert.equal(graphAnswer["run"].workflowName, TX_GRAPH.name);

        for (const label of [taskLabel, flowLabel, graphLabel]) {
          await until(() => markers(label).length, 1, `markers of ${label}`);
        }
      } finally {
        await app.close();
        await other.close();
      }
    });
  }

  test("a held signalOrStart is applied at the relay notice that its commit sends, round after round", { timeout: TEST_TIMEOUT_MS }, async () => {
    const app = newApp(liveEnv());

    try {
      for (const round of [0, 1, 2]) {
        const label = `sos-notice-${String(round)}`;
        const note = `note-${label}`;

        const held = asOutcome(
          await inTransaction(app, "horsies", true, (tx) =>
            tx.afterCommit.signalOrStart(TX_WAIT, effect(label), GO, { note }, { key: onceOf(label), matchKey: label }),
          ),
        );

        const committedAt = Date.now();

        assert.equal(held.kind, "SIGNAL_OR_START_HELD");

        let answer = asOutcome(await app.callAnswer(held["call"]));

        while (isPending(answer)) {
          assert.ok(
            Date.now() - committedAt < ANSWER_WAIT_MS,
            `round ${String(round)}: still ${answer.kind} after ${String(ANSWER_WAIT_MS)} ms`,
          );
          await sleep(APPLY_POLL_PAUSE_MS);
          answer = asOutcome(await app.callAnswer(held["call"]));
        }

        const appliedAfterMs = Date.now() - committedAt;

        assert.equal(answer.kind, "STARTED_WITH_SIGNAL");
        assert.ok(
          appliedAfterMs < NOTICE_APPLY_BOUND_MS,
          `round ${String(round)}: applied ${String(appliedAfterMs)} ms after the commit; the relay notice of the ` +
            `commit applies it within ${String(NOTICE_APPLY_BOUND_MS)} ms (claim poll ${String(CLAIM_POLL_MS)} ms, ` +
            "recovery turn 30 s)",
        );

        const done = asOutcome(await app.wait(answer["run"], { maxWait: RUN_WAIT }));

        assert.equal(done.kind, "COMPLETED");
        assert.deepEqual(done["value"], { out: note });
      }
    } finally {
      await app.close();
    }
  });

  test("a text of no held call is refused as an invalid call", { timeout: TEST_TIMEOUT_MS }, () => {
    const parsed = DeferredCall.parse("not-a-held-call");

    assert.equal(parsed.kind, "ERR");
  });
});

/** Waits until the outbox of owed notices of `url` is empty: the drain that the commit watch of the client pokes sent
 * them. */
async function untilOwedNoticesSent(url: string): Promise<void> {
  const deadline = Date.now() + ANSWER_WAIT_MS;

  const owedNotices = (): Promise<number> =>
    countRows(url, "SELECT count(*)::int AS n FROM horsies.horsies_notice_outbox", []);

  let owed = await owedNotices();

  while (owed !== 0) {
    assert.ok(Date.now() < deadline, `${String(owed)} owed notice(s) still not sent after ${String(ANSWER_WAIT_MS)} ms`);
    await sleep(POLL_PAUSE_MS);
    owed = await owedNotices();
  }
}

describe("a held call committed while no worker runs", () => {
  test("is applied when the next worker starts, before its first full recovery turn, and its run completes once", { timeout: TEST_TIMEOUT_MS }, async () => {
    // The commit sends the relay notice of the held start, and no worker hears it. The next worker LISTENs after that
    // notice, so no notice wakes its relay loop for this call; the loop passes once when it starts.
    const main = await createDatabase("ctx_nowork");
    const appDatabase = await createDatabase("ctx_nowork_app");
    const markerDir = mkdtempSync(path.join(tmpdir(), "horsies-caller-tx-nowork-"));
    const live = { dbUrl: main.url, appDbUrl: appDatabase.url, markerDir };

    try {
      const schemaWorker = spawnWorker(live, path.join(markerDir, "schema-worker.log"), false);
      const schemaProbe = newApp(live);

      try {
        await waitForLiveWorker(schemaProbe, schemaWorker.exited, markerDir);
      } finally {
        await schemaProbe.close();
        await schemaWorker.stop();
      }

      await installOutboxViaCall(live);

      const first = spawnWorker(live, path.join(markerDir, "first-worker.log"));
      const probe = newApp(live);

      try {
        await waitForLiveWorker(probe, first.exited, markerDir);
      } finally {
        await probe.close();
        await first.stop();
      }

      const app = newApp(live);

      try {
        const label = "start-held-while-no-worker-runs";

        const held = asOutcome(
          await inTransaction(app, "horsies", true, (tx) => tx.afterCommit.startKeyed(TX_FLOW, { label, markerDir }, { key: onceOf(label) }), live),
        );

        assert.equal(held.kind, "START_HELD");
        await untilOwedNoticesSent(live.dbUrl);
        assert.equal(asOutcome(await app.callAnswer(held["call"])).kind, "CALL_NOT_YET_APPLIED");

        const workerStartedAt = Date.now();
        const second = spawnWorker(live, path.join(markerDir, "second-worker.log"));

        try {
          let answer = asOutcome(await app.callAnswer(held["call"]));

          while (isPending(answer)) {
            const waitedMs = Date.now() - workerStartedAt;

            assert.ok(
              waitedMs < RECOVERY_CHECK_INTERVAL_MS,
              `still ${answer.kind} ${String(waitedMs)} ms after the start of the next worker; its relay loop passes ` +
                `when it serves, and its first full recovery turn comes ${String(RECOVERY_CHECK_INTERVAL_MS)} ms after that`,
            );
            await sleep(APPLY_POLL_PAUSE_MS);
            answer = asOutcome(await app.callAnswer(held["call"]));
          }

          assert.equal(answer.kind, "STARTED");
          assert.equal(answer["alreadyStarted"], false);
          assert.equal(answer["run"].id.toText(), held["run"].id.toText());

          const done = asOutcome(await app.wait(answer["run"], { maxWait: RUN_WAIT }));

          assert.equal(done.kind, "COMPLETED");
          assert.deepEqual(done["value"], { out: label });
        } finally {
          await second.stop();
        }

        assert.equal(markers(label, live).length, 1);
      } finally {
        await app.close();
      }
    } finally {
      rmSync(markerDir, { recursive: true, force: true });
      await main.drop();
      await appDatabase.drop();
    }
  });
});
