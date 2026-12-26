// Scenario TXN-01 (caller transaction): order intake in the application's own transaction.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Client } from "pg";

import * as H from "../../../horsies/src/index.ts";
import type * as Sets from "../../../horsies/src/sets.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import { ofKind, rowsOf } from "./helpers_o.ts";
import * as invariants from "./invariants.ts";
import { Paid, program, type Done, type OrderRef, type Program } from "./programs/intake.ts";

const STEP_BOUND = harness.STEP_BOUND;
/** How long a held call, a run or an answer may take to show its state on a loaded machine. */

interface RawPlaced {
  readonly orderId: string;
  readonly sent: Sets.TxSendOutcome<H.TaskRunRef<OrderRef, Done, never>>;
  readonly started: Sets.TxKeyedStartOutcome<H.DurableRunRef<OrderRef, Done, never>>;
  readonly signalled: Sets.TxSignalOutcome<H.SignalSent>;
  readonly invoiced: Sets.TxStartOutcome<H.GraphRunRef<OrderRef, Done>>;
  readonly keyed: Sets.TxKeyedSendOutcome<H.TaskRunRef<OrderRef, Done, never>>;
}

interface Placed {
  /** The answers of the calls that one order transaction made. */
  readonly orderId: string;
  readonly sent: Extract<RawPlaced["sent"], { readonly kind: "SENT_ON_COMMIT" }>;
  readonly started: Extract<RawPlaced["started"], { readonly kind: "START_HELD" }>;
  readonly signalled: Extract<RawPlaced["signalled"], { readonly kind: "SIGNAL_HELD" }>;
  readonly invoiced: Extract<RawPlaced["invoiced"], { readonly kind: "STARTED_ON_COMMIT" }>;
  readonly keyed: Extract<RawPlaced["keyed"], { readonly kind: "SEND_HELD" }>;
}

interface TaskRefFields {
  readonly id: H.TaskRunId;
  readonly taskName: string | H.NotKnown;
}

interface WorkflowRefFields {
  readonly form: string;
  readonly id: H.WorkflowRunId;
  readonly workflowName: string | H.NotKnown;
  readonly workflowVersion: number | H.NotKnown;
}

/** Ref equality of a task run, as the Python client compares two task refs: id and task name. */
function sameTaskRunRef(left: TaskRefFields, right: TaskRefFields): boolean {
  return invariants.isSameId(left.id, right.id) && left.taskName === right.taskName;
}

/** Ref equality of a workflow run, as the Python client compares two workflow refs: class, id, name and version. */
function sameWorkflowRunRef(left: WorkflowRefFields, right: WorkflowRefFields): boolean {
  return left.form === right.form
    && invariants.isSameId(left.id, right.id)
    && left.workflowName === right.workflowName
    && left.workflowVersion === right.workflowVersion;
}

function requireKind<O extends { readonly kind: string }, K extends O["kind"]>(
  outcome: O,
  kind: K,
  subject: string,
): Extract<O, { readonly kind: K }> {
  if (outcome.kind !== kind) {
    // guarantee: R07p
    assert.fail(`${subject}: ${JSON.stringify(outcome)}`);
  }

  return outcome as Extract<O, { readonly kind: K }>;
}

async function txCalls<Conn extends H.CallerConnection>(
  tx: H.CallerTransaction<Conn>,
  prog: Program,
  orderId: string,
): Promise<RawPlaced> {
  const ref: OrderRef = { orderId };
  const sent = await tx.now.send(prog.confirmEmail, ref);

  const heldStart = await tx.afterCommit.startKeyed(prog.fulfil, ref, {
    key: H.Once(`fulfil-${orderId}`, { keep: H.Duration.hours(1) }),
  });

  const started = requireKind(heldStart, "START_HELD", `${orderId} started`);
  const signalled = await tx.afterCommit.signal(started.run, Paid, { amountCents: 1_000 }, { matchKey: orderId });
  const invoiced = await tx.now.start(prog.invoice, ref);

  const keyed = await tx.afterCommit.sendKeyed(prog.sendReceipt, ref, {
    key: H.Once(`receipt-${orderId}`, { keep: H.Duration.hours(1) }),
  });

  return { orderId, sent, started, signalled, invoiced, keyed };
}

function narrowPlaced(raw: RawPlaced): Placed {
  return {
    orderId: raw.orderId,
    sent: requireKind(raw.sent, "SENT_ON_COMMIT", `${raw.orderId} sent`),
    started: requireKind(raw.started, "START_HELD", `${raw.orderId} started`),
    signalled: requireKind(raw.signalled, "SIGNAL_HELD", `${raw.orderId} signalled`),
    invoiced: requireKind(raw.invoiced, "STARTED_ON_COMMIT", `${raw.orderId} invoiced`),
    keyed: requireKind(raw.keyed, "SEND_HELD", `${raw.orderId} keyed`),
  };
}

async function placeOrder(
  app: H.Horsies,
  prog: Program,
  url: string,
  orderId: string,
  commit: boolean,
): Promise<Placed> {
  /** One application transaction: the order row, a send, a held keyed start, a held signal to that start, a start of a
   * graph that the transaction writes, a keyed send; then the commit or the rollback of the application. */
  const connection = new Client({ connectionString: url });

  await connection.connect();

  try {
    let raw: RawPlaced | undefined;

    if (commit) {
      const outcome = await app.inTransaction(connection, async (tx) => {
        await tx.connection.query("INSERT INTO e2e_orders (order_id) VALUES ($1)", [orderId]);
        raw = await txCalls(tx, prog, orderId);

        return undefined;
      });

      // guarantee: O15p
      assert.equal(outcome.kind, "COMMITTED", JSON.stringify(outcome));
    } else {
      const rollback = new Error("rollback the order transaction");
      let caught: unknown;
      let rolledBack = false;

      try {
        H.ignore(
          await app.inTransaction(connection, async (tx) => {
            await tx.connection.query("INSERT INTO e2e_orders (order_id) VALUES ($1)", [orderId]);
            raw = await txCalls(tx, prog, orderId);
            throw rollback;
          }),
        );
      } catch (error) {
        caught = error;
        rolledBack = error === rollback;
      }

      // guarantee: O16p
      assert.ok(rolledBack, `o2: the transaction rollback did not happen: ${String(caught)}`);
    }

    // guarantee: O22p
    assert.ok(raw !== undefined, `${orderId}: the transaction body made no calls`);

    if (raw === undefined) {
      throw new Error(`${orderId}: the transaction body made no calls`);
    }

    return narrowPlaced(raw);
  } finally {
    await connection.end();
  }
}

async function answerOf<A extends { readonly kind: string }, K extends A["kind"]>(
  read: () => Promise<A>,
  wanted: K,
  what: string,
): Promise<Extract<A, { readonly kind: K }>> {
  /** The answer of a held call once it is of the wanted kind (before that: not committed yet, not applied yet). */
  return await harness.waitUntil(
    async () => {
      const answer = await read();

      return answer.kind === wanted ? (answer as Extract<A, { readonly kind: K }>) : undefined;
    },
    { bound: STEP_BOUND, what },
  );
}

async function assertRolledBackCall(
  label: string,
  read: () => Promise<{ readonly kind: string }>,
): Promise<void> {
  const answer = await read();

  // guarantee: P8-3
  assert.equal(answer.kind, "CALL_NOT_COMMITTED", `o2: a held call of the rolled back transaction (${label}): ${JSON.stringify(answer)}`);
}

async function assertNoRun(app: H.Horsies, run: unknown, subject: string): Promise<void> {
  const readState = app.state as unknown as (run: unknown) => Promise<{ readonly kind: string }>;
  const state = await readState.call(app, run);

  // guarantee: S21
  assert.notEqual(state.kind, "FOUND", `${subject}: a run exists after the rollback: ${JSON.stringify(state)}`);
}

async function assertTaskCompleted(
  app: H.Horsies,
  run: invariants.AnyTaskRunRef,
  subject: string,
): Promise<void> {
  const state = await app.state(run);

  assert.equal(state.kind, "FOUND", `${subject}: ${JSON.stringify(state)}`);

  if (state.kind === "FOUND") {
    assert.ok(
      state.value.state.kind === "ENDED" && state.value.state.end === "COMPLETED",
      `${subject}: ${JSON.stringify(state)}`,
    );
  }
}

async function orderRows(url: string): Promise<string[]> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    const picked = await client.query("SELECT order_id FROM e2e_orders ORDER BY order_id");

    return picked.rows.map((row) => String(row.order_id));
  } finally {
    await client.end();
  }
}

describe("TXN-01 order intake in the application's own transaction", () => {
  test("txn_01_order_intake_in_the_applications_own_transaction", async () => {
    await harness.withScenario("txn01", async ({ url, workers }) => {
      const prog = program();
      const setup = new Client({ connectionString: url });

      await setup.connect();
      await setup.query("CREATE TABLE e2e_orders (order_id text PRIMARY KEY)");
      await setup.end();

      workers.start("intake:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);

        // An id range is open once a worker booted; a call in a transaction must not meet ID_RANGE_NOT_OPEN.
        const startedProbe = await harness.whenRangeOpen(() => app.start(prog.invoice, { orderId: "probe" }));

        assert.equal(startedProbe.kind, "STARTED", JSON.stringify(startedProbe));

        if (startedProbe.kind !== "STARTED") {
          throw new Error(JSON.stringify(startedProbe));
        }

        const probe = startedProbe.run;
        const committed = await placeOrder(app, prog, url, "o1", true);
        const rolledBack = await placeOrder(app, prog, url, "o2", false);

        // The commit: the send and the start with no key are visible at commit; every held call is applied after it, in order.
        assert.equal(committed.sent.kind, "SENT_ON_COMMIT", JSON.stringify(committed.sent));
        assert.equal(committed.started.kind, "START_HELD", JSON.stringify(committed.started));
        assert.equal(committed.signalled.kind, "SIGNAL_HELD", JSON.stringify(committed.signalled));
        assert.equal(committed.invoiced.kind, "STARTED_ON_COMMIT", JSON.stringify(committed.invoiced));
        assert.equal(committed.keyed.kind, "SEND_HELD", JSON.stringify(committed.keyed));

        const started = await answerOf(
          async () => await app.heldAnswer(committed.started.call),
          "STARTED",
          "o1: the held start applied",
        );

        assert.ok(
          sameWorkflowRunRef(started.run, committed.started.run) && !started.alreadyStarted,
          JSON.stringify(started),
        );

        const signalled = await answerOf(
          async () => await app.heldAnswer(committed.signalled.call),
          "SIGNALED",
          "o1: the held signal applied",
        );

        assert.equal(signalled.kind, "SIGNALED", JSON.stringify(signalled));

        const invoiced = committed.invoiced;

        const keyed = await answerOf(
          async () => await app.heldAnswer(committed.keyed.call),
          "SENT",
          "o1: the keyed send applied",
        );

        assert.ok(
          sameTaskRunRef(keyed.run, committed.keyed.run) && !keyed.alreadySent,
          JSON.stringify(keyed),
        );

        // Outcomes of the four runs, and the probe run that opened the id range.
        const probeEnd = await app.wait(probe, { maxWait: STEP_BOUND });

        assert.deepEqual(
          probeEnd,
          { kind: "COMPLETED", value: { effect: "invoice", orderId: "probe" } },
          JSON.stringify(probeEnd),
        );
        await invariants.checkWorkflowEnd(app, probe, "COMPLETED", probeEnd);
        const fulfil = committed.started.run;
        const end = await app.wait(fulfil, { maxWait: STEP_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: { effect: "fulfil", orderId: "o1" } }, JSON.stringify(end));
        await invariants.checkWorkflowEnd(app, fulfil, "COMPLETED", end);
        const invoiceEnd = await app.wait(invoiced.run, { maxWait: STEP_BOUND });

        assert.deepEqual(
          invoiceEnd,
          { kind: "COMPLETED", value: { effect: "invoice", orderId: "o1" } },
          JSON.stringify(invoiceEnd),
        );
        await invariants.checkWorkflowEnd(app, invoiced.run, "COMPLETED", invoiceEnd);
        const confirmEnd = await app.wait(committed.sent.run, { maxWait: STEP_BOUND });

        assert.deepEqual(
          confirmEnd,
          { kind: "COMPLETED", value: { effect: "confirm", orderId: "o1" } },
          JSON.stringify(confirmEnd),
        );
        const receiptEnd = await app.wait(keyed.run, { maxWait: STEP_BOUND });

        assert.deepEqual(
          receiptEnd,
          { kind: "COMPLETED", value: { effect: "receipt", orderId: "o1" } },
          JSON.stringify(receiptEnd),
        );
        await assertTaskCompleted(app, committed.sent.run, "confirm_email");
        await assertTaskCompleted(app, keyed.run, "send_receipt");
        await helpers.checkFreshAppReads(prog.definitions, url, [
          [probe, probeEnd],
          [committed.sent.run, confirmEnd],
          [fulfil, end],
          [invoiced.run, invoiceEnd],
          [keyed.run, receiptEnd],
        ]);

        // The signal was applied after the start, and taken once.
        const events = await invariants.history(app, fulfil);
        const startedAt = events.flatMap((entry, index) => entry.event.kind === "WORKFLOW_RUN_STARTED_EVENT" ? [index] : []);
        const acceptedAt = events.flatMap((entry, index) => entry.event.kind === "SIGNAL_ACCEPTED_EVENT" ? [index] : []);

        assert.ok(
          startedAt.length === 1
            && acceptedAt.length === 1
            && (startedAt[0] ?? Number.POSITIVE_INFINITY) < (acceptedAt[0] ?? Number.NEGATIVE_INFINITY),
          `${JSON.stringify(startedAt)}, ${JSON.stringify(acceptedAt)}`,
        );
        assert.equal(invariants.eventsOf(events, "SIGNAL_CONSUMED_EVENT").length, 1);
        assert.deepEqual(invariants.eventsOf(events, "SIGNAL_NOT_CONSUMED_AT_END_EVENT"), []);
        await invariants.checkSignalsOnce(app, fulfil, [["BUFFERED", invariants.SignalResolution.CONSUMED]]);

        // The rollback: the held call text carries the aborted caller transaction, so each held call reads
        // CallNotCommitted at once, while the id window of today is still open. The calls of the committed twin were
        // applied above; no run, no effect, no row of the rollback exists.
        assert.equal(rolledBack.sent.kind, "SENT_ON_COMMIT", JSON.stringify(rolledBack.sent));
        assert.equal(rolledBack.started.kind, "START_HELD", JSON.stringify(rolledBack.started));
        assert.equal(rolledBack.signalled.kind, "SIGNAL_HELD", JSON.stringify(rolledBack.signalled));
        assert.equal(rolledBack.invoiced.kind, "STARTED_ON_COMMIT", JSON.stringify(rolledBack.invoiced));
        assert.equal(rolledBack.keyed.kind, "SEND_HELD", JSON.stringify(rolledBack.keyed));
        await assertRolledBackCall("started", async () => await app.heldAnswer(rolledBack.started.call));
        await assertRolledBackCall("signalled", async () => await app.heldAnswer(rolledBack.signalled.call));
        await assertRolledBackCall("keyed", async () => await app.heldAnswer(rolledBack.keyed.call));
        await assertNoRun(app, rolledBack.sent.run, "o2 sent");
        await assertNoRun(app, rolledBack.started.run, "o2 started");
        await assertNoRun(app, rolledBack.invoiced.run, "o2 invoiced");
        await assertNoRun(app, rolledBack.keyed.run, "o2 keyed");

        const rows = await orderRows(url);

        assert.deepEqual(rows, ["o1"], `order rows: ${JSON.stringify(rows)}`);
        assert.equal(rows.length, 1, `order_row count: ${JSON.stringify(rows)}`);

        await invariants.checkEffectsOnce(url, {
          confirm: new Set(["o1"]),
          fulfil: new Set(["o1"]),
          invoice: new Set(["o1", "probe"]),
          receipt: new Set(["o1"]),
        });
        await invariants.checkBodyStarts(url, [
          { body: "confirm", key: "o1", count: 1 },
          { body: "fulfil", key: "o1", count: 1 },
          { body: "invoice", key: "o1", count: 1 },
          { body: "invoice", key: "probe", count: 1 },
          { body: "receipt", key: "o1", count: 1 },
        ]);
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 180_000);
});

/** The setting of the application's own session: its transaction may stay idle while the test calls horsies. (The
 * scenario database ends a transaction that is idle for two seconds.) */
const KEEP_THE_TRANSACTION_OPEN = "SET LOCAL idle_in_transaction_session_timeout = 0";

/** `body` inside one application transaction on the database at `url`, committed when `body` returns. */
async function committed<T>(app: H.Horsies, url: string, body: (tx: H.CallerTransaction<Client>) => Promise<T>): Promise<T> {
  const connection = new Client({ connectionString: url });

  await connection.connect();

  try {
    const outcome = await app.inTransaction(connection, async (tx) => {
      await tx.connection.query(KEEP_THE_TRANSACTION_OPEN);

      return await body(tx);
    });

    return ofKind(outcome, "COMMITTED", "the application transaction").value;
  } finally {
    await connection.end();
  }
}

/** The advisory locks that the backend `pid` holds or waits for in a mode that stops another holder. horsies serializes
 * the writers of one run, one key of a run limit and one root start id with such locks. */
async function advisoryLocksNotShared(url: string, pid: number): Promise<string[]> {
  const rows = await rowsOf<{ readonly held: string }>(
    url,
    "SELECT classid || ':' || objid || ' ' || mode AS held FROM pg_locks "
      + "WHERE pid = $1 AND locktype = 'advisory' AND mode <> 'ShareLock' ORDER BY 1",
    [pid],
  );

  return rows.map((row) => row.held);
}

/** How many workflow runs of the database no open transaction has locked: `SKIP LOCKED` passes over the others. */
async function lockableWorkflowRuns(url: string): Promise<number> {
  const rows = await rowsOf(url, "SELECT 1 FROM horsies.horsies_workflow_runs FOR UPDATE SKIP LOCKED");

  return rows.length;
}

describe("TXN-01 the application's transaction beside no worker and beside other callers", () => {
  // No worker process exists when the application commits, so only the application's own transaction can have made the
  // sent run and the run of the start with no key: both are readable right after the commit, and nothing of the workflow
  // ran. The keyed start of the same transaction is held and not applied. Before the commit no run exists. The next
  // worker applies the held start and runs all three.
  test("txn_01_a_written_run_is_readable_at_the_commit_and_a_held_start_waits_while_no_worker_runs", async () => {
    await harness.withScenario("txn01_no_worker", async ({ url, workers }) => {
      const prog = program();
      const first = workers.start("intake:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, first.pid);

        // The first worker opens the id range of today; a send in a caller transaction needs an open range.
        const probe = await helpersH.startWorkflow(app, prog.invoice, { orderId: "probe" });
        const probeEnd = await helpers.waitForEnd(app, probe, { bound: STEP_BOUND });

        assert.deepEqual(probeEnd, { kind: "COMPLETED", value: { effect: "invoice", orderId: "probe" } });

        // The process of the only worker ended, and none of its children is left: nothing can apply a held call.
        first.descendants();
        assert.equal(await first.terminate(), 0, first.logTail());
        assert.equal(first.alive(), false);
        assert.deepEqual(await first.leakedChildren(), []);

        const order: OrderRef = { orderId: "o1" };

        const heldKey = H.Once("invoice-o2", { keep: H.Duration.hours(1) });

        const { sent, written, held } = await committed(app, url, async (tx) => {
          const calls = {
            sent: ofKind(await tx.now.send(prog.confirmEmail, order), "SENT_ON_COMMIT", "o1 sent"),
            written: ofKind(await tx.now.start(prog.invoice, order), "STARTED_ON_COMMIT", "o1 started"),
            held: ofKind(await tx.afterCommit.startKeyed(prog.invoice, { orderId: "o2" }, { key: heldKey }), "START_HELD", "o2 started"),
          };

          const unseenRuns = [
            await app.state(calls.sent.run), await app.state(calls.written.run), await app.state(calls.held.run),
          ];

          for (const unseen of unseenRuns) {
            const refused = ofKind(unseen, "NOT_READ", "a run is readable before the commit");

            assert.equal(refused.reason.kind, "RUN_NOT_FOUND_MAY_STILL_COMMIT", JSON.stringify(refused));
          }

          return calls;
        });

        const visible = await app.state(sent.run);
        const pending = await app.heldAnswer(held.call);

        // guarantee: O22p
        assert.equal(visible.kind, "FOUND", `the sent run is not readable at the commit: ${JSON.stringify(visible)}`);
        const read = ofKind(visible, "FOUND", "the sent run");

        assert.ok(read.value.state.kind === "OPEN" && read.value.state.code === "WAITING", JSON.stringify(read));
        assert.equal(read.value.origin.kind, "SENT_BY_CALLER", JSON.stringify(read));
        const writtenState = ofKind(await app.state(written.run), "FOUND", "the run of the start at the commit");

        assert.ok(writtenState.value.state.kind === "OPEN" && writtenState.value.state.code === "ACTIVE", JSON.stringify(writtenState));
        // guarantee: O22p
        assert.equal(pending.kind, "CALL_NOT_YET_APPLIED", `the held start before any worker ran: ${JSON.stringify(pending)}`);
        assert.equal((await app.state(held.run)).kind, "NOT_READ");

        const second = workers.start("intake:shared_async", { name: "w2" });

        await harness.liveWorkerId(app, second.pid);

        const started = await answerOf(async () => await app.heldAnswer(held.call), "STARTED", "o2: the held start applied");

        assert.ok(sameWorkflowRunRef(started.run, held.run) && !started.alreadyStarted, JSON.stringify(started));

        const sentEnd = await helpers.waitForEnd(app, sent.run, { bound: STEP_BOUND });
        const startEnd = await helpers.waitForEnd(app, started.run, { bound: STEP_BOUND });

        assert.deepEqual(sentEnd, { kind: "COMPLETED", value: { effect: "confirm", orderId: "o1" } });
        assert.deepEqual(startEnd, { kind: "COMPLETED", value: { effect: "invoice", orderId: "o2" } });
        const writtenEnd = await helpers.waitForEnd(app, written.run, { bound: STEP_BOUND });

        assert.deepEqual(writtenEnd, { kind: "COMPLETED", value: { effect: "invoice", orderId: "o1" } });
        await helpers.checkFreshAppReads(prog.definitions, url, [
          [sent.run, sentEnd], [written.run, writtenEnd], [started.run, startEnd],
        ]);
        await invariants.checkEffectsOnce(url, { confirm: new Set(["o1"]), invoice: new Set(["probe", "o1", "o2"]) });
        await invariants.checkBodyStarts(url, [
          { body: "confirm", key: "o1", count: 1 },
          { body: "invoice", key: "probe", count: 1 },
          { body: "invoice", key: "o1", count: 1 },
          { body: "invoice", key: "o2", count: 1 },
        ]);
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 240_000);

  // The application's transaction signals two waiting runs, sends under a key and starts a graph, and stays open. The
  // transaction writes the send and the start, and holds the other calls: it has no lock that stops another writer, and a
  // signal, a cancel and a send with the same key from another connection answer while it is open. After the commit each held call answers what the
  // concurrent commands left.
  test("txn_01_an_open_application_transaction_stops_no_command_on_the_runs_and_the_key_that_it_names", async () => {
    await harness.withScenario("txn01_open_tx", async ({ url, workers }) => {
      const prog = program();
      const worker = workers.start("intake:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);

        const toSignal = await helpersH.startWorkflow(app, prog.fulfil, { orderId: "to-signal" });
        const toCancel = await helpersH.startWorkflow(app, prog.fulfil, { orderId: "to-cancel" });

        for (const run of [toSignal, toCancel]) {
          await helpersH.waitSuspendedIn(app, run, "WAIT_FOR_FIRST", { what: `${run.id.toText()} waits for its Paid signal` });
        }

        const order: OrderRef = { orderId: "o1" };
        const key = H.Once("receipt-o1", { keep: H.Duration.hours(1) });

        const { calls, other } = await committed(app, url, async (tx) => {
          const held = {
            sent: ofKind(await tx.now.send(prog.confirmEmail, order), "SENT_ON_COMMIT", "o1 sent"),
            signalled: ofKind(
              await tx.afterCommit.signal(toSignal, Paid, { amountCents: 1 }, { matchKey: "to-signal" }), "SIGNAL_HELD", "to-signal",
            ),
            cancelled: ofKind(
              await tx.afterCommit.signal(toCancel, Paid, { amountCents: 1 }, { matchKey: "to-cancel" }), "SIGNAL_HELD", "to-cancel",
            ),
            keyed: ofKind(await tx.afterCommit.sendKeyed(prog.sendReceipt, order, { key }), "SEND_HELD", "o1 keyed"),
            graph: ofKind(await tx.now.start(prog.invoice, order), "STARTED_ON_COMMIT", "o1 started"),
          };

          // The locks of the open transaction, read from another connection.
          const backend = await tx.connection.query<{ pid: number }>("SELECT pg_backend_pid() AS pid");
          const heldAlone = await advisoryLocksNotShared(url, Number(backend.rows[0]?.pid));

          // guarantee: P8-3
          assert.deepEqual(heldAlone, [], `the open transaction holds locks that stop other writers: ${heldAlone.join(", ")}`);
          // The two waiting runs are the only workflow runs of the database.
          const lockable = await lockableWorkflowRuns(url);

          // guarantee: P8-3
          assert.equal(lockable, 2, `the open transaction locked a row of a waiting run: ${String(lockable)} are free`);

          // Another caller's commands on the same runs and the same key, before the commit.
          const signalled = await app.signal(toSignal, Paid, { amountCents: 1 }, { matchKey: "to-signal" });

          // guarantee: P8-3
          assert.equal(signalled.kind, "SIGNALED", `a signal beside the open transaction: ${JSON.stringify(signalled)}`);
          const cancelled = await app.cancel(toCancel, { runningSteps: "STOP_RUNNING_STEPS", reason: "beside a transaction" });

          assert.equal(cancelled.kind, "APPLIED", `a cancel beside the open transaction: ${JSON.stringify(cancelled)}`);
          const sentByOther = await app.sendKeyed(prog.sendReceipt, order, { key });

          // guarantee: P8-3
          assert.equal(sentByOther.kind, "SENT", `a send with the key of the open transaction: ${JSON.stringify(sentByOther)}`);
          const otherSent = ofKind(sentByOther, "SENT", "the send of the other caller");

          assert.equal(otherSent.alreadySent, false, JSON.stringify(otherSent));
          assert.deepEqual(
            await helpers.waitForEnd(app, toSignal, { bound: STEP_BOUND }),
            { kind: "COMPLETED", value: { effect: "fulfil", orderId: "to-signal" } },
          );
          const stopped = await helpers.waitForEnd(app, toCancel, { bound: STEP_BOUND });

          assert.equal(stopped.kind, "NOT_COMPLETED", JSON.stringify(stopped));
          assert.equal((await app.heldAnswer(held.keyed.call)).kind, "CALL_NOT_COMMITTED_YET");

          return { calls: held, other: otherSent };
        });

        // After the commit: both signals meet an ended run, the keyed send names the run of the other caller.
        for (const call of [calls.signalled.call, calls.cancelled.call]) {
          const refused = await answerOf(async () => await app.heldAnswer(call), "NOT_SIGNALED", "a held signal answered");

          assert.equal(refused.reason.kind, "RUN_ALREADY_ENDED", JSON.stringify(refused));
        }

        const replayed = await answerOf(async () => await app.heldAnswer(calls.keyed.call), "SENT", "the held keyed send answered");

        assert.ok(replayed.alreadySent && invariants.isSameId(replayed.run.id, other.run.id), JSON.stringify(replayed));

        for (const [run, effect] of [[calls.sent.run, "confirm"], [other.run, "receipt"], [calls.graph.run, "invoice"]] as const) {
          assert.deepEqual(
            await helpers.waitForEnd(app, run, { bound: STEP_BOUND }),
            { kind: "COMPLETED", value: { effect, orderId: "o1" } },
          );
        }

        await invariants.checkEffectsOnce(url, {
          fulfil: new Set(["to-signal"]), confirm: new Set(["o1"]), receipt: new Set(["o1"]), invoice: new Set(["o1"]),
        });
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 240_000);
});
