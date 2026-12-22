// Scenario TXN-01 (caller transaction): order intake in the application's own transaction.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Client } from "pg";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import { Paid, program, type Done, type OrderRef, type Program } from "./programs/intake.ts";

const STEP_BOUND = harness.STEP_BOUND;
/** How long a held call, a run or an answer may take to show its state on a loaded machine. */

interface RawPlaced {
  readonly orderId: string;
  readonly sent: H.TransactionSendOutcome<H.TaskRunRef<OrderRef, Done, never>>;
  readonly started: H.TransactionStartOutcome<H.DurableRunRef<OrderRef, Done, never>>;
  readonly signalled: H.TransactionSignalOutcome<H.SignalSent>;
  readonly invoiced: H.TransactionStartOutcome<H.GraphRunRef<OrderRef, Done>>;
  readonly keyed: H.TransactionKeyedSendOutcome<H.TaskRunRef<OrderRef, Done, never>>;
}

interface Placed {
  /** The answers of the calls that one order transaction made. */
  readonly orderId: string;
  readonly sent: Extract<RawPlaced["sent"], { readonly kind: "SENT_ON_COMMIT" }>;
  readonly started: Extract<RawPlaced["started"], { readonly kind: "START_HELD" }>;
  readonly signalled: Extract<RawPlaced["signalled"], { readonly kind: "SIGNAL_HELD" }>;
  readonly invoiced: Extract<RawPlaced["invoiced"], { readonly kind: "START_HELD" }>;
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
  const sent = await tx.send(prog.confirmEmail, ref);
  const started = requireKind(await tx.start(prog.fulfil, ref), "START_HELD", `${orderId} started`);
  const signalled = await tx.signal(started.run, Paid, { amountCents: 1_000 }, { matchKey: orderId });
  const invoiced = await tx.start(prog.invoice, ref);

  const keyed = await tx.sendKeyed(prog.sendReceipt, ref, {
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
    invoiced: requireKind(raw.invoiced, "START_HELD", `${raw.orderId} invoiced`),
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
  /** One application transaction: the order row, a send, a held start, a held signal to that start, a held start of
   * a graph, a keyed send; then the commit or the rollback of the application. */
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

        // An id range is open once a worker booted; a held start must not meet ID_RANGE_NOT_OPEN.
        const startedProbe = await harness.whenRangeOpen(() => app.start(prog.invoice, { orderId: "probe" }));

        assert.equal(startedProbe.kind, "STARTED", JSON.stringify(startedProbe));

        if (startedProbe.kind !== "STARTED") {
          throw new Error(JSON.stringify(startedProbe));
        }

        const probe = startedProbe.run;
        const committed = await placeOrder(app, prog, url, "o1", true);
        const rolledBack = await placeOrder(app, prog, url, "o2", false);

        // The commit: the send is visible at commit; every held call is applied after it, in order.
        assert.equal(committed.sent.kind, "SENT_ON_COMMIT", JSON.stringify(committed.sent));
        assert.equal(committed.started.kind, "START_HELD", JSON.stringify(committed.started));
        assert.equal(committed.signalled.kind, "SIGNAL_HELD", JSON.stringify(committed.signalled));
        assert.equal(committed.invoiced.kind, "START_HELD", JSON.stringify(committed.invoiced));
        assert.equal(committed.keyed.kind, "SEND_HELD", JSON.stringify(committed.keyed));

        const started = await answerOf(
          async () => await app.callAnswer(committed.started.call),
          "STARTED",
          "o1: the held start applied",
        );

        assert.ok(
          sameWorkflowRunRef(started.run, committed.started.run) && !started.alreadyStarted,
          JSON.stringify(started),
        );

        const signalled = await answerOf(
          async () => await app.callAnswer(committed.signalled.call),
          "SIGNALED",
          "o1: the held signal applied",
        );

        assert.equal(signalled.kind, "SIGNALED", JSON.stringify(signalled));

        const invoiced = await answerOf(
          async () => await app.callAnswer(committed.invoiced.call),
          "STARTED",
          "o1: the held graph start applied",
        );

        assert.ok(
          sameWorkflowRunRef(invoiced.run, committed.invoiced.run) && !invoiced.alreadyStarted,
          JSON.stringify(invoiced),
        );

        const keyed = await answerOf(
          async () => await app.callAnswer(committed.keyed.call),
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
        assert.equal(rolledBack.invoiced.kind, "START_HELD", JSON.stringify(rolledBack.invoiced));
        assert.equal(rolledBack.keyed.kind, "SEND_HELD", JSON.stringify(rolledBack.keyed));
        await assertRolledBackCall("started", async () => await app.callAnswer(rolledBack.started.call));
        await assertRolledBackCall("signalled", async () => await app.callAnswer(rolledBack.signalled.call));
        await assertRolledBackCall("invoiced", async () => await app.callAnswer(rolledBack.invoiced.call));
        await assertRolledBackCall("keyed", async () => await app.callAnswer(rolledBack.keyed.call));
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
