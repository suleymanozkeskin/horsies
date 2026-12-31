// Scenario TXN-01: order intake in the application's own transaction.
//
// One order brings four runs, all made in the caller's transaction on the Perennial database: the task `confirm_email`
// (an unkeyed send, written in the transaction), the durable function `fulfil` (a held start) that waits for a `Paid`
// signal (a held signal to the run that the same transaction starts) and then runs the step `ship`, the graph `invoice`
// (a held start, one task node), and the task `send_receipt` (a keyed send, held). Every body applies one effect under
// the order id.

import {
  AllOf,
  Duration,
  Retry,
  defineDurableFunction,
  defineGraph,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  RunDeadline,
  type TaskDefinition,
  type TaskImplementation,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const PAID_WINDOW = Duration.minutes(5);

/** The bound of the Paid wait: far above the scenario's run time, so only the signal ends the wait. */
export const WORKFLOW_DEADLINE = Duration.minutes(15);
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 8;

export interface OrderRef {
  readonly orderId: string;
}

export interface Done {
  readonly effect: string;
  readonly orderId: string;
}

export const Paid = defineSignal({
  name: "paid",
  payload: h.object({ amountCents: h.int() }),
  bufferLimit: 2,
  matchKey: "REQUIRED",
});

export interface Program {
  readonly definitions: DefinitionsType;
  readonly confirmEmail: TaskDefinition<OrderRef, Done, never>;
  readonly sendReceipt: TaskDefinition<OrderRef, Done, never>;
  readonly ship: TaskDefinition<OrderRef, Done, never>;
  readonly invoiceLine: TaskDefinition<OrderRef, Done, never>;
  readonly fulfil: DurableFunctionDefinition<OrderRef, Done, never>;
  readonly invoice: GraphDefinition<OrderRef, Done>;
}

function effectTask(name: string, effect: string): {
  readonly definition: TaskDefinition<OrderRef, Done, never>;
  readonly body: TaskImplementation;
} {
  const definition = defineTask({
    name,
    input: h.object({ orderId: h.string() }),
    output: h.object({ effect: h.string(), orderId: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const body = implement(definition, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart(effect, value.orderId, facts);
    await ledger.applyEffect(effect, value.orderId, facts);

    return ok({ effect, orderId: value.orderId });
  });

  return { definition, body };
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const confirm = effectTask("txn01_confirm_email", "confirm");
  const receipt = effectTask("txn01_send_receipt", "receipt");
  const ship = effectTask("txn01_ship", "fulfil");
  const invoiceLine = effectTask("txn01_invoice_line", "invoice");

  const fulfil = defineDurableFunction({
    name: "txn01_fulfil",
    version: 1,
    input: h.object({ orderId: h.string() }),
    output: h.object({ effect: h.string(), orderId: h.string() }),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Paid],
  });

  const fulfilBody = implement(fulfil, async (ctx, value) => {
    const waited = await ctx.wait(Paid.arrival({ matchKey: value.orderId }), { until: PAID_WINDOW });

    if (waited.kind === "TIME_REACHED") {
      throw new Error(`${value.orderId}: no Paid signal within the bound`);
    }

    if (waited.kind !== "SIGNAL_RECEIVED") {
      throw new Error(`${value.orderId}: unexpected Paid wait ${JSON.stringify(waited)}`);
    }

    const done = await ctx.runStep(ship.definition, value);

    if (done.kind === "COMPLETED") {
      return ok(done.value);
    }

    if (done.kind === "NOT_COMPLETED") {
      return done;
    }

    throw new Error(`${value.orderId}: ship ended ${JSON.stringify(done)}`);
  });

  const invoice = defineGraph({
    name: "txn01_invoice",
    version: 1,
    input: h.object({ orderId: h.string() }),
    output: h.object({ effect: h.string(), orderId: h.string() }),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const invoiceBody = implement(invoice, {
    checkInputs: [{ orderId: "check" }],
    build(g, value) {
      const line = g.task("invoice_line", invoiceLine.definition, value);

      return g.end({ output: line, completesWhen: AllOf([line]) });
    },
  });

  cached = {
    definitions: scenarioDefinitions({
      tasks: [confirm.body, receipt.body, ship.body, invoiceLine.body],
      workflows: [fulfilBody, invoiceBody],
    }),
    confirmEmail: confirm.definition,
    sendReceipt: receipt.definition,
    ship: ship.definition,
    invoiceLine: invoiceLine.definition,
    fulfil,
    invoice,
  };

  return cached;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(): string {
  return "txn01";
}
