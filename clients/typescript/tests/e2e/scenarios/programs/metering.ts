// Scenario SIG-02: usage metering.
//
// Durable `meter_session(MeterIn)` takes `Usage` signals and adds their units until a `Close` signal, then runs the
// step `bill` and returns the total. Graph `session_graph(MeterIn)` takes one `Usage` at a signal-wait node and records
// it in the task `record`. Both are started by `signal_or_start` with the key `cust-<customer>`.

import {
  AllOf,
  Duration,
  Retry,
  defineDurableFunction,
  defineError,
  defineGraph,
  defineSignal,
  defineTask,
  err,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  RunDeadline,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const SIGNAL_WINDOW = Duration.minutes(5);

/** The until bound of each wait of a session: far above the scenario, so only a signal ends a wait. */
export const USAGE_BUFFER = 16;

/** The buffer of the signal `Usage`: above the eight concurrent callers of the scenario. */
export const EVENTS_PER_SESSION = 32;

/** The most signals that a session takes before it gives up: above the eight of the scenario. */
export const KEEP = Duration.seconds(30);
/** How long the key of a customer outlives the end of its run. */

export const Usage = defineSignal({
  name: "sig02_usage",
  payload: h.object({ units: h.int() }),
  bufferLimit: USAGE_BUFFER,
});

export const Close = defineSignal({
  name: "sig02_close",
  payload: h.object({ reason: h.string() }),
  bufferLimit: 2,
});

export const SessionAbandoned = defineError("SESSION_ABANDONED", h.object({ customer: h.string() }));

export interface MeterIn {
  readonly customer: string;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly meterSession: DurableFunctionDefinition<
    MeterIn,
    { readonly customer: string; readonly total: number },
    ReturnType<typeof SessionAbandoned>
  >;
  readonly sessionGraph: GraphDefinition<MeterIn, { readonly customer: string }>;
  readonly bill: TaskDefinition<
    { readonly customer: string; readonly total: number },
    { readonly customer: string },
    never
  >;
  readonly record: TaskDefinition<
    { readonly usage: { readonly units: number } },
    { readonly customer: string },
    never
  >;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);

  const bill = defineTask({
    name: "sig02_bill",
    input: h.object({ customer: h.string(), total: h.int() }),
    output: h.object({ customer: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const record = defineTask({
    name: "sig02_record",
    input: h.object({ usage: h.object({ units: h.int() }) }),
    output: h.object({ customer: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const meterSession = defineDurableFunction({
    name: "sig02_meter_session",
    version: 1,
    input: h.object({ customer: h.string() }),
    output: h.object({ customer: h.string(), total: h.int() }),
    errors: [SessionAbandoned],
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Usage, Close],
  });

  const sessionGraph = defineGraph({
    name: "sig02_session_graph",
    version: 1,
    input: h.object({ customer: h.string() }),
    output: h.object({ customer: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Usage],
  });

  const billBody = implement(bill, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("bill", value.customer, facts);
    await ledger.applyEffect("bill", value.customer, facts);

    return ok({ customer: value.customer });
  });

  const recordBody = implement(record, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("record", "g1", facts);
    await ledger.applyEffect("record", "g1", facts);

    return ok({ customer: `units-${String(value.usage.units)}` });
  });

  const sessionBody = implement(meterSession, async (ctx, value) => {
    let total = 0;

    for (let index = 0; index < EVENTS_PER_SESSION; index += 1) {
      const first = await ctx.waitFirst({ usage: Usage.arrival(), close: Close.arrival() }, { until: SIGNAL_WINDOW });

      if (first.kind === "TIME_REACHED") {
        return err(SessionAbandoned({ customer: value.customer }));
      }

      switch (first.member) {
        case "usage":
          total += first.answer.payload.units;
          break;
        case "close": {
          const billed = await ctx.runStep(bill, { customer: value.customer, total });

          if (billed.kind === "COMPLETED") {
            return ok({ customer: value.customer, total });
          }

          if (billed.kind === "NOT_COMPLETED") {
            return billed;
          }

          throw new Error(`bill step ended ${JSON.stringify(billed)}`);
        }
      }
    }

    return err(SessionAbandoned({ customer: value.customer }));
  });

  const sessionGraphBody = implement(sessionGraph, {
    checkInputs: [{ customer: "check" }],
    build(g, _value) {
      const take = g.signalWait("take", Usage, { until: SIGNAL_WINDOW });
      const recorded = g.task("record", record, { usage: take.value() }, { waitsFor: AllOf([take]) });

      return g.end({ output: recorded, completesWhen: AllOf([recorded]) });
    },
  });

  const definitions = scenarioDefinitions({
    tasks: [billBody, recordBody],
    workflows: [sessionBody, sessionGraphBody],
  });

  const result: Program = {
    mode,
    definitions,
    meterSession,
    sessionGraph,
    bill,
    record,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: 6, sharedSeats: 8 };
}

export function workerName(mode: Mode): string {
  return `sig02-${mode}`;
}
