// Scenario OBS-01: programs on a worker with a metrics endpoint on `PERENNIAL_METRICS_PORT`.
//
// The shared_async plan of the CMP-01 programme runs on one worker with a metrics port, and the test scrapes its
// `/metrics` endpoint and compares the series with the database history.
//
// The durable function `obs01_receiver` takes the letter with the match key of its input and ends. A letter with
// another match key stays with the run to its end. The task `obs01_receiver_ended` starts when the run ends.

import {
  Duration,
  EndHook,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  RunDeadline,
} from "../../../../perennial/src/index.ts";

import { program as cmp01Program, uniform, workerProfile, type Program } from "./fulfilment.ts";
import { BODY_TIMEOUT, RETENTION, scenarioDefinitions, type WorkerProfileOptions } from "./common.ts";

export const METRICS_PORT_VARIABLE = "PERENNIAL_METRICS_PORT";
export const PLAN = uniform("shared_async");

let cached: Program | undefined;

export function program(): Program {
  if (cached === undefined) {
    cached = cmp01Program(PLAN);
  }

  return cached;
}

export function profile(): WorkerProfileOptions {
  return workerProfile("shared_async");
}

export function workerName(): string {
  return "cmp01-metrics-shared_async";
}

export const Letter = defineSignal({
  name: "obs01_letter",
  payload: h.object({ text: h.string() }),
  bufferLimit: 4,
  matchKey: "REQUIRED",
});

/** The bound of the wait for a letter: far above the run time of the scenario, so only a letter ends the wait. */
const LETTER_WINDOW = Duration.minutes(5);

export interface ReceiverIn {
  /** The match key of the letter that the run takes. */
  readonly awaited: string;
}

export interface ReceiverOut {
  readonly text: string;
}

export interface ReceiverProgram {
  readonly definitions: DefinitionsType;
  readonly receiver: DurableFunctionDefinition<ReceiverIn, ReceiverOut, never>;
}

let cachedReceiver: ReceiverProgram | undefined;

export function receiverProgram(): ReceiverProgram {
  if (cachedReceiver !== undefined) {
    return cachedReceiver;
  }

  const receiverIn = h.object({ awaited: h.string() });
  const receiverOut = h.object({ text: h.string() });

  const receiverEnded = defineTask({
    name: "obs01_receiver_ended",
    input: h.runEndHookInput({ input: receiverIn, output: receiverOut }),
    output: receiverOut,
    execution: "ISOLATED",
    timeout: BODY_TIMEOUT,
    retention: RETENTION,
  });

  const receiver = defineDurableFunction({
    name: "obs01_receiver",
    version: 1,
    input: receiverIn,
    output: receiverOut,
    execution: "ISOLATED",
    deadline: RunDeadline.after(Duration.minutes(10)),
    retention: RETENTION,
    signals: [Letter],
    endHooks: [EndHook.task(receiverEnded)],
  });

  const receiverEndedBody = implement(receiverEnded, async (_attempt, value) => ok({ text: value.input.awaited }));

  const receiverBody = implement(receiver, async (ctx, value) => {
    const taken = await ctx.wait(Letter.arrival({ matchKey: value.awaited }), { until: LETTER_WINDOW });

    if (taken.kind !== "SIGNAL_RECEIVED") {
      throw new Error(`obs01_receiver: the wait for ${value.awaited} gave ${JSON.stringify(taken)}`);
    }

    return ok({ text: taken.payload.text });
  });

  cachedReceiver = {
    definitions: scenarioDefinitions({ tasks: [receiverEndedBody], workflows: [receiverBody] }),
    receiver,
  };

  return cachedReceiver;
}

export function receiverProfile(): WorkerProfileOptions {
  return { isolated: 2, sharedSeats: 1 };
}

export function receiverWorkerName(): string {
  return "obs01-receiver";
}
