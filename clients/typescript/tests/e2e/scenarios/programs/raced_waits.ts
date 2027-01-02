// Scenario DUR-03, the other members of a first wait: they are stopped, or they go on.
//
// Durable `race(RaceIn)` starts the step `slow`, then waits with `waitFirst` for `slow` or the signal `Decided`, with the
// `unfinished` of its input. After the wait it runs the step `follow`, and returns the answer of the wait as text.
//
// - `slow` stands at the gate `slow:<label>` and then applies its effect. When it is asked to stop at the gate, it applies
//   the effect `saw_stop` with the key `<label>:<cause>`, stands at the gate `wind_down:<label>`, and ends without its own
//   effect. So the time between its stop request and its end is as long as the scenario needs it.
// - `follow` stands at the gate `follow:<label>`. Its start shows that the body went on after the wait. It retries a process
//   loss, and `slow` does too: only the stop keeps a lost attempt of `slow` from a retry.

import {
  Duration,
  Retry,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  RunDeadline,
  type TaskDefinition,
  type Unfinished,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  scenarioDefinitions,
  type PortedMode,
  type WorkerProfileOptions,
} from "./common.ts";
import { gateName, gatedTask, stopRequested, type Done, type Label } from "./gated.ts";

export const SLOW = "slow";
export const FOLLOW = "follow";
export const SAW_STOP = "saw_stop";
export const WIND_DOWN = "wind_down";

/** The bound of a wait that its time must end: long enough for the claim and the start of `slow` before it. */
export const SHORT_WINDOW = Duration.seconds(10);

/** The bound of a wait that the signal must end: far above the run time of the scenario. */
const FAR_WINDOW = Duration.minutes(10);

/** The cancel grace of `slow`: above the time that a scenario holds its wind-down, so that the body ends by itself. */
const WIND_DOWN_GRACE = Duration.seconds(60);

const ISOLATED_PROCESSES = 4;
const SEATS_PER_SHARED_PROCESS = 8;

export const Decided = defineSignal({
  name: "dur03_decided",
  payload: h.object({ choice: h.string() }),
  bufferLimit: 1,
});

/** What ends the wait of `race`. */
export const ENDS_BY = ["SIGNAL", "TIME"] as const;

export type EndsBy = (typeof ENDS_BY)[number];

function windowOf(endsBy: EndsBy): Duration {
  switch (endsBy) {
    case "SIGNAL":
      return FAR_WINDOW;
    case "TIME":
      return SHORT_WINDOW;
  }
}

export interface RaceIn {
  readonly label: string;
  readonly endsBy: EndsBy;
  readonly unfinished: Unfinished;
}

export interface Raced {
  readonly answer: string;
}

/** The execution of `slow` with its grace. */
function slowExecution(mode: PortedMode) {
  switch (mode) {
    case "isolated":
      return { execution: "ISOLATED", cancelGrace: WIND_DOWN_GRACE } as const;
    case "shared_async":
      return { execution: "SHARED_ASYNC", cancelGrace: WIND_DOWN_GRACE } as const;
  }
}

function neverOpened(stage: string, label: string, closed: ledger.GateTimedOut): Error {
  return new Error(`${stage} ${label}: the gate ${closed.gate} was never opened`);
}

/** The body of `slow` after its stop request: it notes the cause and stands until the scenario lets it end. */
async function windDown(attempt: Attempt, label: string) {
  const request = attempt.stopRequest();

  if (request.kind !== "STOP_REQUESTED") {
    throw new Error("the gate answered a stop, and the attempt has no stop request");
  }

  await ledger.applyEffect(SAW_STOP, `${label}:${request.cause}`, factsOf(attempt));
  const closed = await ledger.waitGate(gateName(WIND_DOWN, label));

  if (closed !== undefined) {
    throw neverOpened(WIND_DOWN, label, closed);
  }

  return request;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly race: DurableFunctionDefinition<RaceIn, Raced, never>;
  readonly slow: TaskDefinition<Label, Done, never>;
  readonly follow: TaskDefinition<Label, Done, never>;
}

const programs = new Map<PortedMode, Program>();

export function program(mode: PortedMode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const retry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: [...LOSS_CODES] });

  const slow = defineTask({
    name: "dur03_slow",
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    ...slowExecution(mode),
    timeout: GATED_BODY_TIMEOUT,
    retry,
    retention: RETENTION,
  });

  const follow = gatedTask("dur03_follow", FOLLOW, mode, { retry });

  const race = defineDurableFunction({
    name: "dur03_race",
    version: 1,
    input: h.object({ label: h.string(), endsBy: h.enumOf(ENDS_BY), unfinished: h.enumOf(["LET_RUN", "STOP"]) }),
    output: h.object({ answer: h.string() }),
    execution: executionOf(mode),
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Decided],
    otherTargets: [follow.definition],
  });

  const slowBody = implement(slow, async (attempt: Attempt, value) => {
    await ledger.recordStart(SLOW, value.label, factsOf(attempt));
    const closed = await ledger.waitGateOrStop(gateName(SLOW, value.label), () => stopRequested(attempt));

    switch (closed?.kind) {
      case "GATE_STOPPED":
        return await windDown(attempt, value.label);

      case "GATE_TIMED_OUT":
        throw neverOpened(SLOW, value.label, closed);

      case undefined:
        await ledger.applyEffect(SLOW, value.label, factsOf(attempt));

        return ok({ stage: SLOW, label: value.label });
    }
  });

  const raceBody = implement(race, async (ctx, value) => {
    const step = await ctx.startStep(slow, { label: value.label });

    const first = await ctx.waitFirst({ slow: step, decided: Decided.arrival() }, {
      until: windowOf(value.endsBy),
      unfinished: value.unfinished,
    });

    const followed = await ctx.runStep(follow.definition, { label: value.label });

    if (followed.kind !== "COMPLETED") {
      return followed;
    }

    if (first.kind === "TIME_REACHED") {
      return ok({ answer: "TIME" });
    }

    switch (first.member) {
      case "slow":
        return ok({ answer: `SLOW ${first.answer.kind}` });

      case "decided":
        return ok({ answer: `SIGNAL ${first.answer.payload.choice}` });
    }
  });

  const definitions = scenarioDefinitions({ tasks: [slowBody, follow.body], workflows: [raceBody] });
  const result: Program = { definitions, race, slow, follow: follow.definition };

  programs.set(mode, result);

  return result;
}

export function workerProfile(): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: PortedMode): string {
  return `dur03-raced-${mode}`;
}
