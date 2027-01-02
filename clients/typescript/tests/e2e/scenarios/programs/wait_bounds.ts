// Scenario DUR-01: a courier desk waits for events outside its run, each wait with an `until` bound.
//
// Durable `desk(DeskIn)` waits twice: first with `SHORT_BOUND`, then with `FAR_BOUND`, and returns the answer of each wait
// as text. `awaited` names the event of the first wait:
// - SIGNAL: the signal `Call`;
// - END_REQUEST: the end request of the run. The open step `stand` is a second member of each wait; its body stands at
//   the gate `stand:END_REQUEST` until the run stops it at its return;
// - PUBLISHED_VALUE: a value of `POSITION` of the task `courier`, which the desk sends. The courier stands at the gate
//   `courier` before it publishes.
//
// Nothing comes before the test sends it or opens the gate, so only its bound can end the first wait. The second wait is
// for the same event, but the PUBLISHED_VALUE desk waits for the signal `Call`: a worker looks for the changes of other
// runs only in its recovery turn (every 30 s, `check_interval_micros` of `core/model/src/core/config/recovery.rs`), and that
// delay says nothing about a bound.
//
// The task `tick` does nothing: the test sends it while the first waits run, because its notice starts a claim pass of the
// worker. It runs on a shared async seat in every mode, so it takes no isolated process from the desks.

import {
  ChangeOf,
  Duration,
  EndRequest,
  Retry,
  defineDurableFunction,
  definePublishedValue,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  RunDeadline,
  type TaskDefinition,
  type Worker,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  RETENTION,
  WAKE_UP_CRASH_LIMIT,
  WORKFLOW_DEADLINE,
  executionOf,
  mixedWorker,
  scenarioDefinitions,
  type Mode,
  type WorkerProfileOptions,
} from "./common.ts";
import { gatedTask, type Done, type Label } from "./gated.ts";

/** The bound of the first wait. It is above the linger time of a worker that names none (2 s,
 * `DEFAULT_WAKE_UP_LINGER_MICROS` of `core/model/src/core/defaults.rs`), so the wake-up of the desk with an open step ends
 * before the bound. */
export const SHORT_BOUND_MS = 3_000;
export const SHORT_BOUND = Duration.milliseconds(SHORT_BOUND_MS);

/** A linger time (0 to 60 s by the configuration) that is far above the first bound and the time to the next claim. */
export const LONG_LINGER = Duration.seconds(20);

/** The bound of the second wait: far above the time that the test takes to send the event. */
export const FAR_BOUND = Duration.minutes(10);

export const COURIER_GATE = "courier";

/** A seat for each body that can run at once: three desks, the courier, the open step and a tick. */
export const ISOLATED_PROCESSES = 6;
export const SEATS_PER_SHARED_PROCESS = 6;

export const POSITION = definePublishedValue({ name: "dur01_courier_position", value: h.int() });

export const Call = defineSignal({
  name: "dur01_call",
  payload: h.object({ note: h.string() }),
  bufferLimit: 1,
});

/** The events outside its run that a desk can wait for. */
export const AWAITED = ["SIGNAL", "END_REQUEST", "PUBLISHED_VALUE"] as const;

export type Awaited = (typeof AWAITED)[number];

export interface DeskIn {
  readonly awaited: Awaited;
}

export interface DeskOut {
  readonly awaited: Awaited;
  readonly firstWait: string;
  readonly secondWait: string;
}

export interface CourierIn {
  readonly desk: string;
}

export interface Delivered {
  readonly desk: string;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly desk: DurableFunctionDefinition<DeskIn, DeskOut, never>;
  readonly stand: TaskDefinition<Label, Done, never>;
  readonly courier: TaskDefinition<CourierIn, Delivered, never>;
  readonly tick: TaskDefinition<Label, Label, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const stand = gatedTask("dur01_stand", "stand", mode);

  const courier = defineTask({
    name: "dur01_courier",
    input: h.object({ desk: h.string() }),
    output: h.object({ desk: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
    published: [POSITION],
  });

  const tick = defineTask({
    name: "dur01_tick",
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const desk = defineDurableFunction({
    name: "dur01_desk",
    version: 1,
    input: h.object({ awaited: h.enumOf(AWAITED) }),
    output: h.object({ awaited: h.enumOf(AWAITED), firstWait: h.string(), secondWait: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Call],
    otherTargets: [courier],
  });

  const courierBody = implement(courier, async (attempt, value) => {
    const closed = await ledger.waitGate(COURIER_GATE);

    if (closed !== undefined) {
      throw new Error(`courier ${value.desk}: the gate ${closed.gate} was never opened`);
    }

    await attempt.publish(POSITION, 1);

    return ok({ desk: value.desk });
  });

  const tickBody = implement(tick, async (_attempt, value) => ok(value));

  const deskBody = implement(desk, async (ctx, value) => {
    switch (value.awaited) {
      case "SIGNAL": {
        const answers: string[] = [];

        for (const until of [SHORT_BOUND, FAR_BOUND]) {
          const answer = await ctx.wait(Call.arrival(), { until });

          answers.push(answer.kind === "TIME_REACHED" ? "TIME_REACHED" : `CALL ${answer.payload.note}`);
        }

        return ok({ awaited: value.awaited, firstWait: String(answers[0]), secondWait: String(answers[1]) });
      }

      case "END_REQUEST": {
        const openStep = await ctx.startStep(stand.definition, { label: value.awaited });
        const answers: string[] = [];

        for (const until of [SHORT_BOUND, FAR_BOUND]) {
          const answer = await ctx.waitFirst({ endRequest: EndRequest.arrival(), openStep }, { until });

          if (answer.kind === "TIME_REACHED") {
            answers.push(answer.kind);
          } else {
            answers.push(answer.member === "endRequest" ? "END_REQUESTED" : answer.member);
          }
        }

        return ok({ awaited: value.awaited, firstWait: String(answers[0]), secondWait: String(answers[1]) });
      }

      case "PUBLISHED_VALUE": {
        const sent = await ctx.send(courier, { desk: value.awaited });

        if (sent.kind !== "SENT") {
          throw new Error(`send refused: ${JSON.stringify(sent)}`);
        }

        const first = await ctx.wait(ChangeOf.published(sent.run, POSITION), { until: SHORT_BOUND });
        const second = await ctx.wait(Call.arrival(), { until: FAR_BOUND });

        return ok({
          awaited: value.awaited,
          firstWait: first.kind,
          secondWait: second.kind === "TIME_REACHED" ? second.kind : `CALL ${second.payload.note}`,
        });
      }
    }
  });

  const definitions = scenarioDefinitions({
    tasks: [stand.body, courierBody, tickBody],
    workflows: [deskBody],
  });

  const result: Program = { mode, definitions, desk, stand: stand.definition, courier, tick };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `dur01-bounds-${mode}`;
}

/** The same worker with wake-ups that linger for `LONG_LINGER`. */
export function longLingerWorker(mode: Mode): Worker {
  return {
    ...mixedWorker(`dur01-long-linger-${mode}`, workerProfile(mode)),
    workflows: { wakeUpCrashLimit: WAKE_UP_CRASH_LIMIT, linger: LONG_LINGER },
  };
}
