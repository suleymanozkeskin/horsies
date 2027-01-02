// Scenario CTL-04: fraud review, task cancels on runs that a durable function made.
//
// Durable `review_case(CaseIn)` sends the task `notify_analyst` (it stands at the gate `notify:<case>` and, at a stop
// request, records the cause and returns the stop request), on isolated seats also two tasks that ignore a stop request
// (`hold_killed`: `KILL_AFTER_GRACE` with a short grace; `hold_left`: `LEAVE_TO_BODY`), then runs the step `score` (it
// stands at the gate `score:<case>`) and returns. A run end hook task `archive_case` runs on the queue `ARCHIVE_QUEUE`,
// which the scenario pauses, so that no worker claims the hook run.

import {
  Duration,
  EndHook,
  Queue,
  Retry,
  defineDurableFunction,
  definePublishedValue,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type PublishedValue,
  RunDeadline,
  type RunEndHookInput,
  type TaskDefinition,
  type TaskImplementation,
  type WorkflowImplementation,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  RETENTION,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";
import { gatedTask, type Done, type Label } from "./gated.ts";

export const WORKFLOW_DEADLINE = Duration.minutes(15);
export const KILL_GRACE = Duration.seconds(2);

/** The cancel grace of `hold_killed`: after it, the child process of a task that ignores its stop request is killed. */
export const LEFT_GRACE = Duration.seconds(1);

/** The cancel grace of `hold_left`, below `KILL_GRACE`: when the process of `hold_killed` is gone, the grace of
 * `hold_left` has passed, and `LEAVE_TO_BODY` says that its process is still not killed. */
export const ARCHIVE_QUEUE_NAME = "ctl04_archive";
export const ARCHIVE_QUEUE = Queue(ARCHIVE_QUEUE_NAME, { priority: 50 });

/** The queue of the hook task; the scenario pauses it, so the hook run stays waiting. */
export const ISOLATED_PROCESSES = 8;
export const SEATS_PER_SHARED_PROCESS = 8;

export interface Reviewed {
  readonly label: string;
}

export interface Archived {
  readonly label: string;
}

export const ABANDONED_GRACE = Duration.seconds(1);

export const ABANDONED_PUB: PublishedValue<string> = definePublishedValue({
  name: "ctl04_abandoned_pub",
  value: h.string(),
});

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly reviewCase: DurableFunctionDefinition<Label, Reviewed, never>;
  readonly score: TaskDefinition<Label, Done, never>;
  readonly notifyAnalyst: TaskDefinition<Label, Done, never>;
  readonly archiveCase: TaskDefinition<RunEndHookInput<Label, Reviewed, never>, Archived, never>;
  readonly holdKilled: TaskDefinition<Label, Done, never> | undefined;
  readonly holdLeft: TaskDefinition<Label, Done, never> | undefined;
  readonly abandonedWriter: TaskDefinition<Label, Done, never> | undefined;
  /** The number of the step `score` of a run: after the sends (one send on shared seats, three on isolated). */
  readonly scoreStep: number;
}

const labelSchema = h.object({ label: h.string() });
const doneSchema = h.object({ stage: h.string(), label: h.string() });

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const score = gatedTask("ctl04_score", "score", mode);

  const archiveCase = defineTask({
    name: "ctl04_archive_case",
    input: h.runEndHookInput({ input: labelSchema, output: labelSchema }),
    output: labelSchema,
    execution,
    timeout: BODY_TIMEOUT,
    queue: ARCHIVE_QUEUE,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const notifyParts = mode === "isolated"
    ? { execution: "ISOLATED" as const, onStopRequest: "LEAVE_TO_BODY" as const }
    : { execution: "SHARED_ASYNC" as const };

  const notifyAnalyst = defineTask({
    name: "ctl04_notify_analyst",
    input: labelSchema,
    output: doneSchema,
    ...notifyParts,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const notifyBody = implement(notifyAnalyst, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("notify", value.label, facts);

    const closed = await ledger.waitGateOrStop(
      `notify:${value.label}`,
      () => attempt.stopRequest().kind === "STOP_REQUESTED",
    );

    if (closed !== undefined) {
      if (closed.kind === "GATE_TIMED_OUT") {
        throw new Error(`notify ${value.label}: the gate ${closed.gate} was never opened`);
      }

      const request = attempt.stopRequest();

      if (request.kind === "STOP_REQUESTED") {
        await ledger.applyEffect("saw_stop", `${value.label}:${request.cause}`, facts);

        return request;
      }

      throw new Error(`notify ${value.label}: stopped with no stop request`);
    }

    await ledger.applyEffect("notify", value.label, facts);

    return ok({ stage: "notify", label: value.label });
  });

  const archiveBody = implement(archiveCase, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("archive", value.input.label, facts);
    await ledger.applyEffect("archive", value.input.label, facts);

    return ok({ label: value.input.label });
  });

  let holdKilled: TaskDefinition<Label, Done, never> | undefined;
  let holdLeft: TaskDefinition<Label, Done, never> | undefined;
  let holdKilledBody: TaskImplementation | undefined;
  let holdLeftBody: TaskImplementation | undefined;

  if (mode === "isolated") {
    const killed = defineTask({
      name: "ctl04_hold_killed",
      input: labelSchema,
      output: doneSchema,
      execution: "ISOLATED",
      timeout: GATED_BODY_TIMEOUT,
      retry: Retry.none(),
      retention: RETENTION,
      cancelGrace: KILL_GRACE,
      onStopRequest: "KILL_AFTER_GRACE",
    });

    const left = defineTask({
      name: "ctl04_hold_left",
      input: labelSchema,
      output: doneSchema,
      execution: "ISOLATED",
      timeout: GATED_BODY_TIMEOUT,
      retry: Retry.none(),
      retention: RETENTION,
      cancelGrace: LEFT_GRACE,
      onStopRequest: "LEAVE_TO_BODY",
    });

    holdKilled = killed;
    holdLeft = left;
    holdKilledBody = implement(killed, async (attempt: Attempt, value) => {
      const facts = factsOf(attempt);

      await ledger.recordStart("hold_killed", value.label, facts);
      const closed = await ledger.waitGate(`hold_killed:${value.label}`);

      if (closed !== undefined) {
        throw new Error(`hold_killed ${value.label}: the gate ${closed.gate} was never opened`);
      }

      await ledger.applyEffect("hold_killed", value.label, facts);

      return ok({ stage: "hold_killed", label: value.label });
    });
    holdLeftBody = implement(left, async (attempt: Attempt, value) => {
      const facts = factsOf(attempt);

      await ledger.recordStart("hold_left", value.label, facts);
      const closed = await ledger.waitGate(`hold_left:${value.label}`);

      if (closed !== undefined) {
        throw new Error(`hold_left ${value.label}: the gate ${closed.gate} was never opened`);
      }

      await ledger.applyEffect("hold_left", value.label, facts);

      return ok({ stage: "hold_left", label: value.label });
    });
  }

  const reviewCase = defineDurableFunction({
    name: "ctl04_review_case",
    version: 1,
    input: labelSchema,
    output: labelSchema,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    endHooks: [EndHook.task(archiveCase)],
  });

  let reviewCaseBody: WorkflowImplementation;

  if (mode === "isolated" && holdKilled !== undefined && holdLeft !== undefined) {
    const killedTask = holdKilled;
    const leftTask = holdLeft;

    reviewCaseBody = implement(reviewCase, async (ctx, value) => {
      const notify = await ctx.send(notifyAnalyst, value);

      if (notify.kind !== "SENT") {
        return notify;
      }

      const killed = await ctx.send(killedTask, value);

      if (killed.kind !== "SENT") {
        return killed;
      }

      const left = await ctx.send(leftTask, value);

      if (left.kind !== "SENT") {
        return left;
      }

      const scored = await ctx.runStep(score.definition, value);

      if (scored.kind === "COMPLETED") {
        return ok({ label: value.label });
      }

      if (scored.kind === "NOT_COMPLETED") {
        return scored;
      }

      throw new Error(`review_case: score ended ${JSON.stringify(scored)}`);
    });
  } else {
    reviewCaseBody = implement(reviewCase, async (ctx, value) => {
      const notify = await ctx.send(notifyAnalyst, value);

      if (notify.kind !== "SENT") {
        return notify;
      }

      const scored = await ctx.runStep(score.definition, value);

      if (scored.kind === "COMPLETED") {
        return ok({ label: value.label });
      }

      if (scored.kind === "NOT_COMPLETED") {
        return scored;
      }

      throw new Error(`review_case: score ended ${JSON.stringify(scored)}`);
    });
  }

  const tasks: TaskImplementation[] = [score.body, notifyBody, archiveBody];
  let abandonedWriter: TaskDefinition<Label, Done, never> | undefined;

  if (mode === "shared_async") {
    const writer = defineTask({
      name: "ctl04_abandoned_writer",
      input: labelSchema,
      output: doneSchema,
      execution: "SHARED_ASYNC",
      timeout: GATED_BODY_TIMEOUT,
      retry: Retry.none(),
      retention: RETENTION,
      cancelGrace: ABANDONED_GRACE,
      published: [ABANDONED_PUB],
    });

    abandonedWriter = writer;

    const writerBody = implement(writer, async (attempt: Attempt, value) => {
      const facts = factsOf(attempt);

      await ledger.recordStart("abandoned_writer", value.label, facts);
      const closed = await ledger.waitGate(`abandoned_writer:${value.label}`);

      if (closed !== undefined) {
        throw new Error(`abandoned_writer ${value.label}: the gate ${closed.gate} was never opened`);
      }

      // A body that ignores its cancel keeps its seat until its child process is gone, and its run ends only then. So no
      // write below comes after the end of the run. The scenario opens the gate after that end and looks for them.
      try {
        await attempt.publish(ABANDONED_PUB, "late");
        await ledger.recordStart("abandoned_publish_ok", value.label, facts);
      } catch (err) {
        await ledger.recordStart(`abandoned_publish_err_${err instanceof Error ? err.name : "unknown"}`, value.label, facts);
      }

      try {
        await attempt.output.write(new TextEncoder().encode("late"));
        await ledger.recordStart("abandoned_output_ok", value.label, facts);
      } catch (err) {
        await ledger.recordStart(`abandoned_output_err_${err instanceof Error ? err.name : "unknown"}`, value.label, facts);
      }

      try {
        const sentLate = await attempt.app.send(score.definition, { label: `${value.label}-late-send` });

        await ledger.recordStart(`abandoned_send_${sentLate.kind}`, value.label, facts);
      } catch (err) {
        await ledger.recordStart(`abandoned_send_err_${err instanceof Error ? err.name : "unknown"}`, value.label, facts);
      }

      await ledger.recordStart("abandoned_late_done", value.label, facts);

      return ok({ stage: "abandoned_writer", label: value.label });
    });

    tasks.push(writerBody);
  }

  if (holdKilledBody !== undefined) {
    tasks.push(holdKilledBody);
  }

  if (holdLeftBody !== undefined) {
    tasks.push(holdLeftBody);
  }

  const result: Program = {
    mode,
    definitions: scenarioDefinitions({ tasks, workflows: [reviewCaseBody] }),
    reviewCase,
    score: score.definition,
    notifyAnalyst,
    archiveCase,
    holdKilled,
    holdLeft,
    abandonedWriter,
    scoreStep: mode === "isolated" ? 4 : 2,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `ctl04-${mode}`;
}
