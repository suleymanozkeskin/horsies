// Scenario CMP-09: nightly digest, runs that runs make and never wait for.
//
// Durable `nightly_digest` sends the task `send_email` three times (not waited), starts the graph `rollup` once under the
// key `rollup-<day>` (not waited), runs the step `mark_sent` (it stands at the gate `digest`, and it is retried when a loss
// ends its attempt), and returns. The node `aggregate` of `rollup` is a task body that sends the task `archive_task` and
// starts the durable function `cleanup` through `attempt.app`, and then waits for the archive through an app that it
// holds: a wait inside a task is refused, and the attempt ends with the unhandled exception.

import {
  AllOf,
  Duration,
  Perennial,
  Once,
  Retry,
  defineDurableFunction,
  defineGraph,
  defineTask,
  h,
  ignore,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type Origin,
  RunDeadline,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";
import { stopRequested } from "./gated.ts";

export const DIGEST_GATE = "digest";

/** The day whose email bodies stand at the gate `EMAIL3_GATE` before their effect, so a sent run is open at the end. */
export const HELD_EMAIL_DAY = "email3_held";
export const EMAIL3_GATE = "email3";
export const SEATS_PER_SHARED_PROCESS = 8;
export const ISOLATED_PROCESSES = 4;
export const WAIT_PROBE = Duration.seconds(1);

/** The wait that the defective body tries: refused at once, so its length never matters. */
export const EMAILS = 3;

export interface DigestIn {
  readonly day: string;
}

export interface Digested {
  readonly day: string;
}

export interface EmailIn {
  readonly day: string;
  readonly number: number;
}

export interface Emailed {
  readonly day: string;
  readonly number: number;
}

export interface DayRef {
  readonly day: string;
}

export interface Archived {
  readonly day: string;
}

export interface CleanedUp {
  readonly day: string;
}

export interface Marked {
  readonly day: string;
}

export interface RolledUp {
  readonly day: string;
}

export function emailKey(value: EmailIn): string {
  return `${value.day}:${String(value.number)}`;
}

export function rollupKey(day: string): string {
  return `rollup-${day}`;
}

/** The text form of an origin that the ledger keys of the origin effects use. The TypeScript client has no Python
 * `repr`; this names every member in a stable form. */
export function originText(origin: Origin): string {
  switch (origin.kind) {
    case "SENT_BY_CALLER":
      return "SentByCaller()";
    case "SENT_BY_RUN":
      return `SentByRun(run=${origin.runId.toText()}, step=${origin.step === undefined ? "None" : String(origin.step)})`;
    case "END_HOOK_OF":
      return `EndHookOf(run=${origin.runId.toText()}, step=${origin.step === undefined ? "None" : String(origin.step)})`;
    case "RERUN_OF":
      return `RerunOf(source=${origin.source.toText()})`;
    case "SCHEDULED_FIRE":
      return `ScheduledFire(schedule=${origin.schedule}, fire_time=${origin.fireTime.toDate().toISOString()})`;
  }
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly nightlyDigest: DurableFunctionDefinition<DigestIn, Digested, never>;
  readonly rollup: GraphDefinition<DayRef, RolledUp>;
  readonly cleanup: DurableFunctionDefinition<DayRef, CleanedUp, never>;
  readonly sendEmail: TaskDefinition<EmailIn, Emailed, never>;
  readonly archiveTask: TaskDefinition<DayRef, Archived, never>;
  readonly aggregateTask: TaskDefinition<DayRef, RolledUp, never>;
  readonly markSent: TaskDefinition<DayRef, Marked, never>;
}

function recordOrigin(attempt: Attempt, effect: string, day: string): [string, string][] {
  return [
    [`${effect}_origin`, `${day}|${originText(attempt.origin)}`],
    [`${effect}_root_origin`, `${day}|${originText(attempt.rootOrigin)}`],
  ];
}

function effectBody<I, O>(
  body: string,
  keyOf: (value: I) => string,
  resultOf: (value: I) => O,
): (attempt: Attempt, value: I) => Promise<ReturnType<typeof ok<O>>> {
  return async (attempt, value) => {
    const facts = factsOf(attempt);
    const key = keyOf(value);

    await ledger.recordStart(body, key, facts);
    await ledger.applyEffect(body, key, facts);

    return ok(resultOf(value));
  };
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  let definitions: DefinitionsType | undefined;

  const outerApp = (): Perennial => {
    if (definitions === undefined) {
      throw new Error("cmp09: the definitions are not built yet");
    }

    const created = Perennial.create(definitions, {
      database: { url: process.env[ledger.DATABASE_URL_VARIABLE] ?? "" },
    });

    if (created.kind !== "OK") {
      throw new Error(`cmp09: the kept app was refused: ${JSON.stringify(created)}`);
    }

    return created.value;
  };

  const sendEmail = defineTask({
    name: "cmp09_send_email",
    input: h.object({ day: h.string(), number: h.int() }),
    output: h.object({ day: h.string(), number: h.int() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const cleanupStep = defineTask({
    name: "cmp09_cleanup_step",
    input: h.object({ day: h.string() }),
    output: h.object({ day: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const markRetry = Retry.fixed({
    maxAttempts: 2,
    delay: RETRY_DELAY,
    on: [...LOSS_CODES],
  });

  const markSent = defineTask({
    name: "cmp09_mark_sent",
    input: h.object({ day: h.string() }),
    output: h.object({ day: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: markRetry,
    retention: RETENTION,
  });

  const archiveTask = defineTask({
    name: "cmp09_archive",
    input: h.object({ day: h.string() }),
    output: h.object({ day: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const aggregateTask = defineTask({
    name: "cmp09_aggregate",
    input: h.object({ day: h.string() }),
    output: h.object({ day: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const rollup = defineGraph({
    name: "cmp09_rollup",
    version: 1,
    input: h.object({ day: h.string() }),
    output: h.object({ day: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const cleanup = defineDurableFunction({
    name: "cmp09_cleanup",
    version: 1,
    input: h.object({ day: h.string() }),
    output: h.object({ day: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const nightlyDigest = defineDurableFunction({
    name: "cmp09_nightly_digest",
    version: 1,
    input: h.object({ day: h.string() }),
    output: h.object({ day: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const sendEmailBody = implement(sendEmail, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const key = emailKey(value);

    await ledger.recordStart("email", key, facts);

    if (value.day === HELD_EMAIL_DAY) {
      const closed = await ledger.waitGate(EMAIL3_GATE);

      if (closed !== undefined) {
        throw new Error(`email ${key}: gate ${closed.gate} did not open`);
      }

      const stop = stopRequested(attempt) ? "stop" : "none";

      await ledger.applyEffect("email3_stop", `${value.day}|${stop}`, facts);
    }

    await ledger.applyEffect("email", key, facts);

    return ok({ day: value.day, number: value.number });
  });

  const cleanupStepBody = implement(
    cleanupStep,
    effectBody<DayRef, CleanedUp>("cleanup", (value) => value.day, (value) => ({ day: value.day })),
  );

  const markSentBody = implement(markSent, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("mark_sent", value.day, facts);
    const closed = await ledger.waitGate(DIGEST_GATE);

    if (closed !== undefined) {
      throw new Error(`mark_sent ${value.day}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("mark_sent", value.day, facts);

    return ok({ day: value.day });
  });

  const archiveBody = implement(archiveTask, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("archive", value.day, facts, { taskRunId: attempt.runId.toText() });

    for (const [effect, key] of recordOrigin(attempt, "archive", value.day)) {
      await ledger.applyEffect(effect, key, facts);
    }

    await ledger.applyEffect("archive", value.day, facts);

    return ok({ day: value.day });
  });

  const aggregateBody = implement(aggregateTask, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("aggregate", value.day, facts);

    for (const [effect, key] of recordOrigin(attempt, "aggregate", value.day)) {
      await ledger.applyEffect(effect, key, facts);
    }

    const sent = await attempt.app.send(archiveTask, { day: value.day });

    if (sent.kind !== "SENT") {
      throw new Error(`aggregate: send archive failed: ${JSON.stringify(sent)}`);
    }

    const started = await attempt.app.start(cleanup, { day: value.day });

    if (started.kind !== "STARTED") {
      throw new Error(`aggregate: start cleanup failed: ${JSON.stringify(started)}`);
    }

    const kept = outerApp();

    ignore(await kept.wait(sent.run, { maxWait: WAIT_PROBE })); // the defect: a wait inside a task

    return ok({ day: value.day });
  });

  const rollupBody = implement(rollup, {
    checkInputs: [{ day: "check" }],
    build(g, value) {
      const aggregate = g.task("aggregate", aggregateTask, value);

      return g.end({ output: aggregate, completesWhen: AllOf([aggregate]) });
    },
  });

  const cleanupBody = implement(cleanup, async (ctx, value) => {
    const done = await ctx.runStep(cleanupStep, value);

    if (done.kind === "COMPLETED") {
      return ok(done.value);
    }

    if (done.kind === "NOT_COMPLETED") {
      return done;
    }

    throw new Error(`cleanup: step ended ${JSON.stringify(done)}`);
  });

  const nightlyDigestBody = implement(nightlyDigest, async (ctx, value) => {
    for (let number = 1; number <= EMAILS; number += 1) {
      const sent = await ctx.send(sendEmail, { day: value.day, number });

      if (sent.kind !== "SENT") {
        throw new Error(`nightly_digest: send email ${String(number)} failed: ${JSON.stringify(sent)}`);
      }
    }

    const started = await ctx.startKeyed(
      rollup,
      { day: value.day },
      { key: Once.forever(rollupKey(value.day)) },
    );

    if (started.kind !== "STARTED" && started.kind !== "ALREADY_STARTED") {
      throw new Error(`nightly_digest: start rollup failed: ${JSON.stringify(started)}`);
    }

    const marked = await ctx.runStep(markSent, { day: value.day });

    if (marked.kind === "COMPLETED") {
      return ok({ day: value.day });
    }

    if (marked.kind === "NOT_COMPLETED") {
      return marked;
    }

    throw new Error(`nightly_digest: mark_sent ended ${JSON.stringify(marked)}`);
  });

  definitions = scenarioDefinitions({
    tasks: [sendEmailBody, cleanupStepBody, markSentBody, archiveBody, aggregateBody],
    workflows: [nightlyDigestBody, rollupBody, cleanupBody],
  });

  const result: Program = {
    mode,
    definitions,
    nightlyDigest,
    rollup,
    cleanup,
    sendEmail,
    archiveTask,
    aggregateTask,
    markSent,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `cmp09-${mode}`;
}
