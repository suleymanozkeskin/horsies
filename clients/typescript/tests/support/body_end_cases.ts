// The programs of the cases `core/tests/fixtures/body_ends/cases.toml`: the fields of a case say what its body is, what
// stops it, and what it does then. The list explains the words of the fields.
//
// The test, the worker and the child processes of the worker load this module, on Bun and on Node.

import {
  defineDatabaseStepTask,
  defineDurableFunction,
  Definitions,
  defineTask,
  Duration,
  h,
  ignore,
  implement,
  ok,
  PROCESS_LOSS_CODES,
  Queue,
  Retention,
  Retry,
} from "../../horsies/src/index.ts";
import type {
  Attempt,
  DurableFunctionDefinition,
  Ok,
  StopRequested,
  TaskDefinition,
  TaskImplementation,
  WorkflowContext,
  WorkflowImplementation,
} from "../../horsies/src/index.ts";
import type { ExecutionKind, TaskExecution } from "../../horsies/src/api/types.ts";
import { bodiesOfRun, LINE_EVERY_MS, startBody, type BodyWriter } from "./body_end_lines.ts";

const BODIES = ["SHARED_ASYNC_TASK", "SHARED_THREAD_TASK", "ISOLATED_TASK", "INLINE_STEP", "BLOCKING_INLINE_STEP", "DATABASE_STEP", "DURABLE_BODY", "BLOCKING_DURABLE_BODY"] as const;
const STOPS = ["NOTHING", "TIMEOUT", "OPERATOR_CANCEL", "SUSPEND", "WAKE_UP_TIME_LIMIT", "WORKER_DRAIN"] as const;

const ACTS = [
  "RETURNS",
  "RAISES",
  "ENDS_ITS_PROCESS",
  "STOPS_AT_THE_REQUEST",
  "ENDS_AT_THE_CANCEL",
  "GOES_ON_FOR_A_TIME",
  "NEVER_ENDS",
  "BLOCKS_ITS_LOOP",
  "LEAVES_WORK",
  "LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL",
] as const;

const NEXT = ["NOTHING", "RETRY", "NEXT_WAKE_UP"] as const;
const CHILD = ["STAYS", "REPLACED"] as const;

type Act = (typeof ACTS)[number];

/** One case of the list. */
export interface BodyEndCase {
  readonly id: string;
  readonly body: (typeof BODIES)[number];
  readonly stop: (typeof STOPS)[number];
  readonly does: Act;
  readonly end: string;
  /** The field `then` of the list. */
  readonly next: (typeof NEXT)[number];
  readonly child: (typeof CHILD)[number];
}

/** The list, as this client reads it. `absent`: the ids of the cases that the client does not have. */
export interface BodyEndCases {
  readonly present: readonly BodyEndCase[];
  readonly absent: readonly BodyEndCase[];
}

/** The limit of the time of a wake-up in the worker of the cases. */
export const WAKE_UP_TIME_LIMIT_MS = 8_000;

/** The timeout that stops a body. */
export const TIMEOUT_MS = 1_000;

/** The timeouts that no body reaches: of a task, and of a step, which has to be below the limit of its wake-up. */
const FAR_TIMEOUT_MS = 60_000;
const FAR_STEP_TIMEOUT_MS = WAKE_UP_TIME_LIMIT_MS - TIMEOUT_MS;

/** How long a body goes on after its stop, and how long the work that a body left runs: the times of the list. Each is
 * longer than the shortest wait of a retry (1 s), and shorter than the default grace (5 s). */
const GOES_ON_MS = 3_000;
const LEFT_WORK_MS = 3_000;

/** A body that stops after this time is stuck: shorter than the time that a body goes on. */
const SHORT_GRACE_MS = 500;

/** How long a durable body suspends: shorter than the time that a body goes on, so a wake-up that comes too early shows. */
const SUSPEND_MS = 100;

/** The time of a durable body before the call in which its time limit passes. */
const BEFORE_THE_CALL_MS = 2_000;

/** How long a run holds its seat that only waits for one. */
const WAITING_RUN_MS = 200;

/** The time of a body before it ends its process: the test sends the runs that wait for a seat in it. */
const BEFORE_THE_PROCESS_ENDS_MS = 1_000;

/** A body that blocks its loop gives up after this time, when no worker ends its process. */
const LONGEST_BLOCK_MS = 60_000;

const PLACE = h.object({ directory: h.string(), run: h.string() });

/** Where the bodies of a run write their lines, and the name that the test gave to the run. */
export interface Place {
  readonly directory: string;
  readonly run: string;
}

/** The program of one case: `subject` is what the test sends or starts. */
export interface Program {
  readonly subject:
    | { readonly kind: "TASK"; readonly task: TaskDefinition<Place, null, never> }
    | { readonly kind: "WORKFLOW"; readonly workflow: DurableFunctionDefinition<Place, null, never> };
  readonly tasks: readonly TaskImplementation[];
  readonly workflows: readonly WorkflowImplementation[];
}

/** What a TypeScript body cannot do, or what no body of its kind does. */
export type NoProgram = "NO_PROGRAM";

function sleep(milliseconds: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, milliseconds);
  });
}

// ---------------------------------------------------------------------------------------------------------------------
// The list
// ---------------------------------------------------------------------------------------------------------------------

/** The member `value` of a closed set; a value outside the set fails with the place `where`. Pure. */
function memberOf<const T extends string>(members: readonly T[], value: unknown, where: string): T {
  const member = members.find((known) => known === value);

  if (member === undefined) {
    throw new Error(`${where}: ${JSON.stringify(value)} is none of ${members.join(", ")}`);
  }

  return member;
}

/** The cases of the parsed list `parsed`. A field with an unknown word fails with the id of its case. Pure. */
export function casesOf(parsed: unknown): BodyEndCases {
  const rows = (parsed as { readonly case: readonly Readonly<Record<string, unknown>>[] }).case;

  const cases = rows.map((row) => {
    const id = String(row["id"]);

    return {
      isPresent: !Object.hasOwn((row["not_in"] ?? {}) as object, "typescript"),
      case: {
        id,
        body: memberOf(BODIES, row["body"], `${id}, body`),
        stop: memberOf(STOPS, row["stop"], `${id}, stop`),
        does: memberOf(ACTS, row["does"], `${id}, does`),
        end: String(row["end"]),
        next: memberOf(NEXT, row["then"], `${id}, then`),
        child: memberOf(CHILD, row["child"], `${id}, child`),
      },
    };
  });

  return {
    present: cases.filter((row) => row.isPresent).map((row) => row.case),
    absent: cases.filter((row) => !row.isPresent).map((row) => row.case),
  };
}

// ---------------------------------------------------------------------------------------------------------------------
// What a body does
// ---------------------------------------------------------------------------------------------------------------------

/** Runs for `milliseconds`. It looks at no stop. */
async function runsFor(writer: BodyWriter, milliseconds: number): Promise<void> {
  const until = Date.now() + milliseconds;

  while (Date.now() < until) {
    writer.runs();
    await sleep(LINE_EVERY_MS);
  }
}

/** Runs for `milliseconds` and ends. It looks at no stop. */
async function goesOn(writer: BodyWriter, milliseconds: number): Promise<void> {
  await runsFor(writer, milliseconds);
  writer.ends();
}

/** Holds the event loop of the process, and gives it no turn. */
function blocksItsLoop(writer: BodyWriter): void {
  const until = performance.now() + LONGEST_BLOCK_MS;
  const neverSet = new Int32Array(new SharedArrayBuffer(Int32Array.BYTES_PER_ELEMENT));

  while (performance.now() < until) {
    writer.runs();
    Atomics.wait(neverSet, 0, 0, LINE_EVERY_MS);
  }

  writer.ends();
}

/** Leaves a chain of timers: each one makes the next, until `milliseconds` passed. */
function leavesTimers(writer: BodyWriter, milliseconds: number): void {
  const until = Date.now() + milliseconds;

  const next = (): void => {
    if (Date.now() < until) {
      writer.workRuns();
      setTimeout(next, LINE_EVERY_MS);
    } else {
      writer.workEnds();
    }
  };

  setTimeout(next, LINE_EVERY_MS);
}

/** Whether the body was asked to stop. */
type StopReader = () => boolean;

/** Runs until it sees its stop, and `milliseconds` longer. */
async function goesOnAfterItsStop(writer: BodyWriter, isStopped: StopReader, milliseconds: number): Promise<void> {
  while (!isStopped()) {
    writer.runs();
    await sleep(LINE_EVERY_MS);
  }

  writer.seesItsStop();
  await goesOn(writer, milliseconds);
}

/** Runs until its stop request, ends, and gives the request. */
async function stopsAtTheRequest(attempt: Attempt, writer: BodyWriter): Promise<StopRequested> {
  for (;;) {
    const request = attempt.stopRequest();

    if (request.kind === "STOP_REQUESTED") {
      writer.seesItsStop();
      writer.ends();

      return request;
    }

    writer.runs();
    await sleep(LINE_EVERY_MS);
  }
}

/** The act of the first body of a run. It writes its own lines. */
type Deed = (writer: BodyWriter, isStopped: StopReader) => Promise<Ok<null>>;

/** The deed of a body with the act `does`. `READS_ITS_REQUEST`: the act gives back the stop request of its attempt. A
 * promise takes no cancel, so no TypeScript body ends at one. Pure. */
function deedOf(does: Act): Deed | "READS_ITS_REQUEST" | NoProgram {
  switch (does) {
    case "RETURNS":
      return async (writer) => {
        await goesOn(writer, LINE_EVERY_MS);

        return ok(null);
      };

    case "RAISES":
      return async (writer) => {
        await goesOn(writer, LINE_EVERY_MS);

        throw new Error("the body raises");
      };

    case "ENDS_ITS_PROCESS":
      return async (writer) => {
        await runsFor(writer, BEFORE_THE_PROCESS_ENDS_MS);

        process.exit(3);
      };

    case "GOES_ON_FOR_A_TIME":
      return async (writer, isStopped) => {
        await goesOnAfterItsStop(writer, isStopped, GOES_ON_MS);

        return ok(null);
      };

    case "NEVER_ENDS":
      return async (writer, isStopped) => {
        await goesOnAfterItsStop(writer, isStopped, Number.POSITIVE_INFINITY);

        return ok(null);
      };

    case "BLOCKS_ITS_LOOP":
      return async (writer) => {
        blocksItsLoop(writer);

        return ok(null);
      };

    case "LEAVES_WORK":
      return async (writer) => {
        leavesTimers(writer, LEFT_WORK_MS);
        writer.ends();

        return ok(null);
      };

    case "LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL":
      return async (writer) => {
        setInterval(writer.workRuns, LINE_EVERY_MS);
        writer.ends();

        return ok(null);
      };

    case "STOPS_AT_THE_REQUEST":
      return "READS_ITS_REQUEST";
    case "ENDS_AT_THE_CANCEL":
      return "NO_PROGRAM";
  }
}

/** What the first durable body of a run does before the call of its context that stops it, and with the signal of that
 * call. The signal then ends the body. */
interface DeedsAtACall {
  readonly beforeTheCall: (writer: BodyWriter) => Promise<void>;
  readonly withItsSignal: (writer: BodyWriter) => Promise<void>;
}

/** The deeds of a durable body with the act `does` that a call of its context stops. Pure. */
function deedsAtACall(does: Act): DeedsAtACall | NoProgram {
  const nothing = async (): Promise<void> => undefined;

  switch (does) {
    case "ENDS_AT_THE_CANCEL":
      return { beforeTheCall: nothing, withItsSignal: async (writer) => writer.ends() };
    case "GOES_ON_FOR_A_TIME":
      return { beforeTheCall: nothing, withItsSignal: (writer) => goesOn(writer, GOES_ON_MS) };
    case "NEVER_ENDS":
      return { beforeTheCall: nothing, withItsSignal: (writer) => goesOn(writer, Number.POSITIVE_INFINITY) };
    case "LEAVES_WORK":
      return {
        beforeTheCall: async (writer) => {
          leavesTimers(writer, LEFT_WORK_MS);
          // The work writes lines before the end of the body: its host may stop it there.
          await runsFor(writer, 3 * LINE_EVERY_MS);
        },
        withItsSignal: async (writer) => writer.ends(),
      };
    case "RETURNS":
    case "RAISES":
    case "ENDS_ITS_PROCESS":
    case "STOPS_AT_THE_REQUEST":
    case "BLOCKS_ITS_LOOP":
    case "LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL":
      return "NO_PROGRAM";
  }
}

// ---------------------------------------------------------------------------------------------------------------------
// The programs
// ---------------------------------------------------------------------------------------------------------------------

/** The runs of the cases take a free seat before the runs that wait for one. */
const CASES = Queue("body_end_cases", { priority: 1 });
const WAITING = Queue("waiting_runs", { priority: 100 });

const PARTS = { input: PLACE, output: h.none(), retention: Retention.days(1) } as const;

/**
 * The second attempt follows after the shortest wait of a policy, whatever end the first one has.
 * - A policy that retries a crash also names the losses.
 * - The last attempt of a task on an isolated child takes a child that ran nothing before, and the worker ends an idle
 *   child for it. That child can be the one of another case, so the second attempt is not the last one.
 */
const RETRY = Retry.fixed({
  maxAttempts: 3,
  delay: Duration.seconds(1),
  on: ["UNHANDLED_EXCEPTION", "TASK_TIMEOUT", "TASK_STUCK", "TASK_BLOCKED_EVENT_LOOP", "ATTEMPT_CRASHED_ITS_CHILD_PROCESS", ...PROCESS_LOSS_CODES],
});

/** The timeout of a case: the one that stops its body, or `far`, which no body of the case reaches. Pure. */
function timeoutOf({ stop }: BodyEndCase, far: number): Duration {
  return Duration.milliseconds(stop === "TIMEOUT" ? TIMEOUT_MS : far);
}

/** The grace between a stop request and the cancel: short for a body that ends at no request. Pure. */
function graceOf({ does }: BodyEndCase): { readonly cancelGrace?: Duration } {
  switch (does) {
    case "GOES_ON_FOR_A_TIME":
    case "NEVER_ENDS":
    case "LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL":
      return { cancelGrace: Duration.milliseconds(SHORT_GRACE_MS) };
    case "RETURNS":
    case "RAISES":
    case "ENDS_ITS_PROCESS":
    case "STOPS_AT_THE_REQUEST":
    case "ENDS_AT_THE_CANCEL":
    case "BLOCKS_ITS_LOOP":
    case "LEAVES_WORK":
      return {};
  }
}

/** A task with its body. */
interface AttemptedTask {
  readonly task: TaskDefinition<Place, null, never>;
  readonly implementation: TaskImplementation;
}

/** The task of `bodyCase`. The attempts after the first one return at once. */
function attemptedTask(bodyCase: BodyEndCase, execution: TaskExecution, timeout: Duration): AttemptedTask | NoProgram {
  const deed = deedOf(bodyCase.does);

  if (deed === "NO_PROGRAM") {
    return deed;
  }

  const task = defineTask({ ...PARTS, ...execution, queue: CASES, name: bodyCase.id, timeout, retry: RETRY });

  const implementation = implement(task, async (attempt, place) => {
    const writer = startBody({ ...place, caseId: bodyCase.id, number: attempt.number });

    if (attempt.number > 1) {
      writer.ends();

      return ok(null);
    }

    return deed === "READS_ITS_REQUEST" ? stopsAtTheRequest(attempt, writer) : deed(writer, () => attempt.stopRequest().kind === "STOP_REQUESTED");
  });

  return { task, implementation };
}

function taskProgram(bodyCase: BodyEndCase, execution: TaskExecution): Program | NoProgram {
  const attempted = attemptedTask(bodyCase, execution, timeoutOf(bodyCase, FAR_TIMEOUT_MS));

  return attempted === "NO_PROGRAM" ? attempted : { subject: { kind: "TASK", task: attempted.task }, tasks: [attempted.implementation], workflows: [] };
}

function durableFunction(name: string): DurableFunctionDefinition<Place, null, never> {
  return defineDurableFunction({ ...PARTS, queue: CASES, name, version: 1, execution: "SHARED_ASYNC", deadline: Duration.minutes(5) });
}

/** The durable function that runs the step of `bodyCase` with `runStep`. When the case names a next wake-up, the durable
 * body suspends right after the step, and the next wake-up is the next body of the run. */
function stepProgram(bodyCase: BodyEndCase, step: TaskImplementation, runStep: (ctx: WorkflowContext, place: Place) => Promise<void>): Program {
  const workflow = durableFunction(`${bodyCase.id}_flow`);

  const flow = implement(workflow, async (ctx, place) => {
    await runStep(ctx, place);

    if (bodyCase.next === "NEXT_WAKE_UP") {
      await ctx.sleep(Duration.milliseconds(SUSPEND_MS));
      startBody({ ...place, caseId: bodyCase.id, number: "COUNTED" }).ends();
    }

    return ok(null);
  });

  return { subject: { kind: "WORKFLOW", workflow }, tasks: [step], workflows: [flow] };
}

function inlineStepProgram(bodyCase: BodyEndCase): Program | NoProgram {
  const attempted = attemptedTask(bodyCase, { execution: "SHARED_ASYNC", ...graceOf(bodyCase) }, timeoutOf(bodyCase, FAR_STEP_TIMEOUT_MS));

  if (attempted === "NO_PROGRAM") {
    return attempted;
  }

  return stepProgram(bodyCase, attempted.implementation, async (ctx, place) => {
    ignore(await ctx.runInlineStep(attempted.task, place));
  });
}

function databaseStepProgram(bodyCase: BodyEndCase): Program | NoProgram {
  const deed = deedOf(bodyCase.does);

  if (deed === "NO_PROGRAM" || deed === "READS_ITS_REQUEST") {
    return "NO_PROGRAM";
  }

  const task = defineDatabaseStepTask({ input: PLACE, output: h.none(), name: bodyCase.id, timeout: timeoutOf(bodyCase, FAR_STEP_TIMEOUT_MS), retry: RETRY });

  const step = implement(task, async (_tx, place) => {
    const writer = startBody({ ...place, caseId: bodyCase.id, number: "COUNTED" });

    if (writer.number > 1) {
      writer.ends();

      return ok(null);
    }

    // The body of a database step gets no stop request: it knows when its timeout passes.
    const stopsAt = Date.now() + TIMEOUT_MS;

    return deed(writer, () => bodyCase.stop === "TIMEOUT" && Date.now() >= stopsAt);
  });

  return stepProgram(bodyCase, step, async (ctx, place) => {
    ignore(await ctx.runDatabaseStep(task, place));
  });
}

/** The inline step in which the time limit of a wake-up passes: it runs until its stop request in the first wake-up, and it
 * ends at once in a later one. It writes no line. */
const UNTIL_THE_TIME_LIMIT = defineTask({
  name: "until_the_time_limit",
  queue: CASES,
  input: h.object({ caseId: h.string(), place: PLACE }),
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.milliseconds(FAR_STEP_TIMEOUT_MS),
  retention: Retention.days(1),
});

const RUNS_UNTIL_THE_TIME_LIMIT = implement(UNTIL_THE_TIME_LIMIT, async (attempt, { caseId, place }) => {
  if (bodiesOfRun({ ...place, caseId }).length > 1) {
    return ok(null);
  }

  const noLine = (): void => undefined;

  return stopsAtTheRequest(attempt, { number: attempt.number, runs: noLine, seesItsStop: noLine, ends: noLine, workRuns: noLine, workEnds: noLine });
});

/** The call of the context in which the first durable body of a case stops. The next wake-up gets its answer. */
async function callThatStops(bodyCase: BodyEndCase, stop: "SUSPEND" | "WAKE_UP_TIME_LIMIT", ctx: WorkflowContext, place: Place): Promise<void> {
  switch (stop) {
    case "SUSPEND":
      return ctx.sleep(Duration.milliseconds(SUSPEND_MS));
    case "WAKE_UP_TIME_LIMIT":
      return ignore(await ctx.runInlineStep(UNTIL_THE_TIME_LIMIT, { caseId: bodyCase.id, place }));
  }
}

/** The durable function that no call stops: its body does its deed and returns. */
function durableProgramWithNoStop(bodyCase: BodyEndCase, workflow: DurableFunctionDefinition<Place, null, never>): WorkflowImplementation | NoProgram {
  const deed = deedOf(bodyCase.does);

  if (deed === "NO_PROGRAM" || deed === "READS_ITS_REQUEST") {
    return "NO_PROGRAM";
  }

  return implement(workflow, async (_ctx, place) => deed(startBody({ ...place, caseId: bodyCase.id, number: "COUNTED" }), () => false));
}

/** The durable function whose first body stops in a call of its context. The call answers in the next wake-up, and the body
 * returns. */
function durableProgramWithStop(bodyCase: BodyEndCase, stop: "SUSPEND" | "WAKE_UP_TIME_LIMIT", workflow: DurableFunctionDefinition<Place, null, never>): WorkflowImplementation | NoProgram {
  const deeds = deedsAtACall(bodyCase.does);

  if (deeds === "NO_PROGRAM") {
    return deeds;
  }

  return implement(workflow, async (ctx, place) => {
    const writer = startBody({ ...place, caseId: bodyCase.id, number: "COUNTED" });

    if (writer.number === 1) {
      await deeds.beforeTheCall(writer);

      if (stop === "WAKE_UP_TIME_LIMIT") {
        await runsFor(writer, BEFORE_THE_CALL_MS);
      }
    }

    try {
      await callThatStops(bodyCase, stop, ctx, place);
    } catch (signal) {
      writer.seesItsStop();
      await deeds.withItsSignal(writer);

      throw signal;
    }

    writer.ends();

    return ok(null);
  });
}

function durableProgram(bodyCase: BodyEndCase): Program | NoProgram {
  const workflow = durableFunction(bodyCase.id);
  const flow = durableFlowOf(bodyCase, workflow);

  return flow === "NO_PROGRAM" ? flow : { subject: { kind: "WORKFLOW", workflow }, tasks: [], workflows: [flow] };
}

function durableFlowOf(bodyCase: BodyEndCase, workflow: DurableFunctionDefinition<Place, null, never>): WorkflowImplementation | NoProgram {
  switch (bodyCase.stop) {
    case "NOTHING":
      return durableProgramWithNoStop(bodyCase, workflow);
    case "SUSPEND":
    case "WAKE_UP_TIME_LIMIT":
      return durableProgramWithStop(bodyCase, bodyCase.stop, workflow);
    case "TIMEOUT":
    case "OPERATOR_CANCEL":
    case "WORKER_DRAIN":
      return "NO_PROGRAM";
  }
}

/** The program that the fields of `bodyCase` name. Pure. */
export function programOf(bodyCase: BodyEndCase): Program | NoProgram {
  switch (bodyCase.body) {
    case "SHARED_ASYNC_TASK":
      return taskProgram(bodyCase, { execution: "SHARED_ASYNC", ...graceOf(bodyCase) });
    case "SHARED_THREAD_TASK":
      return taskProgram(bodyCase, { execution: "SHARED_THREAD" });
    case "ISOLATED_TASK":
      return taskProgram(bodyCase, { execution: "ISOLATED", ...graceOf(bodyCase) });
    case "INLINE_STEP":
      return inlineStepProgram(bodyCase);
    case "DATABASE_STEP":
      return databaseStepProgram(bodyCase);
    case "DURABLE_BODY":
      return durableProgram(bodyCase);
    case "BLOCKING_INLINE_STEP":
    case "BLOCKING_DURABLE_BODY":
      return "NO_PROGRAM";
  }
}

/** The kind of the seat that the body of `bodyCase` holds. A step runs on the seat of its wake-up. Pure. */
export function seatKindOf({ body }: BodyEndCase): ExecutionKind {
  switch (body) {
    case "SHARED_ASYNC_TASK":
    case "INLINE_STEP":
    case "BLOCKING_INLINE_STEP":
    case "DATABASE_STEP":
    case "DURABLE_BODY":
    case "BLOCKING_DURABLE_BODY":
      return "SHARED_ASYNC";
    case "SHARED_THREAD_TASK":
      return "SHARED_THREAD";
    case "ISOLATED_TASK":
      return "ISOLATED";
  }
}

/** The task of the runs that wait for a seat of the kind `kind`. More of them wait all the time than the worker has seats,
 * so one takes each seat as soon as it is free. */
export function waitingTask(kind: ExecutionKind): TaskDefinition<Place, null, never> {
  return defineTask({ ...PARTS, queue: WAITING, name: `waits_for_a_seat_${kind.toLowerCase()}`, execution: kind, timeout: Duration.milliseconds(FAR_TIMEOUT_MS) });
}

/** What a worker of the suite serves: the cases, the kinds of its seats, and its child processes. */
export interface WorkerPlan {
  readonly cases: readonly BodyEndCase[];
  readonly kinds: readonly ExecutionKind[];
  readonly processes: "MANY_WITH_ONE_SEAT" | "ONE_WITH_TWO_SEATS";
}

/** The definitions of the worker with `plan`, and of the test. */
export function definitionsOf({ cases, kinds }: WorkerPlan): Definitions {
  const programs = cases.map((bodyCase) => programOf(bodyCase)).filter((program) => program !== "NO_PROGRAM");

  const waitingRuns = kinds.map((kind) => {
    const task = waitingTask(kind);

    return implement(task, async (attempt, place) => {
      await goesOn(startBody({ ...place, caseId: task.name, number: attempt.number }), WAITING_RUN_MS);

      return ok(null);
    });
  });

  return Definitions({
    tasks: [...programs.flatMap((program) => program.tasks), RUNS_UNTIL_THE_TIME_LIMIT, ...waitingRuns],
    workflows: programs.flatMap((program) => program.workflows),
  });
}
