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
  RunDeadline,
} from "../../perennial/src/index.ts";
import type {
  Attempt,
  DurableFunctionDefinition,
  Ok,
  StopRequested,
  TaskDefinition,
  TaskImplementation,
  WorkflowContext,
  WorkflowImplementation,
} from "../../perennial/src/index.ts";
import type { ExecutionKind, TaskExecution } from "../../perennial/src/api/types.ts";
import { bodiesOfRun, isStopMade, LINE_EVERY_MS, startBody, type BodyWriter } from "./body_end_lines.ts";

const BODIES = ["SHARED_ASYNC_TASK", "SHARED_THREAD_TASK", "ISOLATED_TASK", "INLINE_STEP", "BLOCKING_INLINE_STEP", "DATABASE_STEP", "DURABLE_BODY", "BLOCKING_DURABLE_BODY"] as const;
const STOPS = ["NOTHING", "TIMEOUT", "WAKE_UP_TIME_LIMIT", "OPERATOR_CANCEL", "WORKER_DRAIN", "SUSPEND", "WAIT_FOR_A_STEP", "NEW_SEGMENT"] as const;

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
  "LEAVES_WORK_THAT_NEVER_ENDS",
] as const;

const NEXT = ["NOTHING", "RETRY", "NEXT_WAKE_UP", "NEXT_WAKE_UP_WITH_NO_BODY", "SAME_WAKE_UP"] as const;
const BESIDE = ["NOTHING", "A_RUN_WITH_TIME"] as const;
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
  readonly beside: (typeof BESIDE)[number];
}

/** Where a case runs. Each stage has a database and a worker of its own.
 * - `SEATS_THAT_RUNS_WAIT_FOR`: many child processes with one seat each.
 * - `ONE_PROCESS_WITH_TWO_SEATS`: the second seat holds a run beside the body.
 * - `WAKE_UPS_THAT_LINGER`: free seats, so a wake-up keeps its seat while a step runs, and runs its body again.
 * - `A_SECOND_WORKER_TAKES_OVER`: the first worker drains when every body of the stage runs in it and a second one lives.
 * In each stage but the one with free seats, other runs wait for the seats all the time. */
export type Stage = "SEATS_THAT_RUNS_WAIT_FOR" | "ONE_PROCESS_WITH_TWO_SEATS" | "WAKE_UPS_THAT_LINGER" | "A_SECOND_WORKER_TAKES_OVER";

/** The seats of each child process of a stage. */
export const SEATS_PER_PROCESS: Readonly<Record<Stage, number>> = {
  SEATS_THAT_RUNS_WAIT_FOR: 1,
  ONE_PROCESS_WITH_TWO_SEATS: 2,
  WAKE_UPS_THAT_LINGER: 1,
  A_SECOND_WORKER_TAKES_OVER: 1,
};

/** The list, as this client reads it. `absent`: the ids of the cases that the client does not have. */
export interface BodyEndCases {
  readonly present: readonly BodyEndCase[];
  readonly absent: readonly BodyEndCase[];
}

/** The limit of the time of a wake-up in the stage whose cases reach it. The other stages have a longer one. */
export const WAKE_UP_TIME_LIMIT_MS = 8_000;

/** The timeout that stops a body. */
export const TIMEOUT_MS = 1_000;

/** The timeout that stops a thread task. The first run of a thread seat starts its thread and loads the program there, and
 * that time counts, also for the attempt after the first one, which must end by itself. Measured: 2.7 s from the due time
 * of that attempt to the first line of its body, on a machine with 4 processors that runs four files at a time. */
export const THREAD_TIMEOUT_MS = 5_000;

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

/** How long a run holds the seat beside a body: longer than the timeout of the body, its grace and the time that it goes
 * on, and shorter than the drain time of a child process. */
const RUN_BESIDE_MS = 11_000;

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
        beside: memberOf(BESIDE, row["beside"], `${id}, beside`),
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

/** Runs until `isReached` holds. */
async function runsUntil(writer: BodyWriter, isReached: () => boolean): Promise<void> {
  while (!isReached()) {
    writer.runs();
    await sleep(LINE_EVERY_MS);
  }
}

/** Runs for `milliseconds`. It looks at no stop. */
async function runsFor(writer: BodyWriter, milliseconds: number): Promise<void> {
  const until = Date.now() + milliseconds;

  await runsUntil(writer, () => Date.now() >= until);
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
  await runsUntil(writer, isStopped);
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
 * promise takes no cancel, so no TypeScript body ends at one. A host clears each timer, so no left work goes on for ever.
 * Pure. */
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
    case "LEAVES_WORK_THAT_NEVER_ENDS":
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
    case "LEAVES_WORK_THAT_NEVER_ENDS":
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
  on: [
    "UNHANDLED_EXCEPTION",
    "TASK_TIMEOUT",
    "TASK_STUCK",
    "TASK_BLOCKED_EVENT_LOOP",
    "ATTEMPT_CRASHED_ITS_CHILD_PROCESS",
    "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT",
    ...PROCESS_LOSS_CODES,
  ],
});

/** The timeout of a case: the one that stops its body, or `far`, which no body of the case reaches. Pure. */
function timeoutOf({ body, stop }: BodyEndCase, far: number): Duration {
  const short = body === "SHARED_THREAD_TASK" ? THREAD_TIMEOUT_MS : TIMEOUT_MS;

  return Duration.milliseconds(stop === "TIMEOUT" ? short : far);
}

/** The grace between a stop request and the cancel: short for a body that ends at no request. Pure. */
function graceOf({ does }: BodyEndCase): { readonly cancelGrace?: Duration } {
  switch (does) {
    case "GOES_ON_FOR_A_TIME":
    case "NEVER_ENDS":
    case "LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL":
    case "LEAVES_WORK_THAT_NEVER_ENDS":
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

/** The step that a wake-up waits for while it keeps its seat. It writes no line. */
const ENDS_AT_ONCE = defineTask({ ...PARTS, queue: CASES, name: "ends_at_once", execution: "SHARED_ASYNC", timeout: Duration.milliseconds(FAR_STEP_TIMEOUT_MS) });

const RUNS_THE_STEP_THAT_ENDS_AT_ONCE = implement(ENDS_AT_ONCE, async () => ok(null));

/** The steps that the body of a durable function can run. */
type Steps = NonNullable<Parameters<typeof defineDurableFunction>[0]["otherTargets"]>;

function durableFunction(name: string, otherTargets: Steps): DurableFunctionDefinition<Place, null, never> {
  return defineDurableFunction({ ...PARTS, queue: CASES, name, version: 1, execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)), otherTargets });
}

/** The durable function that runs the step of `bodyCase` with `runStep`. A step that the time limit of its wake-up stops
 * starts late in it, because its own timeout is shorter than that limit. When the case names a next wake-up, the durable
 * body suspends right after the step, and the next wake-up is the next body of the run. */
function stepProgram(bodyCase: BodyEndCase, task: Steps[number], step: TaskImplementation, runStep: (ctx: WorkflowContext, place: Place) => Promise<void>): Program {
  const workflow = durableFunction(`${bodyCase.id}_flow`, [task]);

  const flow = implement(workflow, async (ctx, place) => {
    if (bodyCase.stop === "WAKE_UP_TIME_LIMIT" && bodiesOfRun({ ...place, caseId: bodyCase.id }).length === 0) {
      // The durable body holds its seat in this time. Without its lines the seat looks free.
      const before = startBody({ ...place, caseId: bodyCase.id, run: `${place.run} before its step`, number: 1 });

      await sleep(BEFORE_THE_CALL_MS);
      before.ends();
    }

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

  return stepProgram(bodyCase, attempted.task, attempted.implementation, async (ctx, place) => {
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

  return stepProgram(bodyCase, task, step, async (ctx, place) => {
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

/** The inline step of a durable body that makes calls until the drain of its worker stops it. Its answer: whether the body
 * makes one more call. The first body of a run gets no other answer than yes. A later body gets the recorded answers, and
 * the first new answer ends its calls. */
const ONE_MORE_CALL = defineTask({
  name: "one_more_call",
  queue: CASES,
  input: h.object({ caseId: h.string(), place: PLACE }),
  output: h.bool(),
  execution: "SHARED_ASYNC",
  timeout: Duration.milliseconds(FAR_STEP_TIMEOUT_MS),
  retention: Retention.days(1),
});

const ANSWERS_ONE_CALL = implement(ONE_MORE_CALL, async (_attempt, { caseId, place }) => ok(bodiesOfRun({ ...place, caseId }).length === 1));

/** A call of a durable body that got no value, and is no stop of the body. */
class CallFailed extends Error {}

/** Runs own code and a call of the context in turns. The first call after the stop of the worker gives no answer.
 *
 * The first body of a cancelled run makes no call before the cancel is accepted. A cancel that comes inside a call can end
 * the run in the wake-up of that call, after the body; one that comes before a call suspends the wake-up at that call. */
async function makesCalls(bodyCase: BodyEndCase, ctx: WorkflowContext, place: Place, writer: BodyWriter): Promise<void> {
  if (writer.number === 1 && bodyCase.stop === "OPERATOR_CANCEL") {
    await runsUntil(writer, () => isStopMade(place));
  }

  for (;;) {
    if (writer.number === 1) {
      await runsFor(writer, 2 * LINE_EVERY_MS);
    }

    const answer = await ctx.runInlineStep(ONE_MORE_CALL, { caseId: bodyCase.id, place });

    if (answer.kind !== "COMPLETED") {
      throw new CallFailed(`an inline step of the durable body has the outcome ${JSON.stringify(answer)}`);
    }

    if (!answer.value) {
      return;
    }
  }
}

/** The stops that a durable body sees in a call of its context. */
type StopInACall = Exclude<BodyEndCase["stop"], "NOTHING" | "TIMEOUT" | "NEW_SEGMENT">;

/** The call of the context in which the first durable body of a case stops. The next body gets its answer. */
async function callThatStops(bodyCase: BodyEndCase, stop: StopInACall, ctx: WorkflowContext, place: Place, writer: BodyWriter): Promise<void> {
  switch (stop) {
    case "SUSPEND":
      return ctx.sleep(Duration.milliseconds(SUSPEND_MS));
    case "WAIT_FOR_A_STEP":
      return ignore(await ctx.runStep(ENDS_AT_ONCE, place));
    case "WAKE_UP_TIME_LIMIT":
      return ignore(await ctx.runInlineStep(UNTIL_THE_TIME_LIMIT, { caseId: bodyCase.id, place }));
    case "OPERATOR_CANCEL":
      return ignore(await ctx.runInlineStep(ENDS_AT_ONCE, place));
    case "WORKER_DRAIN":
      return makesCalls(bodyCase, ctx, place, writer);
  }
}

/** The own code of the first durable body of a case, before the call that stops it. The cancel of the run and the drain of the
 * worker come in this time, so the next call of the body meets them. */
async function waitsForItsStop(stop: StopInACall, place: Place, writer: BodyWriter): Promise<void> {
  switch (stop) {
    case "OPERATOR_CANCEL":
    case "WORKER_DRAIN":
      return runsUntil(writer, () => isStopMade(place));
    case "WAKE_UP_TIME_LIMIT":
      return runsFor(writer, BEFORE_THE_CALL_MS);
    case "SUSPEND":
    case "WAIT_FOR_A_STEP":
      return;
  }
}

/** The durable function whose first body makes no call: it does its deed, and gives its end when the deed is over. A later
 * body returns at once. */
function durableProgramWithNoCall(bodyCase: BodyEndCase, workflow: DurableFunctionDefinition<Place, null, never>): WorkflowImplementation | NoProgram {
  const deed = deedOf(bodyCase.does);

  if (deed === "NO_PROGRAM" || deed === "READS_ITS_REQUEST") {
    return "NO_PROGRAM";
  }

  return implement(workflow, async (ctx, place) => {
    const writer = startBody({ ...place, caseId: bodyCase.id, number: "COUNTED" });

    if (writer.number > 1) {
      writer.ends();

      return ok(null);
    }

    const returned = await deed(writer, () => false);

    if (bodyCase.stop !== "NEW_SEGMENT") {
      return returned;
    }

    const segment = ctx.newSegment(workflow, place);

    if (segment.kind === "ERR") {
      throw new Error(`the durable body gets no new segment: ${JSON.stringify(segment)}`);
    }

    return segment.value;
  });
}

/** The durable function whose first body stops in a call of its context. The call answers in the next body, which returns. */
function durableProgramWithStop(bodyCase: BodyEndCase, stop: StopInACall, workflow: DurableFunctionDefinition<Place, null, never>): WorkflowImplementation | NoProgram {
  const deeds = deedsAtACall(bodyCase.does);

  if (deeds === "NO_PROGRAM") {
    return deeds;
  }

  return implement(workflow, async (ctx, place) => {
    const writer = startBody({ ...place, caseId: bodyCase.id, number: "COUNTED" });

    if (writer.number === 1) {
      await deeds.beforeTheCall(writer);
      await waitsForItsStop(stop, place, writer);
    }

    try {
      await callThatStops(bodyCase, stop, ctx, place, writer);
    } catch (signal) {
      if (!(signal instanceof CallFailed)) {
        writer.seesItsStop();
        await deeds.withItsSignal(writer);
      }

      throw signal;
    }

    writer.ends();

    return ok(null);
  });
}

function durableProgram(bodyCase: BodyEndCase): Program | NoProgram {
  const workflow = durableFunction(bodyCase.id, [ENDS_AT_ONCE, UNTIL_THE_TIME_LIMIT, ONE_MORE_CALL]);
  const flow = durableFlowOf(bodyCase, workflow);

  return flow === "NO_PROGRAM" ? flow : { subject: { kind: "WORKFLOW", workflow }, tasks: [], workflows: [flow] };
}

function durableFlowOf(bodyCase: BodyEndCase, workflow: DurableFunctionDefinition<Place, null, never>): WorkflowImplementation | NoProgram {
  switch (bodyCase.stop) {
    case "NOTHING":
    case "NEW_SEGMENT":
      return durableProgramWithNoCall(bodyCase, workflow);
    case "SUSPEND":
    case "WAIT_FOR_A_STEP":
    case "WAKE_UP_TIME_LIMIT":
    case "OPERATOR_CANCEL":
      return durableProgramWithStop(bodyCase, bodyCase.stop, workflow);
    case "WORKER_DRAIN":
      // A body that never ends stays in its own code, and makes no call that could stop it.
      return bodyCase.does === "NEVER_ENDS" ? durableProgramWithNoCall(bodyCase, workflow) : durableProgramWithStop(bodyCase, bodyCase.stop, workflow);
    case "TIMEOUT":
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

/** Whether the isolated child process of a case stays. */
export function keepsItsIsolatedProcess(bodyCase: BodyEndCase): boolean {
  return seatKindOf(bodyCase) === "ISOLATED" && bodyCase.child === "STAYS";
}

/** The task of the runs that wait for a seat of the kind `kind`. More of them wait all the time than the worker has seats,
 * so one takes each seat as soon as it is free. */
export function waitingTask(kind: ExecutionKind): TaskDefinition<Place, null, never> {
  return defineTask({ ...PARTS, queue: WAITING, name: `waits_for_a_seat_${kind.toLowerCase()}`, execution: kind, timeout: Duration.milliseconds(FAR_TIMEOUT_MS) });
}

/** The task of the run beside a body on a seat of the kind `kind`. */
export function taskBeside(kind: ExecutionKind): TaskDefinition<Place, null, never> {
  return defineTask({ ...PARTS, queue: CASES, name: `runs_beside_a_body_${kind.toLowerCase()}`, execution: kind, timeout: Duration.milliseconds(FAR_TIMEOUT_MS) });
}

/** The stage that can show `bodyCase`. Pure. */
export function stageOf({ beside, stop }: BodyEndCase): Stage {
  if (beside === "A_RUN_WITH_TIME") {
    return "ONE_PROCESS_WITH_TWO_SEATS";
  }

  switch (stop) {
    case "WAIT_FOR_A_STEP":
      return "WAKE_UPS_THAT_LINGER";
    case "WORKER_DRAIN":
      return "A_SECOND_WORKER_TAKES_OVER";
    case "NOTHING":
    case "TIMEOUT":
    case "WAKE_UP_TIME_LIMIT":
    case "OPERATOR_CANCEL":
    case "SUSPEND":
    case "NEW_SEGMENT":
      return "SEATS_THAT_RUNS_WAIT_FOR";
  }
}

/** What the worker of a stage serves. `waited`: the kinds of the seats that runs wait for all the time. */
export interface StagePlan {
  readonly stage: Stage;
  readonly cases: readonly BodyEndCase[];
  readonly waited: readonly ExecutionKind[];
}

/** The body of `task` holds its seat for `milliseconds` and writes its lines in the name of the task. */
function holdsItsSeat(task: TaskDefinition<Place, null, never>, milliseconds: number): TaskImplementation {
  return implement(task, async (attempt, place) => {
    await goesOn(startBody({ ...place, caseId: task.name, number: attempt.number }), milliseconds);

    return ok(null);
  });
}

/** The definitions of the worker with `plan`, and of the test. */
export function definitionsOf({ cases, waited }: StagePlan): Definitions {
  const programs = cases.map((bodyCase) => programOf(bodyCase)).filter((program) => program !== "NO_PROGRAM");

  return Definitions({
    tasks: [
      ...programs.flatMap((program) => program.tasks),
      RUNS_UNTIL_THE_TIME_LIMIT,
      RUNS_THE_STEP_THAT_ENDS_AT_ONCE,
      ANSWERS_ONE_CALL,
      ...waited.flatMap((kind) => [holdsItsSeat(waitingTask(kind), WAITING_RUN_MS), holdsItsSeat(taskBeside(kind), RUN_BESIDE_MS)]),
    ],
    workflows: programs.flatMap((program) => program.workflows),
  });
}
