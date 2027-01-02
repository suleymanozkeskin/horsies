// How a body ends, and what starts after it: each case of `core/tests/fixtures/body_ends/cases.toml` that this client has,
// on a live worker, on Bun and on Node. The head of the list states the rule and explains the words of the fields.
//
// - The cases run before the first test, in stages (`Stage`). Each stage has a worker and a database of its own. Each test
//   reads the result of its case.
// - Most cases run beside each other in a worker whose child processes have one seat each. So two bodies beside each other
//   in one process show a seat that was free while its body still ran.
// - Other runs wait for a seat of each kind there all the time. They take each seat as soon as it is free, and they keep the
//   worker awake, so a retry or a wake-up that is due starts at once.
// - A case with a run beside its body has a child process with two seats. More runs than seats wait there too.
// - A wake-up keeps its seat for a step only when no run waits for a seat. So such a case has a worker with free seats.
// - A worker that drains has a second worker beside it, which takes the run of a body that did not end.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { TOML } from "bun";
import { beforeAll, describe, test } from "bun:test";
import { Client } from "pg";

import { Duration, Perennial, TaskRunRef } from "../../perennial/src/index.ts";
import type { AttemptFacts, DurableRunRef, TaskRunId, WakeUpEndedEvent } from "../../perennial/src/index.ts";
import type { ExecutionKind } from "../../perennial/src/api/types.ts";
import { casesOf, definitionsOf, keepsItsIsolatedProcess, programOf, seatKindOf, SEATS_PER_PROCESS, stageOf, taskBeside, waitingTask, type BodyEndCase, type Place, type Program, type Stage, type StagePlan } from "../support/body_end_cases.ts";
import { besideOf, mostAtOnce, rowOf, seatOf, startedBeside, startedWhileItRan, type WaitingRun } from "../support/body_end_checks.ts";
import { BodyReader, processLives, tellOfTheStop, textOfBody, type BodyLife } from "../support/body_end_lines.ts";
import { endedWithin, spawnWorker } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";
import { whenRangeOpen } from "./scenarios/harness.ts";
import type * as H from "../../perennial/src/index.ts";

const LIST = path.resolve(import.meta.dirname, "../../../../core/tests/fixtures/body_ends/cases.toml");
const CASES = casesOf(TOML.parse(readFileSync(LIST, "utf8"))).present;
const RUNTIMES = { bun: process.execPath, node: execFileSync("which", ["node"], { encoding: "utf8" }).trim() } as const;
const WORKER_SCRIPT = path.resolve(import.meta.dirname, "body_ends_worker.ts");

const REPORT_TIMEOUT_MS = 180_000;
const LOOK_EVERY_MS = 50;

/** How long a run may need for its end, and one wait of the test for it. */
const RUN_WAIT_MS = 90_000;
const ONE_WAIT = { maxWait: Duration.seconds(5) } as const;

/** How long a body may wait for its seat, or need for its end. */
const BODY_WAIT_MS = 60_000;

/** After this time with no line, the work that an ended body left is over. */
const QUIET_MS = 1_000;

/** How long the worker may need to replace a child process, or to give its seat to the next run. */
const CHILD_WAIT_MS = 15_000;

/** How long a worker may need to become live. */
const LIVE_WAIT_MS = 30_000;

/** How many waiting runs of each kind are open: three times the seats of the largest worker. So runs still wait when each
 * seat took one, up to the next look of the test. */
const RUNS_THAT_WAIT: Readonly<Record<ExecutionKind, number>> = { SHARED_ASYNC: 24, SHARED_THREAD: 6, ISOLATED: 9 };

/** A database step that goes on after its timeout sends no statement for 4 s. The time stays below the wake-up limit. */
const IDLE_IN_TRANSACTION_TIMEOUT = "6s";

/** The later starts that a failure text shows: two for each of the eight processes of the largest worker. */
const STARTS_SHOWN = 16;

/** The bodies that hold a seat for a time after their end, for the process with two seats. */
const LEAVES_WORK_ID = "shared_async_task_leaves_work";
const LEAVES_WORK = CASES.filter(({ id }) => id === LEAVES_WORK_ID);
const RUNS_ON_TWO_SEATS = 4;

/** The kinds of the seats that runs wait for in each stage. */
const WAITED: Readonly<Record<Stage, readonly ExecutionKind[]>> = {
  SEATS_THAT_RUNS_WAIT_FOR: ["SHARED_ASYNC", "SHARED_THREAD", "ISOLATED"],
  ONE_PROCESS_WITH_TWO_SEATS: ["SHARED_ASYNC", "SHARED_THREAD"],
  WAKE_UPS_THAT_LINGER: [],
  A_SECOND_WORKER_TAKES_OVER: ["SHARED_ASYNC", "SHARED_THREAD"],
};

const STAGES = Object.keys(WAITED) as readonly Stage[];

/** The cases of `stage`. */
function casesIn(stage: Stage): readonly BodyEndCase[] {
  return CASES.filter((bodyCase) => stageOf(bodyCase) === stage);
}

/** The app of the test, on the database of a stage with a live worker. `drain`: a second worker takes over. */
interface Served {
  readonly app: Perennial;
  readonly directory: string;
  readonly reader: BodyReader;
  readonly drain: () => Promise<void>;
}

/** What became of a case, in the words of the list.
 * - `bodies`: how many bodies of the run started.
 * - `row`: whether the first body did what the case says.
 * - `startedWhileItRan`: the bodies that started while the first body, or its work, still ran, in its run or on its seat.
 * - `seat`: whether another run waited for the seat of the first body, and took it after that body.
 * - `beside`: what held the other seat of its process.
 * - `writesAfterItsEnd`: whether the first body, or its work, wrote a line after the recorded end of what held its seat, a
 *   task attempt or a wake-up. */
interface Seen {
  readonly end: string;
  readonly next: string;
  readonly bodies: number;
  readonly child: string;
  readonly row: string;
  readonly startedWhileItRan: readonly string[];
  readonly seat: string;
  readonly beside: string;
  readonly writesAfterItsEnd: boolean;
}

/** The result of a case with the facts for a failure text. */
type CaseResult = { readonly kind: "SEEN"; readonly seen: Seen; readonly facts: string } | { readonly kind: "NO_RESULT"; readonly cause: string };

/** What one stage gave. `waitingRuns`: `ALL_RAN`, or what went wrong with the runs that waited for a seat. `workerEnds`: how
 * the process of each worker ended after its drain. */
interface StageReport {
  readonly results: ReadonlyMap<string, CaseResult>;
  readonly bodies: readonly BodyLife[];
  readonly waitingRuns: string;
  readonly workerEnds: readonly string[];
  readonly stderr: string;
}

/** What the cases of a stage gave. */
type Results = Pick<StageReport, "results" | "waitingRuns">;

type StartedRun = { readonly kind: "TASK"; readonly run: TaskRunRef<Place, null, never> } | { readonly kind: "WORKFLOW"; readonly run: DurableRunRef<Place, null, never> };

/** What the records say of a run. `codes`: the ends of the attempts of its task or its step, or of the wake-ups of a durable
 * body. `firstEndedAt`: the end of the first work on a seat. */
interface RunRecord {
  readonly codes: readonly string[];
  readonly firstEndedAt: H.Instant;
}

function sleep(milliseconds: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, milliseconds);
  });
}

// ---------------------------------------------------------------------------------------------------------------------
// The run of a case
// ---------------------------------------------------------------------------------------------------------------------

async function startRun(app: Perennial, { subject }: Program, place: Place): Promise<StartedRun> {
  switch (subject.kind) {
    case "TASK": {
      const sent = await whenRangeOpen(() => app.send(subject.task, place));

      assert.ok(sent.kind === "SENT", JSON.stringify(sent));

      return { kind: "TASK", run: sent.run };
    }

    case "WORKFLOW": {
      const started = await whenRangeOpen(() => app.start(subject.workflow, place));

      assert.ok(started.kind === "STARTED", JSON.stringify(started));

      return { kind: "WORKFLOW", run: started.run };
    }
  }
}

async function cancel(app: Perennial, started: StartedRun): Promise<void> {
  const reason = "the test stops it";
  const cancelled = started.kind === "TASK" ? await app.cancel(started.run, { scope: "STOP_IF_RUNNING", reason }) : await app.cancel(started.run, { runningSteps: "STOP_RUNNING_STEPS", reason });

  assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
}

/** Makes the stop that a body does not make itself, and tells the body. */
async function stopFromOutside({ app, directory, drain }: Served, { id, stop }: BodyEndCase, started: StartedRun): Promise<void> {
  switch (stop) {
    case "OPERATOR_CANCEL":
      await cancel(app, started);
      tellOfTheStop({ directory, run: id });
      break;
    case "WORKER_DRAIN":
      await drain();
      tellOfTheStop({ directory, run: id });
      break;
    case "NOTHING":
    case "TIMEOUT":
    case "WAKE_UP_TIME_LIMIT":
    case "SUSPEND":
    case "WAIT_FOR_A_STEP":
    case "NEW_SEGMENT":
      break;
  }
}

/** Waits for the end of the run, and gives `COMPLETED`, the reason of another end, or the state of a run that stays open. */
async function runEndOf(app: Perennial, started: StartedRun): Promise<string> {
  const deadline = Date.now() + RUN_WAIT_MS;

  for (;;) {
    const end = started.kind === "TASK" ? await app.wait(started.run, ONE_WAIT) : await app.wait(started.run, ONE_WAIT);

    if (end.kind !== "STILL_OPEN") {
      return end.kind === "NOT_COMPLETED" ? end.reason.kind : end.kind;
    }

    // Only an operator lets a quarantined run go on.
    if (end.state === "QUARANTINED" || Date.now() >= deadline) {
      return end.state;
    }
  }
}

/** Why a run is held, for a failure text. A run with another end needs no such line. */
async function whyHeld(app: Perennial, started: StartedRun, runEnd: string): Promise<readonly string[]> {
  if (runEnd !== "QUARANTINED" || started.kind === "TASK") {
    return [];
  }

  const found = await app.state(started.run);

  return [`held: ${JSON.stringify(found.kind === "FOUND" ? found.value.state : found)}`];
}

/** Waits until `isReached` holds for the first body of the run `run`, and gives that body. */
async function firstBody({ reader }: Pick<Served, "reader">, run: string, isReached: (body: BodyLife) => boolean): Promise<BodyLife> {
  const deadline = Date.now() + BODY_WAIT_MS;

  for (;;) {
    const body = reader.bodies().find((one) => one.run === run);

    if (body !== undefined && isReached(body)) {
      return body;
    }

    assert.ok(Date.now() < deadline, body === undefined ? `no body of ${run} started` : `the first body did not end: ${textOfBody(body)}`);
    await sleep(LOOK_EVERY_MS);
  }
}

/** Whether a body and the work that it left are over: its process is gone, or it ended and no line came for a time. */
function isOver(body: BodyLife): boolean {
  return !processLives(body.processId) || (body.endedAt !== "NOT_ENDED" && Date.now() - body.lastLineAt > QUIET_MS);
}

/** What the worker does with the child process of the body `first`, which is over. It stays when the next body on the seat
 * starts in it. The drain ends each child process, so there it stays when it lived until the end of the body. */
async function childAfter({ reader }: Served, { stop }: BodyEndCase, first: BodyLife): Promise<string> {
  if (stop === "WORKER_DRAIN") {
    return first.endedAt === "NOT_ENDED" ? "REPLACED" : "STAYS";
  }

  for (const deadline = Date.now() + CHILD_WAIT_MS; Date.now() < deadline; await sleep(LOOK_EVERY_MS)) {
    if (reader.bodies().some((body) => body.processId === first.processId && (body.run !== first.run || body.number !== first.number) && body.startedAt >= first.lastLineAt)) {
      return "STAYS";
    }

    if (!processLives(first.processId)) {
      return "REPLACED";
    }
  }

  return "IT LIVES, AND NO RUN COMES";
}

// ---------------------------------------------------------------------------------------------------------------------
// The records
// ---------------------------------------------------------------------------------------------------------------------

function attemptCode(attempt: AttemptFacts): string {
  if (attempt.kind !== "ENDED") {
    return attempt.text;
  }

  switch (attempt.end.kind) {
    case "ATTEMPT_COMPLETED":
      return "COMPLETED";
    case "ATTEMPT_CANCELLED":
      return "CANCELLED";
    case "ATTEMPT_FAILED":
      return attempt.end.error.code;
    case "ATTEMPT_ENDED_BY_ENGINE":
      return attempt.end.code;
  }
}

async function attemptsOf(app: Perennial, run: Parameters<Perennial["attempts"]>[0]): Promise<readonly AttemptFacts[]> {
  const found = await app.attempts(run);

  assert.ok(found.kind === "FOUND", JSON.stringify(found));

  return found.value;
}

/** The attempts of the step that the durable function of a case runs. */
async function stepAttemptsOf(app: Perennial, run: DurableRunRef<Place, null, never>): Promise<readonly AttemptFacts[]> {
  const found = await app.steps(run, { pageSize: 10 });

  assert.ok(found.kind === "FOUND", JSON.stringify(found));

  const step = found.value.items.find(({ kind }) => kind === "INLINE_TASK" || kind === "DATABASE_STEP");

  assert.ok(step?.state === "ENDED" && step.run.kind === "RUN", JSON.stringify(step));

  return attemptsOf(app, TaskRunRef.ofId(step.run.runId as TaskRunId));
}

async function wakeUpsOf(app: Perennial, run: DurableRunRef<Place, null, never>): Promise<readonly WakeUpEndedEvent[]> {
  const found = await app.history(run, { pageSize: 100 });

  assert.ok(found.kind === "FOUND", JSON.stringify(found));

  return found.value.items
    .map((item) => item.event)
    .filter((event) => event.kind === "WAKE_UP_ENDED_EVENT")
    .toSorted((one, other) => one.generation - other.generation);
}

async function recordOf(app: Perennial, { body }: BodyEndCase, started: StartedRun, runEnd: string): Promise<RunRecord> {
  if (started.kind === "TASK") {
    const attempts = await attemptsOf(app, started.run);
    const [first] = attempts;

    assert.ok(first?.kind === "ENDED", JSON.stringify(first));

    return { codes: attempts.map((attempt) => attemptCode(attempt)), firstEndedAt: first.end.endedAt };
  }

  const wakeUps = await wakeUpsOf(app, started.run);
  const [firstWakeUp] = wakeUps;

  assert.ok(firstWakeUp !== undefined, "the run has no wake-up that ended");

  const codes =
    body === "DURABLE_BODY"
      ? wakeUps.map(({ endedHow }) => (endedHow === "WORKFLOW_RUN_ENDED" ? runEnd : endedHow))
      : (await stepAttemptsOf(app, started.run)).map((attempt) => attemptCode(attempt));

  return { codes, firstEndedAt: firstWakeUp.endedAt };
}

/** What came after the first body. `codes`: the ends of the attempts, or of the wake-ups of a durable body. Pure. */
function nextOf({ body }: BodyEndCase, codes: readonly string[], bodies: number, runEnd: string): string {
  if (body !== "DURABLE_BODY" && codes.length > 1) {
    return codes.length === 2 && codes[1] === "COMPLETED" ? "RETRY" : `ATTEMPTS ${codes.join(", ")}`;
  }

  if (bodies > 1) {
    const next = body === "DURABLE_BODY" && codes.length === 1 ? "SAME_WAKE_UP" : "NEXT_WAKE_UP";

    return runEnd === "COMPLETED" ? next : `${next} AND ${runEnd}`;
  }

  if (body === "DURABLE_BODY" && codes.length > 1) {
    return codes.length === 2 && runEnd === "CANCELLED" ? "NEXT_WAKE_UP_WITH_NO_BODY" : `WAKE-UPS ${codes.join(", ")}`;
  }

  return "NOTHING";
}

/** Whether the body `first`, or its work, wrote a line after `endedAt`, the recorded end of what held its seat. One end comes
 * first by the rule: the end that a durable body gives its run is written before the work that the body left has ended. Pure. */
function writesAfterItsEnd({ body, stop, next }: BodyEndCase, first: BodyLife, endedAt: H.Instant): boolean {
  const endComesFirst = body === "DURABLE_BODY" && stop === "NOTHING" && next === "NOTHING";

  return !endComesFirst && first.lastLineAt > endedAt.toDate().getTime();
}

// ---------------------------------------------------------------------------------------------------------------------
// The runs that wait for a seat
// ---------------------------------------------------------------------------------------------------------------------

/** Keeps runs that wait for a seat of each kind that the stage names. */
class WaitingRuns {
  readonly #served: Served;
  readonly #tasks: ReadonlyMap<ExecutionKind, ReturnType<typeof waitingTask>>;
  /** When the test sent each run, by the name of the run. */
  readonly #sentAt = new Map<string, number>();
  #isStopped = false;

  constructor(served: Served, kinds: readonly ExecutionKind[]) {
    this.#served = served;
    this.#tasks = new Map(kinds.map((kind) => [kind, waitingTask(kind)]));
  }

  /** The runs that wait or waited for a seat of `kind`. */
  of(kind: ExecutionKind): readonly WaitingRun[] {
    const startedAt = new Map(this.#bodiesOf(kind).map((body) => [body.run, body.startedAt]));

    return this.#runsOf(kind).map(([run, sentAt]) => ({ sentAt, startedAt: startedAt.get(run) ?? "NOT_STARTED" }));
  }

  /** Keeps the runs waiting until `stop`, and then waits for the last ones. Gives `ALL_RAN`, or what went wrong. */
  async keep(): Promise<string> {
    const kinds = [...this.#tasks.keys()];
    const open = (): number => kinds.reduce((sum, kind) => sum + this.#openOf(kind), 0);

    try {
      for (; !this.#isStopped; await sleep(LOOK_EVERY_MS)) {
        await Promise.all(kinds.map((kind) => this.#fill(kind)));
      }

      for (const deadline = Date.now() + BODY_WAIT_MS; open() > 0; await sleep(LOOK_EVERY_MS)) {
        assert.ok(Date.now() < deadline, `${String(open())} of ${String(this.#sentAt.size)} waiting runs did not end`);
      }

      return "ALL_RAN";
    } catch (thrown) {
      return String(thrown);
    }
  }

  /** Waits until a run of each kind started: then the others wait, because each seat of its kind has a run. */
  async haveStarted(): Promise<void> {
    const kinds = [...this.#tasks.keys()];

    for (const deadline = Date.now() + BODY_WAIT_MS; kinds.some((kind) => this.#bodiesOf(kind).length === 0); await sleep(LOOK_EVERY_MS)) {
      assert.ok(Date.now() < deadline, "a kind of waiting runs did not start");
    }
  }

  stop(): void {
    this.#isStopped = true;
  }

  #nameOf(kind: ExecutionKind): string {
    return this.#tasks.get(kind)?.name ?? `no waiting run of the kind ${kind}`;
  }

  /** The name and the time of the send of each run of `kind`. */
  #runsOf(kind: ExecutionKind): readonly (readonly [run: string, sentAt: number])[] {
    const name = this.#nameOf(kind);

    return [...this.#sentAt].filter(([run]) => run.startsWith(name));
  }

  #bodiesOf(kind: ExecutionKind): readonly BodyLife[] {
    const name = this.#nameOf(kind);

    return this.#served.reader.bodies().filter(({ caseId }) => caseId === name);
  }

  /** How many runs of `kind` did not end yet. */
  #openOf(kind: ExecutionKind): number {
    return this.#runsOf(kind).length - this.#bodiesOf(kind).filter(({ endedAt }) => endedAt !== "NOT_ENDED").length;
  }

  async #fill(kind: ExecutionKind): Promise<void> {
    const task = this.#tasks.get(kind);
    const missing = Math.max(0, RUNS_THAT_WAIT[kind] - this.#openOf(kind));

    if (task === undefined || missing === 0) {
      return;
    }

    const runs = Array.from({ length: missing }, (_none, index) => `${task.name} ${String(this.#sentAt.size + index + 1)}`);

    for (const run of runs) {
      this.#sentAt.set(run, Date.now());
    }

    const outcomes = await Promise.all(runs.map((run) => whenRangeOpen(() => this.#served.app.send(task, { directory: this.#served.directory, run }))));
    const refused = outcomes.filter((outcome) => outcome.kind !== "SENT");

    assert.deepEqual(refused, [], "a waiting run was not sent");
  }
}

// ---------------------------------------------------------------------------------------------------------------------
// The result of a case
// ---------------------------------------------------------------------------------------------------------------------

/** No run comes for the seat of a body: its worker drains and claims none, or its wake-up keeps the seat. */
const NO_RUN_COMES = "NO RUN COMES FOR THE SEAT";

/** Whether another run can come to the seat of `bodyCase` after its body. Pure. */
function isTakenAgain(bodyCase: BodyEndCase): boolean {
  return bodyCase.stop !== "WORKER_DRAIN" && WAITED[stageOf(bodyCase)].includes(seatKindOf(bodyCase));
}

/** The run that holds the other seat of the process of a body. */
interface RunBeside {
  readonly name: string;
  readonly started: StartedRun;
}

/** Starts the run that `bodyCase` names beside its body, and waits until it holds a seat. */
async function startBeside(served: Served, bodyCase: BodyEndCase): Promise<RunBeside | "NO_NEIGHBOUR"> {
  switch (bodyCase.beside) {
    case "NOTHING":
      return "NO_NEIGHBOUR";
    case "A_RUN_WITH_TIME": {
      const name = `beside ${bodyCase.id}`;
      const sent = await whenRangeOpen(() => served.app.send(taskBeside(seatKindOf(bodyCase)), { directory: served.directory, run: name }));

      assert.ok(sent.kind === "SENT", JSON.stringify(sent));
      await firstBody(served, name, () => true);

      return { name, started: { kind: "TASK", run: sent.run } };
    }
  }
}

/** The body of the run `beside`. That run has time left, so it completes. */
async function bodyBeside(served: Served, beside: RunBeside | "NO_NEIGHBOUR"): Promise<BodyLife | "NO_NEIGHBOUR"> {
  if (beside === "NO_NEIGHBOUR") {
    return beside;
  }

  assert.equal(await runEndOf(served.app, beside.started), "COMPLETED", "the end of the run beside the body");

  return firstBody(served, beside.name, ({ endedAt }) => endedAt !== "NOT_ENDED");
}

async function resultOf(served: Served, waiting: WaitingRuns, bodyCase: BodyEndCase): Promise<CaseResult> {
  const { app, directory, reader } = served;
  const program = programOf(bodyCase);

  assert.ok(program !== "NO_PROGRAM", `the case ${bodyCase.id} has no program`);

  const beside = await startBeside(served, bodyCase);
  const started = await startRun(app, program, { directory, run: bodyCase.id });

  await firstBody(served, bodyCase.id, () => true);
  await stopFromOutside(served, bodyCase, started);

  const runEnd = await runEndOf(app, started);
  const child = await childAfter(served, bodyCase, await firstBody(served, bodyCase.id, isOver));
  const record = await recordOf(app, bodyCase, started, runEnd);
  const neighbour = await bodyBeside(served, beside);
  const allBodies = reader.bodies();
  const bodies = allBodies.filter(({ run }) => run === bodyCase.id);
  const [first] = bodies;

  assert.ok(first !== undefined, `the run of ${bodyCase.id} has no body`);

  return {
    kind: "SEEN",
    seen: {
      end: record.codes[0] ?? "NO_END",
      next: nextOf(bodyCase, record.codes, bodies.length, runEnd),
      bodies: bodies.length,
      child,
      row: rowOf(bodyCase, first),
      startedWhileItRan: startedWhileItRan(first, allBodies),
      seat: isTakenAgain(bodyCase) ? seatOf(first, bodyCase.child, allBodies, waiting.of(seatKindOf(bodyCase))) : NO_RUN_COMES,
      beside: besideOf(first, neighbour),
      writesAfterItsEnd: writesAfterItsEnd(bodyCase, first, record.firstEndedAt),
    },
    facts: [
      `run: ${runEnd}`,
      ...(await whyHeld(app, started, runEnd)),
      `ends: ${record.codes.join(", ")}`,
      `first end: ${String(record.firstEndedAt.toDate().getTime())}`,
      ...bodies.map((body) => textOfBody(body)),
      ...startsAfter(first, allBodies),
    ].join("\n"),
  };
}

/** The first bodies of other runs that started after the last line of `body`, in every process: who took a seat, and when. Pure. */
function startsAfter(body: BodyLife, bodies: readonly BodyLife[]): readonly string[] {
  return bodies
    .filter(({ run, startedAt }) => run !== body.run && startedAt >= body.lastLineAt)
    .toSorted((one, other) => one.startedAt - other.startedAt)
    .slice(0, STARTS_SHOWN)
    .map((later) => `then: ${textOfBody(later)}`);
}

/** What a case has to show. Pure. */
function expectedOf(bodyCase: BodyEndCase): Seen {
  const { end, next, child, beside } = bodyCase;

  return {
    end,
    next,
    bodies: next === "NOTHING" || next === "NEXT_WAKE_UP_WITH_NO_BODY" ? 1 : 2,
    child,
    row: "DONE",
    startedWhileItRan: [],
    seat: isTakenAgain(bodyCase) ? "TAKEN_AFTER_IT" : NO_RUN_COMES,
    beside,
    writesAfterItsEnd: false,
  };
}

async function settledResultOf(served: Served, waiting: WaitingRuns, bodyCase: BodyEndCase): Promise<readonly [string, CaseResult]> {
  try {
    return [bodyCase.id, await resultOf(served, waiting, bodyCase)];
  } catch (thrown) {
    return [bodyCase.id, { kind: "NO_RESULT", cause: String(thrown) }];
  }
}

// ---------------------------------------------------------------------------------------------------------------------
// The stages
// ---------------------------------------------------------------------------------------------------------------------

type RunsTheStage = (served: Served, waiting: WaitingRuns, cases: readonly BodyEndCase[]) => Promise<Results>;

/** Runs `cases` beside each other while runs wait for each seat, in three steps.
 * - A body that ends its process needs a child process that ran nothing before: it starts first, and the runs that wait for a
 *   seat follow when it runs.
 * - Then come the cases that keep their isolated process. The worker ends an idle isolated process that ran something when a
 *   run waits that needs a new one, and the retry of a body that ended its process, got stuck or blocked its loop is one. So
 *   no such case runs beside them.
 * - The other cases are last. */
async function runWithAQueue(served: Served, waiting: WaitingRuns, cases: readonly BodyEndCase[]): Promise<Results> {
  const resultsOf = (some: readonly BodyEndCase[]): Promise<readonly (readonly [string, CaseResult])[]> =>
    Promise.all(some.map((bodyCase) => settledResultOf(served, waiting, bodyCase)));

  const inNewProcesses = cases.filter(({ does }) => does === "ENDS_ITS_PROCESS");
  const keepTheirProcess = cases.filter(keepsItsIsolatedProcess);
  const others = cases.filter((bodyCase) => !inNewProcesses.includes(bodyCase) && !keepTheirProcess.includes(bodyCase));
  const first = resultsOf(inNewProcesses);

  await Promise.allSettled(inNewProcesses.map((bodyCase) => firstBody(served, bodyCase.id, () => true)));

  const kept = waiting.keep();

  await waiting.haveStarted();

  const settled = [...(await first), ...(await resultsOf(keepTheirProcess)), ...(await resultsOf(others))];

  waiting.stop();

  return { results: new Map(settled), waitingRuns: await kept };
}

/** Runs more bodies than one process with two seats takes at once: each of them leaves work that holds its seat. Then runs
 * `cases` one after the other, because each one replaces the process. */
async function runOnTwoSeats(served: Served, waiting: WaitingRuns, cases: readonly BodyEndCase[]): Promise<Results> {
  const { app, directory } = served;
  const [bodyCase] = LEAVES_WORK;

  assert.ok(bodyCase !== undefined, `the list has no case ${LEAVES_WORK_ID}`);

  const program = programOf(bodyCase);

  assert.ok(program !== "NO_PROGRAM", `the case ${LEAVES_WORK_ID} has no program`);

  const kept = waiting.keep();

  await waiting.haveStarted();
  await Promise.all(
    Array.from({ length: RUNS_ON_TWO_SEATS }, async (_none, index) => {
      const started = await startRun(app, program, { directory, run: `${LEAVES_WORK_ID} ${String(index + 1)}` });

      assert.equal(await runEndOf(app, started), "COMPLETED");
    }),
  );

  const results = new Map<string, CaseResult>();

  for (const oneCase of cases) {
    const [id, result] = await settledResultOf(served, waiting, oneCase);

    results.set(id, result);
  }

  waiting.stop();

  return { results, waitingRuns: await kept };
}

/** Runs `cases` beside each other. No other run comes. */
async function runTogether(served: Served, waiting: WaitingRuns, cases: readonly BodyEndCase[]): Promise<Results> {
  waiting.stop();

  return { results: new Map(await Promise.all(cases.map((bodyCase) => settledResultOf(served, waiting, bodyCase)))), waitingRuns: await waiting.keep() };
}

const RUNS_THE_STAGE: Readonly<Record<Stage, RunsTheStage>> = {
  SEATS_THAT_RUNS_WAIT_FOR: runWithAQueue,
  ONE_PROCESS_WITH_TWO_SEATS: runOnTwoSeats,
  WAKE_UPS_THAT_LINGER: runTogether,
  A_SECOND_WORKER_TAKES_OVER: runWithAQueue,
};

// ---------------------------------------------------------------------------------------------------------------------
// The report of a stage
// ---------------------------------------------------------------------------------------------------------------------

type WorkerProcess = ReturnType<typeof spawnWorker>;

/** The worker processes of one stage. */
class StageWorkers {
  readonly #app: Perennial;
  readonly #spawn: () => WorkerProcess;
  readonly #workers: WorkerProcess[] = [];

  constructor(app: Perennial, spawn: () => WorkerProcess) {
    this.#app = app;
    this.#spawn = spawn;
  }

  /** Starts one more worker, and waits until each worker lives. */
  async startOne(): Promise<void> {
    this.#workers.push(this.#spawn());

    for (const deadline = Date.now() + LIVE_WAIT_MS; !(await this.#allLive()); await sleep(LOOK_EVERY_MS)) {
      assert.ok(Date.now() < deadline, `a worker did not become live; stderr=${this.stderr()}`);
    }
  }

  async #allLive(): Promise<boolean> {
    const health = await this.#app.ops.health();

    return health.kind === "FOUND" && health.value.workers.filter(({ state }) => state === "LIVE").length >= this.#workers.length;
  }

  drainTheFirst(): void {
    this.#workers[0]?.child.kill("SIGTERM");
  }

  /** Asks each worker to drain that no case asked, and gives how the process of each one ended. */
  async ends(): Promise<readonly string[]> {
    return Promise.all(this.#workers.map((worker) => endOf(worker)));
  }

  /** Ends each process that still runs. */
  async kill(): Promise<void> {
    for (const { child, ended } of this.#workers) {
      child.kill("SIGKILL");
      await endedWithin(ended);
    }
  }

  stderr(): string {
    return this.#workers.map((worker) => worker.stderr()).join("\n");
  }
}

/** How the process of a worker ends after its drain. */
async function endOf({ child, ended }: WorkerProcess): Promise<string> {
  if (!child.killed) {
    child.kill("SIGTERM");
  }

  try {
    const { code, signal } = await endedWithin(ended);

    return signal === null ? `EXIT CODE ${String(code)}` : `SIGNAL ${signal}`;
  } catch {
    return "IT DID NOT END";
  }
}

/** Gives what lets a second worker take over: the first worker drains when the body of each of `cases` runs and the second
 * worker lives. The cases ask together, and share one drain. */
function drainOf(cases: readonly BodyEndCase[], reader: BodyReader, workers: StageWorkers): () => Promise<void> {
  const drain = async (): Promise<void> => {
    await Promise.all(cases.map(({ id }) => firstBody({ reader }, id, () => true)));
    await workers.startOne();
    workers.drainTheFirst();
  };

  let asked: Promise<void> | "NOT_ASKED" = "NOT_ASKED";

  return () => {
    asked = asked === "NOT_ASKED" ? drain() : asked;

    return asked;
  };
}

async function setIdleTimeout(databaseUrl: string, databaseName: string): Promise<void> {
  const client = new Client({ connectionString: databaseUrl });

  await client.connect();

  try {
    await client.query(`ALTER DATABASE "${databaseName}" SET idle_in_transaction_session_timeout = '${IDLE_IN_TRANSACTION_TIMEOUT}'`);
  } finally {
    await client.end();
  }
}

/** Runs the cases of `stage` on workers and a database of its own, and gives what they showed. */
async function reportOf(runtimePath: string, stage: Stage): Promise<StageReport> {
  const cases = casesIn(stage);
  const plan: StagePlan = { stage, cases: stage === "ONE_PROCESS_WITH_TWO_SEATS" ? [...cases, ...LEAVES_WORK] : cases, waited: WAITED[stage] };
  const directory = mkdtempSync(path.join(tmpdir(), "perennial-body-ends-"));

  try {
    return await withTempDatabase("body_ends", async (databaseUrl, databaseName) => {
      await setIdleTimeout(databaseUrl, databaseName);

      const created = Perennial.create(definitionsOf(plan), { database: { url: databaseUrl } });

      assert.ok(created.kind === "OK", JSON.stringify(created));

      const app = created.value;
      const workers = new StageWorkers(app, () => spawnWorker([WORKER_SCRIPT], databaseUrl, { PERENNIAL_BODY_END_PLAN: JSON.stringify(plan) }, runtimePath));

      try {
        await workers.startOne();

        const reader = new BodyReader(directory);
        const served: Served = { app, directory, reader, drain: drainOf(cases, reader, workers) };
        const done = await RUNS_THE_STAGE[stage](served, new WaitingRuns(served, plan.waited), cases);

        return { ...done, bodies: reader.bodies(), workerEnds: await workers.ends(), stderr: workers.stderr() };
      } finally {
        await workers.kill();
        await app.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

for (const [runtime, runtimePath] of Object.entries(RUNTIMES)) {
  describe(`on a live worker [${runtime}]`, () => {
    const reports = new Map<Stage, StageReport>();

    const reportOn = (stage: Stage): StageReport => {
      const report = reports.get(stage);

      assert.ok(report !== undefined, `the stage ${stage} has no report`);

      return report;
    };

    beforeAll(async () => {
      await Promise.all(
        STAGES.map(async (stage) => {
          reports.set(stage, await reportOf(runtimePath, stage));
        }),
      );
    }, REPORT_TIMEOUT_MS);

    for (const bodyCase of CASES) {
      test(`${bodyCase.id} [${runtime}]`, () => {
        const { results, stderr } = reportOn(stageOf(bodyCase));
        const result = results.get(bodyCase.id);

        assert.ok(result?.kind === "SEEN", `${JSON.stringify(result)}\n${stderr.slice(-2_000)}`);

        // guarantee: X12
        assert.deepEqual(result.seen, expectedOf(bodyCase), `${JSON.stringify(result.seen, undefined, 2)}\n${result.facts}\n${stderr.slice(-2_000)}`);
      });
    }

    test(`no body starts beside another one, in its run or on its seat [${runtime}]`, () => {
      const found = STAGES.map((stage) => ({ stage, beside: startedBeside(reportOn(stage).bodies, SEATS_PER_PROCESS[stage]) }));

      assert.deepEqual(found, STAGES.map((stage) => ({ stage, beside: [] })));
    });

    test(`one process with two seats never runs more than two bodies at once [${runtime}]`, () => {
      assert.equal(mostAtOnce(reportOn("ONE_PROCESS_WITH_TWO_SEATS").bodies), 2);
    });

    test(`every run that waited for a seat ran, and each worker ends its drain with the exit code 0 [${runtime}]`, () => {
      const ends = STAGES.map((stage) => {
        const { waitingRuns, workerEnds } = reportOn(stage);

        return { stage, waitingRuns, workerEnds };
      });

      const expected = STAGES.map((stage) => ({ stage, waitingRuns: "ALL_RAN", workerEnds: stage === "A_SECOND_WORKER_TAKES_OVER" ? ["EXIT CODE 0", "EXIT CODE 0"] : ["EXIT CODE 0"] }));

      assert.deepEqual(ends, expected, reportOn("SEATS_THAT_RUNS_WAIT_FOR").stderr.slice(-2_000));
    });
  });
}
