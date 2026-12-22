// How a body ends, and what starts after it: each case of `core/tests/fixtures/body_ends/cases.toml` that this client has,
// on a live worker, on Bun and on Node. The head of the list states the rule and explains the words of the fields.
//
// - The cases run beside each other in one worker, before the first test. Each test reads the result of its case.
// - Each child process of that worker has one seat (`body_ends_worker.ts`). So two bodies beside each other in one process
//   show a seat that was free while its body still ran.
// - Other runs wait for a seat of each kind all the time. They take each seat as soon as it is free, and they keep the
//   worker awake, so a retry or a wake-up that is due starts at once.
// - One case ends while its worker drains. It runs when every other case is over.
// - A second worker has one child process with two seats, and more runs than seats.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { TOML } from "bun";
import { beforeAll, describe, test } from "bun:test";
import { Client } from "pg";

import { Duration, Horsies, TaskRunRef } from "../../horsies/src/index.ts";
import type { AttemptFacts, DurableRunRef, TaskRunId, WakeUpEndedEvent } from "../../horsies/src/index.ts";
import type { ExecutionKind } from "../../horsies/src/api/types.ts";
import { casesOf, definitionsOf, programOf, seatKindOf, waitingTask, type BodyEndCase, type Place, type Program, type WorkerPlan } from "../support/body_end_cases.ts";
import { mostAtOnce, rowOf, seatOf, startedBeside, startedWhileItRan, type WaitingRun } from "../support/body_end_checks.ts";
import { BodyReader, processLives, textOfBody, type BodyLife } from "../support/body_end_lines.ts";
import { endedWithin, spawnWorker, untilLive } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const LIST = path.resolve(import.meta.dirname, "../../../../core/tests/fixtures/body_ends/cases.toml");
const CASES = casesOf(TOML.parse(readFileSync(LIST, "utf8"))).present;
const RUNTIMES = { bun: process.execPath, node: execFileSync("which", ["node"], { encoding: "utf8" }).trim() } as const;
const WORKER_SCRIPT = path.resolve(import.meta.dirname, "body_ends_worker.ts");

const REPORT_TIMEOUT_MS = 180_000;
const RUN_WAIT = { maxWait: Duration.seconds(90) } as const;
const LOOK_EVERY_MS = 50;

/** How long a body may wait for its seat, or need for its end. */
const BODY_WAIT_MS = 60_000;

/** After this time with no line, the work that an ended body left is over. */
const QUIET_MS = 1_000;

/** How long the worker may need to replace a child process, or to give its seat to the next run. */
const CHILD_WAIT_MS = 15_000;

/** How many waiting runs of each kind are open: three times the seats of the worker of the cases. So runs still wait when
 * each seat took one, up to the next look of the test. */
const RUNS_THAT_WAIT: Readonly<Record<ExecutionKind, number>> = { SHARED_ASYNC: 24, SHARED_THREAD: 6, ISOLATED: 9 };

/** A database step that goes on after its timeout sends no statement for 4 s. The time stays below the wake-up limit. */
const IDLE_IN_TRANSACTION_TIMEOUT = "6s";

const CASES_PLAN: WorkerPlan = { cases: CASES, kinds: ["SHARED_ASYNC", "SHARED_THREAD", "ISOLATED"], processes: "MANY_WITH_ONE_SEAT" };

/** The bodies that hold a seat for a time after their end, for the worker with two seats. */
const LEAVES_WORK_ID = "shared_async_task_leaves_work";
const TWO_SEATS_PLAN: WorkerPlan = { cases: CASES.filter(({ id }) => id === LEAVES_WORK_ID), kinds: ["SHARED_ASYNC"], processes: "ONE_WITH_TWO_SEATS" };
const RUNS_ON_TWO_SEATS = 4;

/** A live worker, with the app of the test. */
interface Served {
  readonly app: Horsies;
  readonly directory: string;
  readonly reader: BodyReader;
  readonly drain: () => void;
}

/** What became of a case, in the words of the list.
 * - `bodies`: how many bodies of the run started.
 * - `row`: whether the first body did what the case says.
 * - `startedWhileItRan`: the bodies that started while the first body, or its work, still ran, in its run or on its seat.
 * - `seat`: whether another run waited for the seat of the first body, and took it after that body.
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
  readonly writesAfterItsEnd: boolean;
}

/** The result of a case with the facts for a failure text. */
type CaseResult = { readonly kind: "SEEN"; readonly seen: Seen; readonly facts: string } | { readonly kind: "NO_RESULT"; readonly cause: string };

/** What one worker did. `waitingRuns`: `ALL_RAN`, or what went wrong with the runs that waited for a seat. `workerEnd`: how
 * its process ended after the drain. */
interface WorkerReport {
  readonly results: ReadonlyMap<string, CaseResult>;
  readonly bodies: readonly BodyLife[];
  readonly waitingRuns: string;
  readonly workerEnd: string;
  readonly stderr: string;
}

type StartedRun = { readonly kind: "TASK"; readonly run: TaskRunRef<Place, null, never> } | { readonly kind: "WORKFLOW"; readonly run: DurableRunRef<Place, null, never> };

/** What the records say of a run. `codes`: the ends of the attempts of its task or its step, or of the wake-ups of a durable
 * body. `firstEndedAt`: the end of the first work on a seat. */
interface RunRecord {
  readonly codes: readonly string[];
  readonly firstEndedAt: Date;
}

function sleep(milliseconds: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, milliseconds);
  });
}

// ---------------------------------------------------------------------------------------------------------------------
// The run of a case
// ---------------------------------------------------------------------------------------------------------------------

async function startRun(app: Horsies, { subject }: Program, place: Place): Promise<StartedRun> {
  switch (subject.kind) {
    case "TASK": {
      const sent = await app.send(subject.task, place);

      assert.ok(sent.kind === "SENT", JSON.stringify(sent));

      return { kind: "TASK", run: sent.run };
    }

    case "WORKFLOW": {
      const started = await app.start(subject.workflow, place);

      assert.ok(started.kind === "STARTED", JSON.stringify(started));

      return { kind: "WORKFLOW", run: started.run };
    }
  }
}

/** Makes the stop that a body does not make itself. */
async function stopFromOutside({ app, drain }: Served, { stop }: BodyEndCase, { run }: StartedRun): Promise<void> {
  switch (stop) {
    case "OPERATOR_CANCEL": {
      const cancelled = await app.cancel(run as TaskRunRef<Place, null, never>, { scope: "STOP_IF_RUNNING", reason: "the test stops it" });

      assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
      break;
    }

    case "WORKER_DRAIN":
      drain();
      break;
    case "NOTHING":
    case "TIMEOUT":
    case "SUSPEND":
    case "WAKE_UP_TIME_LIMIT":
      break;
  }
}

/** Waits for the end of the run, and gives `COMPLETED` or the reason of another end. */
async function runEndOf(app: Horsies, started: StartedRun): Promise<string> {
  const end = started.kind === "TASK" ? await app.wait(started.run, RUN_WAIT) : await app.wait(started.run, RUN_WAIT);

  return end.kind === "NOT_COMPLETED" ? end.reason.kind : end.kind;
}

/** Waits until `isReached` holds for the first body of the run `run`, and gives that body. */
async function firstBody({ reader }: Served, run: string, isReached: (body: BodyLife) => boolean): Promise<BodyLife> {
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

/** What the worker does with the child process of the body `first`, which is over. It stays when the next run on the seat
 * starts in it. The drain ends each child process, so there it stays when it lived until the end of the body. */
async function childAfter({ reader }: Served, { stop }: BodyEndCase, first: BodyLife): Promise<string> {
  if (stop === "WORKER_DRAIN") {
    return first.endedAt === "NOT_ENDED" ? "REPLACED" : "STAYS";
  }

  for (const deadline = Date.now() + CHILD_WAIT_MS; Date.now() < deadline; await sleep(LOOK_EVERY_MS)) {
    if (reader.bodies().some((body) => body.processId === first.processId && body.run !== first.run && body.startedAt >= first.lastLineAt)) {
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
    case "ATTEMPT_ENDED_BY_HORSIES":
      return attempt.end.code;
  }
}

async function attemptsOf(app: Horsies, run: Parameters<Horsies["attempts"]>[0]): Promise<readonly AttemptFacts[]> {
  const found = await app.attempts(run);

  assert.ok(found.kind === "FOUND", JSON.stringify(found));

  return found.value;
}

/** The attempts of the step that the durable function of a case runs. */
async function stepAttemptsOf(app: Horsies, run: DurableRunRef<Place, null, never>): Promise<readonly AttemptFacts[]> {
  const found = await app.steps(run, { pageSize: 10 });

  assert.ok(found.kind === "FOUND", JSON.stringify(found));

  const step = found.value.items.find(({ kind }) => kind === "INLINE_TASK" || kind === "DATABASE_STEP");

  assert.ok(step?.state === "ENDED" && step.run.kind === "RUN", JSON.stringify(step));

  return attemptsOf(app, TaskRunRef.ofId(step.run.run as TaskRunId));
}

async function wakeUpsOf(app: Horsies, run: DurableRunRef<Place, null, never>): Promise<readonly WakeUpEndedEvent[]> {
  const found = await app.history(run, { pageSize: 100 });

  assert.ok(found.kind === "FOUND", JSON.stringify(found));

  return found.value.items
    .map((item) => item.event)
    .filter((event) => event.kind === "WAKE_UP_ENDED_EVENT")
    .toSorted((one, other) => one.generation - other.generation);
}

async function recordOf(app: Horsies, { body }: BodyEndCase, started: StartedRun, runEnd: string): Promise<RunRecord> {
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

/** What came after the first body. Pure. */
function nextOf({ body }: BodyEndCase, codes: readonly string[], bodies: number, runEnd: string): string {
  if (body !== "DURABLE_BODY" && codes.length > 1) {
    return codes.length === 2 && codes[1] === "COMPLETED" ? "RETRY" : `ATTEMPTS ${codes.join(", ")}`;
  }

  if (bodies > 1) {
    return runEnd === "COMPLETED" ? "NEXT_WAKE_UP" : `NEXT_WAKE_UP AND ${runEnd}`;
  }

  return "NOTHING";
}

/** Whether the body `first`, or its work, wrote a line after `endedAt`, the recorded end of what held its seat. One end comes
 * first by the rule: a durable body that ends its run, whose end is written before the work that it left has ended. Pure. */
function writesAfterItsEnd({ body, stop }: BodyEndCase, first: BodyLife, endedAt: Date): boolean {
  const endComesFirst = body === "DURABLE_BODY" && stop === "NOTHING";

  return !endComesFirst && first.lastLineAt > endedAt.getTime();
}

// ---------------------------------------------------------------------------------------------------------------------
// The runs that wait for a seat
// ---------------------------------------------------------------------------------------------------------------------

/** Keeps runs that wait for a seat of each kind of a worker. */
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

    const outcomes = await Promise.all(runs.map((run) => this.#served.app.send(task, { directory: this.#served.directory, run })));
    const refused = outcomes.filter((outcome) => outcome.kind !== "SENT");

    assert.deepEqual(refused, [], "a waiting run was not sent");
  }
}

// ---------------------------------------------------------------------------------------------------------------------
// The worker of the cases
// ---------------------------------------------------------------------------------------------------------------------

/** In a drain no other run may wait: the worker claims none, and the run stays open. */
const NO_RUN_WAITS_IN_A_DRAIN = "NO RUN WAITS IN A DRAIN";

async function resultOf(served: Served, waiting: WaitingRuns, bodyCase: BodyEndCase): Promise<CaseResult> {
  const { app, directory, reader } = served;
  const program = programOf(bodyCase);

  assert.ok(program !== "NO_PROGRAM", `the case ${bodyCase.id} has no program`);

  const started = await startRun(app, program, { directory, run: bodyCase.id });

  await firstBody(served, bodyCase.id, () => true);
  await stopFromOutside(served, bodyCase, started);

  const runEnd = await runEndOf(app, started);
  const child = await childAfter(served, bodyCase, await firstBody(served, bodyCase.id, isOver));
  const record = await recordOf(app, bodyCase, started, runEnd);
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
      seat: bodyCase.stop === "WORKER_DRAIN" ? NO_RUN_WAITS_IN_A_DRAIN : seatOf(first, bodyCase.child, allBodies, waiting.of(seatKindOf(bodyCase))),
      writesAfterItsEnd: writesAfterItsEnd(bodyCase, first, record.firstEndedAt),
    },
    facts: [`run: ${runEnd}`, `ends: ${record.codes.join(", ")}`, `first end: ${String(record.firstEndedAt.getTime())}`, ...bodies.map((body) => textOfBody(body))].join("\n"),
  };
}

/** What a case has to show. Pure. */
function expectedOf({ end, next, child, stop }: BodyEndCase): Seen {
  return {
    end,
    next,
    bodies: next === "NOTHING" ? 1 : 2,
    child,
    row: "DONE",
    startedWhileItRan: [],
    seat: stop === "WORKER_DRAIN" ? NO_RUN_WAITS_IN_A_DRAIN : "TAKEN_AFTER_IT",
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

/** Runs every case. A body that ends its process needs a child process that ran nothing before: it starts first, and the
 * runs that wait for a seat follow when it runs. The other cases start when runs wait. The drain of the worker is the last
 * one. */
async function runTheCases(served: Served, waiting: WaitingRuns): Promise<Pick<WorkerReport, "results" | "waitingRuns">> {
  const [first, together, last] = [
    CASES.filter(({ does }) => does === "ENDS_ITS_PROCESS"),
    CASES.filter(({ does, stop }) => does !== "ENDS_ITS_PROCESS" && stop !== "WORKER_DRAIN"),
    CASES.filter(({ stop }) => stop === "WORKER_DRAIN"),
  ];

  const results = first.map((bodyCase) => settledResultOf(served, waiting, bodyCase));

  await Promise.allSettled(first.map((bodyCase) => firstBody(served, bodyCase.id, () => true)));

  const kept = waiting.keep();

  await waiting.haveStarted();
  results.push(...together.map((bodyCase) => settledResultOf(served, waiting, bodyCase)));

  const settled = await Promise.all(results);

  waiting.stop();

  const waitingRuns = await kept;

  for (const bodyCase of last) {
    settled.push(await settledResultOf(served, waiting, bodyCase));
  }

  return { results: new Map(settled), waitingRuns };
}

/** Runs more bodies than one process with two seats takes at once. Each of them leaves work that holds its seat. */
async function runOnTwoSeats(served: Served, waiting: WaitingRuns): Promise<Pick<WorkerReport, "results" | "waitingRuns">> {
  const { app, directory } = served;
  const [bodyCase] = TWO_SEATS_PLAN.cases;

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
  waiting.stop();

  return { results: new Map(), waitingRuns: await kept };
}

// ---------------------------------------------------------------------------------------------------------------------
// The report of a worker
// ---------------------------------------------------------------------------------------------------------------------

/** Ends the worker, when no case did it, and gives how its process ended. */
async function workerEndOf({ child, ended }: ReturnType<typeof spawnWorker>): Promise<string> {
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

async function setIdleTimeout(databaseUrl: string, databaseName: string): Promise<void> {
  const client = new Client({ connectionString: databaseUrl });

  await client.connect();

  try {
    await client.query(`ALTER DATABASE "${databaseName}" SET idle_in_transaction_session_timeout = '${IDLE_IN_TRANSACTION_TIMEOUT}'`);
  } finally {
    await client.end();
  }
}

/** Starts a worker with `plan`, runs `run` on it, ends it, and gives its report. */
async function reportOf(runtimePath: string, plan: WorkerPlan, run: typeof runTheCases): Promise<WorkerReport> {
  const directory = mkdtempSync(path.join(tmpdir(), "horsies-body-ends-"));

  try {
    return await withTempDatabase("body_ends", async (databaseUrl, databaseName) => {
      await setIdleTimeout(databaseUrl, databaseName);

      const worker = spawnWorker([WORKER_SCRIPT], databaseUrl, { HORSIES_BODY_END_PLAN: JSON.stringify(plan) }, runtimePath);
      const created = Horsies.create(definitionsOf(plan), { database: { url: databaseUrl } });

      assert.ok(created.kind === "OK", JSON.stringify(created));

      const app = created.value;

      const drain = (): void => {
        worker.child.kill("SIGTERM");
      };

      try {
        await untilLive(app, worker.stderr);

        const reader = new BodyReader(directory);
        const served: Served = { app, directory, reader, drain };
        const done = await run(served, new WaitingRuns(served, plan.kinds));

        return { ...done, bodies: reader.bodies(), workerEnd: await workerEndOf(worker), stderr: worker.stderr() };
      } finally {
        worker.child.kill("SIGKILL");
        await endedWithin(worker.ended);
        await app.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

for (const [runtime, runtimePath] of Object.entries(RUNTIMES)) {
  describe(`on a live worker [${runtime}]`, () => {
    let ofTheCases: WorkerReport;
    let ofTwoSeats: WorkerReport;

    beforeAll(async () => {
      [ofTheCases, ofTwoSeats] = await Promise.all([reportOf(runtimePath, CASES_PLAN, runTheCases), reportOf(runtimePath, TWO_SEATS_PLAN, runOnTwoSeats)]);
    }, REPORT_TIMEOUT_MS);

    for (const bodyCase of CASES) {
      test(`${bodyCase.id} [${runtime}]`, () => {
        const result = ofTheCases.results.get(bodyCase.id);

        assert.ok(result?.kind === "SEEN", JSON.stringify(result));

        // guarantee: X12
        assert.deepEqual(result.seen, expectedOf(bodyCase), `${JSON.stringify(result.seen, undefined, 2)}\n${result.facts}\n${ofTheCases.stderr.slice(-2_000)}`);
      });
    }

    test(`no body starts beside another one, in its run or on its seat [${runtime}]`, () => {
      assert.deepEqual(startedBeside(ofTheCases.bodies, 1), []);
    });

    test(`one process with two seats never runs more than two bodies at once [${runtime}]`, () => {
      assert.deepEqual(startedBeside(ofTwoSeats.bodies, 2), []);
      assert.equal(mostAtOnce(ofTwoSeats.bodies), 2);
    });

    test(`every run that waited for a seat ran, and each worker ends its drain with the exit code 0 [${runtime}]`, () => {
      const ends = [ofTheCases, ofTwoSeats].map(({ waitingRuns, workerEnd }) => ({ waitingRuns, workerEnd }));

      assert.deepEqual(ends, Array(2).fill({ waitingRuns: "ALL_RAN", workerEnd: "EXIT CODE 0" }), ofTheCases.stderr.slice(-2_000));
    });
  });
}
