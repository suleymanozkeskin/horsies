// How a body ends, and what starts after it: each case of `core/tests/fixtures/body_ends/cases.toml` that this client has,
// on a live worker, on Bun and on Node. The head of the list states the rule and explains the words of the fields.
//
// - The cases run beside each other in one worker, before the first test. Each test reads the result of its case.
// - Each child process has one seat (`body_ends_worker.ts`). So two bodies beside each other in one process show a seat that
//   was free while its body still ran.
// - Short runs of other tasks come all the time: they take each free seat, and they keep the worker awake.
// - One case ends while its worker drains. It runs when every other case is over.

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
import { casesOf, definitionsOf, programOf, SHORT_RUNS, type BodyEndCase, type Place, type Program } from "../support/body_end_cases.ts";
import { bodiesBesideEachOther, bodiesOf, LineReader, processLives, textOfBody, type BodiesBesideEachOther, type BodyLife, type BodyLine } from "../support/body_end_lines.ts";
import { endedWithin, spawnWorker, untilLive } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const LIST = path.resolve(import.meta.dirname, "../../../../core/tests/fixtures/body_ends/cases.toml");
const CASES = casesOf(TOML.parse(readFileSync(LIST, "utf8"))).present;
const RUNTIMES = { bun: process.execPath, node: execFileSync("which", ["node"], { encoding: "utf8" }).trim() } as const;
const WORKER_SCRIPT = path.resolve(import.meta.dirname, "body_ends_worker.ts");

const REPORT_TIMEOUT_MS = 180_000;
const RUN_WAIT = { maxWait: Duration.seconds(90) } as const;
const LOOK_EVERY_MS = 50;
const SHORT_RUN_EVERY_MS = 250;

/** How long a body may wait for its seat, or need for its end. */
const BODY_WAIT_MS = 60_000;

/** A body that wrote no line for this time wrote its last one: the host stopped its work. */
const QUIET_MS = 1_000;

/** The time in which a child process that the worker replaces goes away. */
const CHILD_GOES_AWAY_MS = 1_000;

/** A database step that goes on after its timeout sends no statement for 4 s. The time stays below the wake-up limit. */
const IDLE_IN_TRANSACTION_TIMEOUT = "6s";

/** The live worker, with the app of the test. */
interface Served {
  readonly app: Horsies;
  readonly directory: string;
  readonly reader: LineReader;
  readonly drain: () => void;
}

/** What became of a case, in the words of the list. `linesAfterTheEnd`: how many lines the first body wrote after the
 * recorded end of the work on its seat, a task attempt or a wake-up. */
interface Seen {
  readonly end: string;
  readonly next: string;
  readonly child: string;
  readonly linesAfterTheEnd: number;
  readonly besideEachOther: readonly BodiesBesideEachOther[];
}

/** The result of a case with the facts for a failure text. */
type CaseResult = { readonly kind: "SEEN"; readonly seen: Seen; readonly facts: string } | { readonly kind: "NO_RESULT"; readonly cause: string };

/** The results of one worker. `workerEnd`: how its process ended after the drain. */
interface Report {
  readonly results: ReadonlyMap<string, CaseResult>;
  readonly lines: readonly BodyLine[];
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

/** Waits until `isReached` holds for the first body of a case, and gives that body. */
async function firstBody({ reader }: Served, caseId: string, isReached: (body: BodyLife) => boolean): Promise<BodyLife> {
  const deadline = Date.now() + BODY_WAIT_MS;

  for (;;) {
    const [body] = bodiesOf(reader.lines().filter((line) => line.caseId === caseId));

    if (body !== undefined && isReached(body)) {
      return body;
    }

    assert.ok(Date.now() < deadline, body === undefined ? `no body of ${caseId} started` : `the first body did not end: ${textOfBody(body)}`);
    await sleep(LOOK_EVERY_MS);
  }
}

/** Whether a body and the work that it left are over. A host that stops work gives it no last line. */
function isOver(body: BodyLife): boolean {
  return body.lastLine === "ENDS" || !processLives(body.processId) || Date.now() - body.lastLineAt > QUIET_MS;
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
    .sort((one, other) => one.generation - other.generation);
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

/** What became of the child process of the body `first`: it stays when it lives, or when another body started in it later.
 * The drain ends each child process, so there it stays when it lived until the end of the body. */
function childOf({ stop }: BodyEndCase, first: BodyLife, lines: readonly BodyLine[]): string {
  if (stop === "WORKER_DRAIN") {
    return first.lastLine === "ENDS" ? "STAYS" : "REPLACED";
  }

  const usedAgain = bodiesOf(lines).some((body) => body.processId === first.processId && body.startedAt >= first.lastLineAt && textOfBody(body) !== textOfBody(first));

  return usedAgain || processLives(first.processId) ? "STAYS" : "REPLACED";
}

// ---------------------------------------------------------------------------------------------------------------------
// The report
// ---------------------------------------------------------------------------------------------------------------------

async function resultOf(served: Served, bodyCase: BodyEndCase): Promise<CaseResult> {
  const { app, directory, reader } = served;
  const program = programOf(bodyCase);

  assert.ok(program !== "NO_PROGRAM", `the case ${bodyCase.id} has no program`);

  const started = await startRun(app, program, { directory, run: bodyCase.id });

  await firstBody(served, bodyCase.id, () => true);
  await stopFromOutside(served, bodyCase, started);

  const runEnd = await runEndOf(app, started);

  await firstBody(served, bodyCase.id, isOver);
  await sleep(CHILD_GOES_AWAY_MS);

  const lines = reader.lines();
  const linesOfTheCase = lines.filter((line) => line.caseId === bodyCase.id);
  const bodies = bodiesOf(linesOfTheCase);
  const first = await firstBody(served, bodyCase.id, () => true);
  const record = await recordOf(app, bodyCase, started, runEnd);
  const afterTheEnd = linesOfTheCase.filter((line) => line.number === 1 && line.at > record.firstEndedAt.getTime());

  return {
    kind: "SEEN",
    seen: {
      end: record.codes[0] ?? "NO_END",
      next: nextOf(bodyCase, record.codes, bodies.length, runEnd),
      child: childOf(bodyCase, first, lines),
      // The cancel of an operator ends the run at once, whatever its body does.
      linesAfterTheEnd: bodyCase.stop === "OPERATOR_CANCEL" ? 0 : afterTheEnd.length,
      besideEachOther: bodiesBesideEachOther(linesOfTheCase),
    },
    facts: [`run: ${runEnd}`, `ends: ${record.codes.join(", ")}`, `first end: ${String(record.firstEndedAt.getTime())}`, ...bodies.map((body) => textOfBody(body))].join("\n"),
  };
}

async function settledResultOf(served: Served, bodyCase: BodyEndCase): Promise<readonly [string, CaseResult]> {
  try {
    return [bodyCase.id, await resultOf(served, bodyCase)];
  } catch (thrown) {
    return [bodyCase.id, { kind: "NO_RESULT", cause: String(thrown) }];
  }
}

/** Sends the short runs until `isDone`. */
async function sendShortRuns({ app, directory }: Served, isDone: () => boolean): Promise<void> {
  for (let count = 1; !isDone(); count += 1) {
    await Promise.all(SHORT_RUNS.map((task) => app.send(task, { directory, run: `${task.name} ${String(count)}` })));
    await sleep(SHORT_RUN_EVERY_MS);
  }
}

/** The results of every case. A body that ends its process needs a child process that ran nothing before: it starts first,
 * and the others follow when it runs. The drain of the worker is the last one. */
async function resultsOf(served: Served): Promise<ReadonlyMap<string, CaseResult>> {
  const [first, together, last] = [
    CASES.filter(({ does }) => does === "ENDS_ITS_PROCESS"),
    CASES.filter(({ does, stop }) => does !== "ENDS_ITS_PROCESS" && stop !== "WORKER_DRAIN"),
    CASES.filter(({ stop }) => stop === "WORKER_DRAIN"),
  ];

  const results = first.map((bodyCase) => settledResultOf(served, bodyCase));

  await Promise.allSettled(first.map((bodyCase) => firstBody(served, bodyCase.id, () => true)));

  let isDone = false;
  const shortRuns = sendShortRuns(served, () => isDone);

  results.push(...together.map((bodyCase) => settledResultOf(served, bodyCase)));

  const settled = await Promise.all(results);

  isDone = true;
  await shortRuns;

  for (const bodyCase of last) {
    settled.push(await settledResultOf(served, bodyCase));
  }

  return new Map(settled);
}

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

async function reportOf(runtime: string, runtimePath: string): Promise<Report> {
  const directory = mkdtempSync(path.join(tmpdir(), "horsies-body-ends-"));

  try {
    return await withTempDatabase(`body_ends_${runtime}`, async (databaseUrl, databaseName) => {
      await setIdleTimeout(databaseUrl, databaseName);

      const worker = spawnWorker([WORKER_SCRIPT], databaseUrl, { HORSIES_BODY_END_CASES: JSON.stringify(CASES) }, runtimePath);
      const created = Horsies.create(definitionsOf(CASES), { database: { url: databaseUrl } });

      assert.ok(created.kind === "OK", JSON.stringify(created));

      const app = created.value;

      const drain = (): void => {
        worker.child.kill("SIGTERM");
      };

      try {
        await untilLive(app, worker.stderr);

        const reader = new LineReader(directory);
        const results = await resultsOf({ app, directory, reader, drain });

        return { results, lines: reader.lines(), workerEnd: await workerEndOf(worker), stderr: worker.stderr() };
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
    let report: Report;

    beforeAll(async () => {
      report = await reportOf(runtime, runtimePath);
    }, REPORT_TIMEOUT_MS);

    for (const bodyCase of CASES) {
      test(`${bodyCase.id} [${runtime}]`, () => {
        const result = report.results.get(bodyCase.id);

        assert.ok(result?.kind === "SEEN", JSON.stringify(result));

        // guarantee: X12
        assert.deepEqual(
          result.seen,
          { end: bodyCase.end, next: bodyCase.next, child: bodyCase.child, linesAfterTheEnd: 0, besideEachOther: [] },
          `${JSON.stringify(result.seen, undefined, 2)}\n${result.facts}\n${report.stderr.slice(-2_000)}`,
        );
      });
    }

    test(`no body starts beside another one, in its run or on its seat [${runtime}]`, () => {
      assert.deepEqual(bodiesBesideEachOther(report.lines), []);
    });

    test(`the worker ends its drain with the exit code 0 [${runtime}]`, () => {
      assert.equal(report.workerEnd, "EXIT CODE 0", report.stderr.slice(-2_000));
    });
  });
}
