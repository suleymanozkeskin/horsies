// Scenario LIM-03 (limits): Once keys on a task, a graph and a durable function: replay, conflict, the end inside and
// after the keep window, forever, concurrent callers and run_for_key.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Client } from "pg";

import * as H from "../../../perennial/src/index.ts";
import { taskRunIdToUuid, workflowRunIdToUuid } from "../../../perennial/src/engine/ids.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as helpersG from "./helpers_g.ts";
import type { Mode } from "./programs/common.ts";
import { effectKey, holdGate, program, type Charged, type OrderIn } from "./programs/checkout.ts";

const KEEP = H.Duration.seconds(12);

/** The keep window of the timed keys: above the time that a run of this program needs to end and be read, below the
 * bound that the scenario waits for the window to pass. */
const CONCURRENT_CALLERS = 10;
const FEED_WAIT = H.Duration.milliseconds(500);
const READER_LAG = H.Duration.minutes(10);
const STEP_BOUND = harness.STEP_BOUND;

/** The Python LIM-03 program and test use the shared async seat only. */
const MODES: readonly Mode[] = ["shared_async"];

type AnyRun = invariants.AnyTaskRunRef | invariants.AnyWorkflowRunRef;

interface Made {
  readonly kind: "MADE";
  readonly run: AnyRun;
  readonly already: boolean;
}

interface Conflict {
  readonly kind: "CONFLICT";
  readonly run: AnyRun;
}

type Answer = Made | Conflict;

interface Form {
  readonly name: string;
  readonly definition:
    | H.TaskDefinition<OrderIn, Charged, never>
    | H.GraphDefinition<OrderIn, Charged>
    | H.DurableFunctionDefinition<OrderIn, Charged, never>;
  readonly effect: string;
  readonly call: (value: OrderIn, key: H.Once) => Promise<Answer>;
  readonly taskRuns: (run: AnyRun) => Promise<H.TaskRunId[]>;
}

interface KeyedRunValue {
  readonly kind: string;
  readonly run: AnyRun;
  readonly end?: H.RunEndKind | undefined;
}

interface RunForKeyOutcome {
  readonly kind: string;
  readonly value?: KeyedRunValue | undefined;
}

interface StateRead {
  readonly kind: string;
  readonly value?: {
    readonly state: { readonly kind: string; readonly end?: H.RunEndKind | undefined };
    /** A task run state. */
    readonly sentAt?: H.Instant;
    /** A workflow run state. */
    readonly startedAt?: H.Instant;
  };
}

interface WaitRead {
  readonly kind: string;
}

async function readFeed(
  app: H.Perennial,
  name: string,
  after: H.FeedPosition,
): Promise<H.EventAtPosition<H.FeedEvent>[]> {
  const items: H.EventAtPosition<H.FeedEvent>[] = [];
  let position = after;

  for (;;) {
    const window = await app.feed.acknowledgeAndRead(name, { acknowledgeTo: position, maxWait: FEED_WAIT });

    if (window.kind === "FEED_EMPTY") {
      return items;
    }

    // guarantee: S4
    assert.equal(window.kind, "FEED_WINDOW", JSON.stringify(window));

    if (window.kind !== "FEED_WINDOW") {
      throw new Error(`feed read of ${name} gave ${JSON.stringify(window)}`);
    }

    items.push(...window.events);
    position = window.lastPosition;
  }
}

async function waitRun(app: H.Perennial, run: AnyRun, maxWait: H.Duration): Promise<WaitRead> {
  const call = app.wait as unknown as (
    run: AnyRun,
    options: { readonly maxWait: H.Duration },
  ) => Promise<WaitRead>;

  return await call.call(app, run, { maxWait });
}

async function readState(app: H.Perennial, run: AnyRun): Promise<StateRead> {
  const call = app.state as unknown as (run: AnyRun) => Promise<StateRead>;

  return await call.call(app, run);
}

async function runForKey(
  app: H.Perennial,
  definition: Form["definition"],
  key: string,
): Promise<RunForKeyOutcome> {
  const call = app.runForKey as unknown as (definition: unknown, key: string) => Promise<RunForKeyOutcome>;

  return await call.call(app, definition, key);
}

function madeOf(outcome: unknown): Answer {
  const value = outcome as
    | {
        readonly kind?: string;
        readonly run?: AnyRun;
      }
    | undefined;

  if (value === undefined || typeof value.kind !== "string") {
    // guarantee: S5
    assert.fail(`a keyed call gave ${JSON.stringify(outcome)}`);
  }

  if ((value.kind === "SENT" || value.kind === "STARTED") && value.run !== undefined) {
    return { kind: "MADE", run: value.run, already: false };
  }

  if ((value.kind === "ALREADY_SENT" || value.kind === "ALREADY_STARTED") && value.run !== undefined) {
    return { kind: "MADE", run: value.run, already: true };
  }

  if (value.kind === "KEY_CONFLICT" && value.run !== undefined) {
    return { kind: "CONFLICT", run: value.run };
  }

  // guarantee: S6
  assert.fail(`a keyed call gave ${JSON.stringify(outcome)}`);
}

function made(answer: Answer): Made {
  // guarantee: R03p
  assert.equal(answer.kind, "MADE", JSON.stringify(answer));

  if (answer.kind !== "MADE") {
    throw new Error(JSON.stringify(answer));
  }

  return answer;
}

function assertSameRunRef(actual: AnyRun, expected: AnyRun, subject: string): void {
  // guarantee: R05p
  assert.ok(
    invariants.isSameId(actual.id, expected.id),
    `${subject}: run ${actual.id.toText()}, expected ${expected.id.toText()}`,
  );

  if ("form" in expected) {
    // guarantee: P8-9
    assert.ok("form" in actual, `${subject}: expected a workflow run, got a task run ${actual.id.toText()}`);
    // guarantee: S8
    assert.equal(actual.form, expected.form, subject);
    // guarantee: S20
    assert.equal(actual.workflowName, expected.workflowName, subject);
    // guarantee: S22
    assert.equal(actual.workflowVersion, expected.workflowVersion, subject);
  } else {
    // guarantee: H8
    assert.ok(!("form" in actual), `${subject}: expected a task run, got a workflow run ${actual.id.toText()}`);
    // guarantee: R04p
    assert.equal(actual.taskName, expected.taskName, subject);
  }
}

function assertKeyedEnded(found: RunForKeyOutcome, run: AnyRun, subject: string): void {
  // guarantee: R06p
  assert.equal(found.kind, "FOUND", `${subject}: ${JSON.stringify(found)}`);
  assert.notEqual(found.value, undefined, `${subject}: ${JSON.stringify(found)}`);
  const value = found.value;

  assert.ok(value !== undefined, subject);
  assert.equal(value.kind, "ENDED", `${subject}: ${JSON.stringify(found)}`);
  assert.equal(value.end, "COMPLETED", `${subject}: ${JSON.stringify(found)}`);
  assertSameRunRef(value.run, run, subject);
}

async function keepEnd(url: string, run: AnyRun): Promise<Date> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    const found = await client.query(
      "SELECT expires_at FROM perennial.perennial_idempotency_keys WHERE subject_id = $1",
      ["form" in run ? workflowRunIdToUuid(run.id as H.WorkflowRunId) : taskRunIdToUuid(run.id as H.TaskRunId)],
    );

    const at = found.rows[0]?.expires_at;

    assert.ok(at instanceof Date, `no keep end for ${run.id.toText()}: ${JSON.stringify(found.rows)}`);

    return at;
  } finally {
    await client.end();
  }
}

async function exercise(
  app: H.Perennial,
  url: string,
  form: Form,
): Promise<{ readonly keys: Set<string>; readonly runs: readonly (readonly [string, AnyRun])[] }> {
  // Run the key cases of one form; give the effect keys that its runs must have applied.
  const name = form.name;
  const timed = (suffix: string): H.Once => H.Once(`${name}-${suffix}`, { keep: KEEP });
  const order = (suffix: string, hold = false): OrderIn => ({ ref: `${name}-${suffix}`, hold });
  const runs: [string, AnyRun][] = [];

  // A key that was never used names no run.
  const unused = await runForKey(app, form.definition, `${name}-never-used`);

  // guarantee: R05p
  assert.equal(unused.kind, "NO_RUN_FOR_KEY", `${name}-never-used: ${JSON.stringify(unused)}`);

  // key_where replay and conflict: the same request gives the first run; another input names the first run.
  const first = made(await form.call(order("main", true), timed("main")));

  assert.equal(first.already, false, JSON.stringify(first));
  await harness.waitUntil(
    async () =>
      (await ledger.bodyStarts(url, form.effect)).some((start) => start.key.startsWith(`${name}-main:`))
        ? true
        : undefined,
    { bound: STEP_BOUND, what: `${name}: the first main run at its gate` },
  );
  // While the run is open, its key names it as open.
  const openKey = await runForKey(app, form.definition, `${name}-main`);

  // guarantee: R05p
  assert.equal(openKey.value?.kind, "OPEN", `${name}-main: ${JSON.stringify(openKey)}`);
  assert.ok(openKey.value !== undefined);
  assertSameRunRef(openKey.value.run, first.run, `${name}-main open`);
  const again = made(await form.call(order("main", true), timed("main")));

  assert.equal(again.already, true, JSON.stringify(again));
  assertSameRunRef(again.run, first.run, `${name}: the replay gives the first run`);
  const conflict = await form.call(order("other"), timed("main"));

  assert.equal(conflict.kind, "CONFLICT", JSON.stringify(conflict));
  assertSameRunRef(conflict.run, first.run, `${name}: the conflict names the first run`);
  await ledger.openGate(url, holdGate(`${name}-main`));
  runs.push(["main", first.run]);

  // key_where concurrent: ten callers of one key make one run.
  const concurrent = (
    await Promise.all(
      Array.from({ length: CONCURRENT_CALLERS }, () => form.call(order("conc"), timed("conc"))),
    )
  ).map(made);

  const uniqueRuns = concurrent.filter(
    (item, index) => concurrent.findIndex((other) => invariants.isSameId(other.run.id, item.run.id)) === index,
  );

  assert.equal(uniqueRuns.length, 1, JSON.stringify(concurrent.map((item) => item.run.id.toText())));
  assert.equal(
    concurrent.filter((item) => !item.already).length,
    1,
    JSON.stringify(concurrent.map((item) => ({ already: item.already, run: item.run.id.toText() }))),
  );
  const firstConcurrent = concurrent[0];

  assert.ok(firstConcurrent !== undefined, `${name}: no concurrent answer`);
  runs.push(["conc", firstConcurrent.run]);

  // key_where forever: after the end, the key still names the first run.
  const forever = made(await form.call(order("forever"), H.Once.forever(`${name}-forever`)));

  assert.equal(forever.already, false, JSON.stringify(forever));
  runs.push(["forever", forever.run]);
  assert.equal((await waitRun(app, forever.run, STEP_BOUND)).kind, "COMPLETED", `${name}: the forever run ends`);
  const after = made(await form.call(order("forever"), H.Once.forever(`${name}-forever`)));

  assert.equal(after.already, true, JSON.stringify(after));
  assertSameRunRef(after.run, forever.run, `${name}: the forever key after the end`);
  assertKeyedEnded(await runForKey(app, form.definition, `${name}-forever`), forever.run, `${name}-forever`);

  // key_where after_end: inside the keep window the key names the ended run; after it, a request makes a new run.
  assert.equal((await waitRun(app, first.run, STEP_BOUND)).kind, "COMPLETED", `${name}: the first run ends`);
  // The key holds for the whole keep window: a replay 2 s before its end gives the first run, and the first answer with a
  // new run comes at the end or later. The clock is read after that answer. The start time of the run does not show it:
  // that is the start of the transaction, which can be before the end, while the key is looked at later.
  // The replay is made 2 s before the keep end: a margin for the call itself, far under the 12 s window.
  const end = await keepEnd(url, first.run);
  const remaining = end.getTime() - 2_000 - (await helpersG.databaseTime(app)).toDate().getTime();

  if (remaining > 0) {
    await helpersG.passDatabaseTime(app, H.Duration.milliseconds(remaining), `${name}: inside the last 2 s of keep`);
  }

  const inside = made(await form.call(order("main", true), timed("main")));

  // guarantee: P8-9
  assert.equal(inside.already, true, JSON.stringify({ inside, end }));
  assertSameRunRef(inside.run, first.run, `${name}: inside the keep window`);
  assertKeyedEnded(await runForKey(app, form.definition, `${name}-main`), first.run, `${name}-main`);

  const newRun = async (): Promise<{ readonly second: Made; readonly answeredAt: H.Instant } | undefined> => {
    const second = made(await form.call(order("main", true), timed("main")));

    return second.already ? undefined : { second, answeredAt: await helpersG.databaseTime(app) };
  };

  const bound = H.Duration.milliseconds(harness.durationMs(KEEP) + harness.durationMs(STEP_BOUND));

  const { second, answeredAt } = await harness.waitUntil(newRun, {
    bound,
    what: `${name}: a new run after the keep window`,
  });

  assert.ok(!invariants.isSameId(second.run.id, first.run.id), JSON.stringify(second));

  // guarantee: P8-9
  assert.ok(answeredAt.toDate().getTime() >= end.getTime(), JSON.stringify({ answeredAt, end }));
  runs.push(["main", second.run]);
  const newest = await runForKey(app, form.definition, `${name}-main`);

  assert.equal(newest.kind, "FOUND", `${name}-main: ${JSON.stringify(newest)}`);
  assert.notEqual(newest.value, undefined, `${name}-main: ${JSON.stringify(newest)}`);

  if (newest.value !== undefined) {
    assertSameRunRef(newest.value.run, second.run, `${name}-main newest`);
  }

  for (const run of [firstConcurrent.run, second.run]) {
    assert.equal((await waitRun(app, run, STEP_BOUND)).kind, "COMPLETED", `${name}: a made run ends`);
  }

  const keys = new Set<string>();

  for (const [suffix, run] of runs) {
    const state = await readState(app, run);

    assert.equal(state.kind, "FOUND", `${name} ${suffix}: ${JSON.stringify(state)}`);
    const status = state.value?.state;

    assert.ok(
      status !== undefined && status.kind === "ENDED" && status.end === "COMPLETED",
      `${name} ${suffix}: ${JSON.stringify(state)}`,
    );

    for (const taskRun of await form.taskRuns(run)) {
      keys.add(effectKey(`${name}-${suffix}`, taskRun));
    }
  }

  return { keys, runs };
}

async function runKeyScenario(app: H.Perennial, url: string, mode: Mode): Promise<void> {
  const prog = program(mode);

  const callTask: Form["call"] = async (value, key) =>
    madeOf(await harness.whenRangeOpen(() => app.sendKeyed(prog.charge, value, { key })));

  const callGraph: Form["call"] = async (value, key) =>
    madeOf(await harness.whenRangeOpen(() => app.startKeyed(prog.fulfil, value, { key })));

  const callDurable: Form["call"] = async (value, key) =>
    madeOf(await harness.whenRangeOpen(() => app.startKeyed(prog.checkout, value, { key })));

  const taskRunsOfTask = async (run: AnyRun): Promise<H.TaskRunId[]> => {
    if ("form" in run) {
      throw new Error(`not a task run: ${run.id.toText()}`);
    }

    return [run.id];
  };

  const taskRunsOfGraph = async (run: AnyRun): Promise<H.TaskRunId[]> => {
    if (!("form" in run)) {
      throw new Error(`not a workflow run: ${run.id.toText()}`);
    }

    const madeRun = await invariants.stepRunId(app, run, "pay", prog.fulfilNode);

    assert.notEqual(madeRun, undefined, `${run.id.toText()}: the pay node made no run`);

    return [madeRun as H.TaskRunId];
  };

  const taskRunsOfDurable = async (run: AnyRun): Promise<H.TaskRunId[]> => {
    if (!("form" in run)) {
      throw new Error(`not a workflow run: ${run.id.toText()}`);
    }

    const madeRun = await invariants.stepRunId(app, run, 1, prog.checkoutStep);

    assert.notEqual(madeRun, undefined, `${run.id.toText()}: step 1 made no run`);

    return [madeRun as H.TaskRunId];
  };

  const forms: readonly Form[] = [
    { name: "task", definition: prog.charge, effect: "charge", call: callTask, taskRuns: taskRunsOfTask },
    { name: "graph", definition: prog.fulfil, effect: "fulfil", call: callGraph, taskRuns: taskRunsOfGraph },
    { name: "durable", definition: prog.checkout, effect: "checkout", call: callDurable, taskRuns: taskRunsOfDurable },
  ];

  const expected: Record<string, Set<string>> = {};
  const freshReads: [invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef, unknown][] = [];
  const registered = await app.feed.register("lim03", { start: "NOW", maxLag: READER_LAG });

  assert.equal(registered.kind, "READER_REGISTERED", JSON.stringify(registered));

  if (registered.kind !== "READER_REGISTERED") {
    throw new Error(`feed register gave ${JSON.stringify(registered)}`);
  }

  const feedStart = registered.position;
  const madeByForm = new Map<string, readonly (readonly [string, AnyRun])[]>();

  for (const form of forms) {
    const { keys, runs } = await exercise(app, url, form);

    madeByForm.set(form.name, runs);
    expected[form.effect] = keys;

    for (const [suffix, run] of runs) {
      const outcome = { kind: "COMPLETED", value: { ref: `${form.name}-${suffix}` } };

      freshReads.push([run, outcome]);

      if (form.name === "graph" || form.name === "durable") {
        if (!("form" in run)) {
          throw new Error(`not a workflow run: ${run.id.toText()}`);
        }

        await invariants.checkWorkflowEnd(app, run, "COMPLETED", outcome);
        const events = await invariants.history(app, run);

        assert.equal(
          invariants.eventsOf(events, "WORKFLOW_RUN_STARTED_EVENT").length,
          1,
          `${form.name} ${run.id.toText()}: ${JSON.stringify(events)}`,
        );
      }
    }

    if (form.name === "graph" || form.name === "durable") {
      const listed = await invariants.everyWorkflowRun(app, form.definition as invariants.AnyWorkflowDefinition);

      assert.equal(listed.kind, "FOUND", JSON.stringify(listed));

      if (listed.kind === "FOUND") {
        invariants.assertSameIds(
          listed.value.items.map((item) => item.runId),
          runs.map(([, run]) => run.id),
          `${form.name} listed workflow runs`,
        );
      }
    }
  }

  // One TaskRunSent event per task run made; no replay, conflict or concurrent repeat wrote another.
  const feedItems = await readFeed(app, "lim03", feedStart);

  const taskSent = feedItems
    .map((item) => item.event)
    .filter(
      (event): event is H.TaskRunSentEvent =>
        event.kind === "TASK_RUN_SENT_EVENT" && event.taskName === prog.charge.name,
    );

  const expectedTaskRuns = (madeByForm.get("task") ?? []).map(([, run]) => run.id);

  assert.equal(taskSent.length, expectedTaskRuns.length, `TaskRunSent events: ${JSON.stringify(taskSent)}`);
  assert.ok(
    invariants.sameIdSet(taskSent.map((event) => event.runId), expectedTaskRuns),
    JSON.stringify({ taskSent, expectedTaskRuns: expectedTaskRuns.map((id) => id.toText()) }),
  );

  // Every run that was made applied one effect of its own; a replayed or conflicting call made none.
  for (const [effect, keys] of Object.entries(expected)) {
    assert.equal(keys.size, 4, `${effect}: ${JSON.stringify([...keys].sort())}`);
  }

  await invariants.checkEffectsOnce(url, expected);
  await helpers.checkFreshAppReads(prog.definitions, url, freshReads);
  await invariants.checkNoStuckRun(app);
}

describe("LIM-03 Once keys replay conflict expire and name the newest run on a task a graph and a durable function", () => {
  for (const mode of MODES) {
    test(`lim_03_once_keys_replay_conflict_expire_and_name_the_newest_run_on_a_task_a_graph_and_a_durable [${mode}]`, async () => {
      await harness.withScenario("lim03_checkout", async ({ url, workers }) => {
        const prog = program(mode);
        const worker = workers.start(`checkout:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);
          await runKeyScenario(app, url, mode);
        });
      });
    }, 180_000);
  }
});
