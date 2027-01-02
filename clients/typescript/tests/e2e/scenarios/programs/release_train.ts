// Scenario CMP-08: release train.
//
// Graph `release_train` runs, in one graph:
// - three child graphs: `build_a` (completes at once), `build_b` (waits for a signal) and `build_c` (starts after `build_a`;
//   its task stands at the gate `train` and then fails, so its end join cannot hold);
// - the node `first_build`, a task that waits for any of the three builds (`AnyOf`): it starts when `build_a` completes,
//   while `build_b` and `build_c` are open, and reports how each build ended;
// - three child durable functions: `test_x` (its step stands at the gate `train`, then completes), `test_y` (completes)
//   and `test_z` (returns a declared error), and the node `quorum` that waits for two of them (`QuorumOf`);
// - a skip chain: the task `lint` fails; the child graph `docs` waits for `lint` and is skipped; the task `publish_docs`
//   waits for `docs` and is skipped; the child durable `announce_docs` waits for `publish_docs` and is skipped;
//   the node `audit` waits for the end of `lint` and of `docs` and reports them;
// - a nested child graph `deep` whose own child graph fails (EndJoinNotMet at depth 2).
// The end is the output of `quorum`; the run completes when `quorum`, `audit` and `first_build` complete.

import {
  AllOf,
  AnyOf,
  Duration,
  QuorumOf,
  Retry,
  defineDurableFunction,
  defineError,
  defineGraph,
  defineSignal,
  defineTask,
  err,
  h,
  implement,
  ok,
  outcomesOf,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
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

export const TRAIN_GATE = "train";

/** The gate that the failing task of `build_c` and the step of `test_x` stand at. */
export const HOLD_WINDOW = Duration.minutes(5);
export const SEATS_PER_SHARED_PROCESS = 8;
export const ISOLATED_PROCESSES = 4;
export const TRAIN_ID = "t1";
export const NOTED_BUILDS = ["a"] as const;

/** The builds that `first_build` reads: the one that completed. Reading a member that has not ended needs `NodeNotEnded`
 * (see the probe `any_probe`). */
export const TESTS = ["x", "y", "z"] as const;
export const PROBE_MEMBERS = ["fast", "held"] as const;

export const BuildBroken = defineError("BUILD_BROKEN", h.object({ name: h.string() }));
export const SuiteFailed = defineError("TEST_FAILED", h.object({ name: h.string() }));
export const LintFailed = defineError("LINT_FAILED", h.object({ trainId: h.string() }));

export interface Train {
  readonly trainId: string;
}

export interface BuildIn {
  readonly name: string;
}

export interface Built {
  readonly name: string;
}

export interface TestIn {
  readonly name: string;
}

export interface Tested {
  readonly name: string;
}

export interface Note {
  /** How each build had ended when `first_build` started: (build, end text). */
  readonly trainId: string;
  readonly ends: readonly (readonly string[])[];
}

export interface QuorumValue {
  /** The tests that had completed and the tests that had failed when `quorum` started, in the order x, y, z. */
  readonly trainId: string;
  readonly ends: readonly (readonly string[])[];
}

export interface LintIn {
  readonly trainId: string;
}

export interface Linted {
  readonly trainId: string;
}

export interface DocsIn {
  readonly trainId: string;
}

export interface Audit {
  readonly trainId: string;
  readonly lint: string;
  readonly docs: string;
}

export const Go = defineSignal({
  name: "cmp08_go",
  payload: h.object({ build: h.string() }),
  bufferLimit: 1,
});

/** The end text of one node outcome: its kind and exact code. A member that has not ended reads as `NOT_ENDED`. */
export function describe(outcome: unknown): string {
  const value = outcome as {
    readonly kind?: string;
    readonly node?: string;
    readonly name?: string;
    readonly trainId?: string;
    readonly code?: string;
    readonly reason?: { readonly kind?: string; readonly code?: string };
  };

  if (value.kind === "NODE_NOT_ENDED") {
    return "NOT_ENDED";
  }

  if (value.kind === "COMPLETED") {
    return "COMPLETED";
  }

  if (value.kind === "BUILD_BROKEN") {
    return "DECLARED BUILD_BROKEN";
  }

  if (value.kind === "TEST_FAILED") {
    return "DECLARED TEST_FAILED";
  }

  if (value.kind === "LINT_FAILED") {
    return "DECLARED LINT_FAILED";
  }

  if (value.kind === "NOT_COMPLETED") {
    const reason = value.reason;

    if (reason?.kind === "END_JOIN_NOT_MET") {
      return "FAILED EndJoinNotMet";
    }

    if (reason?.kind === "NODE_SKIPPED") {
      return "SKIPPED";
    }

    if (reason?.kind === "BUILT_IN_FAILURE") {
      return `FAILED ${String(reason.code)}`;
    }

    if (reason?.kind === "CANCELLED") {
      return `CANCELLED ${String(reason.code)}`;
    }

    if (reason?.kind === "DEADLINE_PASSED") {
      return `DEADLINE_PASSED ${String(reason.code)}`;
    }
  }

  return `OTHER ${JSON.stringify(outcome)}`;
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

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly releaseTrain: GraphDefinition<Train, QuorumValue>;
  readonly buildOk: GraphDefinition<BuildIn, Built>;
  readonly buildHold: GraphDefinition<BuildIn, Built>;
  readonly buildFail: GraphDefinition<BuildIn, Built>;
  readonly runTest: DurableFunctionDefinition<TestIn, Tested, ReturnType<typeof SuiteFailed>>;
  readonly docsGraph: GraphDefinition<DocsIn, Built>;
  readonly announceDocs: DurableFunctionDefinition<DocsIn, Built, never>;
  readonly deepGraph: GraphDefinition<BuildIn, Built>;
  readonly innerGraph: GraphDefinition<BuildIn, Built>;
  readonly buildTask: TaskDefinition<BuildIn, Built, never>;
  readonly breakTask: TaskDefinition<BuildIn, Built, ReturnType<typeof BuildBroken>>;
  readonly innerBreakTask: TaskDefinition<BuildIn, Built, ReturnType<typeof BuildBroken>>;
  readonly noteTask: TaskDefinition<any, Note, never>;
  readonly testOkStep: TaskDefinition<TestIn, Tested, never>;
  readonly testGatedStep: TaskDefinition<TestIn, Tested, never>;
  readonly quorumTask: TaskDefinition<any, QuorumValue, never>;
  readonly lintTask: TaskDefinition<LintIn, Linted, ReturnType<typeof LintFailed>>;
  readonly publishTask: TaskDefinition<DocsIn, Built, never>;
  readonly auditTask: TaskDefinition<any, Audit, never>;
  readonly anyProbe: GraphDefinition<Train, Note>;
  readonly probeNoteTask: TaskDefinition<any, Note, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);

  const lossRetry = Retry.fixed({
    maxAttempts: 3,
    delay: RETRY_DELAY,
    on: [...LOSS_CODES],
  });

  const buildTask = defineTask({
    name: "cmp08_build",
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const breakTask = defineTask({
    name: "cmp08_break",
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    errors: [BuildBroken],
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: lossRetry,
    retention: RETENTION,
  });

  const innerBreakTask = defineTask({
    name: "cmp08_inner_break",
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    errors: [BuildBroken],
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const testOkStep = defineTask({
    name: "cmp08_test_ok",
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const testGatedStep = defineTask({
    name: "cmp08_test_gated",
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: lossRetry,
    retention: RETENTION,
  });

  const lintTask = defineTask({
    name: "cmp08_lint",
    input: h.object({ trainId: h.string() }),
    output: h.object({ trainId: h.string() }),
    errors: [LintFailed],
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const publishTask = defineTask({
    name: "cmp08_publish_docs",
    input: h.object({ trainId: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const docsTask = defineTask({
    name: "cmp08_docs_task",
    input: h.object({ trainId: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const announceTask = defineTask({
    name: "cmp08_announce",
    input: h.object({ trainId: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const buildOk = defineGraph({
    name: "cmp08_build_ok",
    version: 1,
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const buildHold = defineGraph({
    name: "cmp08_build_hold",
    version: 1,
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Go],
  });

  const buildFail = defineGraph({
    name: "cmp08_build_fail",
    version: 1,
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const innerGraph = defineGraph({
    name: "cmp08_inner_graph",
    version: 1,
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const deepGraph = defineGraph({
    name: "cmp08_deep_graph",
    version: 1,
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const docsGraph = defineGraph({
    name: "cmp08_docs_graph",
    version: 1,
    input: h.object({ trainId: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const runTest = defineDurableFunction({
    name: "cmp08_run_test",
    version: 1,
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    errors: [SuiteFailed],
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const announceDocs = defineDurableFunction({
    name: "cmp08_announce_docs",
    version: 1,
    input: h.object({ trainId: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const noteTask = defineTask({
    name: "cmp08_note",
    input: h.object({
      trainId: h.string(),
      outcomes: h.array(h.nodeOutcome(buildOk)),
    }),
    output: h.object({
      trainId: h.string(),
      ends: h.array(h.array(h.string())),
    }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const quorumTask = defineTask({
    name: "cmp08_quorum",
    input: h.object({
      trainId: h.string(),
      outcomes: h.array(h.nodeOutcome(runTest)),
    }),
    output: h.object({
      trainId: h.string(),
      ends: h.array(h.array(h.string())),
    }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const auditTask = defineTask({
    name: "cmp08_audit",
    input: h.object({
      trainId: h.string(),
      lint: h.nodeOutcome(lintTask),
      docs: h.nodeOutcome(docsGraph),
    }),
    output: h.object({ trainId: h.string(), lint: h.string(), docs: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const probeNoteTask = defineTask({
    name: "cmp08_probe_note",
    input: h.object({
      trainId: h.string(),
      outcomes: h.array(h.nodeOutcome(buildOk)),
    }),
    output: h.object({
      trainId: h.string(),
      ends: h.array(h.array(h.string())),
    }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const anyProbe = defineGraph({
    name: "cmp08_any_probe",
    version: 1,
    input: h.object({ trainId: h.string() }),
    output: h.object({
      trainId: h.string(),
      ends: h.array(h.array(h.string())),
    }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const releaseTrain = defineGraph({
    name: "cmp08_release_train",
    version: 1,
    input: h.object({ trainId: h.string() }),
    output: h.object({
      trainId: h.string(),
      ends: h.array(h.array(h.string())),
    }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const buildBody = implement(
    buildTask,
    effectBody<BuildIn, Built>("build", (value) => value.name, (value) => ({ name: value.name })),
  );

  const breakBody = implement(breakTask, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("break", value.name, facts);
    const closed = await ledger.waitGate(TRAIN_GATE);

    if (closed !== undefined) {
      throw new Error(`break ${value.name}: the gate ${closed.gate} was never opened`);
    }

    return err(BuildBroken({ name: value.name }));
  });

  const innerBreakBody = implement(innerBreakTask, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("inner_break", value.name, facts);

    return err(BuildBroken({ name: value.name }));
  });

  const noteBody = implement(
    noteTask,
    effectBody<any, Note>(
      "note",
      (value) => value.trainId,
      (value) => {
        if (value.outcomes.length !== NOTED_BUILDS.length) {
          throw new Error(`note: ${String(value.outcomes.length)} outcomes, expected ${String(NOTED_BUILDS.length)}`);
        }

        return {
          trainId: value.trainId,
          ends: NOTED_BUILDS.map((name, index) => [name, describe(value.outcomes[index])] as const),
        };
      },
    ),
  );

  const probeNoteBody = implement(
    probeNoteTask,
    effectBody<any, Note>(
      "probe_note",
      (value) => value.trainId,
      (value) => {
        if (value.outcomes.length !== PROBE_MEMBERS.length) {
          throw new Error(`probe_note: ${String(value.outcomes.length)} outcomes, expected ${String(PROBE_MEMBERS.length)}`);
        }

        return {
          trainId: value.trainId,
          ends: PROBE_MEMBERS.map((name, index) => [name, describe(value.outcomes[index])] as const),
        };
      },
    ),
  );

  const testOkBody = implement(
    testOkStep,
    effectBody<TestIn, Tested>("test", (value) => value.name, (value) => ({ name: value.name })),
  );

  const testGatedBody = implement(testGatedStep, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("test", value.name, facts);
    const closed = await ledger.waitGate(TRAIN_GATE);

    if (closed !== undefined) {
      throw new Error(`test ${value.name}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("test", value.name, facts);

    return ok({ name: value.name });
  });

  const quorumBody = implement(
    quorumTask,
    effectBody<any, QuorumValue>(
      "quorum",
      (value) => value.trainId,
      (value) => {
        if (value.outcomes.length !== TESTS.length) {
          throw new Error(`quorum: ${String(value.outcomes.length)} outcomes, expected ${String(TESTS.length)}`);
        }

        return {
          trainId: value.trainId,
          ends: TESTS.map((name, index) => [name, describe(value.outcomes[index])] as const),
        };
      },
    ),
  );

  const lintBody = implement(lintTask, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("lint_attempts", value.trainId, facts);
    await ledger.applyEffect("lint_attempts", value.trainId, facts);

    return err(LintFailed({ trainId: value.trainId }));
  });

  const publishBody = implement(
    publishTask,
    effectBody<DocsIn, Built>("publish_docs", (value) => value.trainId, () => ({ name: "docs" })),
  );

  const docsBody = implement(
    docsTask,
    effectBody<DocsIn, Built>("docs", (value) => value.trainId, () => ({ name: "docs" })),
  );

  const announceBody = implement(
    announceTask,
    effectBody<DocsIn, Built>("announce", (value) => value.trainId, () => ({ name: "announce" })),
  );

  const auditBody = implement(
    auditTask,
    effectBody<any, Audit>(
      "audit",
      (value) => value.trainId,
      (value) => ({ trainId: value.trainId, lint: describe(value.lint), docs: describe(value.docs) }),
    ),
  );

  const buildOkBody = implement(buildOk, {
    checkInputs: [{ name: "check" }],
    build(g, value) {
      const work = g.task("work", buildTask, value);

      return g.end({ output: work, completesWhen: AllOf([work]) });
    },
  });

  const buildHoldBody = implement(buildHold, {
    checkInputs: [{ name: "check" }],
    build(g, value) {
      const hold = g.signalWait("hold", Go, { until: HOLD_WINDOW });
      const work = g.task("work", buildTask, value, { waitsFor: AllOf([hold]) });

      return g.end({ output: work, completesWhen: AllOf([work]) });
    },
  });

  const buildFailBody = implement(buildFail, {
    checkInputs: [{ name: "check" }],
    build(g, value) {
      const broken = g.task("broken", breakTask, value);
      const seal = g.task("seal", buildTask, value, { waitsFor: AllOf([broken]) });

      return g.end({ output: seal, completesWhen: AllOf([seal]) });
    },
  });

  const innerGraphBody = implement(innerGraph, {
    checkInputs: [{ name: "check" }],
    build(g, value) {
      const broken = g.task("broken", innerBreakTask, value);
      const seal = g.task("seal", buildTask, value, { waitsFor: AllOf([broken]) });

      return g.end({ output: seal, completesWhen: AllOf([seal]) });
    },
  });

  const deepGraphBody = implement(deepGraph, {
    checkInputs: [{ name: "check" }],
    build(g, value) {
      const inner = g.child("inner", innerGraph, { name: `${value.name}-inner` });

      return g.end({ output: inner, completesWhen: AllOf([inner]) });
    },
  });

  const docsGraphBody = implement(docsGraph, {
    checkInputs: [{ trainId: "check" }],
    build(g, value) {
      const work = g.task("work", docsTask, value);

      return g.end({ output: work, completesWhen: AllOf([work]) });
    },
  });

  const runTestBody = implement(runTest, async (ctx, value) => {
    switch (value.name) {
      case "x": {
        const done = await ctx.runStep(testGatedStep, value);

        if (done.kind === "COMPLETED") {
          return ok(done.value);
        }

        if (done.kind === "NOT_COMPLETED") {
          return done;
        }

        throw new Error(`run_test x: step ended ${JSON.stringify(done)}`);
      }

      case "y": {
        const done = await ctx.runStep(testOkStep, value);

        if (done.kind === "COMPLETED") {
          return ok(done.value);
        }

        if (done.kind === "NOT_COMPLETED") {
          return done;
        }

        throw new Error(`run_test y: step ended ${JSON.stringify(done)}`);
      }

      default:
        return err(SuiteFailed({ name: value.name }));
    }
  });

  const announceDocsBody = implement(announceDocs, async (ctx, value) => {
    const done = await ctx.runStep(announceTask, value);

    if (done.kind === "COMPLETED") {
      return ok(done.value);
    }

    if (done.kind === "NOT_COMPLETED") {
      return done;
    }

    throw new Error(`announce_docs: step ended ${JSON.stringify(done)}`);
  });

  const anyProbeBody = implement(anyProbe, {
    checkInputs: [{ trainId: "check" }],
    build(g, value) {
      const fast = g.child("fast", buildOk, { name: "fast" });
      const held = g.child("held", buildHold, { name: "held" });

      const first = g.task(
        "first",
        probeNoteTask,
        { trainId: value.trainId, outcomes: outcomesOf([fast, held]) },
        { waitsFor: AnyOf([fast, held]) },
      );

      return g.end({ output: first, completesWhen: AllOf([first, held.ended()]) });
    },
  });

  const releaseTrainBody = implement(releaseTrain, {
    checkInputs: [{ trainId: "check" }],
    build(g, value) {
      const buildA = g.child("build_a", buildOk, { name: "a" });
      const buildB = g.child("build_b", buildHold, { name: "b" });
      const buildC = g.child("build_c", buildFail, { name: "c" }, { waitsFor: AllOf([buildA]) });

      const firstBuild = g.task(
        "first_build",
        noteTask,
        { trainId: value.trainId, outcomes: outcomesOf([buildA]) },
        { waitsFor: AnyOf([buildA, buildB, buildC]) },
      );

      const testX = g.child("test_x", runTest, { name: "x" });
      const testY = g.child("test_y", runTest, { name: "y" });
      const testZ = g.child("test_z", runTest, { name: "z" });

      const quorum = g.task(
        "quorum",
        quorumTask,
        { trainId: value.trainId, outcomes: outcomesOf([testX, testY, testZ]) },
        { waitsFor: QuorumOf(2, [testX, testY, testZ]) },
      );

      const lint = g.task("lint", lintTask, { trainId: value.trainId });
      const docs = g.child("docs", docsGraph, { trainId: value.trainId }, { waitsFor: AllOf([lint]) });

      const publishDocs = g.task(
        "publish_docs",
        publishTask,
        { trainId: value.trainId },
        { waitsFor: AllOf([docs]) },
      );

      const announce = g.child(
        "announce_docs",
        announceDocs,
        { trainId: value.trainId },
        { waitsFor: AllOf([publishDocs]) },
      );

      const audit = g.task(
        "audit",
        auditTask,
        { trainId: value.trainId, lint: lint.outcome(), docs: docs.outcome() },
        { waitsFor: AllOf([lint.ended(), docs.ended()]) },
      );

      const deep = g.child("deep", deepGraph, { name: "deep" });

      return g.end({
        output: quorum,
        completesWhen: AllOf([quorum, audit, firstBuild, announce.ended(), deep.ended()]),
      });
    },
  });

  const definitions = scenarioDefinitions({
    tasks: [
      buildBody,
      breakBody,
      innerBreakBody,
      noteBody,
      probeNoteBody,
      testOkBody,
      testGatedBody,
      quorumBody,
      lintBody,
      publishBody,
      docsBody,
      announceBody,
      auditBody,
    ],
    workflows: [
      releaseTrainBody,
      anyProbeBody,
      buildOkBody,
      buildHoldBody,
      buildFailBody,
      innerGraphBody,
      deepGraphBody,
      docsGraphBody,
      runTestBody,
      announceDocsBody,
    ],
  });

  const result: Program = {
    mode,
    definitions,
    releaseTrain,
    buildOk,
    buildHold,
    buildFail,
    runTest,
    docsGraph,
    announceDocs,
    deepGraph,
    innerGraph,
    buildTask,
    breakTask,
    innerBreakTask,
    noteTask,
    testOkStep,
    testGatedStep,
    quorumTask,
    lintTask,
    publishTask,
    auditTask,
    anyProbe,
    probeNoteTask,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `cmp08-${mode}`;
}
