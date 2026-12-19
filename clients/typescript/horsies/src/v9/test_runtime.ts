// Deterministic in-process test runtime backed by a real PostgreSQL test database.

import { checkSubject, invalidConfig, invalidConfigOfFractionalDuration } from "../api/invalid_config.ts";
import { DEFAULT_WAKE_UP_CRASH_LIMIT } from "../_catalog/defaults.ts";
import {
  decodeTestClockAdvanceAnswer,
  decodeTestClockNowAnswer,
  decodeTestLoseWorkerAnswer,
  decodeTestRunUntilIdleAnswer,
  decodeTestStepAnswer,
  encodeTestClockAdvance,
  encodeTestClockNow,
  encodeTestLoseWorker,
  encodeTestRunUntilIdle,
  encodeTestStep,
} from "../_catalog/wire_test_runtime.ts";
import { createHorsiesApp, createHostCallbacks, firstScheduleProblems, encodeTaskResultToNativeAnswer, storedInputUnreadableAnswer } from "./app.ts";
import { createAttempt } from "./attempt.ts";
import { getAddon, unwrapAsync, unwrapSync, wrapNativeCallback } from "./bridge.ts";
import type {
  NativeCheckProblem,
  NativeCoreTestRuntime,
  NativeDbStepInvocation,
  NativeTaskAnswer,
  NativeTaskInvocation,
} from "./bridge.ts";
import { createDatabaseStepCallerTransaction } from "./caller_tx.ts";
import type {
  DatabaseStepTaskDefinitionInternal,
  TaskDefinitionInternal,
} from "./definitions.ts";
import { makeWorkflowRunIdFromWire } from "./ids.ts";
import type { ReplayTestOutcome } from "./types.ts";
import { makeErr, makeOutcome, OutcomeLedger } from "../api/outcomes.ts";
import { failedOutcome } from "./subsurfaces.ts";
import { HorsiesDefect, ok, refusalFromWireMeta } from "./results.ts";
import type { WireRefusal } from "./results.ts";
import { decodeSchemaBytes } from "./schema.ts";
import { parseWithAcorn } from "../check/acorn_parser.ts";
import { serializeDefinitions } from "./serialize.ts";
import { thrownEndText } from "./body_end.ts";
import { LOOP_MARKS_OFF } from "./loop_marks.ts";
import { DurationNotWholeMicroseconds, durationToMicros, encodingDurations, wholeMicrosOrRefusal } from "./units.ts";
import { microsToDate } from "./wire_convert.ts";
import type {
  Attempt,
  CallerTransaction,
  CallName,
  CheckProblemCode,
  ConfigProblem,
  CrashPoint,
  DatabaseStepTaskDefinition,
  Definitions,
  Duration,
  InvalidConfig,
  Err,
  Ok,
  ReplayCouldNotTestGroup,
  ReplayCouldNotTestReason,
  ReplayQuarantineGroup,
  ReplayReport,
  StepLimitReached,
  TaskDefinition,
  TaskResult,
  TestClock,
  TestClockAdvanceFaults,
  TestClockNowFaults,
  TestCreateFaults,
  TestRunFaults,
  TestRunUntilIdleFaults,
  TestRuntime as TestRuntimeType,
  TestRuntimeApi,
} from "./types.ts";

/** The `Err` of a test runtime call that the core refused. A wire fact that no reason of this call has is a defect. */
function errOfRefusal<F>(refusal: WireRefusal, subject: string): Err<F> {
  if (refusal.kind === "DEFECT" || refusal.kind === "KEY_CONFLICT" || refusal.kind === "SCHEDULE_NAME_TAKEN") {
    throw new HorsiesDefect(subject, `the core refused the call with ${refusal.kind}: ${refusal.detail}`);
  }

  // SAFETY: the profile of this call in the core catalog allows only the reasons of `F`.
  return makeErr(refusal as unknown as F, undefined, subject);
}

function invalidConfigOf(problems: readonly [ConfigProblem, ...ConfigProblem[]]): InvalidConfig {
  return {
    kind: "INVALID_CONFIG",
    code: "INVALID_CONFIG",
    retry: "AFTER_CALL_CHANGE",
    subject: { call: "TEST_RUNTIME" },
    detail: `${problems.length} problem(s) in the configuration or the definitions`,
    problems,
  };
}

function convertProblems(
  raw: ReadonlyArray<NativeCheckProblem> | null | undefined,
): readonly [ConfigProblem, ...ConfigProblem[]] {
  const list: ConfigProblem[] = (raw ?? []).map((p) => ({
    severity: p.severity === "FINDING" ? "FINDING" : "PROBLEM",
    code: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ p.code as CheckProblemCode,
    subject: checkSubject(p.subject),
    detail: p.detail,
  }));

  const first = list[0];

  if (first === undefined) {
    return [
      {
        severity: "PROBLEM",
        code: "VALUE_OUT_OF_BOUND",
        subject: checkSubject("TestRuntime"),
        detail: "invalid configuration",
      },
    ];
  }

  return [first, ...list.slice(1)];
}

function buildTestRuntimeInstance(
  nativeRt: NativeCoreTestRuntime,
  definitions: Definitions,
): TestRuntimeType {
  const replayTestFn = async (maxRuns: number): Promise<ReplayTestOutcome> => {
    const res = await unwrapAsync("CoreTestRuntime.replayTest", () =>
      nativeRt.replayTest(maxRuns),
    );

    if (!res.ok) {
      if (res.refusalMeta === null || res.refusalMeta === undefined) {
        throw new HorsiesDefect("TestRuntime.replayTest", "replayTest failed without refusalMeta");
      }

      return failedOutcome(refusalFromWireMeta(res.refusalMeta), "NOT_TESTED", undefined, undefined, "ops.replayTest");
    }

    if (res.groups === undefined || res.groups === null || res.couldNotTest === undefined || res.couldNotTest === null) {
      throw new HorsiesDefect("TestRuntime.replayTest", "core fact missing: a replay report names no quarantine groups or could-not-test groups");
    }

    const groups: ReplayQuarantineGroup[] = res.groups.map((g) => ({
      workflowName: g.workflowName,
      workflowVersion: g.workflowVersion,
      firstDifference: g.firstDifference,
      runs: g.runs.map((r) => makeWorkflowRunIdFromWire(r)),
      total: g.total,
    }));

    const couldNotTest: ReplayCouldNotTestGroup[] = res.couldNotTest.map((c) => ({
      workflowName: c.workflowName,
      workflowVersion: c.workflowVersion,
      step: c.step === null || c.step === undefined ? { kind: "NO_STEP_REACHED" } : c.step,
      reason: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ c.reason as ReplayCouldNotTestReason,
      runs: c.runs.map((r) => makeWorkflowRunIdFromWire(r)),
      total: c.total,
    }));

    if (res.tested === undefined || res.tested === null || res.notTested === undefined || res.notTested === null) {
      throw new HorsiesDefect("TestRuntime.replayTest", "core fact missing: a replay report names no tested count or not-tested count");
    }

    const tested = res.tested;
    const notTested = res.notTested;
    const firstGroup = groups[0];
    const report: ReplayReport = { tested, notTested, couldNotTest };

    if (firstGroup !== undefined) {
      return makeOutcome("REPLAY_FOUND_PROBLEMS", { groups: [firstGroup, ...groups.slice(1)] as const, report }, undefined, "ops.replayTest");
    }

    return notTested === 0 && couldNotTest.length === 0
      ? makeOutcome("REPLAY_CLEAN", { report }, undefined, "ops.replayTest")
      : makeOutcome("REPLAY_INCOMPLETE", { report }, undefined, "ops.replayTest");
  };

  const nativeApp = unwrapSync("CoreTestRuntime.app", () => nativeRt.app());
  const app = createHorsiesApp(nativeApp, definitions, { replayTestFn, webUiHost: "TEST_RUNTIME" });

  const clock: TestClock = {
    async advance(by: Duration): Promise<Ok<Date> | Err<TestClockAdvanceFaults>> {
      const call = encodeTestClockAdvance(durationToMicros(by, "by"));

      const reply = await unwrapAsync("TestClock.advance", () =>
        nativeRt.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        return errOfRefusal<TestClockAdvanceFaults>(refusalFromWireMeta(reply.meta), "TestRuntime.clock.advance");
      }

      return ok(microsToDate(decodeTestClockAdvanceAnswer(reply.meta, reply.values)));
    },

    async now(): Promise<Ok<Date> | Err<TestClockNowFaults>> {
      const call = encodeTestClockNow();

      const reply = await unwrapAsync("TestClock.now", () =>
        nativeRt.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        return errOfRefusal<TestClockNowFaults>(refusalFromWireMeta(reply.meta), "TestRuntime.clock.now");
      }

      return ok(microsToDate(decodeTestClockNowAnswer(reply.meta, reply.values)));
    },
  };

  function withBody<I, O, E>(
    task: TaskDefinition<I, O, E>,
    standIn: (attempt: Attempt, input: I) => Promise<TaskResult<O, E>>,
  ): void;
  function withBody<I, O, E>(
    task: DatabaseStepTaskDefinition<I, O, E>,
    standIn: (tx: CallerTransaction, input: I) => Promise<TaskResult<O, E>>,
  ): void;
  function withBody<I, O, E>(
    task: TaskDefinition<I, O, E> | DatabaseStepTaskDefinition<I, O, E>,
    standIn:
      | ((attempt: Attempt, input: I) => Promise<TaskResult<O, E>>)
      | ((tx: CallerTransaction, input: I) => Promise<TaskResult<O, E>>),
  ): void {
    const kindStr = (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ task as unknown as { readonly kind: string }).kind;

    if (kindStr === "DATABASE_STEP_TASK" || kindStr === "DATABASE_STEP") {
      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const def = task as unknown as DatabaseStepTaskDefinitionInternal<I, O, E>;
      // SAFETY: runtime discriminant and codec validation match the narrowed result type.
      const dbStandIn = standIn as (tx: CallerTransaction, input: I) => Promise<TaskResult<O, E>>;

      const wrapped = wrapNativeCallback<NativeDbStepInvocation, NativeTaskAnswer>(async (inv) => {
        const ledger = new OutcomeLedger();
        const tx = createDatabaseStepCallerTransaction(inv.tx, { ledger });

        try {
          const decodedInput = decodeSchemaBytes(def._signature.input, inv.input);

          if (!decodedInput.ok) {
            return storedInputUnreadableAnswer(decodedInput.error);
          }

          const result = await dbStandIn(tx, decodedInput.value);

          return encodeTaskResultToNativeAnswer(
            result,
            def._signature.output,
            def._signature.errors ?? [],
            ledger,
          );
        } catch (err) {
          return {
            kind: "UNHANDLED",
            message: thrownEndText(err),
          };
        }
      });

      unwrapSync("CoreTestRuntime.withDatabaseStepBody", () =>
        nativeRt.withDatabaseStepBody(task.name, wrapped),
      );

      return;
    }

    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const def = task as unknown as TaskDefinitionInternal<I, O, E>;
    // SAFETY: runtime discriminant and codec validation match the narrowed result type.
    const taskStandIn = standIn as (attempt: Attempt, input: I) => Promise<TaskResult<O, E>>;

    const wrapped = wrapNativeCallback<NativeTaskInvocation, NativeTaskAnswer>(async (inv) => {
      const ledger = new OutcomeLedger();
      const attempt = createAttempt(inv.attempt, { ledger, definitions });

      try {
        const decodedInput = decodeSchemaBytes(def._signature.input, inv.input);

        if (!decodedInput.ok) {
          return storedInputUnreadableAnswer(decodedInput.error);
        }

        const result = await taskStandIn(attempt, decodedInput.value);

        return encodeTaskResultToNativeAnswer(
          result,
          def._signature.output,
          def._signature.errors ?? [],
          ledger,
        );
      } catch (err) {
        return {
          kind: "UNHANDLED",
          message: thrownEndText(err),
        };
      }
    });

    unwrapSync("CoreTestRuntime.withBody", () => nativeRt.withBody(task.name, wrapped));
  }

  return {
    app,
    clock,

    crashAt(point: CrashPoint): void {
      unwrapSync("CoreTestRuntime.crashAt", () => nativeRt.crashAt(point));
    },

    loseNextReply(call: CallName): void {
      unwrapSync("CoreTestRuntime.loseNextReply", () => nativeRt.loseNextReply(call));
    },

    /** Commits the next call of `call` and loses the reply of every try until the bound of `giveUpAfter` passes: the
     * app sees the Maybe outcome of the call. */
    loseReplyUntilGiveUp(call: CallName): void {
      unwrapSync("CoreTestRuntime.loseReplyUntilGiveUp", () => nativeRt.loseReplyUntilGiveUp(call));
    },

    async step(): Promise<Ok<boolean> | Err<TestRunFaults>> {
      const call = encodeTestStep();

      const reply = await unwrapAsync("TestRuntime.step", () =>
        nativeRt.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        return errOfRefusal<TestRunFaults>(refusalFromWireMeta(reply.meta), "TestRuntime.step");
      }

      return ok(decodeTestStepAnswer(reply.meta, reply.values));
    },

    async loseWorker(): Promise<Ok<null> | Err<TestRunFaults>> {
      const call = encodeTestLoseWorker();

      const reply = await unwrapAsync("TestRuntime.loseWorker", () =>
        nativeRt.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        return errOfRefusal<TestRunFaults>(refusalFromWireMeta(reply.meta), "TestRuntime.loseWorker");
      }

      decodeTestLoseWorkerAnswer(reply.meta, reply.values);

      return ok(null);
    },

    withBody,

    async runUntilIdle(options: {
      readonly maxSteps: number;
    }): Promise<Ok<number> | Err<StepLimitReached | TestRunUntilIdleFaults>> {
      const call = encodeTestRunUntilIdle(options.maxSteps);

      const reply = await unwrapAsync("TestRuntime.runUntilIdle", () =>
        nativeRt.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        return errOfRefusal<StepLimitReached | TestRunUntilIdleFaults>(
          refusalFromWireMeta(reply.meta),
          "TestRuntime.runUntilIdle",
        );
      }

      return ok(decodeTestRunUntilIdleAnswer(reply.meta, reply.values));
    },

    async close(): Promise<void> {
      await unwrapAsync("CoreTestRuntime.close", () => nativeRt.close());
    },

    async [Symbol.asyncDispose](): Promise<void> {
      await unwrapAsync("CoreTestRuntime.close", () => nativeRt.close());
    },
  };
}

export const TestRuntime: TestRuntimeApi = Object.freeze({
  async create(
    definitions: Definitions,
    options: {
      readonly url: string;
      readonly wakeUpCrashLimit?: number | undefined;
      readonly giveUpAfter?: Duration | undefined;
    },
  ): Promise<Ok<TestRuntimeType> | Err<InvalidConfig | TestCreateFaults>> {
    const refusedSchedules = firstScheduleProblems(definitions);

    if (refusedSchedules !== undefined) {
      return makeErr(invalidConfig(refusedSchedules, "TEST_RUNTIME"), undefined, "TestRuntime.create");
    }

    const giveUpAfterMicros =
      options.giveUpAfter === undefined ? null : wholeMicrosOrRefusal(options.giveUpAfter, "giveUpAfter");

    if (giveUpAfterMicros instanceof DurationNotWholeMicroseconds) {
      return makeErr(invalidConfigOfFractionalDuration(giveUpAfterMicros.message, "TEST_RUNTIME"), undefined, "TestRuntime.create");
    }

    if (giveUpAfterMicros !== null && giveUpAfterMicros < 0) {
      const problem: ConfigProblem = {
        severity: "PROBLEM",
        code: "VALUE_OUT_OF_BOUND",
        subject: checkSubject("giveUpAfter"),
        detail: `giveUpAfter of ${String(giveUpAfterMicros)} microseconds is below zero`,
      };

      return makeErr(invalidConfig([problem], "TEST_RUNTIME"), undefined, "TestRuntime.create");
    }

    const serialized = encodingDurations(() => serializeDefinitions(definitions, { parseProgram: parseWithAcorn }));

    if (serialized instanceof DurationNotWholeMicroseconds) {
      return makeErr(invalidConfigOfFractionalDuration(serialized.message, "TEST_RUNTIME"), undefined, "TestRuntime.create");
    }

    // The test runtime serves no child and has no host loop: the marks are off.
    const callbacks = createHostCallbacks(definitions, LOOP_MARKS_OFF);
    const crashLimit = options.wakeUpCrashLimit ?? DEFAULT_WAKE_UP_CRASH_LIMIT;

    const outcome = await unwrapAsync("createTestRuntime", () =>
      getAddon().createTestRuntime(
        serialized.bundleJson,
        serialized.codeManifestJson,
        callbacks,
        options.url,
        crashLimit,
        giveUpAfterMicros,
      ),
    );

    if (outcome.ok && outcome.runtime !== null && outcome.runtime !== undefined) {
      return ok(buildTestRuntimeInstance(outcome.runtime, definitions));
    }

    if (outcome.kind === "invalid_config") {
      return makeErr(invalidConfigOf(convertProblems(outcome.problems)), undefined, "TestRuntime.create");
    }

    if (outcome.refusalMeta === null || outcome.refusalMeta === undefined) {
      throw new HorsiesDefect("TestRuntime.create", "test runtime creation failed without refusalMeta");
    }

    return errOfRefusal<TestCreateFaults>(refusalFromWireMeta(outcome.refusalMeta), "TestRuntime.create");
  },
});

export type TestRuntime = TestRuntimeType;
