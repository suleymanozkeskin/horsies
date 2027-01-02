// Deterministic in-process test runtime backed by a real PostgreSQL test database.

import { checkSubject, invalidConfig, invalidConfigOfFractionalDuration } from "../api/invalid_config.ts";
import { DEFAULT_WAKE_UP_CRASH_LIMIT, RUN_UNTIL_IDLE_ITEMS_MAXIMUM, RUN_UNTIL_IDLE_ITEMS_MINIMUM } from "../_catalog/defaults.ts";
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
import { createPerennialApp, createHostCallbacks, problemsBeforeCore, encodeTaskResultToNativeAnswer, storedInputUnreadableAnswer, thrownAnswer } from "./app.ts";
import type { RunnerStep } from "./app.ts";
import { problemsOfRefusedCheck } from "./native_problems.ts";
import { requireKnownOptions, RUN_UNTIL_IDLE_KEYS, TEST_RUNTIME_KEYS, unknownOption } from "./option_keys.ts";
import { createAttempt } from "./attempt.ts";
import { getAddon, LARGEST_BRIDGE_COUNT, unwrapAsync, unwrapSync, wrapBodyCallback } from "./bridge.ts";
import type {
  NativeCoreTestRuntime,
  NativeDbStepInvocation,
  NativeTaskAnswer,
  NativeTaskInvocation,
} from "./bridge.ts";
import { inDatabaseStep } from "./caller_tx.ts";
import type {
  DatabaseStepTaskDefinitionInternal,
  TaskDefinitionInternal,
} from "./definitions.ts";
import { makeWorkflowRunIdFromWire } from "./ids.ts";
import type { ReplayTestOutcome } from "./types.ts";
import { makeErr, makeOutcome, OutcomeLedger } from "../api/outcomes.ts";
import { failedOutcome } from "./subsurfaces.ts";
import { PerennialDefect, makeInvalidCall, ok, refusalFromWireMeta } from "./results.ts";
import type { WireRefusal } from "./results.ts";
import { decodeSchemaBytes } from "./schema.ts";
import { parseWithAcorn } from "../check/acorn_parser.ts";
import { serializeDefinitions } from "./serialize.ts";
import { readSourceFile } from "./source_text.ts";
import { LOOP_MARKS_OFF } from "./loop_marks.ts";
import { DurationNotWholeMicroseconds, wholeMicrosOrRefusal } from "./units.ts";
import { microsToInstant } from "./wire_convert.ts";
import type {
  Attempt,
  CallerTransaction,
  CallName,
  ConfigProblem,
  CrashPoint,
  DatabaseStepTaskDefinition,
  Definitions,
  Duration,
  InvalidCall,
  InvalidCallCode,
  InvalidConfig,
  Err,
  Ok,
  ReplayCouldNotTestGroup,
  ReplayCouldNotTestReason,
  ReplayQuarantineGroup,
  ReplayReport,
  ItemLimitReached,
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
import type { Instant } from "./value_kinds.ts";

/** The `Err` of a test runtime call that the core refused. A wire fact that no reason of this call has is a defect. */
function errOfRefusal<F>(refusal: WireRefusal, subject: string): Err<F> {
  if (refusal.kind === "DEFECT" || refusal.kind === "KEY_CONFLICT" || refusal.kind === "SCHEDULE_NAME_TAKEN") {
    throw new PerennialDefect(subject, `the core refused the call with ${refusal.kind}: ${refusal.detail}`);
  }

  // SAFETY: the profile of this call in the core catalog allows only the reasons of `F`.
  return makeErr(refusal as unknown as F, undefined, subject);
}

/** The refusal `code` of the argument `field` of a test runtime call. Pure. */
function invalidArgument<Code extends InvalidCallCode>(code: Code, field: string, detail: string): InvalidCall<Code> {
  return { ...makeInvalidCall(code, "TEST_RUNTIME", detail, field), code };
}

/** The refusal of `count`, the argument `field`, when it is no whole number from `minimum` to `maximum`. Pure. */
function refusedCount(count: number, field: string, minimum: number, maximum: number): InvalidCall<"COUNT_OUT_OF_RANGE"> | undefined {
  if (Number.isInteger(count) && count >= minimum && count <= maximum) {
    return undefined;
  }

  return invalidArgument("COUNT_OUT_OF_RANGE", field, `${field} ${String(count)} is no whole number from ${String(minimum)} to ${String(maximum)}`);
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

/** Closes the runtime, then reports the faults that the test armed and that never happened: such a test proved nothing
 * with them. A test that failed before the armed work leaves its fault armed too; `await using` keeps both errors. */
async function closeRuntime(nativeRt: NativeCoreTestRuntime): Promise<void> {
  const faults = unwrapSync("CoreTestRuntime.faultsNotMet", () => nativeRt.faultsNotMet());

  await unwrapAsync("CoreTestRuntime.close", () => nativeRt.close());

  if (faults !== null && faults !== undefined) {
    throw new PerennialDefect("TestRuntime", faults);
  }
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
        throw new PerennialDefect("TestRuntime.replayTest", "replayTest failed without refusalMeta");
      }

      return failedOutcome(refusalFromWireMeta(res.refusalMeta), "NOT_TESTED", undefined, undefined, "ops.replayTest");
    }

    if (res.groups === undefined || res.groups === null || res.couldNotTest === undefined || res.couldNotTest === null) {
      throw new PerennialDefect("TestRuntime.replayTest", "core fact missing: a replay report names no quarantine groups or could-not-test groups");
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
      throw new PerennialDefect("TestRuntime.replayTest", "core fact missing: a replay report names no tested count or not-tested count");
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
  const app = createPerennialApp(nativeApp, definitions, { replayTestFn });

  const clock: TestClock = {
    async advance(by: Duration): Promise<Ok<Instant> | Err<TestClockAdvanceFaults>> {
      const byMicros = wholeMicrosOrRefusal(by, "by");

      if (byMicros instanceof DurationNotWholeMicroseconds) {
        return makeErr(invalidArgument("DURATION_NOT_WHOLE_MICROSECONDS", byMicros.field, byMicros.message), undefined, "TestRuntime.clock.advance");
      }

      // The core reads a length from zero on, and refuses zero itself.
      if (byMicros < 0) {
        return makeErr(invalidArgument("DURATION_OUT_OF_RANGE", "by", `by of ${String(byMicros)} microseconds is not above zero`), undefined, "TestRuntime.clock.advance");
      }

      const call = encodeTestClockAdvance(byMicros);

      const reply = await unwrapAsync("TestClock.advance", () =>
        nativeRt.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        return errOfRefusal<TestClockAdvanceFaults>(refusalFromWireMeta(reply.meta), "TestRuntime.clock.advance");
      }

      return ok(microsToInstant(decodeTestClockAdvanceAnswer(reply.meta, reply.values)));
    },

    async now(): Promise<Ok<Instant> | Err<TestClockNowFaults>> {
      const call = encodeTestClockNow();

      const reply = await unwrapAsync("TestClock.now", () =>
        nativeRt.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        return errOfRefusal<TestClockNowFaults>(refusalFromWireMeta(reply.meta), "TestRuntime.clock.now");
      }

      return ok(microsToInstant(decodeTestClockNowAnswer(reply.meta, reply.values)));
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
    if (task.kind === "DATABASE_STEP_TASK") {
      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const def = task as unknown as DatabaseStepTaskDefinitionInternal<I, O, E>;
      // SAFETY: runtime discriminant and codec validation match the narrowed result type.
      const dbStandIn = standIn as (tx: CallerTransaction, input: I) => Promise<TaskResult<O, E>>;

      const wrapped = wrapBodyCallback<NativeDbStepInvocation, NativeTaskAnswer>(async (inv) => {
        const ledger = new OutcomeLedger();
        let step: RunnerStep = "BEFORE_BODY";

        try {
          const decodedInput = decodeSchemaBytes(def._signature.input, inv.input);

          if (!decodedInput.ok) {
            return storedInputUnreadableAnswer(decodedInput.error);
          }

          step = "BODY";
          const result = await inDatabaseStep(inv.tx, { ledger }, (tx) => dbStandIn(tx, decodedInput.value));

          step = "ENCODE";

          return encodeTaskResultToNativeAnswer(
            result,
            def._signature.output,
            def._signature.errors ?? [],
            ledger,
          );
        } catch (err) {
          return thrownAnswer(step, err);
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

    const wrapped = wrapBodyCallback<NativeTaskInvocation, NativeTaskAnswer>(async (inv) => {
      const ledger = new OutcomeLedger();
      const { attempt, bodyEnded } = createAttempt(inv.attempt, { ledger, definitions });
      let step: RunnerStep = "BEFORE_BODY";

      try {
        const decodedInput = decodeSchemaBytes(def._signature.input, inv.input);

        if (!decodedInput.ok) {
          return storedInputUnreadableAnswer(decodedInput.error);
        }

        step = "BODY";
        const result = await taskStandIn(attempt, decodedInput.value);

        step = "ENCODE";

        return encodeTaskResultToNativeAnswer(
          result,
          def._signature.output,
          def._signature.errors ?? [],
          ledger,
        );
      } catch (err) {
        return thrownAnswer(step, err);
      } finally {
        bodyEnded();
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

    async runNext(): Promise<Ok<boolean> | Err<TestRunFaults>> {
      const call = encodeTestStep();

      const reply = await unwrapAsync("TestRuntime.runNext", () =>
        nativeRt.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        return errOfRefusal<TestRunFaults>(refusalFromWireMeta(reply.meta), "TestRuntime.runNext");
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
      readonly maxItems: number;
    }): Promise<Ok<number> | Err<ItemLimitReached | TestRunUntilIdleFaults>> {
      requireKnownOptions("TestRuntime.runUntilIdle", options, RUN_UNTIL_IDLE_KEYS);

      const refused = refusedCount(options.maxItems, "maxItems", RUN_UNTIL_IDLE_ITEMS_MINIMUM, RUN_UNTIL_IDLE_ITEMS_MAXIMUM);

      if (refused !== undefined) {
        return makeErr(refused, undefined, "TestRuntime.runUntilIdle");
      }

      const call = encodeTestRunUntilIdle(options.maxItems);

      const reply = await unwrapAsync("TestRuntime.runUntilIdle", () =>
        nativeRt.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        return errOfRefusal<ItemLimitReached | TestRunUntilIdleFaults>(
          refusalFromWireMeta(reply.meta),
          "TestRuntime.runUntilIdle",
        );
      }

      return ok(decodeTestRunUntilIdleAnswer(reply.meta, reply.values));
    },

    close: () => closeRuntime(nativeRt),
    [Symbol.asyncDispose]: () => closeRuntime(nativeRt),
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
    const unknown = unknownOption(options, TEST_RUNTIME_KEYS);

    if (unknown !== undefined) {
      const problem: ConfigProblem = {
        severity: "PROBLEM",
        location: { cause: "NOT_CAPTURED" },
        code: "CONFIG_KEY_UNKNOWN",
        subject: checkSubject(`test runtime ${unknown.field}`),
        detail: `the test runtime has no option ${JSON.stringify(unknown.field)}`,
      };

      return makeErr(invalidConfig([problem], "TEST_RUNTIME"), undefined, "TestRuntime.create");
    }

    const refusedDefinitions = problemsBeforeCore(definitions);

    if (refusedDefinitions !== undefined) {
      return makeErr(invalidConfig(refusedDefinitions, "TEST_RUNTIME"), undefined, "TestRuntime.create");
    }

    const giveUpAfterMicros =
      options.giveUpAfter === undefined ? null : wholeMicrosOrRefusal(options.giveUpAfter, "giveUpAfter");

    if (giveUpAfterMicros instanceof DurationNotWholeMicroseconds) {
      return makeErr(invalidConfigOfFractionalDuration(giveUpAfterMicros.message, "TEST_RUNTIME"), undefined, "TestRuntime.create");
    }

    if (giveUpAfterMicros !== null && giveUpAfterMicros < 0) {
      const problem: ConfigProblem = {
        severity: "PROBLEM",
        location: { cause: "NOT_CAPTURED" },
        code: "VALUE_OUT_OF_BOUND",
        subject: checkSubject("giveUpAfter"),
        detail: `giveUpAfter of ${String(giveUpAfterMicros)} microseconds is below zero`,
      };

      return makeErr(invalidConfig([problem], "TEST_RUNTIME"), undefined, "TestRuntime.create");
    }

    const crashLimit = options.wakeUpCrashLimit ?? DEFAULT_WAKE_UP_CRASH_LIMIT;
    // The core judges the range of the limit; the client judges what the bridge cannot carry.
    const refusedLimit = refusedCount(crashLimit, "wakeUpCrashLimit", 0, LARGEST_BRIDGE_COUNT);

    if (refusedLimit !== undefined) {
      return makeErr(refusedLimit, undefined, "TestRuntime.create");
    }

    const serialized = serializeDefinitions(definitions, { parseProgram: parseWithAcorn, readSource: readSourceFile });

    // The test runtime serves no child and has no host loop: the marks are off.
    const callbacks = createHostCallbacks(definitions, LOOP_MARKS_OFF);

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
      return makeErr(invalidConfigOf(problemsOfRefusedCheck(outcome.problems, "TestRuntime.create")), undefined, "TestRuntime.create");
    }

    if (outcome.refusalMeta === null || outcome.refusalMeta === undefined) {
      throw new PerennialDefect("TestRuntime.create", "test runtime creation failed without refusalMeta");
    }

    return errOfRefusal<TestCreateFaults>(refusalFromWireMeta(outcome.refusalMeta), "TestRuntime.create");
  },
});

export type TestRuntime = TestRuntimeType;
