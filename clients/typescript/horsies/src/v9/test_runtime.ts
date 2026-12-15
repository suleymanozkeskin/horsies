// Deterministic in-process test runtime backed by a real PostgreSQL test database.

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
import { createHorsiesApp, createHostCallbacks, encodeTaskResultToNativeAnswer } from "./app.ts";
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
import { HorsiesDefect, ok, refusalFromWireMeta } from "./results.ts";
import { decodeSchemaBytes } from "./schema.ts";
import { serializeDefinitions } from "./serialize.ts";
import { durationToMicros } from "./units.ts";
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
  DeployError,
  Duration,
  InvalidCall,
  InvalidConfig,
  Ok,
  ReplayCouldNotTestGroup,
  ReplayCouldNotTestReason,
  ReplayQuarantineGroup,
  ReplayReport,
  StepLimitReached,
  TaskDefinition,
  TaskResult,
  TestClock,
  TestRuntime as TestRuntimeType,
  TestRuntimeNamespace,
  TransientError,
} from "./types.ts";

function convertProblems(
  raw: ReadonlyArray<NativeCheckProblem> | null | undefined,
): readonly [ConfigProblem, ...ConfigProblem[]] {
  const list: ConfigProblem[] = (raw ?? []).map((p) => ({
    severity: p.severity === "FINDING" ? "FINDING" : "PROBLEM",
    code: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ p.code as CheckProblemCode,
    subject: p.subject,
    detail: p.detail,
  }));

  const first = list[0];

  if (first === undefined) {
    return [
      {
        severity: "PROBLEM",
        code: "VALUE_OUT_OF_BOUND",
        subject: "TestRuntime",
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
  const replayTestFn = async (
    maxRuns: number,
  ): Promise<Ok<ReplayReport> | InvalidCall | DeployError | TransientError> => {
    const res = await unwrapAsync("CoreTestRuntime.replayTest", () =>
      nativeRt.replayTest(maxRuns),
    );

    if (!res.ok) {
      if (res.refusalMeta === null || res.refusalMeta === undefined) {
        throw new HorsiesDefect("TestRuntime.replayTest", "replayTest failed without refusalMeta");
      }

      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return refusalFromWireMeta(res.refusalMeta) as InvalidCall | DeployError | TransientError;
    }

    const groups: ReplayQuarantineGroup[] = (res.groups ?? []).map((g) => ({
      workflowName: g.workflowName,
      workflowVersion: g.workflowVersion,
      firstDifference: g.firstDifference,
      runs: g.runs.map((r) => makeWorkflowRunIdFromWire(r)),
      total: g.total,
    }));

    const couldNotTest: ReplayCouldNotTestGroup[] = (res.couldNotTest ?? []).map((c) => ({
      workflowName: c.workflowName,
      workflowVersion: c.workflowVersion,
      step: c.step === null || c.step === undefined ? { kind: "NO_STEP_REACHED" } : c.step,
      reason: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ c.reason as ReplayCouldNotTestReason,
      runs: c.runs.map((r) => makeWorkflowRunIdFromWire(r)),
      total: c.total,
    }));

    const tested = res.tested ?? 0;
    const notTested = res.notTested ?? 0;

    return ok({
      tested,
      notTested,
      groups,
      couldNotTest,
      clean: notTested === 0 && groups.length === 0 && couldNotTest.length === 0,
    });
  };

  const nativeApp = unwrapSync("CoreTestRuntime.app", () => nativeRt.app());
  const app = createHorsiesApp(nativeApp, definitions, { replayTestFn });

  const clock: TestClock = {
    async advance(by: Duration): Promise<Ok<Date> | InvalidCall | DeployError | TransientError> {
      const call = encodeTestClockAdvance(durationToMicros(by));

      const reply = await unwrapAsync("TestClock.advance", () =>
        nativeRt.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return refusalFromWireMeta(reply.meta) as InvalidCall | DeployError | TransientError;
      }

      return ok(microsToDate(decodeTestClockAdvanceAnswer(reply.meta, reply.values)));
    },

    async now(): Promise<Ok<Date> | DeployError | TransientError> {
      const call = encodeTestClockNow();

      const reply = await unwrapAsync("TestClock.now", () =>
        nativeRt.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return refusalFromWireMeta(reply.meta) as DeployError | TransientError;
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
        const tx = createDatabaseStepCallerTransaction(inv.tx, {});

        try {
          const decodedInput = decodeSchemaBytes(def._signature.input, inv.input);
          const result = await dbStandIn(tx, decodedInput);

          return encodeTaskResultToNativeAnswer(
            result,
            def._signature.output,
            def._signature.errors ?? [],
          );
        } catch (err) {
          return {
            kind: "UNHANDLED",
            message: err instanceof Error ? err.message : String(err),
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
      const attempt = createAttempt(inv.attempt, {});

      try {
        const decodedInput = decodeSchemaBytes(def._signature.input, inv.input);
        const result = await taskStandIn(attempt, decodedInput);

        return encodeTaskResultToNativeAnswer(
          result,
          def._signature.output,
          def._signature.errors ?? [],
        );
      } catch (err) {
        return {
          kind: "UNHANDLED",
          message: err instanceof Error ? err.message : String(err),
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

    async step(): Promise<Ok<boolean> | DeployError | TransientError> {
      const call = encodeTestStep();

      const reply = await unwrapAsync("TestRuntime.step", () =>
        nativeRt.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return refusalFromWireMeta(reply.meta) as DeployError | TransientError;
      }

      return ok(decodeTestStepAnswer(reply.meta, reply.values));
    },

    async loseWorker(): Promise<Ok<null> | DeployError | TransientError> {
      const call = encodeTestLoseWorker();

      const reply = await unwrapAsync("TestRuntime.loseWorker", () =>
        nativeRt.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return refusalFromWireMeta(reply.meta) as DeployError | TransientError;
      }

      decodeTestLoseWorkerAnswer(reply.meta, reply.values);

      return ok(null);
    },

    withBody,

    async runUntilIdle(options: {
      readonly maxSteps: number;
    }): Promise<Ok<number> | StepLimitReached | DeployError | TransientError> {
      const call = encodeTestRunUntilIdle(options.maxSteps);

      const reply = await unwrapAsync("TestRuntime.runUntilIdle", () =>
        nativeRt.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return refusalFromWireMeta(reply.meta) as StepLimitReached | DeployError | TransientError;
      }

      return ok(decodeTestRunUntilIdleAnswer(reply.meta, reply.values));
    },

    async close(): Promise<void> {
      await unwrapAsync("CoreTestRuntime.close", () => nativeRt.close());
    },
  };
}

export const TestRuntime: TestRuntimeNamespace = Object.freeze({
  async create(
    definitions: Definitions,
    options: { readonly url: string; readonly wakeUpCrashLimit?: number | undefined },
  ): Promise<Ok<TestRuntimeType> | InvalidConfig | InvalidCall | DeployError | TransientError> {
    const serialized = serializeDefinitions(definitions);
    const callbacks = createHostCallbacks(definitions);
    const crashLimit = options.wakeUpCrashLimit ?? DEFAULT_WAKE_UP_CRASH_LIMIT;

    const outcome = await unwrapAsync("createTestRuntime", () =>
      getAddon().createTestRuntime(
        serialized.bundleJson,
        serialized.codeManifestJson,
        callbacks,
        options.url,
        crashLimit,
      ),
    );

    if (outcome.ok && outcome.runtime !== null && outcome.runtime !== undefined) {
      return ok(buildTestRuntimeInstance(outcome.runtime, definitions));
    }

    if (outcome.kind === "invalid_config") {
      return {
        ok: false,
        kind: "INVALID_CONFIG",
        problems: convertProblems(outcome.problems),
      };
    }

    if (outcome.refusalMeta === null || outcome.refusalMeta === undefined) {
      throw new HorsiesDefect("TestRuntime.create", "test runtime creation failed without refusalMeta");
    }

    // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
    return refusalFromWireMeta(outcome.refusalMeta) as InvalidCall | DeployError | TransientError;
  },
});

export type TestRuntime = TestRuntimeType;
