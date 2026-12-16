// Horsies application runtime: static `check`, native host callbacks,
// `createHorsiesApp`, and `Horsies.create`.

import { CLIENT_DEFAULTS } from "../_catalog/defaults.ts";
import {
  decodeCallAnswerAnswer,
  decodeCancelTaskRunAnswer,
  decodeCancelWorkflowRunAnswer,
  decodeFailWorkflowRunAnswer,
  decodeMoveWorkflowToVersionAnswer,
  decodePauseWorkflowRunAnswer,
  decodeReadAttemptsAnswer,
  decodeReadHistoryAnswer,
  decodeReadRunEndHooksAnswer,
  decodeReadStepAnswer,
  decodeReadStepEndHooksAnswer,
  decodeReadStepsAnswer,
  decodeReadTaskInputAnswer,
  decodeReadTaskPublishedAnswer,
  decodeReadTaskStateAnswer,
  decodeReadWorkflowInputAnswer,
  decodeReadWorkflowPublishedAnswer,
  decodeReadWorkflowStateAnswer,
  decodeRepeatAnswer,
  decodeRequestWorkflowEndAnswer,
  decodeRerunTaskRunAnswer,
  decodeRerunWorkflowRunAnswer,
  decodeResumeWorkflowRunAnswer,
  decodeSendTaskAnswer,
  decodeSendTaskBatchAnswer,
  decodeSignalOrStartWorkflowAnswer,
  decodeSignalWorkflowAnswer,
  decodeStartWorkflowAnswer,
  decodeStartWorkflowBatchAnswer,
  decodeTaskRunForKeyAnswer,
  decodeUnblockWorkflowRunAnswer,
  decodeWaitChangeAfterAnswer,
  decodeWaitChangeAnswer,
  decodeWaitOutputAnswer,
  decodeWaitReplyAnswer,
  decodeWaitTaskPublishedAfterAnswer,
  decodeWaitTaskPublishedAnswer,
  decodeWaitTaskRunAnswer,
  decodeWaitWorkflowPublishedAfterAnswer,
  decodeWaitWorkflowPublishedAnswer,
  decodeWaitWorkflowRunAnswer,
  decodeWorkflowRunForKeyAnswer,
  encodeCallAnswer,
  encodeCancelTaskRun,
  encodeCancelWorkflowRun,
  encodeFailWorkflowRun,
  encodeMoveWorkflowToVersion,
  encodePauseWorkflowRun,
  encodeReadAttempts,
  encodeReadHistory,
  encodeReadRunEndHooks,
  encodeReadStep,
  encodeReadStepEndHooks,
  encodeReadSteps,
  encodeReadTaskInput,
  encodeReadTaskPublished,
  encodeReadTaskState,
  encodeReadWorkflowInput,
  encodeReadWorkflowPublished,
  encodeReadWorkflowState,
  encodeRepeat,
  encodeRequestWorkflowEnd,
  encodeRerunTaskRun,
  encodeRerunWorkflowRun,
  encodeResumeWorkflowRun,
  encodeSendTask,
  encodeSendTaskBatch,
  encodeSignalOrStartWorkflow,
  encodeSignalWorkflow,
  encodeStartWorkflow,
  encodeStartWorkflowBatch,
  encodeTaskRunForKey,
  encodeUnblockWorkflowRun,
  encodeWaitChange,
  encodeWaitChangeAfter,
  encodeWaitOutput,
  encodeWaitReply,
  encodeWaitTaskPublished,
  encodeWaitTaskPublishedAfter,
  encodeWaitTaskRun,
  encodeWaitWorkflowPublished,
  encodeWaitWorkflowPublishedAfter,
  encodeWaitWorkflowRun,
  encodeWorkflowRunForKey,
} from "../_catalog/wire_ops.ts";
import type {
  CallAnswerAnsAppliedOutcome,
  ReadAttemptsAnsAttemptsItem,
  ReadStepAns,
  ReadStepAnsOutcome,
  ReadStepsAnsItemsItem,
  ReadTaskStateAns,
  SendTaskBatchReqItemsItem,
  SendTaskReqItemDeadline,
  SendTaskReqItemDue,
  SendTaskReqItemKey,
  SendTaskReqItemRetention,
  SendTaskReqItemRunLimit,
  SignalOrStartWorkflowAns,
  SignalWorkflowAns,
  StartWorkflowBatchReqItemsItem,
  StartWorkflowReqItemDeadline,
  WaitTaskRunAnsEndedEnd,
  WaitWorkflowRunAnsEndedDetail,
} from "../_catalog/wire_ops.ts";
import { createAttempt } from "./attempt.ts";
import { getAddon, unwrapAsync, unwrapSync, wrapNativeCallback } from "./bridge.ts";
import type {
  NativeCheckProblem,
  NativeChildHookAnswer,
  NativeChildHookInvocation,
  NativeCodecAnswer,
  NativeCodecArg,
  NativeCoreClient,
  NativeDbStepInvocation,
  NativeDurableAnswer,
  NativeDurableInvocation,
  NativeGraphAnswer,
  NativeGraphInvocation,
  NativeHostCallbacks,
  NativeTaskAnswer,
  NativeTaskInvocation,
  NativeTypeCheckAnswer,
  NativeTypeCheckArg,
} from "./bridge.ts";
import {
  createCallerTransaction,
  createDatabaseStepCallerTransaction,
  createOutboxTransaction,
} from "./caller_tx.ts";
import { createWorkflowContext, HorsiesSuspendSignal } from "./context.ts";
import type {
  DatabaseStepTaskDefinitionInternal,
  DeadlineInternal,
  DefinitionsInternal,
  DurableFunctionDefinitionInternal,
  GraphDefinitionInternal,
  OnceInternal,
  PublishedValueInternal,
  QueueInternal,
  RetentionInternal,
  RunLimitInternal,
  SignalDefinitionInternal,
  TaskDefinitionInternal,
  TaskImplementationInternal,
  WorkflowImplementationInternal,
} from "./definitions.ts";
import { buildGraphBlueprintJson } from "./graph.ts";
import {
  makeChangeToken,
  makePageCursor,
  makeQuarantineIdFromParts,
  makeTaskRunIdFromUuid,
  makeTaskRunIdFromWire,
  makeTaskRunRef,
  makeWorkerId,
  makeWorkflowRunIdFromUuid,
  makeWorkflowRunIdFromWire,
  makeWorkflowRunRef,
  TaskRunRef as TaskRunRefValue,
  taskRunIdToUuid,
  UTF8_DECODER,
  UTF8_ENCODER,
  DurableRunRef as WorkflowRunRefValue,
  workflowRunIdToUuid,
} from "./ids.ts";
import type {
  DeferredCallInternal,
  TaskRunRefInternal,
  WorkflowRunRefInternal,
} from "./ids.ts";
import { makeOutcome } from "../api/outcomes.ts";
import type { LedgerSlot } from "../api/outcomes.ts";
import { HorsiesDefect, makeInvalidCall, ok, refusalFromWireMeta } from "./results.ts";
import {
  checkSchemaBytes,
  completed,
  decodeSchemaBytes,
  encodeSchemaBytes,
  endReason,
  fromWireJsonValue,
  notCompleted,
  reviveDeclaredOrSystemError,
} from "./schema.ts";
import { serializeDatabaseConfig, serializeDefinitions } from "./serialize.ts";
import {
  convertCommandApplied,
  createFeed,
  createLimits,
  createOps,
  createQueues,
  createSchedules,
  decodeRepeatCommandApplied,
  decodeWireRefusal,
  decodeWorkflowRunEventRaw,
  getLostAnswerDecoder,
  isTaskRunRefValue,
} from "./subsurfaces.ts";
import { durationToMicros, durationToMs } from "./units.ts";
import { dateToMicros, microsToDate, parseOriginJson } from "./wire_convert.ts";
import { brand } from "./types.ts";
import type {
  AnyErrorDefinition,
  AnyRunRef,
  AnyTaskRunRef,
  AnyWorkflowRunRef,
  AppDatabase,
  DurableRunRef,
  GraphRunRef,
  NotRead,
  OutputPosition,
  PageOptions,
  RunEndReason,
  StillOpen,
  AttemptCancelled,
  AttemptCompleted,
  AttemptEndedByHorsies,
  AttemptFacts,
  AttemptFailed,
  BatchItem,
  BatchSent,
  BuiltInCode,
  CallName,
  CallerConnection,
  CallNotCommitted,
  CallNotCommittedYet,
  CallNotYetApplied,
  Cancelled,
  ChangeToken,
  CheckPassed,
  CheckProblemCode,
  ChildStepReleased,
  CodecContext,
  CodecRole,
  CodecRoot,
  ConfigProblem,
  Database,
  DatabaseStepTaskDefinition,
  Deadline,
  DeadlineCause,
  DeadlinePassed,
  Definitions,
  DeployError,
  Duration,
  EncodedError,
  EncodedValue,
  EndHooksStarted,
  EndJoinNotMet,
  EndRequestRecorded,
  FeedEvent,
  Horsies as HorsiesApp,
  HorsiesApi,
  InvalidCall,
  InvalidConfig,
  KeyedRun,
  NodeSkipped,
  NoKeyRow,
  NotPublishedYet,
  Ok,
  Once,
  Origin,
  OutputChunk,
  OutputDone,
  OutputRead,
  Page,
  PublishedValue,
  Quarantine,
  Queue,
  Refusal,
  ReplayReport,
  ReplyNotComing,
  Retention,
  RunEndKind,
  Scheduler,
  Schema,
  Seen,
  Sent,
  SignalAwaitingReply,
  SignalDefinition,
  SignalDelivery,
  SignalSent,
  Started,
  StepFacts,
  StepState,
  SubjectNotEnded,
  SystemFailure,
  TaskDefinition,
  TaskRunId,
  TaskRunRef,
  TaskRunState,
  TaskRunStateCode,
  Telemetry,
  TransientError,
  ValueCodec,
  ValueErased,
  VersionMoveRecorded,
  WaitTimedOut,
  Worker,
  WorkerStopCause,
  WorkflowCommand,
  WorkflowDefinition,
  WorkflowFailureCause,
  WorkflowRunEvent,
  WorkflowRunId,
  WorkflowRunRef,
  WorkflowRunState,
  WorkflowRunStateCode,
} from "./types.ts";

const US_PER_SECOND = 1_000_000;

// =============================================================================
// Internal helper types & guards
// =============================================================================

interface SignalAwaitingReplyInternal<R> extends SignalAwaitingReply<R> {
  readonly _retentionClassId: number;
  readonly _dedupDigest: string;
  readonly _replySchema?: Schema<R> | undefined;
}

interface DeferredCallWithOutcomeDecoder<S, R extends Refusal> extends DeferredCallInternal<S, R> {
  readonly _decodeOutcome?: ((outcome: CallAnswerAnsAppliedOutcome) => S) | undefined;
}

function makeEncodedValueV9(bytes: Uint8Array): EncodedValue {
  let text: string;

  try {
    text = UTF8_DECODER.decode(bytes);
  } catch {
    text = "";
  }

  return Object.freeze({
    text,
    sizeBytes: bytes.byteLength,
  });
}

function makeEncodedErrorV9(code: string, dataBytes: Uint8Array | null): EncodedError {
  const bytes = dataBytes !== null && dataBytes.byteLength > 0 ? dataBytes : UTF8_ENCODER.encode("null");

  return Object.freeze({
    kind: "ENCODED_ERROR" as const,
    code,
    data: makeEncodedValueV9(bytes),
  });
}

function makeValueErased(call: CallName): ValueErased {
  return Object.freeze({
    kind: "VALUE_ERASED" as const,
    code: "VALUE_ERASED" as const,
    retry: "NEVER" as const,
    subject: { call },
    detail: "value erased by codec",
  });
}

function bigintJsonReplacer(_key: string, value: unknown): unknown {
  return typeof value === "bigint" ? value.toString() : value;
}

function convertNativeProblems(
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
        subject: "horsies",
        detail: "configuration check failed",
      },
    ];
  }

  return [first, ...list.slice(1)];
}

// =============================================================================
// Static check
// =============================================================================

/** Pure synchronous static check of `Definitions` with no I/O. */
export function check(definitions: Definitions): Ok<CheckPassed> | InvalidConfig {
  const serialized = serializeDefinitions(definitions);

  const outcome = unwrapSync("checkDefinitionsStatic", () =>
    getAddon().checkDefinitionsStatic(
      serialized.bundleJson,
      serialized.registeredTaskNames,
      serialized.registeredDbStepNames,
      serialized.registeredDurableKeys,
      serialized.registeredGraphKeys,
    ),
  );

  if (outcome.ok) {
    return ok({
      definitions: outcome.definitions ?? 0,
      buildersRun: outcome.buildersRun ?? 0,
    });
  }

  return {
    ok: false,
    kind: "INVALID_CONFIG",
    problems: convertNativeProblems(outcome.problems),
  };
}

// =============================================================================
// Task / DB step / Durable result encoding for native callbacks
// =============================================================================

function extractDeclaredErrorForWire(
  errorValue: unknown,
  declaredErrors: readonly AnyErrorDefinition[],
): {
  readonly errorCode: string;
  readonly errorMessage: string | null;
  readonly errorData: Uint8Array | null;
} {
  if (errorValue === null || typeof errorValue !== "object") {
    throw new TypeError("declared error value must be an object with a string `kind`");
  }

  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  const record = errorValue as Record<string, unknown>;
  const code = record["kind"];

  if (typeof code !== "string" || code.length === 0) {
    throw new TypeError("declared error value is missing string `kind`");
  }

  // SAFETY: declared/system error union matches the validated error payload.
  const matched = declaredErrors.find((e) => e.code === code) as
    | (AnyErrorDefinition & { readonly _dataSchema?: Schema<unknown> | undefined })
    | undefined;

  const payloadFields: Record<string, unknown> = {};
  let hasExtraFields = false;

  for (const [k, v] of Object.entries(record)) {
    if (k !== "kind" && k !== "ok" && v !== undefined) {
      payloadFields[k] = v;
      hasExtraFields = true;
    }
  }

  let errorData: Uint8Array | null = null;

  if (matched?._dataSchema !== undefined) {
    errorData = encodeSchemaBytes(matched._dataSchema, payloadFields);
  } else if (hasExtraFields) {
    errorData = UTF8_ENCODER.encode(JSON.stringify(payloadFields));
  }

  const msg = typeof record["message"] === "string" ? record["message"] : null;

  return { errorCode: code, errorMessage: msg, errorData };
}

/** Encode a `TaskResult` returned by a task body, DB step body, or test stand-in into `NativeTaskAnswer`. */
export function encodeTaskResultToNativeAnswer(
  result: unknown,
  outputSchema: Schema<unknown>,
  declaredErrors: readonly AnyErrorDefinition[],
): NativeTaskAnswer {
  if (result === null || typeof result !== "object") {
    return {
      kind: "UNHANDLED",
      message: `task body must return ok(...) or err(...), got ${typeof result}`,
    };
  }

  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  const rec = result as Record<string, unknown>;

  if (rec["ok"] === true) {
    const outBytes = encodeSchemaBytes(outputSchema, rec["value"]);

    return { kind: "OK", output: outBytes };
  }

  if (rec["ok"] === false && "error" in rec) {
    const { errorCode, errorMessage, errorData } = extractDeclaredErrorForWire(
      rec["error"],
      declaredErrors,
    );

    return {
      kind: "DECLARED_ERROR",
      errorCode,
      ...(errorMessage !== null ? { errorMessage } : {}),
      ...(errorData !== null ? { errorData } : {}),
    };
  }

  return {
    kind: "UNHANDLED",
    message: "task body returned an invalid TaskResult",
  };
}

function encodeDurableResultToNativeAnswer(
  result: unknown,
  outputSchema: Schema<unknown>,
  declaredErrors: readonly AnyErrorDefinition[],
): NativeDurableAnswer {
  if (result === null || typeof result !== "object") {
    return {
      kind: "RAISED",
      errorType: "TypeError",
      message: `durable body must return Ok, Err, NewSegment, or EndRunCancelled; got ${typeof result}`,
    };
  }

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const rec = result as Record<string | symbol, unknown>;

  if (rec[brand] === "NewSegment" || rec["kind"] === "NEW_SEGMENT") {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const carry = (rec["_carry"] ?? rec["carry"]) as Uint8Array | undefined;
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const targetVersion = (rec["_targetVersion"] ?? rec["targetVersion"]) as number | null | undefined;

    return {
      kind: "NEW_SEGMENT",
      carry: carry ?? new Uint8Array(0),
      ...(targetVersion !== null && targetVersion !== undefined ? { targetVersion } : {}),
    };
  }

  if (rec[brand] === "EndRunCancelled" || rec["kind"] === "END_RUN_CANCELLED") {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const commandId = (rec["_commandId"] ?? rec["commandId"]) as string | undefined;

    return {
      kind: "CANCELLED_BY_END_REQUEST",
      commandId: commandId ?? "",
    };
  }

  if (rec["ok"] === true) {
    const output = encodeSchemaBytes(outputSchema, rec["value"]);

    return { kind: "COMPLETED", output };
  }

  if (rec["ok"] === false && "error" in rec) {
    const { errorCode, errorMessage, errorData } = extractDeclaredErrorForWire(
      rec["error"],
      declaredErrors,
    );

    return {
      kind: "FAILED",
      errorCode,
      ...(errorMessage !== null ? { errorMessage } : {}),
      ...(errorData !== null ? { errorData } : {}),
    };
  }

  return {
    kind: "RAISED",
    errorType: "TypeError",
    message: "durable body returned an invalid WorkflowResult",
  };
}

function parseCodecRootText(rootText: string): CodecRoot {
  if (rootText.startsWith("tr_")) {
    return makeTaskRunIdFromWire(rootText);
  }

  if (rootText.startsWith("wf_")) {
    return makeWorkflowRunIdFromWire(rootText);
  }

  if (rootText.startsWith("sched_") || rootText.startsWith("schedule:")) {
    return Object.freeze({
      kind: "CODEC_SCHEDULE_ROOT" as const,
      id: rootText,
      toText(): string {
        return rootText;
      },
    });
  }

  return Object.freeze({
    kind: "CODEC_HELD_CALL_ROOT" as const,
    id: rootText,
    toText(): string {
      return rootText;
    },
  });
}

// =============================================================================
// Host callbacks dispatcher
// =============================================================================

/** Build all native host callbacks wiring JS task/db-step/durable/graph/codec/type-check handlers. */
export function createHostCallbacks(
  definitions: Definitions,
  valueCodec?: ValueCodec,
  childStartHook?: () => Promise<void>,
): NativeHostCallbacks {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const defs = definitions as unknown as DefinitionsInternal;
  const taskMap = new Map<string, TaskImplementationInternal>();
  const dbStepMap = new Map<string, TaskImplementationInternal>();
  const durableMap = new Map<string, WorkflowImplementationInternal>();
  const graphMap = new Map<string, WorkflowImplementationInternal>();
  const schemaMap = new Map<string, Schema<unknown>>();

  for (const impl of defs._tasks) {
    if (impl._kind === "TASK") {
      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const def = impl._definition as TaskDefinitionInternal<unknown, unknown, unknown>;

      taskMap.set(def.name, impl);
      schemaMap.set(`task_input:${def.name}`, def._signature.input);
      schemaMap.set(`task_outcome:${def.name}`, def._signature.output);
    } else {
      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const def = impl._definition as DatabaseStepTaskDefinitionInternal<unknown, unknown, unknown>;

      dbStepMap.set(def.name, impl);
      schemaMap.set(`task_input:${def.name}`, def._signature.input);
      schemaMap.set(`task_outcome:${def.name}`, def._signature.output);
    }
  }

  for (const impl of defs._workflows) {
    const def = impl._definition;
    const key = `${def.name}@${def.version}`;

    schemaMap.set(`workflow_input:${key}`, def._signature.input);
    schemaMap.set(`workflow_outcome:${key}`, def._signature.output);

    if (impl._kind === "DURABLE_FUNCTION") {
      durableMap.set(key, impl);
    } else {
      graphMap.set(key, impl);
    }
  }

  const taskBody =
    taskMap.size > 0
      ? wrapNativeCallback<NativeTaskInvocation, NativeTaskAnswer>(async (inv) => {
          const impl = taskMap.get(inv.taskName);

          if (impl === undefined) {
            return {
              kind: "UNHANDLED",
              message: `task ${JSON.stringify(inv.taskName)} is not registered`,
            };
          }

          // SAFETY: public branded handle was constructed by this package with its internal metadata.
          const def = impl._definition as TaskDefinitionInternal<unknown, unknown, unknown>;
          const attempt = createAttempt(inv.attempt, { valueCodec });

          try {
            const decodedInput = decodeSchemaBytes(def._signature.input, inv.input);
            const result = await impl._body(attempt, decodedInput);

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
        })
      : null;

  const dbStepBody =
    dbStepMap.size > 0
      ? wrapNativeCallback<NativeDbStepInvocation, NativeTaskAnswer>(async (inv) => {
          const impl = dbStepMap.get(inv.taskName);

          if (impl === undefined) {
            return {
              kind: "UNHANDLED",
              message: `database step ${JSON.stringify(inv.taskName)} is not registered`,
            };
          }

          // SAFETY: public branded handle was constructed by this package with its internal metadata.
          const def = impl._definition as DatabaseStepTaskDefinitionInternal<unknown, unknown, unknown>;
          const tx = createDatabaseStepCallerTransaction(inv.tx, { valueCodec });

          try {
            const decodedInput = decodeSchemaBytes(def._signature.input, inv.input);
            const result = await impl._body(tx, decodedInput);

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
        })
      : null;

  const durableBody =
    durableMap.size > 0
      ? wrapNativeCallback<NativeDurableInvocation, NativeDurableAnswer>(async (inv) => {
          const key = `${inv.workflowName}@${inv.version}`;
          const impl = durableMap.get(key);

          if (impl === undefined || impl._durableBody === undefined) {
            return {
              kind: "RAISED",
              errorType: "Error",
              message: `durable workflow ${key} is not registered`,
            };
          }

          // SAFETY: public branded handle was constructed by this package with its internal metadata.
          const def = impl._definition as DurableFunctionDefinitionInternal<unknown, unknown, unknown>;
          const ctx = createWorkflowContext(inv.context, { valueCodec, workflowName: inv.workflowName });

          try {
            const meta = unwrapSync("CoreDurableContext.metadata", () => inv.context.metadata());
            const decodedInput = decodeSchemaBytes(def._signature.input, meta.input);
            const result = await impl._durableBody(ctx, decodedInput);

            return encodeDurableResultToNativeAnswer(
              result,
              def._signature.output,
              def._signature.errors ?? [],
            );
          } catch (err) {
            if (err instanceof HorsiesSuspendSignal) {
              return { kind: "SUSPENDED" };
            }

            return {
              kind: "RAISED",
              errorType: err instanceof Error ? err.name : "Error",
              message: err instanceof Error ? err.message : String(err),
            };
          }
        })
      : null;

  const graphBuilder =
    graphMap.size > 0
      ? wrapNativeCallback<NativeGraphInvocation, NativeGraphAnswer>((inv) => {
          const key = `${inv.workflowName}@${inv.version}`;
          const impl = graphMap.get(key);

          if (impl === undefined || impl._graphBody === undefined) {
            return {
              ok: false,
              errorType: "Error",
              message: `graph workflow ${key} is not registered`,
            };
          }

          // SAFETY: public branded handle was constructed by this package with its internal metadata.
          const def = impl._definition as GraphDefinitionInternal<unknown, unknown>;

          try {
            const decodedInput = decodeSchemaBytes(def._signature.input, inv.input);
            const origin = parseOriginJson(inv.originJson);
            const rootOrigin = parseOriginJson(inv.rootOriginJson);

            const blueprintJson = buildGraphBlueprintJson(
              impl._graphBody,
              decodedInput,
              origin,
              rootOrigin,
            );

            return { ok: true, blueprintJson };
          } catch (err) {
            return {
              ok: false,
              errorType: err instanceof Error ? err.name : "Error",
              message: err instanceof Error ? err.message : String(err),
            };
          }
        })
      : null;

  const childStartHookCb =
    childStartHook !== undefined
      ? wrapNativeCallback<NativeChildHookInvocation, NativeChildHookAnswer>(async () => {
          try {
            await childStartHook();

            return { ok: true };
          } catch (err) {
            return {
              ok: false,
              cause: err instanceof Error ? err.message : String(err),
            };
          }
        })
      : null;

  const valueCodecCb =
    valueCodec !== undefined
      ? wrapNativeCallback<NativeCodecArg, NativeCodecAnswer>((arg) => {
          const ctx: CodecContext = {
            role: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ arg.role as CodecRole,
            root: parseCodecRootText(arg.root),
          };

          if (arg.op === "ENCODE") {
            const encoded = valueCodec.encode(arg.data, ctx);

            return { erased: false, data: encoded };
          }

          if (arg.op === "DECODE") {
            const decoded = valueCodec.decode(arg.data, ctx);

            if (decoded === undefined) {
              return { erased: true };
            }

            return { erased: false, data: decoded };
          }

          throw new HorsiesDefect("ValueCodec", `unknown codec op ${JSON.stringify(arg.op)}`);
        })
      : null;

  const typeCheckCb =
    schemaMap.size > 0
      ? wrapNativeCallback<NativeTypeCheckArg, NativeTypeCheckAnswer>((arg) => {
          const schema = schemaMap.get(arg.ownerKey);

          if (schema === undefined) {
            return { ok: true };
          }

          const mismatch = checkSchemaBytes(schema, arg.stored);

          return mismatch === null ? { ok: true } : { ok: false, detail: mismatch };
        })
      : null;

  return {
    ...(taskBody !== null ? { taskBody } : {}),
    ...(dbStepBody !== null ? { dbStepBody } : {}),
    ...(durableBody !== null ? { durableBody } : {}),
    ...(graphBuilder !== null ? { graphBuilder } : {}),
    ...(childStartHookCb !== null ? { childStartHook: childStartHookCb } : {}),
    ...(valueCodecCb !== null ? { valueCodec: valueCodecCb } : {}),
    ...(typeCheckCb !== null ? { typeCheck: typeCheckCb } : {}),
  };
}

// =============================================================================
// Wire request/reply helpers for Horsies app methods
// =============================================================================

function getTaskRefMeta(ref: TaskRunRef<unknown, unknown, unknown>): {
  readonly expected: string | null;
  readonly inputSchema?: Schema<unknown> | undefined;
  readonly outputSchema?: Schema<unknown> | undefined;
  readonly declaredErrors: readonly AnyErrorDefinition[];
  readonly isUntyped: boolean;
  readonly definition?: TaskDefinition<unknown, unknown, unknown> | undefined;
} {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const internal = ref as unknown as TaskRunRefInternal<unknown, unknown, unknown>;
  // SAFETY: public branded handle was constructed by this package with its internal metadata.
  const def = internal._definition as TaskDefinitionInternal<unknown, unknown, unknown> | undefined;

  if (internal._isUntyped || def === undefined) {
    const name = typeof ref.taskName === "string" && ref.taskName.length > 0 ? ref.taskName : null;

    return {
      expected: internal._isUntyped ? null : name,
      declaredErrors: [],
      isUntyped: true,
    };
  }

  return {
    expected: def.name,
    inputSchema: def._signature.input,
    outputSchema: def._signature.output,
    declaredErrors: def._signature.errors ?? [],
    isUntyped: false,
    definition: def,
  };
}

function getWorkflowRefMeta(ref: WorkflowRunRef<unknown, unknown, unknown>): {
  readonly expected: string | null;
  readonly inputSchema?: Schema<unknown> | undefined;
  readonly outputSchema?: Schema<unknown> | undefined;
  readonly declaredErrors: readonly AnyErrorDefinition[];
  readonly isUntyped: boolean;
  readonly definition?: WorkflowDefinition<unknown, unknown, unknown> | undefined;
} {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const internal = ref as unknown as WorkflowRunRefInternal<unknown, unknown, unknown>;

  // SAFETY: public branded handle was constructed by this package with its internal metadata.
  const def = internal._definition as
    | DurableFunctionDefinitionInternal<unknown, unknown, unknown>
    | GraphDefinitionInternal<unknown, unknown>
    | undefined;

  if (internal._isUntyped || def === undefined) {
    const name =
      typeof ref.workflowName === "string" && ref.workflowName.length > 0 ? ref.workflowName : null;

    return {
      expected: internal._isUntyped ? null : name,
      declaredErrors: [],
      isUntyped: true,
    };
  }

  return {
    expected: def.name,
    inputSchema: def._signature.input,
    outputSchema: def._signature.output,
    declaredErrors: def._signature.errors ?? [],
    isUntyped: false,
    definition: def,
  };
}

function encodeRetentionOption(
  retention: Retention | undefined,
  fallback: RetentionInternal | undefined,
): SendTaskReqItemRetention {
  // Stopgap until the sends read the `defaultRetention` of `Definitions`: a definition with no retention keeps 7 days.
  const ret = (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ retention as unknown as RetentionInternal | undefined) ?? fallback ?? { _kind: "PERIOD", _days: 7 };

  if (ret._kind === "FOREVER") {
    return { kind: "forever" };
  }

  return { kind: "days", days: ret._days ?? 1 };
}

function encodeDueOption(delay: Duration | Date | undefined): SendTaskReqItemDue {
  if (delay === undefined) {
    return { kind: "now" };
  }

  if (delay instanceof Date) {
    return { kind: "at", at: dateToMicros(delay) };
  }

  return { kind: "after", delay: durationToMicros(delay) };
}

function encodeTaskDeadlineOption(deadline: Deadline | undefined): SendTaskReqItemDeadline | null {
  if (deadline === undefined) {
    return null;
  }

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const d = deadline as unknown as Partial<DeadlineInternal> & {
    readonly _startBy?: Duration | Date | undefined;
  };

  const scope: "first_attempt" | "every_attempt" =
    d._scope === "BEFORE_EVERY_ATTEMPT" ? "every_attempt" : "first_attempt";

  if (d._kind === "AT" && d._instant !== undefined) {
    return { kind: "at", at: dateToMicros(d._instant), scope };
  }

  if (d._kind === "AFTER" && d._duration !== undefined) {
    return { kind: "after_due", after: durationToMicros(d._duration), scope };
  }

  if (d._startBy instanceof Date) {
    return { kind: "at", at: dateToMicros(d._startBy), scope };
  }

  if (d._startBy !== undefined) {
    return { kind: "after_due", after: durationToMicros(d._startBy), scope };
  }

  return null;
}

function encodeWorkflowDeadlineOption(
  deadline: Duration | Date | undefined,
): StartWorkflowReqItemDeadline {
  if (deadline === undefined) {
    return { kind: "of_version" };
  }

  if (deadline instanceof Date) {
    return { kind: "at", at: dateToMicros(deadline) };
  }

  return { kind: "after_due", after: durationToMicros(deadline) };
}

function encodeOnceOption(key: Once | undefined): SendTaskReqItemKey | null {
  if (key === undefined) {
    return null;
  }

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const o = key as unknown as OnceInternal;

  if (o._windowKind === "FOREVER") {
    return { key: o._key, keep: { kind: "forever" } };
  }

  return {
    key: o._key,
    keep: {
      kind: "window",
      keep: o._window !== undefined ? durationToMicros(o._window) : 0,
    },
  };
}

function encodeRunLimitOption(
  limit: RunLimitInternal | undefined,
  input: unknown,
): SendTaskReqItemRunLimit | null {
  if (limit === undefined) {
    return null;
  }

  if (limit._scope === "WHOLE_LIMIT") {
    return { kind: "whole", limit: limit.name };
  }

  if (limit._scope === "CREATING_RUN") {
    return { kind: "creating_run", limit: limit.name };
  }

  const keyValue = limit._keyFn !== undefined ? limit._keyFn(input) : "";

  return {
    kind: "input_field",
    limit: limit.name,
    field: limit._keyField ?? "key",
    value: UTF8_ENCODER.encode(JSON.stringify(keyValue)),
  };
}

type WireOriginLike =
  | { readonly kind: "sent_by_caller" }
  | { readonly kind: "scheduled_fire"; readonly schedule: string; readonly fireTime: number }
  | {
      readonly kind: "sent_by_run";
      readonly run: { readonly kind: "task" | "workflow"; readonly id: string };
      readonly step: number | null;
    }
  | {
      readonly kind: "rerun_of";
      readonly source: { readonly kind: "task" | "workflow"; readonly id: string };
    }
  | { readonly kind: "end_hook_of"; readonly run: string; readonly step: number | null };

function decodeWireOriginStruct(origin: WireOriginLike): Origin {
  switch (origin.kind) {
    case "sent_by_caller":
      return { kind: "SENT_BY_CALLER" };
    case "scheduled_fire":
      return {
        kind: "SCHEDULED_FIRE",
        schedule: origin.schedule,
        fireTime: microsToDate(origin.fireTime),
      };
    case "sent_by_run": {
      const run: TaskRunId | WorkflowRunId =
        origin.run.kind === "task"
          ? makeTaskRunIdFromUuid(origin.run.id)
          : makeWorkflowRunIdFromUuid(origin.run.id);

      return origin.step !== null
        ? { kind: "SENT_BY_RUN", run, step: origin.step }
        : { kind: "SENT_BY_RUN", run };
    }

    case "rerun_of": {
      const source: TaskRunId | WorkflowRunId =
        origin.source.kind === "task"
          ? makeTaskRunIdFromUuid(origin.source.id)
          : makeWorkflowRunIdFromUuid(origin.source.id);

      return { kind: "RERUN_OF", source };
    }

    case "end_hook_of": {
      const run = makeWorkflowRunIdFromUuid(origin.run);

      return origin.step !== null
        ? { kind: "END_HOOK_OF", run, step: origin.step }
        : { kind: "END_HOOK_OF", run };
    }
  }
}

type WireIdempotencyKeyLike =
  | { readonly kind: "decoded"; readonly text: string }
  | { readonly kind: "erased" }
  | null;

function decodeIdempotencyKeyField(
  raw: WireIdempotencyKeyLike,
  call: CallName,
): string | ValueErased | undefined {
  if (raw === null) {
    return undefined;
  }

  if (raw.kind === "decoded") {
    return raw.text;
  }

  return makeValueErased(call);
}

function decodeTaskStateAnswerRecord(ans: ReadTaskStateAns): TaskRunState {
  const run = ans.run;
  const queue = run.queue.kind === "named" ? run.queue.name : undefined;
  const state: TaskRunStateCode = ans.state.kind === "live" ? ans.state.facts.stateCode : "ENDED";
  const end: RunEndKind | undefined = ans.state.kind === "ended" ? ans.state.end.outcome : undefined;
  const idempotencyKey = decodeIdempotencyKeyField(run.idempotencyKey, "STATE");

  return {
    state,
    taskName: run.taskName,
    ...(queue !== undefined ? { queue } : {}),
    origin: decodeWireOriginStruct(run.origin),
    sentAt: microsToDate(run.sentAt),
    dueAt: microsToDate(run.dueAt),
    ...(run.deadline !== null ? { deadline: microsToDate(run.deadline) } : {}),
    ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
    operationKey: run.operationKey,
    priority: run.priority,
    limitPlace: ans.limitPlace,
    ...(run.traceId !== null ? { traceId: run.traceId } : {}),
    ...(end !== undefined ? { end } : {}),
  };
}

interface WireWorkflowDetailLike {
  readonly run: {
    readonly workflowRunId: string;
    readonly workflowName: string;
    readonly version: number;
    readonly form: "GRAPH" | "DURABLE_FUNCTION";
    readonly origin: WireOriginLike;
    readonly idempotencyKey: WireIdempotencyKeyLike;
    readonly stateCode: WorkflowRunStateCode;
    readonly allowedCommands: ReadonlyArray<WorkflowCommand>;
    readonly endKind: RunEndKind | null;
    readonly limitPlace: WorkflowRunState["limitPlace"];
    readonly pauseReason: "OPERATOR" | "RUN" | "PARENT" | null;
    readonly quarantine: {
      readonly id: bigint;
      readonly reason: Quarantine["reason"];
      readonly detail: string;
      readonly since: number;
    } | null;
    readonly pendingVersion: number | null;
    readonly endRequestedAt: number | null;
    readonly traceId: string | null;
    readonly startedAt: number;
    readonly dueAt: number;
    readonly deadline: number | null;
    readonly endWindowEndsAt: number | null;
  };
}

function decodeWorkflowStateAnswerRecord(
  detail: WireWorkflowDetailLike,
  call: CallName,
): WorkflowRunState {
  const run = detail.run;
  const idempotencyKey = decodeIdempotencyKeyField(run.idempotencyKey, call);

  let quarantine: Quarantine | undefined;

  if (run.quarantine !== null) {
    quarantine = {
      id: makeQuarantineIdFromParts(run.quarantine.id, run.workflowRunId),
      reason: run.quarantine.reason,
      detail: run.quarantine.detail,
      since: microsToDate(run.quarantine.since),
    };
  }

  return {
    state: run.stateCode,
    allowedCommands: new Set<WorkflowCommand>(run.allowedCommands),
    workflowName: run.workflowName,
    workflowVersion: run.version,
    form: run.form,
    origin: decodeWireOriginStruct(run.origin),
    startedAt: microsToDate(run.startedAt),
    dueAt: microsToDate(run.dueAt),
    ...(run.deadline !== null ? { deadline: microsToDate(run.deadline) } : {}),
    limitPlace: run.limitPlace,
    ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
    ...(run.pauseReason !== null ? { pauseReason: run.pauseReason } : {}),
    ...(quarantine !== undefined ? { quarantine } : {}),
    ...(run.endRequestedAt !== null ? { endRequestedAt: microsToDate(run.endRequestedAt) } : {}),
    ...(run.endWindowEndsAt !== null ? { endWindowEndsAt: microsToDate(run.endWindowEndsAt) } : {}),
    ...(run.pendingVersion !== null ? { pendingVersionMove: run.pendingVersion } : {}),
    ...(run.traceId !== null ? { traceId: run.traceId } : {}),
    ...(run.endKind !== null ? { end: run.endKind } : {}),
  };
}

/** The `NOT_READ` outcome of a refused read. A wire refusal that v10 gives no reason for is a defect of the core
 * contract: it throws `HorsiesDefect` with the call and the code. */
function notReadOfRefusal(meta: Uint8Array, call: string, ledger: LedgerSlot): NotRead {
  const refusal = refusalFromWireMeta(meta);

  switch (refusal.kind) {
    case "KEY_CONFLICT":
    case "SCHEDULE_NAME_TAKEN":
    case "DEFECT":
      throw new HorsiesDefect(call, `the core refused a read with ${refusal.kind}: ${refusal.detail}`);
    default:
      return makeOutcome("NOT_READ", { reason: refusal }, ledger, call);
  }
}

/** `NOT_READ` with the reason `VALUE_ERASED`: the stored value was erased by its codec. */
function notReadErased(call: CallName, ledger: LedgerSlot): NotRead<ValueErased> {
  return makeOutcome("NOT_READ", { reason: makeValueErased(call) }, ledger, call);
}

/** `STILL_OPEN` of a wait that timed out: the run is in `state`. */
function stillOpen<S extends TaskRunStateCode | WorkflowRunStateCode>(state: S, call: string, ledger: LedgerSlot): StillOpen<S> {
  return makeOutcome("STILL_OPEN", { state }, ledger, call);
}

function parseErrorData(dataBytes: Uint8Array | null): unknown {
  if (dataBytes === null || dataBytes.byteLength === 0) {
    return undefined;
  }

  return JSON.parse(UTF8_DECODER.decode(dataBytes));
}

/** A declared error of the run (flat, its code is its `kind`), an encoded error (an untyped ref), or `NOT_COMPLETED`
 * with a `SYSTEM_FAILURE` of the code. */
function decodeDeclaredOrSystemErrorOutcome(
  code: string,
  message: string | null,
  dataBytes: Uint8Array | null,
  declaredErrors: readonly AnyErrorDefinition[],
  endedAt: Date,
  isUntyped: boolean,
  call: CallName,
  ledger: LedgerSlot,
): unknown {
  if (isUntyped) {
    return makeEncodedErrorV9(code, dataBytes);
  }

  return reviveDeclaredOrSystemError(code, message ?? "", parseErrorData(dataBytes), declaredErrors, endedAt, ledger, call);
}

/** `NOT_COMPLETED` of a run that ended with a reason of horsies. */
function endedWith(
  kind: "SYSTEM_FAILURE" | "CANCELLED" | "DEADLINE_PASSED",
  code: string,
  detail: string,
  endedAt: Date,
  call: CallName,
  ledger: LedgerSlot,
): unknown {
  // SAFETY: the codes of the core for this end are the codes of the reason of its kind.
  return notCompleted(endReason(kind, code, detail, endedAt, call) as RunEndReason, ledger);
}

function decodeTaskWaitEnd(
  end: WaitTaskRunAnsEndedEnd,
  outputSchema: Schema<unknown> | undefined,
  declaredErrors: readonly AnyErrorDefinition[],
  isUntyped: boolean,
  ledger: LedgerSlot,
): unknown {
  const endedAt = microsToDate(end.endedAt);

  if (end.outcome === "COMPLETED") {
    if (end.result !== null && end.result.kind === "erased") {
      return notReadErased("WAIT", ledger);
    }

    const raw = end.result !== null && end.result.kind === "decoded" ? end.result.value : UTF8_ENCODER.encode("null");

    if (isUntyped || outputSchema === undefined) {
      return completed(makeEncodedValueV9(raw));
    }

    return completed(decodeSchemaBytes(outputSchema, raw));
  }

  if (end.outcome === "CANCELLED") {
    const cause = end.cause.kind === "cancel" ? end.cause.cause : "TASK_RUN_CANCELLED_BY_OPERATOR";

    return endedWith("CANCELLED", cause, "the task run was cancelled", endedAt, "WAIT", ledger);
  }

  if (end.outcome === "DEADLINE_PASSED") {
    const cause = end.cause.kind === "deadline" ? end.cause.cause : "DEADLINE_PASSED_BEFORE_ATTEMPT";

    return endedWith("DEADLINE_PASSED", cause, "the deadline of the task run passed", endedAt, "WAIT", ledger);
  }

  if (end.errorData !== null && end.errorData.kind === "erased") {
    return notReadErased("WAIT", ledger);
  }

  const dataBytes = end.errorData !== null && end.errorData.kind === "decoded" ? end.errorData.value : null;

  if (end.cause.kind === "declared_error") {
    return decodeDeclaredOrSystemErrorOutcome(end.cause.error.code, end.errorMessage, dataBytes, declaredErrors, endedAt, isUntyped, "WAIT", ledger);
  }

  if (end.cause.kind === "built_in") {
    return endedWith("SYSTEM_FAILURE", end.cause.code, end.errorMessage ?? "", endedAt, "WAIT", ledger);
  }

  return decodeDeclaredOrSystemErrorOutcome(end.errorCode ?? "UNHANDLED_EXCEPTION", end.errorMessage, dataBytes, declaredErrors, endedAt, isUntyped, "WAIT", ledger);
}

function decodeWorkflowWaitEnd(
  detail: WaitWorkflowRunAnsEndedDetail,
  outputSchema: Schema<unknown> | undefined,
  declaredErrors: readonly AnyErrorDefinition[],
  isUntyped: boolean,
  ledger: LedgerSlot,
): unknown {
  const end = detail.end;

  if (end === null) {
    throw new HorsiesDefect("app.wait", "the core answered a workflow run end with no end payload");
  }

  switch (end.kind) {
    case "completed": {
      if (end.value !== null && end.value.kind === "erased") {
        return notReadErased("WAIT", ledger);
      }

      const raw = end.value !== null && end.value.kind === "decoded" ? end.value.value : UTF8_ENCODER.encode("null");

      if (isUntyped || outputSchema === undefined) {
        return completed(makeEncodedValueV9(raw));
      }

      return completed(decodeSchemaBytes(outputSchema, raw));
    }

    case "failed": {
      if (end.data !== null && end.data.kind === "erased") {
        return notReadErased("WAIT", ledger);
      }

      const dataBytes = end.data !== null && end.data.kind === "decoded" ? end.data.value : null;

      return decodeDeclaredOrSystemErrorOutcome(end.code, end.message, dataBytes, declaredErrors, microsToDate(end.endedAt), isUntyped, "WAIT", ledger);
    }

    case "system_failure": {
      const code: BuiltInCode | WorkflowFailureCause = end.code.kind === "built_in" ? end.code.code : end.code.cause;

      return endedWith("SYSTEM_FAILURE", code, end.message ?? "", microsToDate(end.endedAt), "WAIT", ledger);
    }

    case "cancelled":
      return endedWith("CANCELLED", end.cause, "the workflow run was cancelled", microsToDate(end.endedAt), "WAIT", ledger);

    case "deadline_passed":
      return endedWith("DEADLINE_PASSED", end.cause, "the deadline of the workflow run passed", microsToDate(end.endedAt), "WAIT", ledger);

    case "end_join_not_met":
      return notCompleted(
        {
          kind: "END_JOIN_NOT_MET" as const,
          code: "END_JOIN_NOT_MET" as const,
          retry: "NEVER" as const,
          subject: { call: "WAIT" as const },
          detail: "every node ended and the completion join did not hold",
          notCompleted: end.notCompleted,
          total: end.total,
          endedAt: microsToDate(end.endedAt),
        },
        ledger,
      );

    case "end_join_not_met_erased":
      return notReadErased("WAIT", ledger);
  }
}

function decodeAttemptEnd(
  item: ReadAttemptsAnsAttemptsItem,
): AttemptCompleted | AttemptFailed | AttemptEndedByHorsies | AttemptCancelled {
  const endedAt = item.endedAt !== null ? microsToDate(item.endedAt) : new Date(0);
  const cause = item.cause;

  if (cause.kind === "no_cause") {
    return { kind: "ATTEMPT_COMPLETED", endedAt };
  }

  if (cause.kind === "declared_error") {
    const rawData = item.errorData !== null && item.errorData.kind === "decoded" ? item.errorData.value : null;

    return { kind: "ATTEMPT_FAILED", error: makeEncodedErrorV9(cause.error.code, rawData), endedAt };
  }

  if (cause.kind === "cancel" || cause.kind === "stopped_at_stop_request") {
    const cancelCause = cause.kind === "cancel" ? cause.cause : ("TASK_RUN_CANCELLED_BY_OPERATOR" as const);

    return { kind: "ATTEMPT_CANCELLED", cause: cancelCause, endedAt };
  }

  const code: BuiltInCode = cause.kind === "built_in" ? cause.code : "UNHANDLED_EXCEPTION";

  return { kind: "ATTEMPT_ENDED_BY_HORSIES", code, endedBy: item.endedBy === "RECOVERY" ? "RECOVERY" : "WORKER", endedAt };
}

function decodeStepFacts(item: ReadStepsAnsItemsItem | ReadStepAns): StepFacts {
  let run: TaskRunId | WorkflowRunId | undefined;

  if (item.taskRunId !== null) {
    run = makeTaskRunIdFromUuid(item.taskRunId);
  } else if (item.childWorkflowRunId !== null) {
    run = makeWorkflowRunIdFromUuid(item.childWorkflowRunId);
  } else if (item.targetWorkflowRunId !== null) {
    run = makeWorkflowRunIdFromUuid(item.targetWorkflowRunId);
  }

  return {
    number: item.stepSeq,
    ...(item.nodeId !== null ? { node: item.nodeId } : {}),
    kind: item.kind,
    state: item.state,
    ...(run !== undefined ? { run } : {}),
    recordedAt: microsToDate(item.recordedAt),
    ...(item.end !== null ? { end: item.end } : {}),
  };
}

function decodeStepOutcome(
  out: ReadStepAnsOutcome | null,
  endedAt: Date,
  outputSchema: Schema<unknown>,
  declaredErrors: readonly AnyErrorDefinition[],
  call: CallName,
): { readonly erased: true } | { readonly erased: false; readonly outcome: unknown } {
  if (out === null) {
    return { erased: false, outcome: undefined };
  }

  switch (out.kind) {
    case "succeeded":
      if (out.value.kind === "erased") {
        return { erased: true };
      }

      return { erased: false, outcome: completed(decodeSchemaBytes(outputSchema, out.value.value)) };
    case "failed": {
      if (out.data !== null && out.data.kind === "erased") {
        return { erased: true };
      }

      const dataBytes = out.data !== null && out.data.kind === "decoded" ? out.data.value : null;

      return {
        erased: false,
        outcome: decodeDeclaredOrSystemErrorOutcome(out.code, out.message, dataBytes, declaredErrors, endedAt, false, call, undefined),
      };
    }

    case "signal_consumed": {
      if (out.payload !== null && out.payload.kind === "erased") {
        return { erased: true };
      }

      const raw = out.payload !== null && out.payload.kind === "decoded" ? out.payload.value : UTF8_ENCODER.encode("null");

      return { erased: false, outcome: completed(decodeSchemaBytes(outputSchema, raw)) };
    }

    case "system_failure": {
      const code: BuiltInCode | WorkflowFailureCause = out.code.kind === "built_in" ? out.code.code : out.code.cause;

      return { erased: false, outcome: endedWith("SYSTEM_FAILURE", code, out.message ?? "", endedAt, call, undefined) };
    }

    case "cancelled":
      return { erased: false, outcome: endedWith("CANCELLED", out.cause, "the step was cancelled", endedAt, call, undefined) };

    case "deadline_passed":
      return { erased: false, outcome: endedWith("DEADLINE_PASSED", out.cause, "the deadline of the step passed", endedAt, call, undefined) };

    case "end_join_not_met":
      return {
        erased: false,
        outcome: notCompleted(
          {
            kind: "END_JOIN_NOT_MET" as const,
            code: "END_JOIN_NOT_MET" as const,
            retry: "NEVER" as const,
            subject: { call },
            detail: "every node ended and the completion join did not hold",
            notCompleted: out.notCompleted,
            total: out.total,
            endedAt,
          },
          undefined,
        ),
      };

    case "end_join_not_met_erased":
      return { erased: true };
    case "node_skipped":
      return {
        erased: false,
        outcome: notCompleted(
          {
            kind: "NODE_SKIPPED" as const,
            code: "NODE_SKIPPED" as const,
            retry: "NEVER" as const,
            subject: { call },
            detail: "the join of the node can no longer hold",
            node: out.node,
          },
          undefined,
        ),
      };

    case "child_step_released":
      return {
        erased: false,
        outcome: notCompleted(
          {
            kind: "CHILD_STEP_RELEASED" as const,
            code: "CHILD_STEP_RELEASED" as const,
            retry: "NEVER" as const,
            subject: { call },
            detail: "the parent run ended and released the child run",
            child: makeWorkflowRunIdFromUuid(out.child),
            releasedAt: microsToDate(out.releasedAt),
          },
          undefined,
        ),
      };
  }
}

function buildSignalAnswer<R>(
  runId: WorkflowRunId,
  delivery: SignalDelivery,
  buffered: number | null,
  retentionClassId: number,
  dedupDigest: string,
  replySchema: Schema<R> | undefined,
): SignalSent | SignalAwaitingReply<R> {
  const base: SignalSent = {
    run: runId,
    delivery,
    ...(delivery === "BUFFERED" && buffered !== null ? { buffered } : {}),
  };

  if (replySchema === undefined) {
    return base;
  }

  const awaiting: SignalAwaitingReplyInternal<R> = {
    ...base,
    [brand]: "SignalAwaitingReply",
    _retentionClassId: retentionClassId,
    _dedupDigest: dedupDigest,
    _replySchema: replySchema,
  };

  return Object.freeze(awaiting);
}

function decodeSignalAnswerObject<R>(
  ans: SignalWorkflowAns,
  runId: WorkflowRunId,
  replySchema: Schema<R> | undefined,
): SignalSent | SignalAwaitingReply<R> {
  const rcId = ans.sent.receiver.retentionClassId;
  const dd = ans.sent.dedupDigest;

  if (ans.kind === "accepted") {
    const delivery: SignalDelivery = ans.delivery.kind === "delivered" ? "DELIVERED" : "BUFFERED";

    return buildSignalAnswer(runId, delivery, ans.buffered, rcId, dd, replySchema);
  }

  if (ans.kind === "already_applied") {
    const delivery: SignalDelivery = ans.delivery.kind === "delivered" ? "DELIVERED" : "BUFFERED";

    return buildSignalAnswer(runId, delivery, ans.buffered, rcId, dd, replySchema);
  }

  return buildSignalAnswer(runId, "DUPLICATE", null, rcId, dd, replySchema);
}

function decodeSignalOrStartAnswerObject<I, O, E, R>(
  ans: SignalOrStartWorkflowAns,
  workflow: WorkflowDefinition<I, O, E>,
  replySchema: Schema<R> | undefined,
): {
  readonly run: WorkflowRunRef<I, O, E>;
  readonly started: boolean;
  readonly signal: SignalSent | SignalAwaitingReply<R>;
} {
  if (ans.kind === "started_with_signal") {
    const runId = makeWorkflowRunIdFromUuid(ans.run);
    const delivery: SignalDelivery = ans.delivery.kind === "delivered" ? "DELIVERED" : "BUFFERED";

    const signal = buildSignalAnswer(
      runId,
      delivery,
      ans.buffered,
      ans.sent.receiver.retentionClassId,
      ans.sent.dedupDigest,
      replySchema,
    );

    return {
      run: workflow.ref(runId),
      started: true,
      signal,
    };
  }

  const runId = makeWorkflowRunIdFromUuid(ans.run);
  const signal = decodeSignalAnswerObject(ans.signal, runId, replySchema);

  return {
    run: workflow.ref(runId),
    started: false,
    signal,
  };
}

function decodeCallAnswerAppliedOutcomeFallback(
  outcome: CallAnswerAnsAppliedOutcome,
  targetDef?: unknown,
  signalDef?: unknown,
): unknown {
  const makeTaskRef = (uuid: string) =>
    targetDef !== undefined
      ? makeTaskRunRef(makeTaskRunIdFromUuid(uuid), targetDef)
      : TaskRunRefValue.ofId(makeTaskRunIdFromUuid(uuid));

  const makeWfRef = (uuid: string) =>
    targetDef !== undefined
      ? makeWorkflowRunRef(makeWorkflowRunIdFromUuid(uuid), targetDef)
      : WorkflowRunRefValue.ofId(makeWorkflowRunIdFromUuid(uuid));

  const replySchema = (/* SAFETY: schema runtime validator guarantees the value conforms to the declared type. */ signalDef as { readonly _replySchema?: Schema<unknown> } | undefined)?._replySchema;

  switch (outcome.kind) {
    case "task_sent":
      return {
        run: makeTaskRef(outcome.run),
        replayed: false,
      };
    case "task_rerun_applied":
      return {
        run: makeTaskRef(outcome.run),
        replayed: false,
      };
    case "task_key_replayed":
      return {
        run: makeTaskRef(outcome.run),
        replayed: true,
      };
    case "task_batch_applied":
      return {
        answers: outcome.items.map((it) => ({
          run: makeTaskRef(it.run),
          replayed: it.replayed,
        })),
      };
    case "workflow_started":
      return {
        run: makeWfRef(outcome.run),
        replayed: false,
      };
    case "workflow_rerun_applied":
      return {
        run: makeWfRef(outcome.run),
        replayed: false,
      };
    case "workflow_key_replayed":
      return {
        run: makeWfRef(outcome.run),
        replayed: true,
      };
    case "workflow_batch_applied":
      return {
        answers: outcome.items.map((it) => ({
          run: makeWfRef(it.run),
          replayed: it.replayed,
        })),
      };
    case "signal_sent":
      return decodeSignalAnswerObject(
        outcome.answer,
        makeWorkflowRunIdFromUuid(outcome.receiver.run),
        replySchema,
      );
    case "run_started_with_signal": {
      const runId = makeWorkflowRunIdFromUuid(outcome.run.run);
      const delivery: SignalDelivery = outcome.delivery.kind === "delivered" ? "DELIVERED" : "BUFFERED";

      return {
        run: makeWfRef(outcome.run.run),
        started: true,
        signal: buildSignalAnswer(
          runId,
          delivery,
          outcome.buffered,
          outcome.sent.receiver.retentionClassId,
          outcome.sent.dedupDigest,
          replySchema,
        ),
      };
    }

    case "signaled_open_run": {
      const runId = makeWorkflowRunIdFromUuid(outcome.run.run);

      return {
        run: WorkflowRunRefValue.ofId(runId),
        started: false,
        signal: decodeSignalAnswerObject(outcome.answer, runId, undefined),
      };
    }
  }
}

function parseQuarantineEventSeq(text: string): bigint {
  const parsed = unwrapSync("parseQuarantineId", () => getAddon().parseQuarantineId(text));

  if (parsed.ok && parsed.eventSeq !== null && parsed.eventSeq !== undefined) {
    return parsed.eventSeq;
  }

  throw new HorsiesDefect("unblock", `invalid QuarantineId ${JSON.stringify(text)}`);
}

// =============================================================================
// Client configuration JSON serializer matching bridge/src/parse_config.rs
// =============================================================================

function durationOrDefaultUs(value: Duration | undefined, defaultSeconds: number): number {
  return value !== undefined ? durationToMicros(value) : defaultSeconds * US_PER_SECOND;
}

function serializeAppConfigForBridge(
  config: {
    readonly database: Database;
    readonly worker?: Worker | undefined;
    readonly scheduler?: Scheduler | undefined;
    readonly appDatabases?: readonly AppDatabase[] | undefined;
    readonly telemetry?: Telemetry | undefined;
    readonly refuseSendsAndStarts?: boolean | undefined;
  },
  definitions: Definitions,
): string {
  const appDatabases: Record<string, unknown> = {};

  if (config.appDatabases !== undefined) {
    for (const entry of config.appDatabases) {
      const wake =
        entry.relayWake.kind === "LISTEN_ON_DATABASE_URL"
          ? { kind: "LISTEN_ON_DATABASE_URL" }
          : entry.relayWake.kind === "LISTEN_ON_SESSION_URL"
            ? { kind: "LISTEN_ON_SESSION_URL", session_url: entry.relayWake.url }
            : { kind: "POLL", every_ms: durationToMs(entry.relayWake.every) };

      appDatabases[entry.name] = {
        kind: "SEPARATE",
        url: entry.url,
        schema: entry.schema ?? "public",
        relay_wake: wake,
      };
    }
  }

  let workerDto: unknown = null;

  if (config.worker !== undefined) {
    const w = config.worker;
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const defs = definitions as unknown as DefinitionsInternal;
    const queueMap = new Map<string, QueueInternal>();

    for (const t of defs._tasks) {
      if (t._kind === "TASK") {
        const qi = (/* SAFETY: public branded handle was constructed by this package with its internal metadata. */ t._definition as TaskDefinitionInternal<unknown, unknown, unknown>)._execution
          ._queue;

        queueMap.set(qi.name, qi);
      }
    }

    for (const wf of defs._workflows) {
      const qi = wf._definition._execution._queue;

      queueMap.set(qi.name, qi);
    }

    const serializeShared = (
      s: Worker["sharedAsync"] | Worker["sharedThread"],
    ): Record<string, unknown> | null => {
      if (s === undefined) {
        return null;
      }

      return {
        count: s.count,
        seats_per_process: s.seatsPerProcess,
        max_drain_time_us: durationToMicros(s.maxDrainTime),
        database_step_connections: s.databaseStepConnections ?? null,
        recycle_after_count: s.recycleAfterCount ?? null,
        recycle_above_memory_bytes: s.recycleAboveMemoryBytes ?? null,
      };
    };

    workerDto = {
      name: w.name,
      queues: [...queueMap.values()].map((q) => ({
        name: q.name,
        priority: q._priority,
        cap: q._cap._limit,
      })),
      launch: {
        command: {
          program: process.execPath,
          args: process.argv.slice(1),
        },
        preload: null,
        log_level: "INFO",
      },
      isolated:
        w.isolated !== undefined
          ? {
              count: w.isolated.count,
              recycle_after_count: w.isolated.recycleAfterCount ?? null,
              recycle_above_memory_bytes: w.isolated.recycleAboveMemoryBytes ?? null,
            }
          : null,
      shared_async: serializeShared(w.sharedAsync),
      shared_thread: serializeShared(w.sharedThread),
      workflows:
        w.workflows !== undefined
          ? {
              wake_up_crash_limit: w.workflows.wakeUpCrashLimit,
              wake_up_time_limit_us: durationOrDefaultUs(
                w.workflows.wakeUpTimeLimit,
                CLIENT_DEFAULTS.workflowPolicy.wakeUpTimeLimitSeconds,
              ),
              wake_up_time_slice_us: durationOrDefaultUs(
                w.workflows.wakeUpTimeSlice,
                CLIENT_DEFAULTS.workflowPolicy.wakeUpTimeSliceSeconds,
              ),
              linger_us: durationOrDefaultUs(
                w.workflows.linger,
                CLIENT_DEFAULTS.workflowPolicy.lingerSeconds,
              ),
            }
          : null,
      prefetch_buffer: w.prefetchBuffer ?? 0,
      child_process_start_timeout_us:
        w.childProcessStart !== undefined ? durationToMicros(w.childProcessStart.maxDuration) : null,
      claim_lease_us: durationOrDefaultUs(w.claimLease, CLIENT_DEFAULTS.worker.claimLeaseSeconds),
      beat_interval_us: durationOrDefaultUs(
        w.beatInterval,
        CLIENT_DEFAULTS.worker.beatIntervalSeconds,
      ),
      self_stop_after_us: durationOrDefaultUs(
        w.selfStopAfter,
        CLIENT_DEFAULTS.worker.selfStopAfterSeconds,
      ),
      liveness_margin_us: durationOrDefaultUs(
        w.livenessMargin,
        CLIENT_DEFAULTS.worker.livenessMarginSeconds,
      ),
      shutdown_wait_limit_us: durationOrDefaultUs(
        w.shutdownWaitLimit,
        CLIENT_DEFAULTS.worker.shutdownWaitLimitSeconds,
      ),
      parent_cpu: w.parentCpu ?? "SHARED",
    };
  }

  const schedulerDto =
    config.scheduler !== undefined
      ? {
          check_interval_us: durationOrDefaultUs(
            config.scheduler.checkInterval,
            CLIENT_DEFAULTS.scheduler.checkIntervalSeconds,
          ),
        }
      : null;

  const telemetryDto = {
    logs: config.telemetry?.logs ?? "TEXT",
    metrics_port: config.telemetry?.metricsPort ?? null,
    otlp_trace: config.telemetry?.otlpTraceEndpoint ?? null,
  };

  return JSON.stringify({
    database: serializeDatabaseConfig(config.database),
    app_databases: appDatabases,
    worker: workerDto,
    scheduler: schedulerDto,
    telemetry: telemetryDto,
    sends_and_starts_allowed: !(config.refuseSendsAndStarts ?? false),
  });
}

// =============================================================================
// createHorsiesApp
// =============================================================================

/** Construct a full `Horsies` client app bound to a `NativeCoreClient`. */
export function createHorsiesApp(
  client: NativeCoreClient,
  definitions: Definitions,
  options: {
    /** The ledger of the body that owns this app (`attempt.app`, the workflow context); absent: an app outside a body. */
    readonly ledger?: LedgerSlot | undefined;
    readonly valueCodec?: ValueCodec | undefined;
    readonly replayTestFn?:
      | ((maxRuns: number) => Promise<Ok<ReplayReport> | InvalidCall | DeployError | TransientError>)
      | undefined;
  },
): HorsiesApp {
  const ledger: LedgerSlot = options.ledger;
  const noticeHandlers = new Map<string, (event: FeedEvent) => void>();
  const schedules = createSchedules(client, { valueCodec: options.valueCodec });
  const queues = createQueues(client);
  const limits = createLimits(client);
  const feed = createFeed(client);

  const ops = createOps(client, definitions, {
    valueCodec: options.valueCodec,
    replayTestFn: options.replayTestFn,
    onNoticeRegister: (name, handler) => {
      noticeHandlers.set(name, handler);
    },
  });

  const app: HorsiesApp = {
    schedules,
    queues,
    limits,
    feed,
    ops,

    async send<I, O, E>(
      task: TaskDefinition<I, O, E>,
      input: NoInfer<I>,
      sendOptions?: {
        readonly deadline?: Deadline | undefined;
        readonly delay?: Duration | Date | undefined;
        readonly priority?: number | undefined;
        readonly retention?: Retention | undefined;
        readonly queue?: Queue | undefined;
        readonly key?: Once | undefined;
      },
    ): Promise<never> {
      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const def = task as unknown as TaskDefinitionInternal<I, O, E>;
      let inputBytes: Uint8Array;
      let runLimit: SendTaskReqItemRunLimit | null;

      try {
        inputBytes = encodeSchemaBytes(def._signature.input, input);
        runLimit = encodeRunLimitOption(def._runLimit, input);
      } catch (err) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return makeInvalidCall(
          "INPUT_REFUSED",
          "SEND",
          err instanceof Error ? err.message : String(err),
          "input",
        ) as never;
      }

      const call = encodeSendTask({
        task: { name: task.name },
        trace: null,
        item: {
          input: inputBytes,
          priority: sendOptions?.priority ?? null,
          queue: sendOptions?.queue?.name ?? null,
          retention: encodeRetentionOption(sendOptions?.retention, def._retention),
          due: encodeDueOption(sendOptions?.delay),
          deadline: encodeTaskDeadlineOption(sendOptions?.deadline),
          key: encodeOnceOption(sendOptions?.key),
          runLimit,
        },
      });

      const reply = await unwrapAsync("app.send", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, (repaired): Sent<TaskRunRef<I, O, E>> => {
          if (repaired.call === "send_task") {
            const item = repaired.answer.item;

            return {
              run: task.ref(makeTaskRunIdFromUuid(item.run)),
              replayed: item.kind === "replayed",
            };
          }

          throw new HorsiesDefect("repeat", `unexpected repaired call ${repaired.call} for SEND`);
        }) as never;
      }

      const ans = decodeSendTaskAnswer(reply.meta, reply.values);

      // SAFETY: runtime discriminant and codec validation match the narrowed result type.
      return ok<Sent<TaskRunRef<I, O, E>>>({
        run: task.ref(makeTaskRunIdFromUuid(ans.item.run)),
        replayed: ans.item.kind === "replayed",
      }) as never;
    },

    async start<I, O, E>(
      workflow: WorkflowDefinition<I, O, E>,
      input: NoInfer<I>,
      startOptions?: {
        readonly deadline?: Duration | undefined;
        readonly delay?: Duration | Date | undefined;
        readonly priority?: number | undefined;
        readonly retention?: Retention | undefined;
        readonly key?: Once | undefined;
      },
    ): Promise<never> {
      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const def = workflow as unknown as
        | DurableFunctionDefinitionInternal<I, O, E>
        | GraphDefinitionInternal<I, O>;

      let inputBytes: Uint8Array;
      let runLimit: SendTaskReqItemRunLimit | null;

      try {
        inputBytes = encodeSchemaBytes(def._signature.input, input);
        runLimit = encodeRunLimitOption(def._runLimit, input);
      } catch (err) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return makeInvalidCall(
          "INPUT_REFUSED",
          "START",
          err instanceof Error ? err.message : String(err),
          "input",
        ) as never;
      }

      const call = encodeStartWorkflow({
        workflow: { name: workflow.name, version: workflow.version },
        trace: null,
        item: {
          input: inputBytes,
          priority: startOptions?.priority ?? null,
          retention: encodeRetentionOption(startOptions?.retention, def._retention),
          due: encodeDueOption(startOptions?.delay),
          deadline: encodeWorkflowDeadlineOption(startOptions?.deadline),
          key: encodeOnceOption(startOptions?.key),
          runLimit,
        },
      });

      const reply = await unwrapAsync("app.start", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, (repaired): Started<WorkflowRunRef<I, O, E>> => {
          if (repaired.call === "start_workflow") {
            const item = repaired.answer.answer.item;

            return {
              run: workflow.ref(makeWorkflowRunIdFromUuid(item.run)),
              replayed: item.kind === "replayed",
            };
          }

          throw new HorsiesDefect("repeat", `unexpected repaired call ${repaired.call} for START`);
        }) as never;
      }

      const ans = decodeStartWorkflowAnswer(reply.meta, reply.values);
      const item = ans.answer.item;

      // SAFETY: runtime discriminant and codec validation match the narrowed result type.
      return ok<Started<WorkflowRunRef<I, O, E>>>({
        run: workflow.ref(makeWorkflowRunIdFromUuid(item.run)),
        replayed: item.kind === "replayed",
      }) as never;
    },

    async sendBatch<I, O, E>(
      task: TaskDefinition<I, O, E>,
      items: readonly BatchItem<NoInfer<I>, Deadline>[],
    ) {
      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const def = task as unknown as TaskDefinitionInternal<I, O, E>;
      const wireItems: SendTaskBatchReqItemsItem[] = [];

      for (const item of items) {
        try {
          const inputBytes = encodeSchemaBytes(def._signature.input, item.input);
          const runLimit = encodeRunLimitOption(def._runLimit, item.input);

          wireItems.push({
            input: inputBytes,
            priority: item.priority ?? null,
            queue: item.queue?.name ?? null,
            retention: encodeRetentionOption(item.retention, def._retention),
            due: encodeDueOption(item.delay),
            deadline: encodeTaskDeadlineOption(item.deadline),
            key: encodeOnceOption(item.key),
            runLimit,
          });
        } catch (err) {
          return makeInvalidCall(
            "INPUT_REFUSED",
            "SEND_BATCH",
            err instanceof Error ? err.message : String(err),
            "items",
          );
        }
      }

      const call = encodeSendTaskBatch({
        task: { name: task.name },
        trace: null,
        items: wireItems,
      });

      const reply = await unwrapAsync("app.sendBatch", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(
          reply.meta,
          (repaired): BatchSent<Sent<TaskRunRef<I, O, E>>> => {
            if (repaired.call === "send_task_batch") {
              return {
                kind: "BATCH_SENT",
                answers: repaired.answer.items.map((it) => ({
                  run: task.ref(makeTaskRunIdFromUuid(it.run)),
                  replayed: it.kind === "replayed",
                })),
              };
            }

            throw new HorsiesDefect(
              "repeat",
              `unexpected repaired call ${repaired.call} for SEND_BATCH`,
            );
          },
        ) as never;
      }

      const ans = decodeSendTaskBatchAnswer(reply.meta, reply.values);

      return ok<BatchSent<Sent<TaskRunRef<I, O, E>>>>({
        kind: "BATCH_SENT",
        answers: ans.items.map((it) => ({
          run: task.ref(makeTaskRunIdFromUuid(it.run)),
          replayed: it.kind === "replayed",
        })),
      });
    },

    async startBatch<I, O, E>(
      workflow: WorkflowDefinition<I, O, E>,
      items: readonly BatchItem<NoInfer<I>, Duration>[],
    ) {
      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const def = workflow as unknown as
        | DurableFunctionDefinitionInternal<I, O, E>
        | GraphDefinitionInternal<I, O>;

      const wireItems: StartWorkflowBatchReqItemsItem[] = [];

      for (const item of items) {
        try {
          const inputBytes = encodeSchemaBytes(def._signature.input, item.input);
          const runLimit = encodeRunLimitOption(def._runLimit, item.input);

          wireItems.push({
            input: inputBytes,
            priority: item.priority ?? null,
            retention: encodeRetentionOption(item.retention, def._retention),
            due: encodeDueOption(item.delay),
            deadline: encodeWorkflowDeadlineOption(item.deadline),
            key: encodeOnceOption(item.key),
            runLimit,
          });
        } catch (err) {
          return makeInvalidCall(
            "INPUT_REFUSED",
            "START_BATCH",
            err instanceof Error ? err.message : String(err),
            "items",
          );
        }
      }

      const call = encodeStartWorkflowBatch({
        workflow: { name: workflow.name, version: workflow.version },
        trace: null,
        items: wireItems,
      });

      const reply = await unwrapAsync("app.startBatch", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(
          reply.meta,
          (repaired): BatchSent<Started<WorkflowRunRef<I, O, E>>> => {
            if (repaired.call === "start_workflow_batch") {
              return {
                kind: "BATCH_SENT",
                answers: repaired.answer.answer.items.map((it) => ({
                  run: workflow.ref(makeWorkflowRunIdFromUuid(it.run)),
                  replayed: it.kind === "replayed",
                })),
              };
            }

            throw new HorsiesDefect(
              "repeat",
              `unexpected repaired call ${repaired.call} for START_BATCH`,
            );
          },
        ) as never;
      }

      const ans = decodeStartWorkflowBatchAnswer(reply.meta, reply.values);

      return ok<BatchSent<Started<WorkflowRunRef<I, O, E>>>>({
        kind: "BATCH_SENT",
        answers: ans.answer.items.map((it) => ({
          run: workflow.ref(makeWorkflowRunIdFromUuid(it.run)),
          replayed: it.kind === "replayed",
        })),
      });
    },

    async signal<N extends string, P, R>(
      run: WorkflowRunRef<unknown, unknown, unknown>,
      signalDef: SignalDefinition<N, P, R>,
      payload: NoInfer<P>,
      sigOptions?: { readonly matchKey?: string | undefined; readonly dedupKey?: string | undefined },
    ) {
      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const sigInternal = signalDef as unknown as SignalDefinitionInternal<N, P, R>;
      let payloadBytes: Uint8Array;

      try {
        payloadBytes = encodeSchemaBytes(sigInternal._payloadSchema, payload);
      } catch (err) {
        return makeInvalidCall(
          "PAYLOAD_REFUSED",
          "SIGNAL",
          err instanceof Error ? err.message : String(err),
          "payload",
        );
      }

      const refMeta = getWorkflowRefMeta(run);

      const call = encodeSignalWorkflow({
        run: workflowRunIdToUuid(run.id),
        workflow: refMeta.expected ?? "",
        signal: {
          name: signalDef.name,
          payload: payloadBytes,
          matchKey: sigOptions?.matchKey ?? null,
          dedupKey: sigOptions?.dedupKey ?? null,
        },
      });

      const reply = await unwrapAsync("app.signal", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: public branded handle was constructed by this package with its internal metadata.
        return decodeWireRefusal(reply.meta, (repaired) => {
          if (repaired.call === "signal_workflow") {
            return decodeSignalAnswerObject(repaired.answer, run.id, sigInternal._replySchema);
          }

          throw new HorsiesDefect("repeat", `unexpected repaired call ${repaired.call} for SIGNAL`);
        }) as never;
      }

      const ans = decodeSignalWorkflowAnswer(reply.meta, reply.values);

      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      return ok(decodeSignalAnswerObject(ans, run.id, sigInternal._replySchema)) as never;
    },

    async signalOrStart<I, O, E, N extends string, P, R>(
      workflow: WorkflowDefinition<I, O, E>,
      input: NoInfer<I>,
      signalDef: SignalDefinition<N, P, R>,
      payload: NoInfer<P>,
      sosOptions: {
        readonly deadline?: Duration | undefined;
        readonly delay?: Duration | Date | undefined;
        readonly priority?: number | undefined;
        readonly retention?: Retention | undefined;
        readonly key: Once;
        readonly matchKey?: string | undefined;
        readonly dedupKey?: string | undefined;
      },
    ) {
      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const wfDef = workflow as unknown as
        | DurableFunctionDefinitionInternal<I, O, E>
        | GraphDefinitionInternal<I, O>;

      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const sigInternal = signalDef as unknown as SignalDefinitionInternal<N, P, R>;
      let inputBytes: Uint8Array;
      let payloadBytes: Uint8Array;
      let runLimit: SendTaskReqItemRunLimit | null;

      try {
        inputBytes = encodeSchemaBytes(wfDef._signature.input, input);
        runLimit = encodeRunLimitOption(wfDef._runLimit, input);
      } catch (err) {
        return makeInvalidCall(
          "INPUT_REFUSED",
          "SIGNAL_OR_START",
          err instanceof Error ? err.message : String(err),
          "input",
        );
      }

      try {
        payloadBytes = encodeSchemaBytes(sigInternal._payloadSchema, payload);
      } catch (err) {
        return makeInvalidCall(
          "PAYLOAD_REFUSED",
          "SIGNAL_OR_START",
          err instanceof Error ? err.message : String(err),
          "payload",
        );
      }

      const call = encodeSignalOrStartWorkflow({
        workflow: { name: workflow.name, version: workflow.version },
        trace: null,
        item: {
          input: inputBytes,
          priority: sosOptions.priority ?? null,
          retention: encodeRetentionOption(sosOptions.retention, wfDef._retention),
          due: encodeDueOption(sosOptions.delay),
          deadline: encodeWorkflowDeadlineOption(sosOptions.deadline),
          key: encodeOnceOption(sosOptions.key),
          runLimit,
        },
        signal: {
          name: signalDef.name,
          payload: payloadBytes,
          matchKey: sosOptions.matchKey ?? null,
          dedupKey: sosOptions.dedupKey ?? null,
        },
      });

      const reply = await unwrapAsync("app.signalOrStart", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: public branded handle was constructed by this package with its internal metadata.
        return decodeWireRefusal(reply.meta, (repaired) => {
          if (repaired.call === "signal_or_start_workflow") {
            return decodeSignalOrStartAnswerObject(
              repaired.answer,
              workflow,
              sigInternal._replySchema,
            );
          }

          throw new HorsiesDefect(
            "repeat",
            `unexpected repaired call ${repaired.call} for SIGNAL_OR_START`,
          );
        }) as never;
      }

      const ans = decodeSignalOrStartWorkflowAnswer(reply.meta, reply.values);

      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      return ok(decodeSignalOrStartAnswerObject(ans, workflow, sigInternal._replySchema)) as never;
    },

    async rerun<I, O, E>(
      source: TaskRunRef<I, O, E> | WorkflowRunRef<I, O, E>,
      rerunOptions: { readonly reason: string; readonly key?: Once | undefined },
    ): Promise<never> {
      if (isTaskRunRefValue(source)) {
        const meta = getTaskRefMeta(source);

        const makeRef = (uuid: string): TaskRunRef<I, O, E> => {
          const id = makeTaskRunIdFromUuid(uuid);

          return meta.definition !== undefined
            ? (/* SAFETY: runtime discriminant and codec validation match the narrowed result type. */ meta.definition.ref(id) as TaskRunRef<I, O, E>)
            : (/* SAFETY: runtime discriminant and codec validation match the narrowed result type. */ TaskRunRefValue.ofId(id) as unknown as TaskRunRef<I, O, E>);
        };

        const call = encodeRerunTaskRun({
          source: taskRunIdToUuid(source.id),
          reason: rerunOptions.reason,
          key: encodeOnceOption(rerunOptions.key),
          trace: null,
        });

        const reply = await unwrapAsync("app.rerun", () => client.runWire(call.meta, call.values));

        if (!reply.answered) {
          // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
          return decodeWireRefusal(reply.meta, (repaired): Sent<TaskRunRef<I, O, E>> => {
            if (repaired.call === "rerun_task_run") {
              const a = repaired.answer;

              const replayed =
                a.kind === "key_replayed" ? true : a.kind === "already_applied" ? a.replayed : false;

              return { run: makeRef(a.run), replayed };
            }

            throw new HorsiesDefect("repeat", `unexpected repaired call ${repaired.call} for RERUN`);
          }) as never;
        }

        const ans = decodeRerunTaskRunAnswer(reply.meta, reply.values);

        const replayed =
          ans.kind === "key_replayed"
            ? true
            : ans.kind === "already_applied"
              ? ans.replayed
              : false;

        // SAFETY: runtime discriminant and codec validation match the narrowed result type.
        return ok<Sent<TaskRunRef<I, O, E>>>({ run: makeRef(ans.run), replayed }) as never;
      }

      const meta = getWorkflowRefMeta(source);

      const makeRef = (uuid: string): WorkflowRunRef<I, O, E> => {
        const id = makeWorkflowRunIdFromUuid(uuid);

        return meta.definition !== undefined
          ? (/* SAFETY: runtime discriminant and codec validation match the narrowed result type. */ meta.definition.ref(id) as WorkflowRunRef<I, O, E>)
          : (/* SAFETY: runtime discriminant and codec validation match the narrowed result type. */ WorkflowRunRefValue.ofId(id) as unknown as WorkflowRunRef<I, O, E>);
      };

      const call = encodeRerunWorkflowRun({
        source: workflowRunIdToUuid(source.id),
        reason: rerunOptions.reason,
        key: encodeOnceOption(rerunOptions.key),
        trace: null,
      });

      const reply = await unwrapAsync("app.rerun", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, (repaired): Started<WorkflowRunRef<I, O, E>> => {
          if (repaired.call === "rerun_workflow_run") {
            const inner = repaired.answer.answer;

            const replayed =
              inner.kind === "key_replayed"
                ? true
                : inner.kind === "already_applied"
                  ? inner.replayed
                  : false;

            return { run: makeRef(inner.run), replayed };
          }

          throw new HorsiesDefect("repeat", `unexpected repaired call ${repaired.call} for RERUN`);
        }) as never;
      }

      const ans = decodeRerunWorkflowRunAnswer(reply.meta, reply.values);
      const inner = ans.answer;

      const replayed =
        inner.kind === "key_replayed"
          ? true
          : inner.kind === "already_applied"
            ? inner.replayed
            : false;

      // SAFETY: runtime discriminant and codec validation match the narrowed result type.
      return ok<Started<WorkflowRunRef<I, O, E>>>({ run: makeRef(inner.run), replayed }) as never;
    },

    async repeat<S, _R>(lost: { readonly toText: () => string }) {
      const decoder = getLostAnswerDecoder(lost);
      const call = encodeRepeat({ lost: UTF8_ENCODER.encode(lost.toText()) });
      const reply = await unwrapAsync("app.repeat", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, decoder) as never;
      }

      const ans = decodeRepeatAnswer(reply.meta, reply.values);

      const answer: S =
        decoder !== undefined
          ? (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ decoder(ans.repaired) as S)
          : (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ makeEncodedValueV9(
              UTF8_ENCODER.encode(JSON.stringify(ans.repaired, bigintJsonReplacer)),
            ) as unknown as S);

      return ok({
        answer,
        firstCallCommitted: ans.firstCallCommitted,
      });
    },

    async runForKey<I, O, E>(
      definition: TaskDefinition<I, O, E> | WorkflowDefinition<I, O, E>,
      key: string,
    ): Promise<never> {
      const isTask = definition.kind === "TASK";
      const call = isTask
        ? encodeTaskRunForKey({ task: definition.name, key })
        : encodeWorkflowRunForKey({ workflow: definition.name, key });

      const reply = await unwrapAsync("app.runForKey", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the overload.
        return notReadOfRefusal(reply.meta, "app.runForKey", ledger) as never;
      }

      const ans = isTask
        ? decodeTaskRunForKeyAnswer(reply.meta, reply.values)
        : decodeWorkflowRunForKeyAnswer(reply.meta, reply.values);

      if (ans.kind === "no_key_row") {
        // SAFETY: the answer is `NO_RUN_FOR_KEY` of the overload.
        return makeOutcome("NO_RUN_FOR_KEY", {}, ledger, "app.runForKey") as never;
      }

      const run =
        definition.kind === "TASK"
          ? definition.ref(makeTaskRunIdFromUuid(ans.run))
          : definition.ref(makeWorkflowRunIdFromUuid(ans.run));
      const keyed: KeyedRun<unknown> = { run, ...(ans.end !== null ? { end: ans.end } : {}) };

      // SAFETY: the answer is `FOUND` of the overload.
      return makeOutcome("FOUND", { value: keyed }, undefined, "app.runForKey") as never;
    },

    transaction(connection: CallerConnection, txOptions?: { readonly database: string }): never {
      if (txOptions !== undefined) {
        // SAFETY: runtime check and wire contract guarantee this narrowed type.
        return createOutboxTransaction(client, connection, txOptions.database, {
          valueCodec: options.valueCodec,
        }) as never;
      }

      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      return createCallerTransaction(client, connection, {
        valueCodec: options.valueCodec,
      }) as never;
    },

    async callAnswer<S, R extends Refusal>(callRef: { readonly toText: () => string }) {
      const wireCall = encodeCallAnswer({ call: callRef.toText() });

      const reply = await unwrapAsync("app.callAnswer", () =>
        client.runWire(wireCall.meta, wireCall.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as never;
      }

      const ans = decodeCallAnswerAnswer(reply.meta, reply.values);

      if (ans.kind === "not_committed_yet") {
        const res: CallNotCommittedYet = { ok: false, kind: "CALL_NOT_COMMITTED_YET" };

        return res;
      }

      if (ans.kind === "not_yet_applied") {
        const res: CallNotYetApplied = { ok: false, kind: "CALL_NOT_YET_APPLIED" };

        return res;
      }

      if (ans.kind === "not_committed") {
        const res: CallNotCommitted = { ok: false, kind: "CALL_NOT_COMMITTED" };

        return res;
      }

      // SAFETY: runtime discriminant and codec validation match the narrowed result type.
      const internal = callRef as unknown as Partial<DeferredCallWithOutcomeDecoder<S, R>> & {
        readonly kind?: string | undefined;
        readonly _targetDef?: unknown;
        readonly _signalDef?: unknown;
      };

      if (typeof internal._decodeOutcome === "function") {
        return ok(internal._decodeOutcome(ans.outcome));
      }

      const serializedOutcome = UTF8_ENCODER.encode(
        JSON.stringify(ans.outcome, bigintJsonReplacer),
      );

      if (typeof internal._decodeAnswer === "function") {
        return ok(internal._decodeAnswer(serializedOutcome));
      }

      if (internal.kind === "DEFERRED_CALL") {
        return ok(
          // SAFETY: unanswered/refusal branch returned earlier; remaining value matches the wire answer.
          decodeCallAnswerAppliedOutcomeFallback(ans.outcome, internal._targetDef, internal._signalDef) as S,
        );
      }

      return ok(/* SAFETY: runtime discriminant and codec validation match the narrowed result type. */ makeEncodedValueV9(serializedOutcome) as unknown as S);
    },

    async wait<I, O, E>(
      run: TaskRunRef<I, O, E> | DurableRunRef<I, O, E> | GraphRunRef<I, O>,
      waitOptions: { readonly maxWait: Duration },
    ): Promise<never> {
      // `maxWait` of zero reads the current answer once (core package C4 gives that answer; the client sends it as it is).
      const maxWaitUs = durationToMicros(waitOptions.maxWait);

      if (isTaskRunRefValue(run)) {
        const meta = getTaskRefMeta(run);

        const call = encodeWaitTaskRun({
          run: taskRunIdToUuid(run.id),
          expected: meta.expected,
          maxWait: maxWaitUs,
        });

        const reply = await unwrapAsync("app.wait", () => client.runWire(call.meta, call.values));

        if (!reply.answered) {
          // SAFETY: the refusal gives the `NOT_READ` outcome of the overload.
          return notReadOfRefusal(reply.meta, "app.wait", ledger) as never;
        }

        const ans = decodeWaitTaskRunAnswer(reply.meta, reply.values);

        if (ans.kind === "timed_out") {
          // SAFETY: the answer is `STILL_OPEN` of the overload.
          return stillOpen(ans.lastState, "app.wait", ledger) as never;
        }

        // SAFETY: the end is one outcome of the overload.
        return decodeTaskWaitEnd(ans.end, meta.outputSchema, meta.declaredErrors, meta.isUntyped, ledger) as never;
      }

      const meta = getWorkflowRefMeta(run);

      const call = encodeWaitWorkflowRun({
        run: workflowRunIdToUuid(run.id),
        expected: meta.expected,
        maxWait: maxWaitUs,
      });

      const reply = await unwrapAsync("app.wait", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the overload.
        return notReadOfRefusal(reply.meta, "app.wait", ledger) as never;
      }

      const ans = decodeWaitWorkflowRunAnswer(reply.meta, reply.values);

      if (ans.kind === "timed_out") {
        // SAFETY: the answer is `STILL_OPEN` of the overload.
        return stillOpen(ans.state, "app.wait", ledger) as never;
      }

      // SAFETY: the end is one outcome of the overload.
      return decodeWorkflowWaitEnd(ans.detail, meta.outputSchema, meta.declaredErrors, meta.isUntyped, ledger) as never;
    },

    async waitChange(
      run: AnyWorkflowRunRef,
      changeOptions: { readonly after?: ChangeToken | undefined; readonly maxWait: Duration },
    ): Promise<never> {
      const meta = getWorkflowRefMeta(run);
      const maxWaitUs = durationToMicros(changeOptions.maxWait);

      const call =
        changeOptions.after === undefined
          ? encodeWaitChange({ run: workflowRunIdToUuid(run.id), expected: meta.expected, maxWait: maxWaitUs })
          : encodeWaitChangeAfter({
              run: workflowRunIdToUuid(run.id),
              expected: meta.expected,
              after: changeOptions.after.toText(),
              maxWait: maxWaitUs,
            });

      const reply = await unwrapAsync("app.waitChange", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the overload.
        return notReadOfRefusal(reply.meta, "app.waitChange", ledger) as never;
      }

      const ans =
        changeOptions.after === undefined
          ? decodeWaitChangeAnswer(reply.meta, reply.values)
          : decodeWaitChangeAfterAnswer(reply.meta, reply.values);

      if (ans.kind === "timed_out") {
        // SAFETY: the answer is `NO_CHANGE_YET` of the overload.
        return makeOutcome("NO_CHANGE_YET", { state: ans.state }, ledger, "app.waitChange") as never;
      }

      // SAFETY: the answer is `SEEN` of the overload.
      return makeOutcome(
        "SEEN",
        {
          value: decodeWorkflowStateAnswerRecord(ans.value, "WAIT_CHANGE"),
          token: makeChangeToken(ans.token),
          skipped: ans.skipped,
        },
        undefined,
        "app.waitChange",
      ) as never;
    },

    async waitPublished<V>(
      run: AnyRunRef,
      published: PublishedValue<V>,
      pubOptions: { readonly after?: ChangeToken | undefined; readonly maxWait: Duration },
    ): Promise<never> {
      // SAFETY: the value was declared by this package with its schema.
      const pubInternal = published as unknown as PublishedValueInternal<V>;
      const maxWaitUs = durationToMicros(pubOptions.maxWait);
      const after = pubOptions.after;

      const seen = (value: Uint8Array, token: string, skipped: number): never =>
        // SAFETY: the answer is `SEEN` of the overload.
        makeOutcome(
          "SEEN",
          { value: decodeSchemaBytes(pubInternal._schema, value), token: makeChangeToken(token), skipped },
          undefined,
          "app.waitPublished",
        ) as never;
      // SAFETY: the answer is `NO_NEW_VALUE_YET` of the overload.
      const noNewValue = (state: TaskRunStateCode | WorkflowRunStateCode): never =>
        makeOutcome("NO_NEW_VALUE_YET", { state }, ledger, "app.waitPublished") as never;
      // SAFETY: the refusal gives the `NOT_READ` outcome of the overload.
      const refused = (meta: Uint8Array): never => notReadOfRefusal(meta, "app.waitPublished", ledger) as never;

      if (isTaskRunRefValue(run)) {
        const meta = getTaskRefMeta(run);
        const base = { run: taskRunIdToUuid(run.id), expected: meta.expected, value: published.name, maxWait: maxWaitUs };
        const call = after === undefined ? encodeWaitTaskPublished(base) : encodeWaitTaskPublishedAfter({ ...base, after: after.toText() });
        const reply = await unwrapAsync("app.waitPublished", () => client.runWire(call.meta, call.values));

        if (!reply.answered) {
          return refused(reply.meta);
        }

        const ans =
          after === undefined
            ? decodeWaitTaskPublishedAnswer(reply.meta, reply.values)
            : decodeWaitTaskPublishedAfterAnswer(reply.meta, reply.values);

        return ans.kind === "timed_out" ? noNewValue(ans.lastState) : seen(ans.value, ans.token, ans.skipped);
      }

      const meta = getWorkflowRefMeta(run);
      const base = { run: workflowRunIdToUuid(run.id), expected: meta.expected, value: published.name, maxWait: maxWaitUs };
      const call = after === undefined ? encodeWaitWorkflowPublished(base) : encodeWaitWorkflowPublishedAfter({ ...base, after: after.toText() });
      const reply = await unwrapAsync("app.waitPublished", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        return refused(reply.meta);
      }

      const ans =
        after === undefined
          ? decodeWaitWorkflowPublishedAnswer(reply.meta, reply.values)
          : decodeWaitWorkflowPublishedAfterAnswer(reply.meta, reply.values);

      return ans.kind === "timed_out" ? noNewValue(ans.state) : seen(ans.value, ans.token, ans.skipped);
    },

    async waitReply<R>(sent: SignalAwaitingReply<R>, replyOptions: { readonly maxWait: Duration }): Promise<never> {
      // SAFETY: the value was made by this package with its internal metadata.
      const internal = sent as unknown as SignalAwaitingReplyInternal<R>;

      const call = encodeWaitReply({
        sent: {
          receiver: {
            workflowRunId: workflowRunIdToUuid(sent.run),
            retentionClassId: internal._retentionClassId,
          },
          dedupDigest: internal._dedupDigest,
        },
        maxWait: durationToMicros(replyOptions.maxWait),
      });

      const reply = await unwrapAsync("app.waitReply", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return notReadOfRefusal(reply.meta, "app.waitReply", ledger) as never;
      }

      const ans = decodeWaitReplyAnswer(reply.meta, reply.values);

      if (ans.kind === "replied") {
        const value =
          internal._replySchema !== undefined
            ? decodeSchemaBytes(internal._replySchema, ans.value)
            : makeEncodedValueV9(ans.value);

        // SAFETY: the answer is `REPLIED` of the call.
        return makeOutcome("REPLIED", { value }, undefined, "app.waitReply") as never;
      }

      if (ans.kind === "not_coming") {
        // SAFETY: the answer is `REPLY_NOT_COMING` of the call.
        return makeOutcome("REPLY_NOT_COMING", { cause: ans.cause, receiverEnd: ans.receiverEnd }, undefined, "app.waitReply") as never;
      }

      // SAFETY: the answer is `STILL_OPEN` of the call.
      return stillOpen(ans.receiverState, "app.waitReply", ledger) as never;
    },

    async waitOutput(run: AnyTaskRunRef, outputOptions: { readonly after?: OutputPosition | undefined; readonly maxWait: Duration }): Promise<never> {
      const meta = getTaskRefMeta(run);

      const call = encodeWaitOutput({
        run: taskRunIdToUuid(run.id),
        expected: meta.expected,
        after:
          outputOptions.after !== undefined
            ? { attempt: outputOptions.after.attempt, number: outputOptions.after.number }
            : null,
        maxWait: durationToMicros(outputOptions.maxWait),
      });

      const reply = await unwrapAsync("app.waitOutput", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return notReadOfRefusal(reply.meta, "app.waitOutput", ledger) as never;
      }

      const ans = decodeWaitOutputAnswer(reply.meta, reply.values);

      if (ans.kind === "timed_out") {
        // SAFETY: the answer is `NO_OUTPUT_YET` of the call.
        return makeOutcome("NO_OUTPUT_YET", { state: ans.lastState }, undefined, "app.waitOutput") as never;
      }

      if (ans.kind === "done") {
        // SAFETY: the answer is `OUTPUT_DONE` of the call.
        return makeOutcome("OUTPUT_DONE", { end: ans.end.outcome }, undefined, "app.waitOutput") as never;
      }

      const chunks: OutputChunk[] = [];

      for (const item of ans.chunks) {
        if (item.data.kind === "erased") {
          // SAFETY: the answer is the `NOT_READ` outcome of the call.
          return notReadErased("WAIT_OUTPUT", ledger) as never;
        }

        if (item.data.kind === "decoded") {
          chunks.push({ number: item.seq, data: item.data.bytes });
        }
      }

      // SAFETY: the answer is `OUTPUT_READ` of the call.
      return makeOutcome(
        "OUTPUT_READ",
        { attempt: ans.attempt, chunks, ...(ans.endMarker !== null ? { endMarker: ans.endMarker } : {}) },
        undefined,
        "app.waitOutput",
      ) as never;
    },

    async state(run: AnyRunRef): Promise<never> {
      if (isTaskRunRefValue(run)) {
        const meta = getTaskRefMeta(run);

        const call = encodeReadTaskState({
          run: taskRunIdToUuid(run.id),
          expected: meta.expected,
        });

        const reply = await unwrapAsync("app.state", () => client.runWire(call.meta, call.values));

        if (!reply.answered) {
          // SAFETY: the refusal gives the `NOT_READ` outcome of the overload.
          return notReadOfRefusal(reply.meta, "app.state", ledger) as never;
        }

        const ans = decodeReadTaskStateAnswer(reply.meta, reply.values);

        // SAFETY: the answer is `FOUND` of the overload.
        return makeOutcome("FOUND", { value: decodeTaskStateAnswerRecord(ans) }, undefined, "app.state") as never;
      }

      const meta = getWorkflowRefMeta(run);

      const call = encodeReadWorkflowState({
        run: workflowRunIdToUuid(run.id),
        expected: meta.expected,
      });

      const reply = await unwrapAsync("app.state", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the overload.
        return notReadOfRefusal(reply.meta, "app.state", ledger) as never;
      }

      const ans = decodeReadWorkflowStateAnswer(reply.meta, reply.values);

      // SAFETY: the answer is `FOUND` of the overload.
      return makeOutcome("FOUND", { value: decodeWorkflowStateAnswerRecord(ans, "STATE") }, undefined, "app.state") as never;
    },

    async workflowRun(id: WorkflowRunId): Promise<never> {
      const call = encodeReadWorkflowState({ run: workflowRunIdToUuid(id), expected: null });
      const reply = await unwrapAsync("app.workflowRun", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return notReadOfRefusal(reply.meta, "app.workflowRun", ledger) as never;
      }

      const ans = decodeReadWorkflowStateAnswer(reply.meta, reply.values);
      const ref = makeWorkflowRunRef<EncodedValue, EncodedValue, EncodedError>(id, undefined, true, ans.run.form);

      // SAFETY: the answer is `FOUND` of the call.
      return makeOutcome("FOUND", { value: ref }, undefined, "app.workflowRun") as never;
    },

    async input<I>(run: AnyRunRef): Promise<never> {
      if (isTaskRunRefValue(run)) {
        const meta = getTaskRefMeta(run);
        const call = encodeReadTaskInput({ run: taskRunIdToUuid(run.id), expected: meta.expected });
        const reply = await unwrapAsync("app.input", () => client.runWire(call.meta, call.values));

        if (!reply.answered) {
          // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
          return notReadOfRefusal(reply.meta, "app.input", ledger) as never;
        }

        const raw = decodeReadTaskInputAnswer(reply.meta, reply.values);
        const value =
          meta.isUntyped || meta.inputSchema === undefined
            ? makeEncodedValueV9(raw)
            : decodeSchemaBytes(meta.inputSchema, raw);

        // SAFETY: the answer is `FOUND` of the call.
        return makeOutcome("FOUND", { value }, undefined, "app.input") as never;
      }

      const meta = getWorkflowRefMeta(run);
      const call = encodeReadWorkflowInput({ run: workflowRunIdToUuid(run.id), expected: meta.expected });
      const reply = await unwrapAsync("app.input", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return notReadOfRefusal(reply.meta, "app.input", ledger) as never;
      }

      const raw = decodeReadWorkflowInputAnswer(reply.meta, reply.values);
      const value =
        meta.isUntyped || meta.inputSchema === undefined
          ? makeEncodedValueV9(raw)
          : decodeSchemaBytes(meta.inputSchema, raw);

      // SAFETY: the answer is `FOUND` of the call.
      return makeOutcome("FOUND", { value }, undefined, "app.input") as never;
    },

    async published<V>(run: AnyRunRef, published: PublishedValue<V>): Promise<never> {
      // SAFETY: the value was declared by this package with its schema.
      const pubInternal = published as unknown as PublishedValueInternal<V>;

      const finish = (ans: { readonly kind: string; readonly value?: Uint8Array }): never =>
        ans.kind === "not_published_yet" || ans.value === undefined
          ? // SAFETY: the answer is `NOT_PUBLISHED_YET` of the call.
            (makeOutcome("NOT_PUBLISHED_YET", {}, undefined, "app.published") as never)
          : // SAFETY: the answer is `PUBLISHED` of the call.
            (makeOutcome("PUBLISHED", { value: decodeSchemaBytes(pubInternal._schema, ans.value) }, undefined, "app.published") as never);

      if (isTaskRunRefValue(run)) {
        const meta = getTaskRefMeta(run);
        const call = encodeReadTaskPublished({ run: taskRunIdToUuid(run.id), expected: meta.expected, value: published.name });
        const reply = await unwrapAsync("app.published", () => client.runWire(call.meta, call.values));

        if (!reply.answered) {
          // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
          return notReadOfRefusal(reply.meta, "app.published", ledger) as never;
        }

        return finish(decodeReadTaskPublishedAnswer(reply.meta, reply.values));
      }

      const meta = getWorkflowRefMeta(run);
      const call = encodeReadWorkflowPublished({ run: workflowRunIdToUuid(run.id), expected: meta.expected, value: published.name });
      const reply = await unwrapAsync("app.published", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return notReadOfRefusal(reply.meta, "app.published", ledger) as never;
      }

      return finish(decodeReadWorkflowPublishedAnswer(reply.meta, reply.values));
    },

    async attempts(run: AnyTaskRunRef): Promise<never> {
      const meta = getTaskRefMeta(run);

      const call = encodeReadAttempts({
        run: taskRunIdToUuid(run.id),
        expected: meta.expected,
      });

      const reply = await unwrapAsync("app.attempts", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return notReadOfRefusal(reply.meta, "app.attempts", ledger) as never;
      }

      const ans = decodeReadAttemptsAnswer(reply.meta, reply.values);

      const list: AttemptFacts[] = ans.attempts.map((item): AttemptFacts => {
        const end = item.endedAt !== null && item.status.kind !== "live" ? decodeAttemptEnd(item) : undefined;

        return {
          number: item.attempt,
          worker: makeWorkerId(item.workerId ?? 0),
          claims: item.claims,
          claimedAt: item.claimedAt !== null ? microsToDate(item.claimedAt) : new Date(0),
          ...(item.beganAt !== null ? { beganAt: microsToDate(item.beganAt) } : {}),
          ...(item.endedHow !== null ? { endedHow: item.endedHow } : {}),
          ...(item.exitKind !== null ? { exitKind: item.exitKind } : {}),
          ...(item.exitValue !== null ? { exitValue: item.exitValue } : {}),
          ...(end !== undefined ? { end } : {}),
        };
      });

      // SAFETY: the answer is `FOUND` of the call.
      return makeOutcome("FOUND", { value: list }, undefined, "app.attempts") as never;
    },

    async steps(run: AnyWorkflowRunRef, pageOptions: PageOptions): Promise<never> {
      const meta = getWorkflowRefMeta(run);

      const call = encodeReadSteps({
        run: workflowRunIdToUuid(run.id),
        expected: meta.expected,
        page: {
          size: pageOptions.pageSize,
          after: pageOptions.after?.toText() ?? null,
        },
      });

      const reply = await unwrapAsync("app.steps", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the overload.
        return notReadOfRefusal(reply.meta, "app.steps", ledger) as never;
      }

      const ans = decodeReadStepsAnswer(reply.meta, reply.values);

      const page: Page<StepFacts> = {
        items: ans.items.map((it) => decodeStepFacts(it)),
        ...(ans.next !== null ? { nextPage: makePageCursor(ans.next) } : {}),
      };

      // SAFETY: the answer is `FOUND` of the overload.
      return makeOutcome("FOUND", { value: page }, undefined, "app.steps") as never;
    },

    async step<I, O, E>(
      run: AnyWorkflowRunRef,
      stepId: string | number,
      definition:
        | TaskDefinition<I, O, E>
        | DatabaseStepTaskDefinition<I, O, E>
        | WorkflowDefinition<I, O, E>,
    ): Promise<never> {
      const meta = getWorkflowRefMeta(run);

      const isWorkflow = definition.kind === "DURABLE_FUNCTION" || definition.kind === "GRAPH";

      // SAFETY: the definition was made by this package with its internal metadata.
      const defInternal = definition as unknown as
        | TaskDefinitionInternal<I, O, E>
        | DatabaseStepTaskDefinitionInternal<I, O, E>
        | DurableFunctionDefinitionInternal<I, O, E>
        | GraphDefinitionInternal<I, O>;

      const call = encodeReadStep({
        run: workflowRunIdToUuid(run.id),
        expected: meta.expected,
        step: typeof stepId === "string" ? { kind: "node", node: stepId } : { kind: "number", number: stepId },
        definition: {
          kind: isWorkflow ? "workflow" : "task",
          name: definition.name,
        },
      });

      const reply = await unwrapAsync("app.step", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the overload.
        return notReadOfRefusal(reply.meta, "app.step", ledger) as never;
      }

      const ans = decodeReadStepAnswer(reply.meta, reply.values);
      const facts = decodeStepFacts(ans);
      const endedAt = ans.endedAt !== null ? microsToDate(ans.endedAt) : new Date(0);

      const decoded = decodeStepOutcome(
        ans.outcome,
        endedAt,
        defInternal._signature.output,
        defInternal._signature.errors ?? [],
        "STEP",
      );

      if (decoded.erased) {
        // SAFETY: the answer is the `NOT_READ` outcome of the overload.
        return notReadErased("STEP", ledger) as never;
      }

      const state: StepState<O, E> = {
        facts,
        // SAFETY: the decoded outcome is one outcome of the step of this definition.
        ...(decoded.outcome !== undefined ? { outcome: decoded.outcome as StepState<O, E>["outcome"] } : {}),
      };

      // SAFETY: the answer is `FOUND` of the overload.
      return makeOutcome("FOUND", { value: state }, undefined, "app.step") as never;
    },

    async endHooks(
      run: AnyWorkflowRunRef,
      hookOptions?: { readonly step?: number | undefined; readonly node?: string | undefined },
    ): Promise<never> {
      const meta = getWorkflowRefMeta(run);
      const target =
        hookOptions?.step !== undefined
          ? ({ kind: "number", number: hookOptions.step } as const)
          : hookOptions?.node !== undefined
            ? ({ kind: "node", node: hookOptions.node } as const)
            : undefined;

      const call =
        target === undefined
          ? encodeReadRunEndHooks({ run: workflowRunIdToUuid(run.id), expected: meta.expected })
          : encodeReadStepEndHooks({ run: workflowRunIdToUuid(run.id), expected: meta.expected, step: target });

      const reply = await unwrapAsync("app.endHooks", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the overload.
        return notReadOfRefusal(reply.meta, "app.endHooks", ledger) as never;
      }

      const ans =
        target === undefined
          ? decodeReadRunEndHooksAnswer(reply.meta, reply.values)
          : decodeReadStepEndHooksAnswer(reply.meta, reply.values);

      if (ans.kind === "subject_not_ended") {
        // SAFETY: the answer is `SUBJECT_NOT_ENDED` of the overload.
        return makeOutcome("SUBJECT_NOT_ENDED", {}, undefined, "app.endHooks") as never;
      }

      const started: EndHooksStarted = {
        runs: ans.runs.map((r) => (r.kind === "task" ? makeTaskRunIdFromUuid(r.id) : makeWorkflowRunIdFromUuid(r.id))),
      };

      // SAFETY: the answer is `FOUND` of the overload.
      return makeOutcome("FOUND", { value: started }, undefined, "app.endHooks") as never;
    },

    async history(run: AnyWorkflowRunRef, pageOptions: PageOptions): Promise<never> {
      const meta = getWorkflowRefMeta(run);

      const call = encodeReadHistory({
        run: workflowRunIdToUuid(run.id),
        expected: meta.expected,
        page: {
          size: pageOptions.pageSize,
          after: pageOptions.after?.toText() ?? null,
        },
      });

      const reply = await unwrapAsync("app.history", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return notReadOfRefusal(reply.meta, "app.history", ledger) as never;
      }

      const ans = decodeReadHistoryAnswer(reply.meta, reply.values);

      const items: { readonly at: Date; readonly event: WorkflowRunEvent }[] = ans.items.map((it) => ({
        at: microsToDate(it.at),
        event: decodeWorkflowRunEventRaw(it.notice),
      }));

      const page: Page<{ readonly at: Date; readonly event: WorkflowRunEvent }> = {
        items,
        ...(ans.next !== null ? { nextPage: makePageCursor(ans.next) } : {}),
      };

      // SAFETY: the answer is `FOUND` of the call.
      return makeOutcome("FOUND", { value: page }, undefined, "app.history") as never;
    },

    async cancel(
      run: TaskRunRef<unknown, unknown, unknown> | WorkflowRunRef<unknown, unknown, unknown>,
      cancelOptions:
        | { readonly reason: string; readonly scope: "STOP_IF_RUNNING" | "ONLY_IF_NOT_RUNNING" }
        | {
            readonly reason: string;
            readonly runningSteps: "STOP_RUNNING_STEPS" | "LET_RUNNING_STEPS_FINISH";
          },
    ): Promise<never> {
      if (isTaskRunRefValue(run)) {
        const meta = getTaskRefMeta(run);

        const scope =
          "scope" in cancelOptions ? cancelOptions.scope : "STOP_IF_RUNNING";

        const call = encodeCancelTaskRun({
          run: taskRunIdToUuid(run.id),
          expected: meta.expected,
          scope,
          reason: cancelOptions.reason,
        });

        const reply = await unwrapAsync("app.cancel", () =>
          client.runWire(call.meta, call.values),
        );

        if (!reply.answered) {
          // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
          return decodeWireRefusal(reply.meta, decodeRepeatCommandApplied) as never;
        }

        // SAFETY: unanswered/refusal branch returned earlier; remaining value matches the wire answer.
        return ok(
          convertCommandApplied(decodeCancelTaskRunAnswer(reply.meta, reply.values)),
        ) as never;
      }

      const meta = getWorkflowRefMeta(run);

      const runningSteps =
        "runningSteps" in cancelOptions ? cancelOptions.runningSteps : "STOP_RUNNING_STEPS";

      const call = encodeCancelWorkflowRun({
        run: workflowRunIdToUuid(run.id),
        expected: meta.expected,
        runningSteps,
        reason: cancelOptions.reason,
      });

      const reply = await unwrapAsync("app.cancel", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, decodeRepeatCommandApplied) as never;
      }

      // SAFETY: unanswered/refusal branch returned earlier; remaining value matches the wire answer.
      return ok(
        convertCommandApplied(decodeCancelWorkflowRunAnswer(reply.meta, reply.values)),
      ) as never;
    },

    async pause(run, pauseOptions) {
      const meta = getWorkflowRefMeta(run);

      const call = encodePauseWorkflowRun({
        run: workflowRunIdToUuid(run.id),
        expected: meta.expected,
        reason: pauseOptions.reason,
      });

      const reply = await unwrapAsync("app.pause", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, decodeRepeatCommandApplied) as never;
      }

      return ok(convertCommandApplied(decodePauseWorkflowRunAnswer(reply.meta, reply.values)));
    },

    async resume(run, resumeOptions) {
      const meta = getWorkflowRefMeta(run);

      const call = encodeResumeWorkflowRun({
        run: workflowRunIdToUuid(run.id),
        expected: meta.expected,
        reason: resumeOptions.reason,
      });

      const reply = await unwrapAsync("app.resume", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, decodeRepeatCommandApplied) as never;
      }

      return ok(convertCommandApplied(decodeResumeWorkflowRunAnswer(reply.meta, reply.values)));
    },

    async unblock(run, unblockOptions) {
      const meta = getWorkflowRefMeta(run);

      const call = encodeUnblockWorkflowRun({
        run: workflowRunIdToUuid(run.id),
        expected: meta.expected,
        quarantine: parseQuarantineEventSeq(unblockOptions.quarantine.toText()),
        reason: unblockOptions.reason,
      });

      const reply = await unwrapAsync("app.unblock", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, decodeRepeatCommandApplied) as never;
      }

      return ok(convertCommandApplied(decodeUnblockWorkflowRunAnswer(reply.meta, reply.values)));
    },

    async fail(run, failOptions) {
      const meta = getWorkflowRefMeta(run);

      const call = encodeFailWorkflowRun({
        run: workflowRunIdToUuid(run.id),
        expected: meta.expected,
        runningSteps: failOptions.runningSteps,
        reason: failOptions.reason,
      });

      const reply = await unwrapAsync("app.fail", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, decodeRepeatCommandApplied) as never;
      }

      return ok(convertCommandApplied(decodeFailWorkflowRunAnswer(reply.meta, reply.values)));
    },

    async requestEnd(run, endOptions) {
      const meta = getWorkflowRefMeta(run);

      const call = encodeRequestWorkflowEnd({
        run: workflowRunIdToUuid(run.id),
        expected: meta.expected,
        window: durationToMicros(endOptions.window),
        reason: endOptions.reason,
      });

      const reply = await unwrapAsync("app.requestEnd", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, (repaired): EndRequestRecorded => {
          if (repaired.call === "request_workflow_end") {
            return {
              windowEndsAt: microsToDate(repaired.answer.windowEndsAt),
              earlierRequestKept: repaired.answer.earlierRequestKept,
            };
          }

          throw new HorsiesDefect(
            "repeat",
            `unexpected repaired call ${repaired.call} for REQUEST_WORKFLOW_END`,
          );
        }) as never;
      }

      const ans = decodeRequestWorkflowEndAnswer(reply.meta, reply.values);

      const recorded: EndRequestRecorded = {
        windowEndsAt: microsToDate(ans.windowEndsAt),
        earlierRequestKept: ans.earlierRequestKept,
      };

      return ok(recorded);
    },

    async moveToVersion(run, moveOptions) {
      const meta = getWorkflowRefMeta(run);

      const call = encodeMoveWorkflowToVersion({
        run: workflowRunIdToUuid(run.id),
        expected: meta.expected,
        version: moveOptions.version,
        reason: moveOptions.reason,
      });

      const reply = await unwrapAsync("app.moveToVersion", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, (repaired): VersionMoveRecorded => {
          if (repaired.call === "move_workflow_to_version") {
            return { version: repaired.answer.version };
          }

          throw new HorsiesDefect(
            "repeat",
            `unexpected repaired call ${repaired.call} for MOVE_WORKFLOW_TO_VERSION`,
          );
        }) as never;
      }

      const ans = decodeMoveWorkflowToVersionAnswer(reply.meta, reply.values);

      return ok<VersionMoveRecorded>({ version: ans.version });
    },

    async serve() {
      const addon = getAddon();
      const stopSignal = new addon.CoreStopSignal();

      const onStop = (): void => {
        try {
          stopSignal.cancel();
        } catch {
          // Ignore stop-signal errors during process shutdown.
        }
      };

      process.on("SIGINT", onStop);
      process.on("SIGTERM", onStop);

      try {
        const outcome = await unwrapAsync("app.serve", () => client.serve(stopSignal));

        if (!outcome.ok) {
          if (outcome.refusalMeta === null || outcome.refusalMeta === undefined) {
            throw new HorsiesDefect("app.serve", "serve returned failure without refusalMeta");
          }

          // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
          return decodeWireRefusal(outcome.refusalMeta) as
            | InvalidCall
            | DeployError
            | TransientError;
        }

        const cause: WorkerStopCause =
          outcome.cause === "DRAIN_REQUEST" ? "DRAIN_REQUEST" : "STOP_SIGNAL";

        const stoppedAt = microsToDate(Number(outcome.stoppedAtUs ?? 0n));

        return ok({ cause, stoppedAt });
      } finally {
        process.off("SIGINT", onStop);
        process.off("SIGTERM", onStop);
      }
    },

    async close() {
      await unwrapAsync("app.close", () => client.close());
    },
  };

  // Expose internal metadata non-enumerably for CLI / child host inspection if needed.
  Object.defineProperty(app, "_noticeHandlers", { value: noticeHandlers, enumerable: false });
  Object.defineProperty(app, "_definitions", { value: definitions, enumerable: false });
  Object.defineProperty(app, "_valueCodec", { value: options.valueCodec, enumerable: false });

  return app;
}

// =============================================================================
// Horsies namespace
// =============================================================================

export const Horsies: HorsiesApi = Object.freeze({
  create(
    definitions: Definitions,
    config: {
      readonly database: Database;
      readonly worker?: Worker | undefined;
      readonly scheduler?: Scheduler | undefined;
      readonly appDatabases?: readonly AppDatabase[] | undefined;
      readonly telemetry?: Telemetry | undefined;
      readonly valueCodec?: ValueCodec | undefined;
      readonly refuseSendsAndStarts?: boolean | undefined;
    },
  ): Ok<HorsiesApp> | InvalidConfig {
    const serialized = serializeDefinitions(definitions, {
      cluster: config.worker?.cluster,
      valueCodec: config.valueCodec,
    });

    let codeManifestJson = serialized.codeManifestJson;

    if (config.worker?.childProcessStart !== undefined) {
      // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
      const parsed = JSON.parse(codeManifestJson) as Record<string, unknown>;

      parsed["child_start_hooks"] = ["child_process_start"];
      codeManifestJson = JSON.stringify(parsed);
    }

    const configJson = serializeAppConfigForBridge(config, definitions);

    const callbacks = createHostCallbacks(
      definitions,
      config.valueCodec,
      config.worker?.childProcessStart?.run,
    );

    const outcome = unwrapSync("createCoreClient", () =>
      getAddon().createCoreClient(configJson, serialized.bundleJson, codeManifestJson, callbacks),
    );

    if (!outcome.ok || outcome.client === null || outcome.client === undefined) {
      return {
        ok: false,
        kind: "INVALID_CONFIG",
        problems: convertNativeProblems(outcome.problems),
      };
    }

    return ok(
      createHorsiesApp(outcome.client, definitions, {
        valueCodec: config.valueCodec,
      }),
    );
  },
});

export type Horsies = HorsiesApp;
