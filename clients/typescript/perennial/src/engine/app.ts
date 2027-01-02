// Perennial application runtime: static `check`, native host callbacks,
// `createPerennialApp`, and `Perennial.create`.

import { STORED_VALUE_MAXIMUM } from "../_catalog/defaults.ts";
import type { SeatRunner } from "./seat_pool.ts";
import type { CloseOutcome } from "../api/types.ts";
import { withChildStartHook } from "./child_start_hook.ts";
import { applyLogFormat } from "./log_format.ts";
import { unknownConfigKeys } from "./config_keys.ts";
import { CANCEL_TASK_KEYS, CANCEL_WORKFLOW_KEYS, COMMAND_KEYS, END_HOOKS_KEYS, FAIL_KEYS, KEYED_SEND_KEYS, KEYED_START_KEYS, MOVE_VERSION_KEYS, PAGE_KEYS, REQUEST_END_KEYS, RERUN_KEYED_KEYS, RERUN_KEYS, SEND_KEYS, SIGNAL_KEYS, SIGNAL_OR_START_KEYS, START_KEYS, UNBLOCK_KEYS, WAIT_CHANGE_KEYS, WAIT_KEYS, WAIT_OUTPUT_KEYS, WAIT_PUBLISHED_KEYS, WAIT_REPLY_KEYS, unknownOption } from "./option_keys.ts";
import { readSeatMarker } from "./seat_marker.ts";
import path from "node:path";
import { sendTrace } from "./trace_context.ts";
import { producerMetricsActive, recordTaskSend, recordWorkflowStart, startProducerTimer } from "./producer_metrics.ts";
import { fileURLToPath, pathToFileURL } from "node:url";

import { CHILD_MODE_FLAG } from "./child_flag.ts";
import { childMarkerAtEnd, readChildProcessState } from "./child_process_state.ts";
import { codecRootOfText } from "./codec_root.ts";
import { workerEntryOf, type ProcessCommand } from "./worker_entry.ts";
import { firstRefusedArgument, refusedReply, type CheckedArguments } from "./call_arguments.ts";
import { firstItemRefusal, firstSendOptionRefusal } from "./send_option_checks.ts";
import { runLimitOrRefusal } from "./run_limit_key.ts";
import { isThrown, readThrown } from "../thrown-facts.ts";
import { whileRunning } from "./detached_failures.ts";
import { logThrown, runOfOccupant } from "./thrown_log.ts";
import { withLeftWork } from "./left_work.ts";
import { definitionTextProblems } from "./definition_texts.ts";
import { configProblemOf, definitionDefaultsOf, problemsOfRefusedCheck } from "./native_problems.ts";
import { startByFact, matchKeyOnWire, onceFact, retentionFact } from "./definitions.ts";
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
  decodeReadWorkflowDefinitionAnswer,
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
  encodeReadWorkflowDefinition,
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
  RepeatAnsRepaired,
  RerunTaskRunAns,
  RerunWorkflowRunAnsAnswer,
  ReadAttemptsAnsAttemptsItem,
  ReadStepAnsOutcome,
  ReadStepReqDefinition,
  ReadTaskPublishedAns,
  ReadTaskStateAns,
  ReadWorkflowPublishedAns,
  SendTaskBatchReqItemsItem,
  SendTaskReqItemDeadline,
  SendTaskReqItemDue,
  SendTaskReqItemKey,
  SendTaskReqItemRetention,
  SignalOrStartWorkflowAns,
  SignalWorkflowAns,
  StartWorkflowBatchReqItemsItem,
  StartWorkflowReqItemDeadline,
  TaskRunForKeyAns,
  WaitTaskRunAnsEndedEnd,
  WaitWorkflowRunAnsEndedDetail,
  WorkflowRunForKeyAns,
} from "../_catalog/wire_ops.ts";
import { bodyOutcomeEndAnswer, judgeBodyEnd, returnedOutcomeAnswer, thrownEndText } from "./body_end.ts";
import { LOOP_MARKS_OFF } from "./loop_marks.ts";
import { WalkWork, atOnce, inLaterTurns, inTurns } from "./pieces.ts";
import type { Pieces } from "./pieces.ts";
import type { CallbackRunner, LoopMarks } from "./loop_marks.ts";
import { createAttempt, registerNoWaitAppFactory } from "./attempt.ts";
import { getAddon, laterLoopTurn, LARGEST_BRIDGE_COUNT, unwrapAsync, unwrapAsyncAtOnce, unwrapSync, wrapBodyCallback, wrapNativeCallback } from "./bridge.ts";
import type {
  NativeChildHookAnswer,
  NativeChildHookInvocation,
  NativeCodecAnswer,
  NativeCodecArg,
  NativeBodyPlace,
  NativeCoreAttempt,
  NativeCoreClient,
  NativeDbStepInvocation,
  NativeDurableAnswer,
  NativeDurableInvocation,
  NativeGraphAnswer,
  NativeGraphInvocation,
  NativeHostCallbacks,
  NativeTaskAnswer,
  NativeSeatStartAnswer,
  NativeTaskInvocation,
  NativeTypeCheckAnswer,
  NativeTypeCheckArg,
  NativeWireReply,
} from "./bridge.ts";
import {
  createInTransaction,
  inDatabaseStep,
  taskRefOfSameDefinition,
  workflowRefOfSameDefinition,
} from "./caller_tx.ts";
import { createWorkflowContext, type DurableLedger, PerennialSuspendSignal, UnreadableRecordSignal } from "./context.ts";
import type {
  DatabaseStepTaskDefinitionInternal,
  DefinitionsInternal,
  DurableFunctionDefinitionInternal,
  GraphDefinitionInternal,
  PublishedValueInternal,
  SignalDefinitionInternal,
  TaskDefinitionInternal,
  TaskImplementationInternal,
  WorkflowImplementationInternal,
} from "./definitions.ts";
import { giveUpMicros } from "./give_up.ts";
import { buildGraphBlueprintJson } from "./graph.ts";
import {
  makeChangeToken,
  makeEncodedError,
  makeErrorDataErased,
  makePageCursor,
  makeQuarantineIdFromParts,
  makeTaskRunIdFromUuid,
  makeWorkerId,
  makeWorkflowRunIdFromUuid,
  knownTaskName,
  knownWorkflowName,
  knownWorkflowVersion,
  makeTaskRunRef,
  makeWorkflowRunRef,
  TaskRunRef as TaskRunRefValue,
  taskRunIdToUuid,
  UTF8_ENCODER,
  DurableRunRef as DurableRunRefValue,
  GraphRunRef as GraphRunRefValue,
  runRefFactsOf,
  workflowRunIdToUuid,
} from "./ids.ts";
import type {
  HeldCallInternal,
  HeldVerb,
} from "./ids.ts";
import { checkSubject, invalidConfig } from "../api/invalid_config.ts";
import { makeErr, makeOk, makeOutcome } from "../api/outcomes.ts";
import { parseWithAcorn } from "../check/acorn_parser.ts";
import { OutcomeLedger } from "../api/outcomes.ts";
import type { LedgerSlot } from "../api/outcomes.ts";
import {
  failedCommand,
  failedWrite,
  isMaybeWrittenKind,
  keyOfMaybe,
  maybeWrittenRuns,
  notWrittenKindOf,
  onlyRun,
  repeatPlanOf,
  specWithPlan,
} from "../api/write_outcomes.ts";
import type { FailedWriteSpec, MaybeWrittenKind, RepeatPlan } from "../api/write_outcomes.ts";
import { decodeStepFacts } from "./step_run.ts";
import { PerennialDefect, isWireReason, makeBatchItemRefused, makeInvalidCall, makeRunValueUnreadable, makeValueUnreadable, missingBatchItem, ok, refusalFromWireMeta, requireKeyOfReplay } from "./results.ts";
import type { WireRefusal } from "./results.ts";
import {
  checkSchemaBytes,
  completed,
  decodeEncodedError,
  decodeEncodedValue,
  decodeInPieces,
  decodeSchemaBytes,
  ERROR_DATA_LEVELS_AROUND,
  encodeInPieces,
  encodeSchemaBytes,
  endReason,
  notCompleted,
  parseStoredJson,
  reviveDeclaredOrSystemError,
  schemaTypeText,
} from "./schema.ts";
import { encodeRefusalCode, h, schemaFailed, schemaOk } from "./schema.ts";
import type { SchemaFailure, SchemaResult } from "./schema.ts";
import { serializeDatabaseConfig, serializeDefinitions } from "./serialize.ts";
import { readSourceFile } from "./source_text.ts";
import {
  createFeed,
  createLimits,
  createOps,
  createQueues,
  createTasks,
  createSchedules,
  decodeWorkflowRunEventRaw,
  isTaskRunRefValue,
} from "./subsurfaces.ts";
import { firstTextNotUtf8, hasLoneSurrogate, onceKeyText, textNotUtf8, type TextNotUtf8 } from "./text_utf8.ts";
import {
  DurationNotWholeMicroseconds,
  durationToMicros,
  encodingDurations,
  MICROS_PER_SECOND,
  waitBoundMicros,
  wholeMicrosOrRefusal,
} from "./units.ts";
import {
  microsToInstant,
  parseOriginJson,
  taskRunQueue,
  taskRunStatus,
  workflowFormOnWire,
  workflowRunStatus,
} from "./wire_convert.ts";
import { brand } from "./types.ts";
import type {
  ReplayTestOutcome,
  ServeFaults,
  AnyErrorDefinition,
  AnyRunRef,
  AnyTaskRunRef,
  AnyWorkflowRunRef,
  AppDatabase,
  DurableRunRef,
  GraphRunRef,
  Found,
  NotRead,
  DeployError,
  OutputPosition,
  PageOptions,
  RunEndReason,
  StillOpen,
  AttemptCancelled,
  AttemptCompleted,
  AttemptEndedByEngine,
  AttemptFacts,
  AttemptFailed,
  AttemptsReadReason,
  BuiltInCode,
  CallName,
  ChangeToken,
  CheckPassed,
  CodecContext,
  CodecRole,
  ConfigProblem,
  Database,
  DatabaseStepTaskDefinition,
  StartBy,
  DeadlineCause,
  Definitions,
  Duration,
  EncodedError,
  EndedBy,
  EncodedValue,
  EndHooksStarted,
  FeedEvent,
  Perennial as PerennialApp,
  PerennialApi,
  InvalidConfig,
  KeyedRun,
  LogFormat,
  MetricsEndpoint,
  Ok,
  Once,
  Origin,
  OutputChunk,
  Page,
  ParentCpu,
  PublishedValue,
  Quarantine,
  RelayWake,
  Retention,
  RunEndKind,
  Scheduler,
  Schema,
  SignalOrStartOptions,
  SignalAwaitingReply,
  SignalDefinition,
  SignalDelivery,
  SignalSent,
  StepFacts,
  StepState,
  TaskDefinition,
  TaskRunId,
  TaskRunRef,
  TaskRunFacts,
  TaskRunStateCode,
  Telemetry,
  ValueCodec,
  ValueErased,
  Worker,
  WorkerStopCause,
  WorkflowCommand,
  WorkflowDefinition,
  WorkflowFailureCause,
  WorkflowRunEvent,
  WorkflowRunId,
  WorkflowRunRef,
  WorkflowRunFacts,
  WorkflowRunStateCode,
  AnyDurableRunRef,
  CancelScope,
  CommandOptions,
  HeldCall,
  Err,
  DurableRunRef as DurableRunRefOf,
  GraphRunRef as GraphRunRefOf,
  InvalidCall,
  InvalidCallCode,
  KeyedBatchSendOutcome,
  KeyedSendItem,
  KeyedSendOptions,
  QuarantineId,
  KeyedSendOutcome,
  KeyedStartItem,
  KeyedStartOptions,
  Repeatable,
  RunningSteps,
  BatchSendOutcome,
  SendItem,
  SendOptions,
  SendOutcome,
  StartItem,
  StartOptions,
} from "./types.ts";
import { isTime, timeToMicros } from "./value_kinds.ts";
import type { Instant } from "./value_kinds.ts";

// =============================================================================
// Internal helper types & guards
// =============================================================================

interface SignalAwaitingReplyInternal<R> extends SignalAwaitingReply<R> {
  readonly _retentionClassId: number;
  readonly _dedupDigest: string;
  readonly _replySchema?: Schema<R> | undefined;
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

// =============================================================================
// Static check
// =============================================================================

/** Whether a `serve` of this process runs. */
let serveRuns = false;

/**
 * Runs `serve` as the only one of this process. A child of a worker runs the program of the worker again, and each
 * `serve` in it would read the one socket to the worker, so a program serves one app at a time.
 * @throws PerennialDefect when another `serve` of this process runs. That one goes on.
 */
async function asTheOneServeOfThisProcess<T>(serve: () => Promise<T>): Promise<T> {
  if (serveRuns) {
    throw new PerennialDefect("app.serve", "a worker of this program runs already: serve one app for each process");
  }

  serveRuns = true;

  try {
    return await serve();
  } finally {
    serveRuns = false;
  }
}

/** The facts of this process that decide the command of its children. */
function currentProcessCommand(): ProcessCommand {
  const isBun = process.versions["bun"] !== undefined;
  const launcherExtension = fileURLToPath(import.meta.url).endsWith(".ts") ? ".ts" : ".js";
  const launcherPath = fileURLToPath(new URL(`./child_launcher${launcherExtension}`, import.meta.url));

  return {
    launcher: isBun
      ? { flag: "--preload", file: launcherPath, path: launcherPath }
      : { flag: "--import", file: pathToFileURL(launcherPath).href, path: launcherPath },
    execPath: process.execPath,
    execArgv: process.execArgv,
    argv: process.argv,
    workingDirectory: process.cwd(),
  };
}

/**
 * The command that a child of this worker runs. An entry that cannot be run again gets the bare marker command: it is
 * never run, because `serve` refuses that entry before the core starts a child (`WORKER_ENTRY_NOT_RERUNNABLE`).
 */
function launchCommandOfProcess(): { readonly program: string; readonly args: readonly string[] } {
  const entry = workerEntryOf(currentProcessCommand());

  switch (entry.kind) {
    case "RERUNNABLE":
      return { program: entry.program, args: entry.args };
    case "NOT_RERUNNABLE":
      return { program: process.execPath, args: [CHILD_MODE_FLAG] };
    default:
      return entry satisfies never;
  }
}

/** The counts of the configuration: the bridge reads each as a number of 32 bits. Each other number has 64 bits. */
const CONFIG_COUNTS: ReadonlySet<string> = new Set([
  "poolSize",
  "count",
  "seatsPerProcess",
  "databaseStepConnections",
  "recycleAfterCount",
  "prefetchBuffer",
  "wakeUpCrashLimit",
]);

/** The problem of the number `value` at `path` of the configuration, or `undefined`. Every number there is a whole count
 * or a size from 0 on. JSON writes `null` for `NaN` and for an infinite number, and the bridge reads `null` as "not
 * set", so such a value must not reach it. `metricsEndpointProblems` judges the metrics port. Pure. */
function configNumberProblem(path: string, value: number): ConfigProblem | undefined {
  const field = path.slice(path.lastIndexOf(".") + 1);
  const largest = CONFIG_COUNTS.has(field) ? LARGEST_BRIDGE_COUNT : Number.MAX_SAFE_INTEGER;
  const isJudgedElsewhere = path === "telemetry.metrics.port";

  if (isJudgedElsewhere || (Number.isInteger(value) && value >= 0 && value <= largest)) {
    return undefined;
  }

  return {
    severity: "PROBLEM",
    location: { cause: "NOT_CAPTURED" },
    code: "VALUE_OUT_OF_BOUND",
    subject: checkSubject(`config ${path}`),
    detail: `config ${path} is ${String(value)}; it is a whole number from 0 to ${String(largest)}`,
  };
}

/** The members of each closed choice of the configuration. The types make each list complete. */
const LOG_FORMATS: Readonly<Record<LogFormat, true>> = { TEXT: true, JSON: true };
const PARENT_CPUS: Readonly<Record<ParentCpu, true>> = { SHARED: true, OWN_CORE: true };
const RELAY_WAKES: Readonly<Record<RelayWake["kind"], true>> = { LISTEN_ON_DATABASE_URL: true, LISTEN_ON_SESSION_URL: true, POLL: true };

/** The closed choices of the configuration, by place (`[]` is each entry of a list), with the texts that each one takes. */
const CONFIG_CHOICES: ReadonlyMap<string, readonly string[]> = new Map([
  ["telemetry.logs", Object.keys(LOG_FORMATS)],
  ["worker.parentCpu", Object.keys(PARENT_CPUS)],
  ["appDatabases[].relayWake.kind", Object.keys(RELAY_WAKES)],
]);

/** The problem of the choice `value` at `path` of the configuration, which is none of `choices`, or `undefined`. Pure. */
function configChoiceProblem(path: string, value: unknown, choices: readonly string[]): ConfigProblem | undefined {
  if (typeof value === "string" && choices.includes(value)) {
    return undefined;
  }

  return {
    severity: "PROBLEM",
    location: { cause: "NOT_CAPTURED" },
    code: "VALUE_OUT_OF_BOUND",
    subject: checkSubject(`config ${path}`),
    detail: `config ${path} is ${typeof value === "string" ? JSON.stringify(value) : `a ${typeof value}`}; it is one of ${choices.join(", ")}`,
  };
}

/** The fields of the configuration that hold a database URL. */
const CONFIG_URLS: ReadonlySet<string> = new Set(["url", "poolerSessionUrl"]);

/** The problem of the text `value` at `path` of the configuration, which UTF-8 cannot encode, or `undefined`. It shows no
 * part of the text, which can hold a password. Pure. */
function configTextProblem(path: string, value: string): ConfigProblem | undefined {
  if (!hasLoneSurrogate(value)) {
    return undefined;
  }

  return {
    severity: "PROBLEM",
    location: { cause: "NOT_CAPTURED" },
    code: CONFIG_URLS.has(path.slice(path.lastIndexOf(".") + 1)) ? "DATABASE_URL_MALFORMED" : "TEXT_NOT_UTF8",
    subject: checkSubject(`config ${path}`),
    detail: `config ${path} holds a lone surrogate that UTF-8 cannot encode`,
  };
}

/** The problem of a length of `micros` microseconds at `path` of the configuration, or `undefined`: below zero, or with a
 * part below one microsecond. Pure. */
function configLengthProblem(path: string, micros: number): ConfigProblem | undefined {
  if (micros < 0) {
    return {
      severity: "PROBLEM",
      location: { cause: "NOT_CAPTURED" },
      code: "DURATION_NOT_ABOVE_ZERO",
      subject: checkSubject(`config ${path}`),
      detail: `config ${path} is ${String(micros)}; a duration is above zero`,
    };
  }

  if (Number.isInteger(micros)) {
    return undefined;
  }

  return {
    severity: "PROBLEM",
    location: { cause: "NOT_CAPTURED" },
    code: "DURATION_NOT_WHOLE_MICROSECONDS",
    subject: checkSubject(`config ${path}`),
    detail: `config ${path} is ${String(micros)} microseconds, which has a part below one microsecond`,
  };
}

/** The configuration problems the bridge cannot take as JSON: a choice outside its closed set (`VALUE_OUT_OF_BOUND`), a
 * text that UTF-8 cannot encode (`TEXT_NOT_UTF8`, or `DATABASE_URL_MALFORMED` for a URL), a length below zero
 * (`DURATION_NOT_ABOVE_ZERO`) or with a part below one
 * microsecond (`DURATION_NOT_WHOLE_MICROSECONDS`), a number outside its range (`VALUE_OUT_OF_BOUND`), and one app database
 * name listed twice (`APP_DATABASE_NAME_REPEATED`). `config` is the part of the configuration of `Perennial.create` that
 * goes to the bridge: plain values, lists and records. Pure. */
function configProblemsBeforeCore(config: object): readonly ConfigProblem[] {
  const found: ConfigProblem[] = [];

  const add = (problem: ConfigProblem | undefined): void => {
    if (problem !== undefined) {
      found.push(problem);
    }
  };

  const walk = (value: unknown, path: string): void => {
    if (value === null || value === undefined || typeof value === "function") {
      return;
    }

    const choices = CONFIG_CHOICES.get(path.replaceAll(/\[\d+\]/gu, "[]"));

    if (choices !== undefined) {
      add(configChoiceProblem(path, value, choices));

      return;
    }

    if (typeof value === "string") {
      add(configTextProblem(path, value));

      return;
    }

    if (typeof value === "number") {
      add(configNumberProblem(path, value));

      return;
    }

    if (typeof value !== "object") {
      return;
    }

    // SAFETY: the object holds a `microseconds` member, which the `in` check reads; the second read checks its type.
    if ("microseconds" in value && typeof (value as { readonly microseconds?: unknown }).microseconds === "number") {
      // SAFETY: the branch checked that the `microseconds` member is a number.
      add(configLengthProblem(path, (value as { readonly microseconds: number }).microseconds));

      return;
    }

    if (Array.isArray(value)) {
      value.forEach((item, index) => walk(item, `${path}[${String(index)}]`));

      return;
    }

    // SAFETY: the value is a non-null, non-array object, so its entries are the key-value pairs of the walk.
    for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
      walk(item, path === "" ? key : `${path}.${key}`);
    }
  };

  walk(config, "");

  // SAFETY: the configuration of `Perennial.create` holds `appDatabases`, when set, as its list of database entries.
  const databases = (config as { readonly appDatabases?: readonly { readonly name?: unknown }[] | undefined }).appDatabases;

  if (databases !== undefined) {
    const seen = new Set<string>();
    const repeated = new Set<string>();

    for (const entry of databases) {
      const name = typeof entry.name === "string" ? entry.name : undefined;

      if (name === undefined) {
        continue;
      }

      if (seen.has(name)) {
        if (!repeated.has(name)) {
          repeated.add(name);
          found.push({
            severity: "PROBLEM",
            location: { cause: "NOT_CAPTURED" },
            code: "APP_DATABASE_NAME_REPEATED",
            subject: checkSubject(`config appDatabases.${name}`),
            detail: `app database \`${name}\` is listed twice; each app database has one entry`,
          });
        }
      } else {
        seen.add(name);
      }
    }
  }

  return found;
}

/** The bounds of `telemetry.metrics`: the TCP ports, and the longest DNS name (RFC 1035) as the core bounds the host. */
const METRICS_PORT_MINIMUM = 1;
const METRICS_PORT_MAXIMUM = 65_535;
const METRICS_HOST_MAXIMUM_BYTES = 253;

/** The host of a metrics endpoint that names none: only the same machine or container reaches it. */
const DEFAULT_METRICS_HOST = "localhost";

/** The bounds of an OTLP trace endpoint, an app database outbox schema and a relay poll interval that the client
 * checks before it hands the value to the native bridge. */
const OTLP_ENDPOINT_MAXIMUM_BYTES = 2_048;
const OUTBOX_SCHEMA_MAXIMUM_BYTES = 63;
const RELAY_POLL_EVERY_MINIMUM_MICROS = 100_000;

/** The problems of a metrics endpoint: a port outside the TCP ports, and a host that is empty or too long. Empty when it
 * has none. Pure. */
function metricsEndpointProblems(metrics: MetricsEndpoint | undefined): readonly ConfigProblem[] {
  if (metrics === undefined) {
    return [];
  }

  const found: ConfigProblem[] = [];
  const { port, host } = metrics;

  if (!Number.isInteger(port) || port < METRICS_PORT_MINIMUM || port > METRICS_PORT_MAXIMUM) {
    found.push({
      severity: "PROBLEM",
      location: { cause: "NOT_CAPTURED" },
      code: "VALUE_OUT_OF_BOUND",
      subject: checkSubject("telemetry.metrics.port"),
      detail: `telemetry.metrics.port ${String(port)} is not a TCP port from ${String(METRICS_PORT_MINIMUM)} to ${String(METRICS_PORT_MAXIMUM)}`,
    });
  }

  if (typeof host === "string") {
    const bytes = Buffer.byteLength(host, "utf8");

    if (bytes === 0 || bytes > METRICS_HOST_MAXIMUM_BYTES) {
      found.push({
        severity: "PROBLEM",
        location: { cause: "NOT_CAPTURED" },
        code: "VALUE_OUT_OF_BOUND",
        subject: checkSubject("telemetry.metrics.host"),
        detail: `telemetry.metrics.host is ${String(bytes)} bytes; it is 1 to ${String(METRICS_HOST_MAXIMUM_BYTES)} bytes`,
      });
    }
  }

  return found;
}

/** The metrics endpoint as the bridge reads it, or `null` when the worker serves none. Pure. */
function metricsDtoOf(metrics: MetricsEndpoint | undefined): { readonly port: number; readonly host: string } | null {
  return metrics === undefined ? null : { port: metrics.port, host: metrics.host ?? DEFAULT_METRICS_HOST };
}

/** The bound problems of configuration values that the bridge would refuse before the core check: an OTLP trace
 * endpoint, an app database schema and a relay poll interval, as a non-empty list, or `undefined` when they have none.
 * Pure. */
function bridgeConfigProblems(config: {
  readonly appDatabases?: readonly AppDatabase[] | undefined;
  readonly telemetry?: Telemetry | undefined;
}): readonly [ConfigProblem, ...ConfigProblem[]] | undefined {
  const found: ConfigProblem[] = [];
  const otlp = config.telemetry?.otlpTraceEndpoint;

  if (otlp !== undefined && !hasLoneSurrogate(otlp)) {
    const size = UTF8_ENCODER.encode(otlp).byteLength;

    if (size === 0 || size > OTLP_ENDPOINT_MAXIMUM_BYTES) {
      found.push({
        severity: "PROBLEM",
        location: { cause: "NOT_CAPTURED" },
        code: "VALUE_OUT_OF_BOUND",
        subject: checkSubject("config telemetry.otlp_trace"),
        detail: `otlp_trace is ${String(size)} bytes; it is 1 to ${String(OTLP_ENDPOINT_MAXIMUM_BYTES)} bytes`,
      });
    }
  }

  for (const entry of config.appDatabases ?? []) {
    const schema = entry.schema ?? "public";

    if (!hasLoneSurrogate(schema)) {
      const size = UTF8_ENCODER.encode(schema).byteLength;

      if (size === 0 || size > OUTBOX_SCHEMA_MAXIMUM_BYTES || schema.includes("\0")) {
        found.push({
          severity: "PROBLEM",
          location: { cause: "NOT_CAPTURED" },
          code: "VALUE_OUT_OF_BOUND",
          subject: checkSubject(`config app_databases.${entry.name}.schema`),
          detail: `schema is ${String(size)} bytes; it is 1 to ${String(OUTBOX_SCHEMA_MAXIMUM_BYTES)} bytes with no NUL`,
        });
      }
    }

    if (entry.relayWake.kind === "POLL") {
      const every = entry.relayWake.every.microseconds;

      if (Number.isInteger(every) && every >= 0 && every < RELAY_POLL_EVERY_MINIMUM_MICROS) {
        found.push({
          severity: "PROBLEM",
          location: { cause: "NOT_CAPTURED" },
          code: "VALUE_OUT_OF_BOUND",
          subject: checkSubject(`config app_databases.${entry.name}.relay_wake.every_micros`),
          detail: `every is ${String(every)} microseconds; it is at least ${String(RELAY_POLL_EVERY_MINIMUM_MICROS)}`,
        });
      }
    }
  }

  const [first, ...rest] = found;

  return first === undefined ? undefined : [first, ...rest];
}

/**
 * The problems of the definitions that the core cannot read (the texts that UTF-8 cannot encode), as a non-empty list,
 * or `undefined` when it can. `check`, `Perennial.create` and `TestRuntime.create` answer them without the core check.
 * Every other problem, a schedule pattern text included, goes to the core check. Pure.
 */
export function problemsBeforeCore(definitions: Definitions): readonly [ConfigProblem, ...ConfigProblem[]] | undefined {
  const [first, ...rest] = [...definitionTextProblems(definitions)];

  return first === undefined ? undefined : [first, ...rest];
}

/** Synchronous static check of `Definitions`. It reads the source files that declare them, and no database. */
export function check(definitions: Definitions): Ok<CheckPassed> | Err<InvalidConfig> {
  const refused = problemsBeforeCore(definitions);

  if (refused !== undefined) {
    return makeErr(invalidConfig(refused, "CHECK"), undefined, "check");
  }

  const serialized = serializeDefinitions(definitions, {
    bodies: "NOT_RUN_BY_THIS_PROCESS",
    parseProgram: parseWithAcorn,
    readSource: readSourceFile,
  });

  const outcome = unwrapSync("checkDefinitionsStatic", () =>
    getAddon().checkDefinitionsStatic(
      serialized.bundleJson,
      serialized.registeredTaskNames,
      serialized.registeredBlockingTaskNames,
      serialized.registeredDbStepNames,
      serialized.registeredDurableKeys,
      serialized.registeredGraphKeys,
    ),
  );

  if (outcome.ok) {
    if (
      outcome.definitions === undefined || outcome.definitions === null
      || outcome.buildersRun === undefined || outcome.buildersRun === null
      || outcome.findings === undefined || outcome.findings === null
      || outcome.defaults === undefined || outcome.defaults === null
    ) {
      throw new PerennialDefect("app.check", "core fact missing: a passed check names no definition count, builder count, findings or defaults");
    }

    return ok({
      definitions: outcome.definitions,
      buildersRun: outcome.buildersRun,
      findings: outcome.findings.map((finding) => configProblemOf(finding, "app.check")),
      defaults: definitionDefaultsOf(outcome.defaults, "app.check"),
    });
  }

  return makeErr(invalidConfig(problemsOfRefusedCheck(outcome.problems, "app.check"), "CHECK"), undefined, "check");
}

// =============================================================================
// Task / DB step / Durable result encoding for native callbacks
// =============================================================================

/** The reason of a bad return that a client judges. */
type ReturnFault = "RETURN_TYPE_MISMATCH" | "RETURN_VALUE_NOT_STORABLE";

/** The reason of a returned value, or of the data of a declared error, that does not encode. Pure. */
function returnFaultOf(failure: SchemaFailure): ReturnFault {
  return failure.kind === "VALUE_NOT_STORABLE" ? "RETURN_VALUE_NOT_STORABLE" : "RETURN_TYPE_MISMATCH";
}

/** A body end that the client refuses to encode: the body gave a value that does not fit. No value is stored. */
interface WireFailure {
  readonly ok: false;
  readonly kind: "NOT_ENCODED";
  readonly fault: ReturnFault;
  readonly message: string;
}

/** The data of the declared error `code` is over the stored value bound: the body ends `RESULT_TOO_LARGE`. */
interface ErrorDataTooLarge {
  readonly ok: false;
  readonly kind: "DATA_TOO_LARGE";
  readonly code: string;
}

function wireFailure(message: string, fault: ReturnFault = "RETURN_TYPE_MISMATCH"): WireFailure {
  return { ok: false, kind: "NOT_ENCODED", fault, message };
}

/** The end of an attempt whose result or error data is over the stored value bound: nothing of it is sent. */
function resultTooLargeAnswer(message: string): NativeTaskAnswer {
  return { kind: "DECLARED_ERROR", errorCode: "RESULT_TOO_LARGE", errorMessage: message };
}

function errorDataTooLarge(code: string): ErrorDataTooLarge {
  return { ok: false, kind: "DATA_TOO_LARGE", code };
}

/** The end of an attempt whose stored input does not decode into the input type. No body runs. */
export function storedInputUnreadableAnswer(failure: SchemaFailure): NativeTaskAnswer {
  return {
    kind: "DECLARED_ERROR",
    errorCode: "STORED_INPUT_UNREADABLE",
    errorMessage: `the stored input does not read as the input type: ${failure.message}`,
  };
}

/** The end of a body whose return value does not fit its declared type or has no stored form. Nothing is stored. */
function refusedReturnAnswer(fault: ReturnFault, message: string): NativeTaskAnswer {
  return { kind: "DECLARED_ERROR", errorCode: fault, errorMessage: message };
}

/** The end of a durable body whose return the run cannot end with. The core quarantines the run with this reason, and its
 * recorded steps stay: a corrected build completes it after an unblock. */
function refusedDurableReturn(fault: ReturnFault | "RETURN_NOT_A_TASK_RESULT", message: string): NativeDurableAnswer {
  return { kind: "RETURN_REFUSED", errorCode: fault, message };
}

/** The end of a body that returned no `ok(...)` or `err(...)`. */
function returnNotATaskResultAnswer(message: string): NativeTaskAnswer {
  return { kind: "DECLARED_ERROR", errorCode: "RETURN_NOT_A_TASK_RESULT", errorMessage: message };
}

/** Schema for a declared error that has no data schema: refuses any extra member via the same rule as `h.object({})`. */
const NO_ERROR_DATA_SCHEMA: Schema<Record<string, never>> = h.object({});

/** The JSON kind of a return value, for a failed declared-type check. */
function returnValueKind(value: unknown): string {
  if (value === null) {
    return "null";
  }

  return Array.isArray(value) ? "array" : typeof value;
}

/** Whether a value did not encode because its text is too long, and not because it does not fit. */
function isTooLarge(failure: SchemaFailure): boolean {
  return failure.kind === "VALUE_TOO_LARGE" || failure.kind === "TEXT_ABOVE_LIMIT";
}

function* declaredErrorInPieces(
  errorValue: unknown,
  declaredErrors: readonly AnyErrorDefinition[],
  textLimitBytes: number,
  bodyKind: "task" | "workflow",
): Pieces<
  | {
      readonly ok: true;
      readonly errorCode: string;
      readonly errorMessage: string | null;
      readonly errorData: Uint8Array | null;
    }
  | WireFailure
  | ErrorDataTooLarge
> {
  if (errorValue === null || typeof errorValue !== "object") {
    return wireFailure("declared error value must be an object with a string `kind`");
  }

  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  const record = errorValue as Record<string, unknown>;
  const code = record["kind"];

  if (typeof code !== "string" || code.length === 0) {
    return wireFailure("declared error value is missing string `kind`");
  }

  // SAFETY: declared/system error union matches the validated error payload.
  const matched = declaredErrors.find((e) => e.code === code) as
    | (AnyErrorDefinition & { readonly _dataSchema?: Schema<unknown> | undefined })
    | undefined;

  if (matched === undefined) {
    return wireFailure(`the ${bodyKind} does not declare the error code ${code}`);
  }

  const payloadFields: Record<string, unknown> = {};
  let hasExtraFields = false;

  for (const [k, v] of Object.entries(record)) {
    if (k !== "kind" && v !== undefined) {
      payloadFields[k] = v;
      hasExtraFields = true;
    }
  }

  let errorData: Uint8Array | null = null;

  if (matched._dataSchema !== undefined) {
    const encoded = yield* encodeInPieces(matched._dataSchema, payloadFields, new WalkWork(textLimitBytes), ERROR_DATA_LEVELS_AROUND);

    if (!encoded.ok) {
      return isTooLarge(encoded.error)
        ? errorDataTooLarge(code)
        : wireFailure(
            `the data of the declared error ${code} does not fit its schema (the error object is one of the JSON levels): ${encoded.error.message}`,
            returnFaultOf(encoded.error),
          );
    }

    errorData = encoded.value;
  } else if (hasExtraFields) {
    const encoded = yield* encodeInPieces(NO_ERROR_DATA_SCHEMA, payloadFields, new WalkWork(textLimitBytes));

    if (!encoded.ok) {
      return wireFailure(
        `the data of the declared error ${code} does not fit its schema: ${encoded.error.message}`,
        returnFaultOf(encoded.error),
      );
    }

    throw new PerennialDefect("declaredErrorInPieces", `empty error schema accepted extra fields for ${code}`);
  }

  const msg = typeof record["message"] === "string" ? record["message"] : null;

  return { ok: true, errorCode: code, errorMessage: msg, errorData };
}

/** Encode a `TaskResult` returned by a task body, DB step body, or test stand-in into `NativeTaskAnswer`. `textLimitBytes`: the most
 * bytes of the JSON text. It is not the limit that the app declares: the limit that the cluster registered judges the value,
 * and only the core knows it. */
export function encodeTaskResultToNativeAnswer(
  result: unknown,
  outputSchema: Schema<unknown>,
  declaredErrors: readonly AnyErrorDefinition[],
  ledger: OutcomeLedger,
  textLimitBytes?: number,
): NativeTaskAnswer {
  return atOnce(taskResultInPieces(result, outputSchema, declaredErrors, ledger, textLimitBytes));
}

/** `encodeTaskResultToNativeAnswer` in pieces. */
export function* taskResultInPieces(
  result: unknown,
  outputSchema: Schema<unknown>,
  declaredErrors: readonly AnyErrorDefinition[],
  ledger: OutcomeLedger,
  textLimitBytes: number = STORED_VALUE_MAXIMUM,
): Pieces<NativeTaskAnswer> {
  const verdict = judgeBodyEnd(result, ledger);

  if (verdict.kind === "RETURNED_FAILED_OUTCOME") {
    return returnedOutcomeAnswer(result, verdict);
  }

  if (verdict.kind !== "CLEAN") {
    return bodyOutcomeEndAnswer(verdict);
  }

  if (result === null || typeof result !== "object") {
    return returnNotATaskResultAnswer(`task body must return ok(...) or err(...), got ${typeof result}`);
  }

  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  const rec = result as Record<string, unknown>;

  if (rec["kind"] === "OK") {
    const outBytes = yield* encodeInPieces(outputSchema, rec["value"], new WalkWork(textLimitBytes));

    if (!outBytes.ok && outBytes.error.kind === "TEXT_ABOVE_LIMIT") {
      return { kind: "DECLARED_ERROR", errorCode: "RESULT_TOO_LARGE", errorMessage: outBytes.error.message };
    }

    if (!outBytes.ok) {
      return outBytes.error.kind === "VALUE_TOO_LARGE"
        ? resultTooLargeAnswer(`the return value is not stored: ${outBytes.error.message}`)
        : refusedReturnAnswer(returnFaultOf(outBytes.error), `the return value does not fit the declared type: ${outBytes.error.message}, got ${returnValueKind(rec["value"])}`);
    }

    return { kind: "OK", output: outBytes.value };
  }

  if (rec["kind"] === "ERR" && "error" in rec) {
    const declared = yield* declaredErrorInPieces(rec["error"], declaredErrors, textLimitBytes, "task");

    if (!declared.ok) {
      return declared.kind === "DATA_TOO_LARGE"
        ? resultTooLargeAnswer(`the data of the declared error ${declared.code} is above the stored value limit`)
        : refusedReturnAnswer(declared.fault, declared.message);
    }

    const { errorCode, errorMessage, errorData } = declared;

    return {
      kind: "DECLARED_ERROR",
      errorCode,
      ...(errorMessage !== null ? { errorMessage } : {}),
      ...(errorData !== null ? { errorData } : {}),
    };
  }

  if (answersStopRequest(rec)) {
    return { kind: "STOP_REQUESTED" };
  }

  return returnNotATaskResultAnswer("task body returned an invalid TaskResult");
}

/** Whether a body returned the `StopRequested` that `attempt.stopRequest()` gave it. */
function answersStopRequest(returned: unknown): boolean {
  return (
    typeof returned === "object" &&
    returned !== null &&
    "kind" in returned &&
    returned.kind === "STOP_REQUESTED" &&
    "cause" in returned &&
    "requestedAt" in returned
  );
}

export function encodeDurableResultToNativeAnswer(
  result: unknown,
  outputSchema: Schema<unknown>,
  declaredErrors: readonly AnyErrorDefinition[],
  ledger: OutcomeLedger,
  textLimitBytes?: number,
): NativeDurableAnswer {
  return atOnce(durableResultInPieces(result, outputSchema, declaredErrors, ledger, textLimitBytes));
}

/** `encodeDurableResultToNativeAnswer` in pieces. `textLimitBytes`: as in `encodeTaskResultToNativeAnswer`. */
export function* durableResultInPieces(
  result: unknown,
  outputSchema: Schema<unknown>,
  declaredErrors: readonly AnyErrorDefinition[],
  ledger: OutcomeLedger,
  textLimitBytes: number = STORED_VALUE_MAXIMUM,
): Pieces<NativeDurableAnswer> {
  const verdict = judgeBodyEnd(result, ledger);

  if (verdict.kind === "RETURNED_FAILED_OUTCOME") {
    return returnedOutcomeAnswer(result, verdict);
  }

  if (verdict.kind !== "CLEAN") {
    return bodyOutcomeEndAnswer(verdict);
  }

  if (result === null || typeof result !== "object") {
    return refusedDurableReturn(
      "RETURN_NOT_A_TASK_RESULT",
      `durable body must return Ok, Err, NewSegment, or EndRunCancelled; got ${typeof result}`,
    );
  }

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const rec = result as Record<string | symbol, unknown>;

  if (rec[brand] === "NewSegment" || rec["kind"] === "NEW_SEGMENT") {
    const carry = rec["_carry"] ?? rec["carry"];

    if (!(carry instanceof Uint8Array)) {
      throw new PerennialDefect("durable body", "core fact missing: a NewSegment body result names no carry bytes");
    }

    const rawTargetVersion = rec["_targetVersion"] ?? rec["targetVersion"];

    if (rawTargetVersion !== undefined && rawTargetVersion !== null && typeof rawTargetVersion !== "number") {
      throw new PerennialDefect("durable body", "core fact broken: a NewSegment body result names a target version that is not a number");
    }

    return {
      kind: "NEW_SEGMENT",
      carry,
      ...(typeof rawTargetVersion === "number" ? { targetVersion: rawTargetVersion } : {}),
    };
  }

  if (rec[brand] === "EndRunCancelled" || rec["kind"] === "END_RUN_CANCELLED") {
    const commandId = rec["_commandId"] ?? rec["commandId"];

    if (typeof commandId !== "string") {
      throw new PerennialDefect("durable body", "core fact missing: an EndRunCancelled body result names no command id");
    }

    return {
      kind: "CANCELLED_BY_END_REQUEST",
      commandId,
    };
  }

  if (rec["kind"] === "OK") {
    const output = yield* encodeInPieces(outputSchema, rec["value"], new WalkWork(textLimitBytes));

    if (!output.ok && isTooLarge(output.error)) {
      return { kind: "OUTPUT_ABOVE_STORED_MAXIMUM" };
    }

    if (!output.ok) {
      return refusedDurableReturn(
        returnFaultOf(output.error),
        `the return value does not fit the declared type: ${output.error.message}, got ${returnValueKind(rec["value"])}`,
      );
    }

    return { kind: "COMPLETED", output: output.value };
  }

  if (rec["kind"] === "ERR" && "error" in rec) {
    const declared = yield* declaredErrorInPieces(rec["error"], declaredErrors, textLimitBytes, "workflow");

    if (!declared.ok && declared.kind === "DATA_TOO_LARGE") {
      return { kind: "ERROR_DATA_ABOVE_STORED_MAXIMUM", errorCode: declared.code };
    }

    if (!declared.ok) {
      return refusedDurableReturn(declared.fault, declared.message);
    }

    const { errorCode, errorMessage, errorData } = declared;

    return {
      kind: "FAILED",
      errorCode,
      ...(errorMessage !== null ? { errorMessage } : {}),
      ...(errorData !== null ? { errorData } : {}),
    };
  }

  return refusedDurableReturn("RETURN_NOT_A_TASK_RESULT", "durable body returned an invalid WorkflowResult");
}

/** The answer of a wake-up whose body met the record of `signal`. Pure. */
function unreadableRecordAnswer({ record, declaredType, cause }: UnreadableRecordSignal): NativeDurableAnswer {
  return { kind: "RECORD_UNREADABLE", record, declaredType, cause };
}

/** The answer of a wake-up that `failure` ended: an unreadable record, or a raise. A raise goes to the log, where `code`
 * names the body. */
function answerOfFailure(failure: unknown, code: () => string): NativeDurableAnswer {
  if (isThrown(failure, UnreadableRecordSignal)) {
    return unreadableRecordAnswer(failure);
  }

  logThrown(code(), failure);

  return { kind: "RAISED", ...raisedFacts(failure) };
}

/**
 * Runs `body`, a durable body with the encode of what it returns, and gives the answer of its wake-up. A record that did not
 * read, or a call that was refused before the core got it, ends the wake-up, whatever the body did after it: a `catch` of
 * the body takes the error, and a fallback value would hide it. What the body threw, and a refusal that it caught, go to
 * the log, where `code` names the body. It never throws.
 */
export async function durableBodyAnswer(
  ledger: DurableLedger,
  code: () => string,
  body: () => Promise<NativeDurableAnswer>,
): Promise<NativeDurableAnswer> {
  try {
    const answer = await body();

    return ledger.endedBy === undefined ? answer : answerOfFailure(ledger.endedBy, code);
  } catch (err) {
    const failure = ledger.endedBy ?? err;

    return isThrown(failure, PerennialSuspendSignal) ? { kind: "SUSPENDED" } : answerOfFailure(failure, code);
  }
}

// =============================================================================
// Host callbacks dispatcher
// =============================================================================

/** Calls a body in its place, and gives what the body gives. */
export type BodyCaller = <T>(body: () => Promise<T>) => Promise<T>;

/** The runner of the callbacks of a body in a process with no watched loop. */
const runAsItIs: CallbackRunner = (callback) => callback();

/**
 * The caller of a body at `place` on the event loop of this process:
 * - the timers that the body leaves are work of its run or its wake-up;
 * - in a process with a watched loop, the core names the occupant of `place` when the body blocks the loop.
 *
 * `sharedAsync`: the body is declared for a shared async seat.
 */
function bodyCallerAt({ occupant, runWorkToken }: NativeBodyPlace, loopMarks: LoopMarks, sharedAsync: boolean): BodyCaller {
  return <T>(body: () => Promise<T>): Promise<T> => {
    switch (loopMarks.kind) {
      case "OFF":
        return withLeftWork(runWorkToken, body, runAsItIs);
      case "ON":
        return loopMarks.heldCall(occupant, sharedAsync, (runCallback) => withLeftWork(runWorkToken, body, runCallback));
    }
  };
}

/** Runs one call of the value codec. What it throws goes to the log and then on to the core. The refusal that the caller
 * gets names only the type of the error, because its message can hold a part of the value. */
function loggedCodecCall(arg: NativeCodecArg, call: () => NativeCodecAnswer): NativeCodecAnswer {
  try {
    return call();
  } catch (err) {
    logThrown(`the value codec, in its ${arg.op} of the role ${arg.role} for ${arg.root},`, err);

    throw err;
  }
}

/** The body of the task of `impl`. A process that runs bodies refused a definition with no body at its check, so an
 * absent body here is a defect of Perennial. */
function bodyOfTask(impl: TaskImplementationInternal): NonNullable<TaskImplementationInternal["_body"]> {
  const body = impl._body;

  if (body === undefined) {
    throw new PerennialDefect("taskBody", `the task ${JSON.stringify(impl.name)} has no body in a process that runs it`);
  }

  return body;
}

/** The task implementations of `definitions`, by task name. */
export function taskImplementationsOf(definitions: Definitions): Map<string, TaskImplementationInternal> {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const defs = definitions as unknown as DefinitionsInternal;
  const taskMap = new Map<string, TaskImplementationInternal>();

  for (const impl of defs._tasks) {
    if (impl._kind === "TASK") {
      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const def = impl._definition as TaskDefinitionInternal<unknown, unknown, unknown>;

      taskMap.set(def.name, impl);
    }
  }

  return taskMap;
}

/** Run the body of task `impl` for `nativeAttempt` and the stored input `input`, and encode its answer for the bridge.
 * `callBody` calls the body on the thread that runs it.
 *
 * The return of the body fixes the end of the attempt, so the core learns of it before the encode: a timeout that passes
 * while the value is encoded does not end the attempt. When a stop came before the return, the core drops what the body
 * returned, and nothing is encoded. A body that answers a stop request itself does not ask: its answer is the stop. */
export async function runTaskBodyAttempt(options: {
  readonly impl: TaskImplementationInternal;
  readonly definitions: Definitions;
  readonly valueCodec: ValueCodec | undefined;
  readonly nativeAttempt: NativeCoreAttempt;
  readonly input: Uint8Array;
  readonly callBody: BodyCaller;
}): Promise<NativeTaskAnswer> {
  const { impl, definitions, valueCodec, nativeAttempt, input, callBody } = options;
  // SAFETY: public branded handle was constructed by this package with its internal metadata.
  const def = impl._definition as TaskDefinitionInternal<unknown, unknown, unknown>;
  const ledger = new OutcomeLedger();
  const { attempt, taskRunId, bodyEnded } = createAttempt(nativeAttempt, { valueCodec, ledger, definitions });

  let step: RunnerStep = "BEFORE_BODY";

  try {
    const decodedInput = await inTurns(decodeInPieces(def._signature.input, input));

    if (!decodedInput.ok) {
      return storedInputUnreadableAnswer(decodedInput.error);
    }

    step = "BODY";
    const result = await whileRunning(taskRunId, () => callBody(() => bodyOfTask(impl)(attempt, decodedInput.value))).finally(bodyEnded);

    step = "AFTER_BODY";

    if (!answersStopRequest(result)) {
      const first = await unwrapAsyncAtOnce("CoreAttempt.enterEndPath", () => nativeAttempt.enterEndPath());

      if (first === "ALREADY_STOPPED") {
        return { kind: "STOP_REQUESTED" };
      }
    }

    step = "ENCODE";
    const pieces = taskResultInPieces(result, def._signature.output, def._signature.errors ?? [], ledger);

    // The core counts each piece: a run whose body returned must show progress until its end is written.
    return await inLaterTurns(pieces, laterLoopTurn, () => {
      unwrapSync("CoreAttempt.endPathStep", () => nativeAttempt.endPathStep());
    });
  } catch (err) {
    return thrownEnd(step, `the body of the task ${JSON.stringify(def.name)} (task run ${attempt.runId.toText()}, attempt ${attempt.number})`, err);
  }
}

/** The part of the wrapper of a body that runs. A throw ends the attempt by the part that threw (`thrownAnswer`). */
export type RunnerStep = "BEFORE_BODY" | "BODY" | "AFTER_BODY" | "ENCODE";

/** The answer of a body whose wrapper met `err` in `step`, with one error log record that names `subject`. */
function thrownEnd(step: RunnerStep, subject: string, err: unknown): NativeTaskAnswer {
  logThrown(subject, err);

  return thrownAnswer(step, err);
}

/** The answer of a body or a stand-in whose wrapper met `err` in `step`: a throw of the body ends it unhandled; a throw in
 * the encode of the returned value, which runs code of the app, ends it `RESULT_ENCODE_RAISED`; a throw in the wrapper
 * itself is a defect of the client. Pure. */
export function thrownAnswer(step: RunnerStep, err: unknown): NativeTaskAnswer {
  const text = thrownEndText(err);

  switch (step) {
    case "BODY":
      return { kind: "UNHANDLED", message: text };
    case "ENCODE":
      return { kind: "ENCODE_RAISED", message: `the encode of the returned value threw ${text}` };
    case "BEFORE_BODY":
      return { kind: "CLIENT_DEFECT", message: `the wrapper before the body threw ${text}` };
    case "AFTER_BODY":
      return { kind: "CLIENT_DEFECT", message: `the wrapper after the body returned threw ${text}` };
  }
}

/** The texts of what a durable body threw: the name of an `Error` (`Error` for another value), and
 * the message. */
function raisedFacts(thrown: unknown): { readonly errorType: string; readonly message: string } {
  const facts = readThrown(thrown);

  return { errorType: facts.kind === "ERROR" ? facts.name : "Error", message: facts.message };
}

/** The callbacks of the app code for the core. `loopMarks`: the marks of the host-loop watch (`ON` in a served
 * child, `OFF` where the process has no loop). `seats`: starts the seats of a child, and runs a `SHARED_THREAD` task body in a worker-thread seat
 * of a served child; without one (the test runtime) the body runs on the JavaScript thread. */
export function createHostCallbacks(
  definitions: Definitions,
  loopMarks: LoopMarks,
  valueCodec?: ValueCodec,
  childStartHook?: () => Promise<void>,
  seats?: Pick<SeatRunner, "run" | "start">,
): NativeHostCallbacks {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const defs = definitions as unknown as DefinitionsInternal;
  const taskMap = taskImplementationsOf(definitions);
  const dbStepMap = new Map<string, TaskImplementationInternal>();
  const durableMap = new Map<string, WorkflowImplementationInternal>();
  const graphMap = new Map<string, WorkflowImplementationInternal>();
  const schemaMap = new Map<string, Schema<unknown>>();

  for (const impl of defs._tasks) {
    if (impl._kind === "TASK") {
      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const def = impl._definition as TaskDefinitionInternal<unknown, unknown, unknown>;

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
      ? wrapBodyCallback<NativeTaskInvocation, NativeTaskAnswer>(async (inv) => {
          const impl = taskMap.get(inv.taskName);

          if (impl === undefined) {
            // The core gives only a task that the app of this child registered.
            return {
              kind: "CLIENT_DEFECT",
              message: `task ${JSON.stringify(inv.taskName)} is not registered`,
            };
          }

          // SAFETY: public branded handle was constructed by this package with its internal metadata.
          const def = impl._definition as TaskDefinitionInternal<unknown, unknown, unknown>;

          if (def._execution._mode === "SHARED_THREAD" && seats !== undefined) {
            return seats.run(inv);
          }

          return runTaskBodyAttempt({
            impl,
            definitions,
            valueCodec,
            nativeAttempt: inv.attempt,
            input: inv.input,
            callBody: bodyCallerAt(inv.place, loopMarks, def._execution._mode === "SHARED_ASYNC"),
          });
        })
      : null;

  const dbStepBody =
    dbStepMap.size > 0
      ? // The transaction of the step is open, so its body waits for no turn of the loop. Its connection comes from the pool of the
        // steps, which bounds how many begin together.
        wrapNativeCallback<NativeDbStepInvocation, NativeTaskAnswer>(async (inv) => {
          const impl = dbStepMap.get(inv.taskName);

          if (impl === undefined) {
            // The core gives only a step that the app of this child registered.
            return {
              kind: "CLIENT_DEFECT",
              message: `database step ${JSON.stringify(inv.taskName)} is not registered`,
            };
          }

          // SAFETY: public branded handle was constructed by this package with its internal metadata.
          const def = impl._definition as DatabaseStepTaskDefinitionInternal<unknown, unknown, unknown>;
          const ledger = new OutcomeLedger();
          let step: RunnerStep = "BEFORE_BODY";

          try {
            const decodedInput = await inTurns(decodeInPieces(def._signature.input, inv.input));

            if (!decodedInput.ok) {
              return storedInputUnreadableAnswer(decodedInput.error);
            }

            // The durable body of the wake-up ran before this step: it started the culprit method of a shared async child.
            const callBody = bodyCallerAt(inv.place, loopMarks, false);
            step = "BODY";
            const result = await inDatabaseStep(inv.tx, { valueCodec, ledger }, (tx) => callBody(() => bodyOfTask(impl)(tx, decodedInput.value)));

            step = "ENCODE";

            // The transaction is still open: this work waits for no other body.
            return await inTurns(
              taskResultInPieces(result, def._signature.output, def._signature.errors ?? [], ledger),
            );
          } catch (err) {
            return thrownEnd(step, `the body of the database step ${JSON.stringify(def.name)} (${runOfOccupant(inv.place.occupant)})`, err);
          }
        })
      : null;

  const durableBody =
    durableMap.size > 0
      ? wrapBodyCallback<NativeDurableInvocation, NativeDurableAnswer>(async (inv) => {
          const key = `${inv.workflowName}@${inv.version}`;
          const impl = durableMap.get(key);

          const body = impl?._durableBody;

          if (impl === undefined || body === undefined) {
            return {
              kind: "RAISED",
              errorType: "Error",
              message: `durable workflow ${key} is not registered`,
            };
          }

          // SAFETY: public branded handle was constructed by this package with its internal metadata.
          const def = impl._definition as DurableFunctionDefinitionInternal<unknown, unknown, unknown>;
          const meta = unwrapSync("CoreDurableContext.metadata", () => inv.context.metadata());
          const ctx = createWorkflowContext(inv.context, { valueCodec, workflowName: inv.workflowName, meta });
          const ledger = ctx.ledger;
          const callBody = bodyCallerAt(inv.place, loopMarks, def._execution._mode === "SHARED_ASYNC");

          const code = (): string => `the body of the durable function ${JSON.stringify(def.name)} (${runOfOccupant(inv.place.occupant)})`;

          return durableBodyAnswer(ledger, code, async () => {
            const decodedInput = await inTurns(decodeInPieces(def._signature.input, meta.input));

            if (!decodedInput.ok) {
              return unreadableRecordAnswer(new UnreadableRecordSignal("RUN_INPUT", schemaTypeText(def._signature.input), decodedInput.error.message));
            }

            const result = await callBody(() => body(ctx, decodedInput.value));

            return await inLaterTurns(durableResultInPieces(result, def._signature.output, def._signature.errors ?? [], ledger), laterLoopTurn);
          });
        })
      : null;

  const graphBuilder =
    graphMap.size > 0
      ? wrapBodyCallback<NativeGraphInvocation, NativeGraphAnswer>(async (inv) => {
          const key = `${inv.workflowName}@${inv.version}`;
          const impl = graphMap.get(key);
          const graphBody = impl?._graphBody;

          if (impl === undefined || graphBody === undefined) {
            return { kind: "RAISED", message: `graph workflow ${key} is not registered` };
          }

          // SAFETY: public branded handle was constructed by this package with its internal metadata.
          const def = impl._definition as GraphDefinitionInternal<unknown, unknown>;

          try {
            const decodedInput = await inTurns(decodeInPieces(def._signature.input, inv.input));

            if (!decodedInput.ok) {
              return {
                kind: "INPUT_UNREADABLE",
                declaredType: schemaTypeText(def._signature.input),
                cause: decodedInput.error.message,
              };
            }

            const origin = parseOriginJson(inv.originJson);
            const rootOrigin = parseOriginJson(inv.rootOriginJson);
            const callBody = bodyCallerAt(inv.place, loopMarks, def._execution._mode === "SHARED_ASYNC");
            const blueprintJson = await callBody(async () => buildGraphBlueprintJson(graphBody, decodedInput.value, origin, rootOrigin));

            return { kind: "BLUEPRINT", blueprintJson };
          } catch (err) {
            logThrown(`the builder of the graph ${JSON.stringify(def.name)} (${runOfOccupant(inv.place.occupant)})`, err);

            return { kind: "RAISED", message: readThrown(err).message };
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
            return { ok: false, cause: readThrown(err).message };
          }
        })
      : null;

  const valueCodecCb =
    valueCodec !== undefined
      ? wrapNativeCallback<NativeCodecArg, NativeCodecAnswer>((arg) => loggedCodecCall(arg, () => {
          const ctx: CodecContext = {
            role: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ arg.role as CodecRole,
            root: codecRootOfText(arg.root),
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

          throw new PerennialDefect("ValueCodec", `unknown codec op ${JSON.stringify(arg.op)}`);
        }))
      : null;

  const startSeatCb = seats !== undefined ? wrapNativeCallback<undefined, NativeSeatStartAnswer>(seats.start) : null;

  const typeCheckCb =
    schemaMap.size > 0
      ? wrapNativeCallback<NativeTypeCheckArg, NativeTypeCheckAnswer>((arg) => {
          let schema = schemaMap.get(arg.ownerKey);

          if (schema === undefined && arg.ownerKey.startsWith("durable_step_outcome:")) {
            const parts: unknown = JSON.parse(arg.ownerKey.slice("durable_step_outcome:".length));

            if (Array.isArray(parts) && parts.length === 3 && typeof parts[2] === "string") {
              schema = schemaMap.get(`task_outcome:${parts[2]}`);
            }
          }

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
    ...(startSeatCb !== null ? { startSeat: startSeatCb } : {}),
  };
}

// =============================================================================
// Wire request/reply helpers for Perennial app methods
// =============================================================================

function getTaskRefMeta(ref: TaskRunRef<unknown, unknown, unknown>): {
  readonly expected: string | null;
  readonly inputSchema?: Schema<unknown> | undefined;
  readonly outputSchema?: Schema<unknown> | undefined;
  readonly declaredErrors: readonly AnyErrorDefinition[];
  readonly isUntyped: boolean;
} {
  const { definition, isUntyped } = runRefFactsOf(ref);
  // SAFETY: the definition of a task run ref is the task definition that made it.
  const def = definition as TaskDefinitionInternal<unknown, unknown, unknown> | undefined;

  if (isUntyped || def === undefined) {
    const name = knownTaskName(ref) ?? null;

    return {
      expected: isUntyped ? null : name,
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
  };
}

function getWorkflowRefMeta(ref: WorkflowRunRef<unknown, unknown, unknown>): {
  readonly expected: string | null;
  readonly inputSchema?: Schema<unknown> | undefined;
  readonly outputSchema?: Schema<unknown> | undefined;
  readonly declaredErrors: readonly AnyErrorDefinition[];
  readonly isUntyped: boolean;
} {
  const { definition, isUntyped } = runRefFactsOf(ref);

  // SAFETY: the definition of a workflow run ref is the workflow definition that made it.
  const def = definition as
    | DurableFunctionDefinitionInternal<unknown, unknown, unknown>
    | GraphDefinitionInternal<unknown, unknown>
    | undefined;

  if (isUntyped || def === undefined) {
    const name = knownWorkflowName(ref) ?? null;

    return {
      expected: isUntyped ? null : name,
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
  };
}

export function encodeRetentionOption(
  retention: Retention | undefined,
): SendTaskReqItemRetention | null {
  if (retention === undefined) {
    return null;
  }

  const fact = retentionFact(retention);

  return fact.kind === "FOREVER" ? { kind: "forever" } : { kind: "days", days: fact.days };
}

function encodeDueOption(delay: Duration | Date | Instant | undefined): SendTaskReqItemDue {
  if (delay === undefined) {
    return { kind: "now" };
  }

  if (isTime(delay)) {
    return { kind: "at", at: timeToMicros(delay) };
  }

  return { kind: "after", delay: durationToMicros(delay, "delay") };
}

export function encodeTaskDeadlineOption(startBy: StartBy | undefined): SendTaskReqItemDeadline | null {
  if (startBy === undefined) {
    return null;
  }

  const fact = startByFact(startBy);
  const scope = fact.scope === "BEFORE_EVERY_ATTEMPT" ? "every_attempt" : "first_attempt";

  if (fact.kind === "AT") {
    return { kind: "at", at: timeToMicros(fact.instant), scope };
  }

  return { kind: "after_due", after: durationToMicros(fact.duration, "startBy"), scope };
}

function encodeWorkflowDeadlineOption(
  deadline: Duration | Date | Instant | undefined,
): StartWorkflowReqItemDeadline {
  if (deadline === undefined) {
    return { kind: "of_version" };
  }

  if (isTime(deadline)) {
    return { kind: "at", at: timeToMicros(deadline) };
  }

  return { kind: "after_due", after: durationToMicros(deadline, "deadline") };
}

export function encodeOnceOption(key: Once | undefined): SendTaskReqItemKey | null {
  if (key === undefined) {
    return null;
  }

  const fact = onceFact(key);

  return fact.keep.kind === "FOREVER"
    ? { key: fact.key, keep: { kind: "forever" } }
    : { key: fact.key, keep: { kind: "window", keep: durationToMicros(fact.keep.duration, "key.keep") } };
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
        fireTime: microsToInstant(origin.fireTime),
      };
    case "sent_by_run": {
      const run: TaskRunId | WorkflowRunId =
        origin.run.kind === "task"
          ? makeTaskRunIdFromUuid(origin.run.id)
          : makeWorkflowRunIdFromUuid(origin.run.id);

      return origin.step !== null
        ? { kind: "SENT_BY_RUN", runId: run, step: origin.step }
        : { kind: "SENT_BY_RUN", runId: run };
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
        ? { kind: "END_HOOK_OF", runId: run, step: origin.step }
        : { kind: "END_HOOK_OF", runId: run };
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

function decodeTaskStateAnswerRecord(ans: ReadTaskStateAns): TaskRunFacts {
  const run = ans.run;
  const state: TaskRunStateCode = ans.state.kind === "live" ? ans.state.facts.stateCode : "ENDED";
  const end: RunEndKind | undefined = ans.state.kind === "ended" ? ans.state.end.outcome : undefined;
  const idempotencyKey = decodeIdempotencyKeyField(run.idempotencyKey, "STATE");

  return {
    state: taskRunStatus(state, end, "state"),
    taskName: run.taskName,
    queue: taskRunQueue(run.queue),
    origin: decodeWireOriginStruct(run.origin),
    sentAt: microsToInstant(run.sentAt),
    dueAt: microsToInstant(run.dueAt),
    ...(run.deadline !== null ? { startBy: microsToInstant(run.deadline) } : {}),
    ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
    operationKey: run.operationKey,
    priority: run.priority,
    limitPlace: ans.limitPlace,
    ...(run.traceId !== null ? { traceId: run.traceId } : {}),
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
    readonly limitPlace: WorkflowRunFacts["limitPlace"];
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
): WorkflowRunFacts {
  const run = detail.run;
  const idempotencyKey = decodeIdempotencyKeyField(run.idempotencyKey, call);

  let quarantine: Quarantine | undefined;

  if (run.quarantine !== null) {
    quarantine = {
      id: makeQuarantineIdFromParts(run.quarantine.id, run.workflowRunId),
      reason: run.quarantine.reason,
      detail: run.quarantine.detail,
      since: microsToInstant(run.quarantine.since),
    };
  }

  return {
    state: workflowRunStatus(
      run.stateCode,
      { end: run.endKind ?? undefined, pauseReason: run.pauseReason ?? undefined, quarantine },
      "state",
    ),
    allowedCommands: new Set<WorkflowCommand>(run.allowedCommands),
    workflowName: run.workflowName,
    workflowVersion: run.version,
    form: run.form,
    origin: decodeWireOriginStruct(run.origin),
    startedAt: microsToInstant(run.startedAt),
    dueAt: microsToInstant(run.dueAt),
    ...(run.deadline !== null ? { deadline: microsToInstant(run.deadline) } : {}),
    limitPlace: run.limitPlace,
    ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
    ...(run.endRequestedAt !== null ? { endRequestedAt: microsToInstant(run.endRequestedAt) } : {}),
    ...(run.endWindowEndsAt !== null ? { endWindowEndsAt: microsToInstant(run.endWindowEndsAt) } : {}),
    ...(run.pendingVersion !== null ? { pendingVersionMove: run.pendingVersion } : {}),
    ...(run.traceId !== null ? { traceId: run.traceId } : {}),
  };
}

/** The `NOT_READ` outcome of a refused read. A wire refusal that v10 gives no reason for is a defect of the core
 * contract: it throws `PerennialDefect` with the call and the code. */
function notReadOfRefusal(meta: Uint8Array, call: string, ledger: LedgerSlot): NotRead {
  const refusal = refusalFromWireMeta(meta);

  if (!isWireReason(refusal)) {
    throw new PerennialDefect(call, `the core refused a read with ${refusal.kind}: ${refusal.detail}`);
  }

  return makeOutcome("NOT_READ", { reason: refusal }, ledger, call);
}

/** `NOT_READ` of a read whose length of time has a part below one microsecond: the reason is `InvalidCall`. */
/** `NOT_READ` of a read whose key or name text UTF-8 cannot encode: the reason is `InvalidCall(TEXT_NOT_UTF8)`. */
function notReadOfTextNotUtf8(refused: TextNotUtf8, call: CallName, subject: string, ledger: LedgerSlot): NotRead {
  return makeOutcome(
    "NOT_READ",
    { reason: makeInvalidCall("TEXT_NOT_UTF8", call, refused.message, refused.field) },
    ledger,
    subject,
  );
}

/** The check that a batch item fails while its arguments are encoded: a length with a part below one microsecond, else
 * its input (its schema, or the key field of the run limit). Pure. */
function refusedByEncoder(call: CallName, cause: unknown): InvalidCall {
  return cause instanceof DurationNotWholeMicroseconds
    ? makeInvalidCall(cause.code, call, cause.message, cause.field)
    : makeInvalidCall("INPUT_REFUSED", call, cause instanceof Error ? cause.message : String(cause), "input");
}

/** `NOT_READ` with the reason `VALUE_ERASED`: the stored value was erased by its codec. */
function notReadErased(call: CallName, ledger: LedgerSlot): NotRead<ValueErased> {
  return makeOutcome("NOT_READ", { reason: makeValueErased(call) }, ledger, call);
}

/** `NOT_READ` of a read whose stored value does not decode into its declared type (`makeValueUnreadable`). */
function notReadUnreadable(
  call: CallName,
  failure: SchemaFailure,
  ledger: LedgerSlot,
): NotRead<DeployError<"RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN">> {
  return makeOutcome("NOT_READ", { reason: makeValueUnreadable(call, failure) }, ledger, call);
}

/** `COMPLETED` of a stored value, or the `NOT_READ` answer for a value that does not decode. */
function completedOrUnreadable(decoded: SchemaResult<unknown>, call: CallName, ledger: LedgerSlot): unknown {
  return decoded.ok ? completed(decoded.value) : notReadUnreadable(call, decoded.error, ledger);
}

/** The outcome of a failed end, or the `NOT_READ` answer for stored error data that does not decode. */
function outcomeOrUnreadable(decoded: SchemaResult<unknown>, call: CallName, ledger: LedgerSlot): unknown {
  return decoded.ok ? decoded.value : notReadUnreadable(call, decoded.error, ledger);
}

/** `STILL_OPEN` of a wait that timed out: the run is in `state`. */
function stillOpen<S extends TaskRunStateCode | WorkflowRunStateCode>(state: S, call: string, ledger: LedgerSlot): StillOpen<S> {
  return makeOutcome("STILL_OPEN", { state }, ledger, call);
}

function parseErrorData(dataBytes: Uint8Array | null): SchemaResult<unknown> {
  if (dataBytes === null || dataBytes.byteLength === 0) {
    return schemaOk(undefined);
  }

  const parsed = parseStoredJson(dataBytes);

  if (!parsed.ok) {
    return schemaFailed({ kind: "BYTES_NOT_JSON", message: `the error data is not strict JSON: ${parsed.message}` });
  }

  return schemaOk(parsed.value);
}

/** A declared error of the run (flat, its code is its `kind`), an encoded error (an untyped ref), or `NOT_COMPLETED`
 * with a `BUILT_IN_FAILURE` of the code. An error that the definition of the ref does not declare does not read. */
export function decodeDeclaredOrSystemErrorOutcome(
  code: string,
  message: string | null,
  dataBytes: Uint8Array | null,
  declaredErrors: readonly AnyErrorDefinition[],
  endedAt: Instant,
  isUntyped: boolean,
  call: CallName,
  ledger: LedgerSlot,
): SchemaResult<unknown> {
  if (code === "FAILED_OUTCOME_RETURNED") {
    return reviveFromErrorData(code, message ?? undefined, dataBytes, declaredErrors, endedAt, ledger, call);
  }

  if (isUntyped) {
    return decodeEncodedError(code, dataBytes);
  }

  return reviveFromErrorData(code, message ?? undefined, dataBytes, declaredErrors, endedAt, ledger, call);
}

function reviveFromErrorData(
  code: string,
  message: string | undefined,
  dataBytes: Uint8Array | null,
  declaredErrors: readonly AnyErrorDefinition[],
  endedAt: Instant,
  ledger: LedgerSlot,
  call: CallName,
): SchemaResult<unknown> {
  const parsed = parseErrorData(dataBytes);

  if (!parsed.ok) {
    return parsed;
  }

  return reviveDeclaredOrSystemError(code, message, parsed.value, declaredErrors, endedAt, ledger, call);
}

/** `NOT_COMPLETED` of a run that ended with a reason of Perennial. */
function endedWith(
  kind: "CANCELLED" | "DEADLINE_PASSED",
  code: string,
  detail: string,
  endedAt: Instant,
  call: CallName,
  ledger: LedgerSlot,
): unknown {
  // SAFETY: the codes of the core for this end are the codes of the reason of its kind.
  return notCompleted(endReason(kind, code, detail, endedAt, call) as RunEndReason, ledger);
}

/** `NOT_COMPLETED` of a run that failed with a built-in code; `detail` is the message of the core (absent: it gave none). */
function endedWithSystemFailure(
  code: string,
  detail: string | undefined,
  endedAt: Instant,
  call: CallName,
  ledger: LedgerSlot,
): unknown {
  // SAFETY: the core writes only catalog codes for a failure that is not declared, and FAILED_OUTCOME_RETURNED is read as a FailedOutcomeReturned reason.
  return notCompleted(
    endReason("BUILT_IN_FAILURE", code as Exclude<BuiltInCode, "FAILED_OUTCOME_RETURNED"> | WorkflowFailureCause, detail, endedAt, call),
    ledger,
  );
}

function decodeTaskWaitEnd(
  end: WaitTaskRunAnsEndedEnd,
  outputSchema: Schema<unknown> | undefined,
  declaredErrors: readonly AnyErrorDefinition[],
  isUntyped: boolean,
  ledger: LedgerSlot,
): unknown {
  const endedAt = microsToInstant(end.endedAt);

  if (end.outcome === "COMPLETED") {
    if (end.result !== null && end.result.kind === "erased") {
      return notReadErased("WAIT", ledger);
    }

    const raw = end.result !== null && end.result.kind === "decoded" ? end.result.value : UTF8_ENCODER.encode("null");

    if (isUntyped || outputSchema === undefined) {
      return completedOrUnreadable(decodeEncodedValue(raw), "WAIT", ledger);
    }

    return completedOrUnreadable(decodeSchemaBytes(outputSchema, raw), "WAIT", ledger);
  }

  if (end.outcome === "CANCELLED") {
    if (end.cause.kind !== "cancel") {
      throw new PerennialDefect("app.wait", `core fact missing: the cancelled task run ${end.taskRunId} has no cancel cause`);
    }

    return endedWith("CANCELLED", end.cause.cause, "the task run was cancelled", endedAt, "WAIT", ledger);
  }

  if (end.outcome === "DEADLINE_PASSED") {
    if (end.cause.kind !== "deadline") {
      throw new PerennialDefect("app.wait", `core fact missing: the task run ${end.taskRunId} that passed its deadline has no deadline cause`);
    }

    return endedWith("DEADLINE_PASSED", end.cause.cause, "the deadline of the task run passed", endedAt, "WAIT", ledger);
  }

  // The reason of a failure of the system needs no data, so it is the answer also when its data is erased.
  if (end.cause.kind === "built_in" && end.cause.code !== "FAILED_OUTCOME_RETURNED") {
    return endedWithSystemFailure(end.cause.code, end.errorMessage ?? undefined, endedAt, "WAIT", ledger);
  }

  if (end.errorData !== null && end.errorData.kind === "erased") {
    return notReadErased("WAIT", ledger);
  }

  const dataBytes = end.errorData !== null && end.errorData.kind === "decoded" ? end.errorData.value : null;

  if (end.cause.kind === "declared_error") {
    return outcomeOrUnreadable(
      decodeDeclaredOrSystemErrorOutcome(end.cause.error.code, end.errorMessage, dataBytes, declaredErrors, endedAt, isUntyped, "WAIT", ledger),
      "WAIT",
      ledger,
    );
  }

  if (end.cause.kind === "built_in") {
    return outcomeOrUnreadable(
      reviveFromErrorData(end.cause.code, end.errorMessage ?? undefined, dataBytes, declaredErrors, endedAt, ledger, "WAIT"),
      "WAIT",
      ledger,
    );
  }

  throw new PerennialDefect("app.wait", `core fact missing: the failed task run ${end.taskRunId} has neither a declared error nor a built-in code`);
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
    throw new PerennialDefect("app.wait", "the core answered a workflow run end with no end payload");
  }

  switch (end.kind) {
    case "completed": {
      if (end.value !== null && end.value.kind === "erased") {
        return notReadErased("WAIT", ledger);
      }

      const raw = end.value !== null && end.value.kind === "decoded" ? end.value.value : UTF8_ENCODER.encode("null");

      if (isUntyped || outputSchema === undefined) {
        return completedOrUnreadable(decodeEncodedValue(raw), "WAIT", ledger);
      }

      return completedOrUnreadable(decodeSchemaBytes(outputSchema, raw), "WAIT", ledger);
    }

    case "failed": {
      if (end.data !== null && end.data.kind === "erased") {
        return notReadErased("WAIT", ledger);
      }

      const dataBytes = end.data !== null && end.data.kind === "decoded" ? end.data.value : null;

      return outcomeOrUnreadable(
        decodeDeclaredOrSystemErrorOutcome(end.code, end.message, dataBytes, declaredErrors, microsToInstant(end.endedAt), isUntyped, "WAIT", ledger),
        "WAIT",
        ledger,
      );
    }

    case "system_failure": {
      const code: BuiltInCode | WorkflowFailureCause = end.code.kind === "built_in" ? end.code.code : end.code.cause;

      return endedWithSystemFailure(code, end.message ?? undefined, microsToInstant(end.endedAt), "WAIT", ledger);
    }

    case "cancelled":
      return endedWith("CANCELLED", end.cause, "the workflow run was cancelled", microsToInstant(end.endedAt), "WAIT", ledger);

    case "deadline_passed":
      return endedWith("DEADLINE_PASSED", end.cause, "the deadline of the workflow run passed", microsToInstant(end.endedAt), "WAIT", ledger);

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
          endedAt: microsToInstant(end.endedAt),
        },
        ledger,
      );

    case "end_join_not_met_erased":
      return notReadErased("WAIT", ledger);
  }
}

/** How an attempt ended. */
type AttemptEnd = AttemptCompleted | AttemptFailed | AttemptEndedByEngine | AttemptCancelled;

/** The error of a failed attempt, or why its data is no text. A read of the attempts knows no declaration of the error. */
function attemptErrorOf(code: string, data: ReadAttemptsAnsAttemptsItem["errorData"]): SchemaResult<EncodedError> {
  return data !== null && data.kind === "erased"
    ? schemaOk(makeEncodedError(code, makeErrorDataErased()))
    : decodeEncodedError(code, data === null ? null : data.value);
}

/** The end of an ended attempt, or why the data of its error does not decode. Defect: a fact that the core always gives is
 * missing. */
export function decodeAttemptEnd(item: ReadAttemptsAnsAttemptsItem): SchemaResult<AttemptEnd> {
  if (item.endedAt === null) {
    throw new PerennialDefect("app.attempts", "an ended attempt named no end time");
  }

  const endedAt = microsToInstant(item.endedAt);
  const cause = item.cause;

  if (cause.kind === "no_cause") {
    return schemaOk({ kind: "ATTEMPT_COMPLETED", endedAt });
  }

  if (cause.kind === "declared_error") {
    const error = attemptErrorOf(cause.error.code, item.errorData);

    return error.ok ? schemaOk({ kind: "ATTEMPT_FAILED", error: error.value, endedAt }) : error;
  }

  if (cause.kind === "cancel") {
    return schemaOk({ kind: "ATTEMPT_CANCELLED", cause: cause.cause, endedAt });
  }

  if (cause.kind === "stopped_at_stop_request") {
    throw new PerennialDefect(
      "app.attempts",
      "the attempts read gives a stopped attempt its cancel cause, never as a stop request",
    );
  }

  const code: BuiltInCode | DeadlineCause = cause.kind === "built_in" ? cause.code : cause.cause;

  return schemaOk({ kind: "ATTEMPT_ENDED_BY_ENGINE", code, endedBy: attemptEndedBy(item.endedBy), endedAt });
}

/** The recorder of the end of an attempt that Perennial ended. The core always names it for such an attempt: a missing or
 * unknown value is a defect of the core fact, never read as `WORKER` (the Python form: `_attempt_ended_by`). */
function attemptEndedBy(endedBy: ReadAttemptsAnsAttemptsItem["endedBy"]): EndedBy {
  switch (endedBy) {
    case "WORKER":
      return "WORKER";
    case "RECOVERY":
      return "RECOVERY";
    case null:
      throw new PerennialDefect("app.attempts", "core fact missing: an ended attempt has no endedBy");
    default:
      throw new PerennialDefect(
        "app.attempts",
        `core fact broken: the endedBy of an ended attempt is ${JSON.stringify(endedBy satisfies never)}`,
      );
  }
}

/** The text form of the end of an attempt: `ENDED COMPLETED`, `ENDED FAILED`, `ENDED BY_ENGINE <code>`, `ENDED CANCELLED <cause>`. */
function attemptEndText(end: AttemptEnd): string {
  switch (end.kind) {
    case "ATTEMPT_COMPLETED":
      return "ENDED COMPLETED";
    case "ATTEMPT_FAILED":
      return "ENDED FAILED";
    case "ATTEMPT_ENDED_BY_ENGINE":
      return `ENDED BY_ENGINE ${end.code}`;
    case "ATTEMPT_CANCELLED":
      return `ENDED CANCELLED ${end.cause}`;
  }
}

/** The facts of one attempt, or why the data of its error does not decode. Defect: a fact that the core always gives is
 * missing. */
function decodeAttemptFacts(item: ReadAttemptsAnsAttemptsItem): SchemaResult<AttemptFacts> {
  if (item.workerId === null) {
    throw new PerennialDefect("app.attempts", "an attempt named no worker");
  }

  if (item.claimedAt === null) {
    throw new PerennialDefect("app.attempts", "an attempt named no claim time");
  }

  const worker = makeWorkerId(item.workerId);
  const claimedAt = microsToInstant(item.claimedAt);
  const common = { number: item.attempt, worker, claims: item.claims, claimedAt };

  if (item.status.kind === "live") {
    return schemaOk({
      kind: "OPEN",
      ...common,
      ...(item.beganAt !== null ? { beganAt: microsToInstant(item.beganAt) } : {}),
      text: "OPEN",
    });
  }

  if (item.beganAt === null) {
    throw new PerennialDefect("app.attempts", "an attempt named no begin time");
  }

  const beganAt = microsToInstant(item.beganAt);

  if (item.status.kind === "released_at_drain") {
    if (item.endedAt === null) {
      throw new PerennialDefect("app.attempts", "a drain release named no release time");
    }

    return schemaOk({
      kind: "RELEASED_AT_DRAIN",
      ...common,
      beganAt,
      releasedAt: microsToInstant(item.endedAt),
      text: "RELEASED_AT_DRAIN",
    });
  }

  const end = decodeAttemptEnd(item);

  if (!end.ok) {
    return end;
  }

  return schemaOk({
    kind: "ENDED",
    ...common,
    beganAt,
    ...(item.endedHow !== null ? { endedHow: item.endedHow } : {}),
    ...(item.exitKind !== null ? { exitKind: item.exitKind } : {}),
    ...(item.exitValue !== null ? { exitValue: item.exitValue } : {}),
    end: end.value,
    text: attemptEndText(end.value),
  });
}

/** The decoded outcome of a step: its value was erased by the codec, it does not decode, or it is the outcome. */
type StepOutcomeDecoded =
  | { readonly erased: true }
  | { readonly erased: false; readonly unreadable: true; readonly failure: SchemaFailure }
  | { readonly erased: false; readonly unreadable: false; readonly outcome: unknown };

function stepCompleted(decoded: SchemaResult<unknown>): StepOutcomeDecoded {
  return decoded.ok
    ? { erased: false, unreadable: false, outcome: completed(decoded.value) }
    : { erased: false, unreadable: true, failure: decoded.error };
}


/** What `app.step` names: the definition that the step runs, or the signal that a signal wait node of a graph waits for. */
type StepReadDefinition =
  | TaskDefinition<unknown, unknown, unknown>
  | DatabaseStepTaskDefinition<unknown, unknown, unknown>
  | WorkflowDefinition<unknown, unknown, unknown>
  | SignalDefinition<string, unknown, never>;

/** The definition of a step read as the core compares it with the step, and how the value and the declared errors of the
 * step decode. */
interface StepRead {
  readonly definition: ReadStepReqDefinition;
  readonly output: Schema<unknown>;
  readonly errors: readonly AnyErrorDefinition[];
}

function stepReadOf(definition: StepReadDefinition): StepRead {
  // A signal is the one definition with no `kind`. The value of its wait is its payload, and the wait declares no error.
  if (!("kind" in definition)) {
    // SAFETY: `defineSignal` of this package made the signal with its internal metadata.
    const signal = definition as unknown as SignalDefinitionInternal<string, unknown, never>;

    return { definition: { kind: "signal", name: signal.name }, output: signal._payloadSchema, errors: [] };
  }

  // SAFETY: the definition was made by this package with its internal metadata.
  const { _signature: signature } = definition as unknown as
    | TaskDefinitionInternal<unknown, unknown, unknown>
    | DatabaseStepTaskDefinitionInternal<unknown, unknown, unknown>
    | DurableFunctionDefinitionInternal<unknown, unknown, unknown>
    | GraphDefinitionInternal<unknown, unknown>;

  return {
    definition: {
      kind: definition.kind === "DURABLE_FUNCTION" || definition.kind === "GRAPH" ? "workflow" : "task",
      name: definition.name,
    },
    output: signature.output,
    errors: signature.errors ?? [],
  };
}

function decodeStepOutcome(
  out: ReadStepAnsOutcome | null,
  stepEndedAt: Instant | null,
  stepSeq: number,
  outputSchema: Schema<unknown>,
  declaredErrors: readonly AnyErrorDefinition[],
  call: CallName,
): StepOutcomeDecoded {
  if (out === null) {
    return { erased: false, unreadable: false, outcome: undefined };
  }

  const endedAtOfStep = (): Instant => {
    if (stepEndedAt === null) {
      throw new PerennialDefect("app.step", `core fact missing: step ${stepSeq} has an outcome that needs an end time, and no end time`);
    }

    return stepEndedAt;
  };

  switch (out.kind) {
    case "succeeded":
      if (out.value.kind === "erased") {
        return { erased: true };
      }

      return stepCompleted(decodeSchemaBytes(outputSchema, out.value.value));
    case "failed": {
      if (out.data !== null && out.data.kind === "erased") {
        return { erased: true };
      }

      const dataBytes = out.data !== null && out.data.kind === "decoded" ? out.data.value : null;

      const revived = decodeDeclaredOrSystemErrorOutcome(out.code, out.message, dataBytes, declaredErrors, endedAtOfStep(), false, call, undefined);

      return revived.ok ? { erased: false, unreadable: false, outcome: revived.value } : { erased: false, unreadable: true, failure: revived.error };
    }

    case "signal_consumed": {
      if (out.payload?.kind === "erased") {
        return { erased: true };
      }

      if (out.payload === null) {
        throw new PerennialDefect("app.step", `core contract broken: step ${stepSeq} consumed a signal with no payload`);
      }

      return stepCompleted(decodeSchemaBytes(outputSchema, out.payload.value));
    }

    case "system_failure": {
      const code: BuiltInCode | WorkflowFailureCause = out.code.kind === "built_in" ? out.code.code : out.code.cause;

      return { erased: false, unreadable: false, outcome: endedWithSystemFailure(code, out.message ?? undefined, endedAtOfStep(), call, undefined) };
    }

    case "cancelled":
      return { erased: false, unreadable: false, outcome: endedWith("CANCELLED", out.cause, "the step was cancelled", endedAtOfStep(), call, undefined) };

    case "deadline_passed":
      return { erased: false, unreadable: false, outcome: endedWith("DEADLINE_PASSED", out.cause, "the deadline of the step passed", endedAtOfStep(), call, undefined) };

    case "end_join_not_met":
      return {
        erased: false,
        unreadable: false,
        outcome: notCompleted(
          {
            kind: "END_JOIN_NOT_MET" as const,
            code: "END_JOIN_NOT_MET" as const,
            retry: "NEVER" as const,
            subject: { call },
            detail: "every node ended and the completion join did not hold",
            notCompleted: out.notCompleted,
            total: out.total,
            endedAt: endedAtOfStep(),
          },
          undefined,
        ),
      };

    case "end_join_not_met_erased":
      return { erased: true };
    case "node_skipped":
      return {
        erased: false,
        unreadable: false,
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

    case "child_step_kept_running":
      return {
        erased: false,
        unreadable: false,
        outcome: notCompleted(
          {
            kind: "CHILD_STEP_KEPT_RUNNING" as const,
            code: "CHILD_STEP_KEPT_RUNNING" as const,
            retry: "NEVER" as const,
            subject: { call },
            detail: "the parent run ended and the child run of this step kept running",
            child: makeWorkflowRunIdFromUuid(out.child),
            parentEndedAt: microsToInstant(out.parentEndedAt),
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
    runId,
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

function decodeSignalOrStartAnswerObject<R>(
  ans: SignalOrStartWorkflowAns,
  refOf: (id: WorkflowRunId) => AnyWorkflowRunRef,
  replySchema: Schema<R> | undefined,
): {
  readonly run: AnyWorkflowRunRef;
  readonly started: boolean;
  readonly signal: SignalSent | SignalAwaitingReply<R>;
} {
  // A run that an earlier copy of the call started is a start of the call.
  if (ans.kind === "started_with_signal" || ans.kind === "started_by_earlier_copy") {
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
      run: refOf(runId),
      started: true,
      signal,
    };
  }

  const runId = makeWorkflowRunIdFromUuid(ans.run);
  const signal = decodeSignalAnswerObject(ans.signal, runId, replySchema);

  return {
    run: refOf(runId),
    started: false,
    signal,
  };
}

function maybeKindOfVerb(verb: HeldVerb): MaybeWrittenKind {
  switch (verb) {
    case "SEND":
      return "MAYBE_SENT";
    case "SEND_KEYED":
      return "MAYBE_KEYED_SENT";
    case "SEND_BATCH":
      return "MAYBE_BATCH_SENT";
    case "SEND_BATCH_KEYED":
      return "MAYBE_KEYED_BATCH_SENT";
    case "START":
      return "MAYBE_STARTED";
    case "START_KEYED":
      return "MAYBE_KEYED_STARTED";
    case "START_BATCH":
      return "MAYBE_BATCH_STARTED";
    case "START_BATCH_KEYED":
      return "MAYBE_KEYED_BATCH_STARTED";
    case "SIGNAL":
      return "MAYBE_SIGNALED";
    case "SIGNAL_OR_START":
      return "MAYBE_SIGNALED_OR_STARTED";
    case "RERUN":
      return "MAYBE_RERUN";
    case "RERUN_KEYED":
      return "MAYBE_KEYED_RERUN";
  }
}

/** The held verbs that name an earlier run under the key of the call: their apply can answer `KEY_CONFLICT`. */
function verbHasKeyConflict(verb: HeldVerb): boolean {
  switch (verb) {
    case "SEND_KEYED":
    case "START_KEYED":
    case "RERUN_KEYED":
      return true;
    case "SEND":
    case "SEND_BATCH":
    case "SEND_BATCH_KEYED":
    case "START":
    case "START_BATCH":
    case "START_BATCH_KEYED":
    case "SIGNAL":
    case "SIGNAL_OR_START":
    case "RERUN":
      return false;
  }
}

/**
 * The refs that the answer of a held call makes. A call that this client made has the typed refs of the definition of
 * its target (and the reply type of its signal); a parsed call has encoded refs. A ref of a workflow run names the
 * workflow and the version that the call records: a rerun makes a run of the version of its source run, and the
 * definition of the target can be of another version.
 */
function refsOfHeldCall(call: HeldCallInternal): WriteRefs {
  // SAFETY: a held call keeps the definition of its target and of its signal as internal fields.
  const target = call._targetDef as
    | { readonly kind?: string; ref?(id: TaskRunId | WorkflowRunId): unknown }
    | undefined;

  // SAFETY: a held call keeps the definition of its signal as an internal field.
  const replySchema = (call._signalDef as { readonly _replySchema?: Schema<unknown> } | undefined)?._replySchema;

  const runsOf = call._runsOf;

  if (target !== undefined && typeof target.ref === "function") {
    const typedRef = target.ref.bind(target);

    return {
      // SAFETY: the ref is the typed ref of the target definition when the target is a task, else the encoded ref.
      task: (id) => (target.kind === "TASK" ? typedRef(id) : ENCODED_WRITE_REFS.task(id)) as ReturnType<WriteRefs["task"]>,
      workflow: (id) =>
        // SAFETY: the ref is typed by the target definition when the runs of the call are workflow runs, else it is encoded.
        (runsOf.kind === "WORKFLOW"
          ? makeWorkflowRunRef(workflowIdOf(id), target, undefined, runsOf.form, runsOf)
          : ENCODED_WRITE_REFS.workflow(id)) as ReturnType<WriteRefs["workflow"]>,
      replySchema,
    };
  }

  switch (runsOf.kind) {
    case "TASK":
      return {
        task: (id) =>
          makeTaskRunRef(id.kind === "TASK_RUN_ID" ? id : failWrite("a task run id is due"), undefined, true, runsOf.taskName),
        workflow: () => failWrite("a held call of task runs names a workflow run"),
        replySchema,
      };
    case "WORKFLOW":
      return {
        task: () => failWrite("a held call of workflow runs names a task run"),
        workflow: (id, locatedForm) =>
          // SAFETY: the form names which run ref the workflow run has.
          makeWorkflowRunRef(
            id.kind === "WORKFLOW_RUN_ID" ? id : failWrite("a workflow run id is due"),
            undefined,
            true,
            locatedForm ?? runsOf.form,
            { workflowName: runsOf.workflowName, workflowVersion: runsOf.workflowVersion },
          ) as AnyWorkflowRunRef,
        replySchema,
      };
    case "SIGNAL_TARGET":
      return {
        task: () => failWrite("a held signal makes no run ref"),
        workflow: () => failWrite("a held signal makes no run ref"),
        replySchema,
      };
    case "TASK_BY_ID":
      return {
        task: (id) => makeTaskRunRef(id.kind === "TASK_RUN_ID" ? id : failWrite("a task run id is due"), undefined, true),
        workflow: () => failWrite("a held call of task runs names a workflow run"),
        replySchema,
      };
    case "WORKFLOW_BY_ID":
      return {
        task: () => failWrite("a held call of workflow runs names a task run"),
        workflow: (id, locatedForm) =>
          // SAFETY: the form names which run ref the workflow run has.
          makeWorkflowRunRef(
            id.kind === "WORKFLOW_RUN_ID" ? id : failWrite("a workflow run id is due"),
            undefined,
            true,
            locatedForm ?? runsOf.form,
          ) as AnyWorkflowRunRef,
        replySchema,
      };
  }
}

/**
 * The answer of the verb of a held call for the refusal that its apply stored: `KEY_CONFLICT`, the `MAYBE_...` of a
 * record that retention swept, or the `NOT_...` of the reason.
 */
function heldRefusalOutcome(
  call: HeldCallInternal,
  wire: WireRefusal,
  refs: WriteRefs,
  ledger: LedgerSlot,
  subject: string,
): object {
  const verb = call.kind;
  const maybe = maybeKindOfVerb(verb);
  const refOf = (id: TaskRunId | WorkflowRunId): unknown => (id.kind === "TASK_RUN_ID" ? refs.task(id) : refs.workflow(id));

  const spec: FailedWriteSpec = {
    kinds: { not: notWrittenKindOf(maybe), maybe },
    keyed: false,
    subject,
    ledger,
    maybeFields: (runs) => maybeWrittenRuns(maybe, runs, refOf, subject),
    keyConflict: verbHasKeyConflict(verb) ? (run) => ({ run: refOf(run) }) : undefined,
  };

  return failedWrite(wire, spec);
}

/** A lost write that the client parsed from its text: the outcome kind, and the refs of the runs that the text names. */
interface ParsedLostWrite<O> extends Repeatable<O> {
  readonly kind: string;
  readonly run?: AnyTaskRunRef | AnyWorkflowRunRef | undefined;
  readonly runs?: readonly (AnyTaskRunRef | AnyWorkflowRunRef)[] | undefined;
}

/** The refs of the runs that the repeat of a parsed lost write gives. One write is about runs of one definition, so each
 * run has the definition of the runs that the text names. */
function refsOfParsedWrite(maybe: ParsedLostWrite<unknown>): WriteRefs {
  const [named] = maybe.runs ?? (maybe.run === undefined ? [] : [maybe.run]);

  return {
    task: (id) =>
      named !== undefined && isTaskRunRefValue(named)
        ? taskRefOfSameDefinition(named, taskIdOf(id))
        : failWrite("the repeat of a lost call gives a task run, and the text of the call names none"),
    workflow: (id) =>
      named !== undefined && !isTaskRunRefValue(named)
        ? workflowRefOfSameDefinition(named, workflowIdOf(id))
        : failWrite("the repeat of a lost call gives a workflow run, and the text of the call names none"),
  };
}

/** `NOT_...` kind and the data of the `MAYBE_...` kind of a lost write that the client parsed from text. */
function parsedRepeatPlan(maybe: ParsedLostWrite<unknown>, ledger: LedgerSlot): RepeatPlan {
  const subject = "app.repeat";
  const refs = refsOfParsedWrite(maybe);
  const refOf = (id: TaskRunId | WorkflowRunId): unknown => (id.kind === "TASK_RUN_ID" ? refs.task(id) : refs.workflow(id));
  const maybeKind = maybe.kind;

  // A program with no type check can give an outcome that is no lost write, for example `MAYBE_APPLIED`.
  if (!isMaybeWrittenKind(maybeKind)) {
    throw new PerennialDefect(subject, `${maybeKind} is not a lost write that app.repeat takes`);
  }

  const key = keyOfMaybe(maybeKind);
  const keyed = key !== "NO_KEY";

  const spec = specWithPlan(
    {
      kinds: { not: notWrittenKindOf(maybeKind), maybe: maybeKind },
      keyed,
      subject,
      ledger,
      maybeFields: (runs) => maybeWrittenRuns(maybeKind, runs, refOf, subject),
      // Only a keyed write of one run can meet a key conflict; for each other write it is a defect.
      keyConflict: key === "KEY_OF_ONE_RUN" ? (run) => ({ run: refOf(run) }) : undefined,
    },
    (repaired) => decodeRepairedWrite(repaired, refs, keyed),
  );

  // SAFETY: `specWithPlan` always sets the plan.
  return spec.plan as RepeatPlan;
}

/** Whether the caller of a held verb gives a key: only then can Perennial answer the run of an earlier, equal call. */
function isKeyedVerb(verb: HeldVerb): boolean {
  switch (verb) {
    case "SEND_KEYED":
    case "SEND_BATCH_KEYED":
    case "START_KEYED":
    case "START_BATCH_KEYED":
    case "RERUN_KEYED":
      return true;
    case "SEND":
    case "SEND_BATCH":
    case "START":
    case "START_BATCH":
    case "RERUN":
    case "SIGNAL":
    case "SIGNAL_OR_START":
      return false;
  }
}

/** The applied outcomes that the apply of a held verb makes. The answer of a verb reads only these. */
function appliedKindsOfVerb(verb: HeldVerb): readonly CallAnswerAnsAppliedOutcome["kind"][] {
  switch (verb) {
    case "SEND":
      return ["task_sent"];
    case "SEND_KEYED":
      return ["task_sent", "task_key_replayed"];
    case "SEND_BATCH":
    case "SEND_BATCH_KEYED":
      return ["task_batch_applied"];
    case "START":
      return ["workflow_started"];
    case "START_KEYED":
      return ["workflow_started", "workflow_key_replayed"];
    case "START_BATCH":
    case "START_BATCH_KEYED":
      return ["workflow_batch_applied"];
    case "RERUN":
      return ["task_rerun_applied", "workflow_rerun_applied"];
    case "RERUN_KEYED":
      return [
        "task_rerun_applied",
        "workflow_rerun_applied",
        "workflow_rerun_key_replayed",
        "task_key_replayed",
        "workflow_key_replayed",
      ];
    case "SIGNAL":
      return ["signal_sent"];
    case "SIGNAL_OR_START":
      return ["run_started_with_signal", "signaled_open_run"];
  }
}

/**
 * The v10 outcome of an applied held call (the wire answer of `app.heldAnswer`). A caller transaction gives its
 * held calls the decode of their verb with the refs of their definitions; a parsed call has encoded refs.
 */
export function decodeAppliedHeldOutcome(verb: HeldVerb, outcome: CallAnswerAnsAppliedOutcome, refs: WriteRefs): object {
  const subject = "app.heldAnswer";
  const keyed = isKeyedVerb(verb);
  const taskRef = (uuid: string): AnyTaskRunRef => refs.task(makeTaskRunIdFromUuid(uuid));

  const workflowRef = (uuid: string, form?: "GRAPH" | "DURABLE_FUNCTION"): AnyWorkflowRunRef =>
    refs.workflow(makeWorkflowRunIdFromUuid(uuid), form);

  if (!appliedKindsOfVerb(verb).includes(outcome.kind)) {
    throw new PerennialDefect(subject, `the core gave the applied outcome ${outcome.kind}, which no apply of ${verb} makes`);
  }

  switch (outcome.kind) {
    case "task_sent":
      return sendAnswer(taskRef(outcome.run), { replayed: false, keyed }, subject);
    case "task_key_replayed":
      return verb === "RERUN_KEYED"
        ? rerunAnswer(taskRef(outcome.run), { replayed: true, keyed }, subject)
        : sendAnswer(taskRef(outcome.run), { replayed: true, keyed }, subject);
    case "task_rerun_applied":
      return rerunAnswer(taskRef(outcome.run), { replayed: false, keyed }, subject);
    case "task_batch_applied":
      return sendBatchAnswer(
        outcome.items.map((it) => sendAnswer(taskRef(it.run), { replayed: it.replayed, keyed }, subject)),
        keyed,
        subject,
      );
    case "workflow_started":
      return startAnswer(workflowRef(outcome.run), { replayed: false, keyed }, subject);
    case "workflow_key_replayed":
      return verb === "RERUN_KEYED"
        ? rerunAnswer(workflowRef(outcome.run), { replayed: true, keyed }, subject)
        : startAnswer(workflowRef(outcome.run), { replayed: true, keyed }, subject);
    case "workflow_rerun_applied":
      return rerunAnswer(
        workflowRef(outcome.run, locatedFormOf(outcome.form)),
        { replayed: false, keyed },
        subject,
      );
    case "workflow_rerun_key_replayed":
      return rerunAnswer(
        workflowRef(outcome.run, locatedFormOf(outcome.form)),
        { replayed: true, keyed },
        subject,
      );
    case "workflow_batch_applied":
      return startBatchAnswer(
        outcome.items.map((it) => startAnswer(workflowRef(it.run), { replayed: it.replayed, keyed }, subject)),
        keyed,
        subject,
      );
    case "signal_sent":
      return makeOutcome(
        "SIGNALED",
        {
          sent: decodeSignalAnswerObject(
            outcome.answer,
            makeWorkflowRunIdFromUuid(outcome.receiver.run),
            refs.replySchema,
          ),
        },
        undefined,
        subject,
      );
    case "run_started_with_signal": {
      const runId = makeWorkflowRunIdFromUuid(outcome.run.run);
      const delivery: SignalDelivery = outcome.delivery.kind === "delivered" ? "DELIVERED" : "BUFFERED";

      return makeOutcome(
        "STARTED_WITH_SIGNAL",
        {
          run: workflowRef(outcome.run.run),
          sent: buildSignalAnswer(
            runId,
            delivery,
            outcome.buffered,
            outcome.sent.receiver.retentionClassId,
            outcome.sent.dedupDigest,
            refs.replySchema,
          ),
        },
        undefined,
        subject,
      );
    }

    case "signaled_open_run": {
      const runId = makeWorkflowRunIdFromUuid(outcome.run.run);

      return makeOutcome(
        "SIGNALED_OPEN_RUN",
        {
          run: workflowRef(outcome.run.run),
          sent: decodeSignalAnswerObject(outcome.answer, runId, refs.replySchema),
        },
        undefined,
        subject,
      );
    }
  }
}

function parseQuarantineEventSeq(text: string): bigint {
  const parsed = unwrapSync("parseQuarantineId", () => getAddon().parseQuarantineId(text));

  if (parsed.ok && parsed.eventSeq !== null && parsed.eventSeq !== undefined) {
    return parsed.eventSeq;
  }

  throw new PerennialDefect("unblock", `invalid QuarantineId ${JSON.stringify(text)}`);
}

// =============================================================================
// Client configuration JSON serializer matching bridge/src/parse_config.rs
// =============================================================================

function durationOrDefaultUs(value: Duration | undefined, defaultSeconds: number, field: string): number {
  return value !== undefined ? durationToMicros(value, field) : defaultSeconds * MICROS_PER_SECOND;
}

/** The JSON client configuration that the bridge reads. `giveUpAfterMicros`: the `giveUpAfter` of the app (`null`: none
 * named). The worker serves every queue of the definitions: the queues travel in the definitions bundle, not here. */
export function serializeAppConfigForBridge(
  config: {
    readonly database: Database;
    readonly worker?: Worker | undefined;
    readonly scheduler?: Scheduler | undefined;
    readonly appDatabases?: readonly AppDatabase[] | undefined;
    readonly telemetry?: Telemetry | undefined;
    readonly refuseSendsAndStarts?: boolean | undefined;
  },
  giveUpAfterMicros: number | null,
): string {
  // `Object.fromEntries` makes a member of each name, also of `__proto__`, which an assignment would lose.
  const appDatabases = Object.fromEntries(
    (config.appDatabases ?? []).map((entry) => {
      const wake =
        entry.relayWake.kind === "LISTEN_ON_DATABASE_URL"
          ? { kind: "LISTEN_ON_DATABASE_URL" }
          : entry.relayWake.kind === "LISTEN_ON_SESSION_URL"
            ? { kind: "LISTEN_ON_SESSION_URL", session_url: entry.relayWake.url }
            : { kind: "POLL", every_micros: durationToMicros(entry.relayWake.every, "appDatabases.relayWake.every") };

      return [entry.name, { kind: "SEPARATE", url: entry.url, schema: entry.schema ?? "public", relay_wake: wake }];
    }),
  );

  let workerDto: unknown = null;

  if (config.worker !== undefined) {
    const w = config.worker;

    const serializeShared = (
      s: Worker["sharedAsync"] | Worker["sharedThread"],
    ): Record<string, unknown> | null => {
      if (s === undefined) {
        return null;
      }

      return {
        count: s.count,
        seats_per_process: s.seatsPerProcess,
        max_drain_time_us: durationToMicros(s.maxDrainTime, "worker.processes.maxDrainTime"),
        database_step_connections: s.databaseStepConnections ?? null,
        recycle_after_count: s.recycleAfterCount ?? null,
        recycle_above_memory_bytes: s.recycleAboveMemoryBytes ?? null,
      };
    };

    workerDto = {
      name: w.name,
      launch: {
        command: launchCommandOfProcess(),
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
              wake_up_time_limit_us: durationOrDefaultUs(w.workflows.wakeUpTimeLimit, CLIENT_DEFAULTS.workflowPolicy.wakeUpTimeLimitSeconds, "worker.workflows.wakeUpTimeLimit",
              ),
              wake_up_time_slice_us: durationOrDefaultUs(w.workflows.wakeUpTimeSlice, CLIENT_DEFAULTS.workflowPolicy.wakeUpTimeSliceSeconds, "worker.workflows.wakeUpTimeSlice",
              ),
              linger_us: durationOrDefaultUs(w.workflows.linger, CLIENT_DEFAULTS.workflowPolicy.lingerSeconds, "worker.workflows.linger",
              ),
            }
          : null,
      prefetch_buffer: w.prefetchBuffer ?? 0,
      child_process_start_timeout_us:
        w.childProcessStart !== undefined ? durationToMicros(w.childProcessStart.maxDuration, "worker.childProcessStart.maxDuration") : null,
      claim_lease_us: durationOrDefaultUs(w.claimLease, CLIENT_DEFAULTS.worker.claimLeaseSeconds, "worker.claimLease"),
      beat_interval_us: durationOrDefaultUs(w.beatInterval, CLIENT_DEFAULTS.worker.beatIntervalSeconds, "worker.beatInterval",
      ),
      self_stop_after_us: durationOrDefaultUs(w.selfStopAfter, CLIENT_DEFAULTS.worker.selfStopAfterSeconds, "worker.selfStopAfter",
      ),
      liveness_margin_us: durationOrDefaultUs(w.livenessMargin, CLIENT_DEFAULTS.worker.livenessMarginSeconds, "worker.livenessMargin",
      ),
      shutdown_wait_limit_us: durationOrDefaultUs(w.shutdownWaitLimit, CLIENT_DEFAULTS.worker.shutdownWaitLimitSeconds, "worker.shutdownWaitLimit",
      ),
      parent_cpu: w.parentCpu ?? "SHARED",
    };
  }

  const schedulerDto =
    config.scheduler !== undefined
      ? {
          check_interval_us: durationOrDefaultUs(config.scheduler.checkInterval, CLIENT_DEFAULTS.scheduler.checkIntervalSeconds, "scheduler.checkInterval",
          ),
        }
      : null;

  const telemetryDto = {
    logs: config.telemetry?.logs ?? "TEXT",
    metrics: metricsDtoOf(config.telemetry?.metrics),
    otlp_trace: config.telemetry?.otlpTraceEndpoint ?? null,
  };

  return JSON.stringify({
    database: serializeDatabaseConfig(config.database),
    app_databases: appDatabases,
    worker: workerDto,
    scheduler: schedulerDto,
    telemetry: telemetryDto,
    sends_and_starts_allowed: !(config.refuseSendsAndStarts ?? false),
    give_up_after_micros: giveUpAfterMicros,
  });
}

// =============================================================================
// Outcomes of the write calls
// =============================================================================

/** The refs that a write makes: the engine knows the definition (or the form) of the call. */
interface WriteRefs {
  readonly task: (id: TaskRunId | WorkflowRunId) => AnyTaskRunRef;
  readonly workflow: (
    id: TaskRunId | WorkflowRunId,
    locatedForm?: "GRAPH" | "DURABLE_FUNCTION" | undefined,
  ) => AnyWorkflowRunRef;
  readonly replySchema?: Schema<unknown> | undefined;
}

/** A defect of the client: a write got an id of the wrong kind from the core. */
function failWrite(cause: string): never {
  throw new PerennialDefect("app.write", cause);
}

/** `id` as the id of a task run. Defect: the core gave the id of a workflow run. */
function taskIdOf(id: TaskRunId | WorkflowRunId): TaskRunId {
  return id.kind === "TASK_RUN_ID" ? id : failWrite("a key names a workflow run id where a task run id is due");
}

/** `id` as the id of a workflow run. Defect: the core gave the id of a task run. */
function workflowIdOf(id: TaskRunId | WorkflowRunId): WorkflowRunId {
  return id.kind === "WORKFLOW_RUN_ID" ? id : failWrite("a key names a task run id where a workflow run id is due");
}

/** The option of a cancel that says what happens to work that runs. The types require it: a call that gets past them
 * without it is a defect, never a default that stops running work with no word. */
function requiredCancelOption<T extends string>(value: T | undefined, rule: string): T {
  if (value === undefined) {
    throw new PerennialDefect("app.cancel", rule);
  }

  return value;
}

type WireCommandAppliedAns =
  | { readonly kind: "applied"; readonly appliedAt: number }
  | { readonly kind: "already_in_target_state" };

/** `APPLIED` or `ALREADY_IN_TARGET_STATE` of the answer of a command. */
function appliedOutcome(ans: WireCommandAppliedAns, subject: string): object {
  return ans.kind === "applied"
    ? makeOutcome("APPLIED", { appliedAt: microsToInstant(ans.appliedAt) }, undefined, subject)
    : makeOutcome("ALREADY_IN_TARGET_STATE", {}, undefined, subject);
}

/** What the core says of the run of a write: `replayed` when an earlier, equal call made it; `keyed` when this call has
 * a key. */
interface WrittenRunFacts {
  readonly replayed: boolean;
  readonly keyed: boolean;
}

/** `made` with the run that this call made, or `already` with the run of an earlier, equal call. A call with no key
 * always makes its run: a replay of it is a defect of the core. */
function writtenRunAnswer(
  made: "SENT" | "STARTED" | "RERUN",
  already: "ALREADY_SENT" | "ALREADY_STARTED" | "ALREADY_RERUN",
  run: unknown,
  facts: WrittenRunFacts,
  subject: string,
): object {
  if (facts.replayed) {
    requireKeyOfReplay(facts.keyed, subject);
  }

  return makeOutcome(facts.replayed ? already : made, { run }, undefined, subject);
}

function sendAnswer(run: unknown, facts: WrittenRunFacts, subject: string): object {
  return writtenRunAnswer("SENT", "ALREADY_SENT", run, facts, subject);
}

function startAnswer(run: unknown, facts: WrittenRunFacts, subject: string): object {
  return writtenRunAnswer("STARTED", "ALREADY_STARTED", run, facts, subject);
}

function rerunAnswer(run: unknown, facts: WrittenRunFacts, subject: string): object {
  return writtenRunAnswer("RERUN", "ALREADY_RERUN", run, facts, subject);
}

/** The outcome of a committed send batch from its answers, in input order. */
function sendBatchAnswer(answers: readonly object[], keyed: boolean, subject: string): object {
  return makeOutcome(keyed ? "KEYED_BATCH_SENT" : "BATCH_SENT", { answers }, undefined, subject);
}

/** The outcome of a committed start batch from its answers, in input order. */
function startBatchAnswer(answers: readonly object[], keyed: boolean, subject: string): object {
  return makeOutcome(keyed ? "KEYED_BATCH_STARTED" : "BATCH_STARTED", { answers }, undefined, subject);
}

/** `true` when the key named a run of an earlier, equal rerun. Pure. */
function rerunReplayed(ans: RerunTaskRunAns | RerunWorkflowRunAnsAnswer): boolean {
  switch (ans.kind) {
    case "enqueued":
    case "started":
      return false;
    case "key_replayed":
      return true;
    case "already_applied":
      return ans.replayed;
  }
}

function signalOrStartOutcome(
  decoded: {
    readonly run: AnyWorkflowRunRef;
    readonly started: boolean;
    readonly signal: SignalSent | SignalAwaitingReply<unknown>;
  },
  subject: string,
): object {
  return makeOutcome(
    decoded.started ? "STARTED_WITH_SIGNAL" : "SIGNALED_OPEN_RUN",
    { run: decoded.run, sent: decoded.signal },
    undefined,
    subject,
  );
}

/**
 * The happened outcome of the answer that `app.repeat` gives (the first call if it committed, else the same request
 * applied now). `refs` names the definitions of the lost call; a parsed lost call has encoded refs.
 */
function decodeRepairedWrite(repairedValue: unknown, refs: WriteRefs, keyed: boolean): object {
  // SAFETY: the value is the `repaired` field of a decoded repeat answer.
  const repaired = repairedValue as RepeatAnsRepaired;

  switch (repaired.call) {
    case "send_task": {
      const item = repaired.answer.item;

      return sendAnswer(refs.task(makeTaskRunIdFromUuid(item.run)), { replayed: item.kind === "replayed", keyed }, "app.repeat");
    }

    case "send_task_batch":
      return sendBatchAnswer(
        repaired.answer.items.map((it) =>
          sendAnswer(refs.task(makeTaskRunIdFromUuid(it.run)), { replayed: it.kind === "replayed", keyed }, "app.repeat"),
        ),
        keyed,
        "app.repeat",
      );
    case "start_workflow": {
      const item = repaired.answer.answer.item;

      return startAnswer(
        refs.workflow(makeWorkflowRunIdFromUuid(item.run)),
        { replayed: item.kind === "replayed", keyed },
        "app.repeat",
      );
    }

    case "start_workflow_batch":
      return startBatchAnswer(
        repaired.answer.answer.items.map((it) =>
          startAnswer(
            refs.workflow(makeWorkflowRunIdFromUuid(it.run)),
            { replayed: it.kind === "replayed", keyed },
            "app.repeat",
          ),
        ),
        keyed,
        "app.repeat",
      );
    case "signal_workflow": {
      const runId = makeWorkflowRunIdFromUuid(repaired.answer.sent.receiver.workflowRunId);

      return makeOutcome(
        "SIGNALED",
        { sent: decodeSignalAnswerObject(repaired.answer, runId, refs.replySchema) },
        undefined,
        "app.repeat",
      );
    }

    case "signal_or_start_workflow":
      return signalOrStartOutcome(
        decodeSignalOrStartAnswerObject(
          repaired.answer,
          (id) => refs.workflow(id),
          refs.replySchema,
        ),
        "app.repeat",
      );
    case "rerun_task_run":
      return rerunAnswer(
        refs.task(makeTaskRunIdFromUuid(repaired.answer.run)),
        { replayed: rerunReplayed(repaired.answer), keyed },
        "app.repeat",
      );
    case "rerun_workflow_run": {
      const inner = repaired.answer.answer;

      return rerunAnswer(
        refs.workflow(makeWorkflowRunIdFromUuid(inner.run)),
        { replayed: rerunReplayed(inner), keyed },
        "app.repeat",
      );
    }
  }
}

/** The refs of a lost call that the client parsed from text: the values stay encoded. */
const ENCODED_WRITE_REFS: WriteRefs = {
  task: (id) => TaskRunRefValue.ofId(id.kind === "TASK_RUN_ID" ? id : failWrite("a task run id is due")),
  workflow: (id, locatedForm) => {
    const workflowId = id.kind === "WORKFLOW_RUN_ID" ? id : failWrite("a workflow run id is due");

    return locatedForm === "GRAPH" ? GraphRunRefValue.ofId(workflowId) : DurableRunRefValue.ofId(workflowId);
  },
};

/** What asked the worker to stop. Defect: a cause that this client does not know. Pure. */
export function workerStopCauseOf(raw: string | null | undefined): WorkerStopCause {
  switch (raw) {
    case "STOP_SIGNAL":
    case "DRAIN_REQUEST":
      return raw;
    case null:
    case undefined:
    default:
      throw new PerennialDefect("app.serve", `core fact unknown: the stop cause ${String(raw)} is neither STOP_SIGNAL nor DRAIN_REQUEST`);
  }
}

/** The form of a workflow run on the wire as the client's form literal. */
function locatedFormOf(form: { readonly kind: "graph" | "durable_function" }): "GRAPH" | "DURABLE_FUNCTION" {
  return form.kind === "graph" ? "GRAPH" : "DURABLE_FUNCTION";
}

// =============================================================================
// createPerennialApp
// =============================================================================

// `attempt.app`: the write calls and commands over the wire of the attempt, with the ledger of the body.
registerNoWaitAppFactory((transport, ledger, context) => {
  // SAFETY: the transport of an attempt has the `runWire` that the write calls and commands use; its other members
  // (caller-transaction wire, serve, close) are never called on `attempt.app`.
  const client = transport as unknown as NativeCoreClient;

  return createPerennialApp(client, context.definitions, { valueCodec: context.valueCodec, ledger });
});

/** The run that holds a key, with a ref of the definition of the caller; `undefined`: no run holds it. */
function taskRunOfKey(definition: TaskDefinition<unknown, unknown, unknown>, answer: TaskRunForKeyAns) {
  return answer.kind === "no_key_row"
    ? undefined
    : { run: definition.ref(makeTaskRunIdFromUuid(answer.run)), end: answer.end };
}

/** As `taskRunOfKey`. The ref names the version that the run has, not the version of the definition of the caller. */
function workflowRunOfKey(definition: WorkflowDefinition<unknown, unknown, unknown>, answer: WorkflowRunForKeyAns) {
  if (answer.kind === "no_key_row") {
    return undefined;
  }

  const run = makeWorkflowRunRef<unknown, unknown, unknown>(makeWorkflowRunIdFromUuid(answer.run), definition, undefined, undefined, {
    workflowName: definition.name,
    workflowVersion: answer.version ?? undefined,
  });

  return { run, end: answer.end };
}

/** Construct a full `Perennial` client app bound to a `NativeCoreClient`. */
export function createPerennialApp(
  client: NativeCoreClient,
  definitions: Definitions,
  options: {
    /** The ledger of the body that owns this app (`attempt.app`, the workflow context); absent: an app outside a body. */
    readonly ledger?: LedgerSlot | undefined;
    readonly valueCodec?: ValueCodec | undefined;
    /** The `worker.childProcessStart.run` of the config: a task child of the worker runs it once, at its start. */
    readonly childProcessStart?: (() => Promise<void>) | undefined;
    /** The `telemetry.logs` of the config: the format of the stderr lines of the log of the worker and of its children. Absent: text. */
    readonly logs?: LogFormat | undefined;
    /** The `worker.shutdownWaitLimit` of the config: the worker command gives a cleanup of its module this time. Absent: the default. */
    readonly shutdownWaitLimit?: Duration | undefined;
    readonly replayTestFn?:
      | ((maxRuns: number) => Promise<ReplayTestOutcome>)
      | undefined;
    /** The notice handlers of the app that `withGiveUpAfter` made this one from: the two apps share them. */
    readonly noticeHandlers?: Map<string, (event: FeedEvent) => void> | undefined;
    /** `TEST_RUNTIME`: the web UI of the app refuses every request (it has no standalone client). Absent: standalone. */
  },
): PerennialApp {
  const ledger: LedgerSlot = options.ledger;
  const noticeHandlers = options.noticeHandlers ?? new Map<string, (event: FeedEvent) => void>();
  const schedules = createSchedules(client, { valueCodec: options.valueCodec }, ledger);
  const queues = createQueues(client, ledger);
  const tasks = createTasks(client, ledger);
  const limits = createLimits(client, ledger);
  const feed = createFeed(client, ledger);

  const ops = createOps(client, definitions, {
    valueCodec: options.valueCodec,
    replayTestFn: options.replayTestFn,
    onNoticeRegister: (name, handler) => {
      noticeHandlers.set(name, handler);
    },
  }, ledger);

  // SAFETY: call metadata only sends retention when the user set one on the call or on the definition; otherwise the core uses the registered class.

  /** Writes one task run (`send`, `sendKeyed`). `key` absent: the call has no key. */
  const writeTask = async <I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: I,
    sendOptions: SendOptions | KeyedSendOptions | undefined,
    key: Once | undefined,
  ): Promise<object> => {
    const timer = startProducerTimer();
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = task as unknown as TaskDefinitionInternal<I, O, E>;
    // SAFETY: a caller bypassing the public signature may pass a database step task, whose `kind` is "DATABASE_STEP_TASK" and which has no `_execution`.
    const isDatabaseStep = (def as { readonly kind?: string }).kind === "DATABASE_STEP_TASK";
    const defaultQueueName = isDatabaseStep ? "(unknown)" : def._execution._queue.name;
    const queueName = sendOptions?.queue?.name ?? defaultQueueName;

    const record = (outcome: object): object => {
      recordTaskSend(task.name, queueName, outcome, timer);

      return outcome;
    };

    const subject = key === undefined ? "app.send" : "app.sendKeyed";

    const buildSpec = () => {
      const refs: WriteRefs = {
        task: (id) => task.ref(taskIdOf(id)),
        workflow: () => failWrite("a send names a workflow run"),
      };

      return specWithPlan(
        {
          kinds: { not: "NOT_SENT", maybe: key !== undefined ? "MAYBE_KEYED_SENT" : "MAYBE_SENT" },
          keyed: key !== undefined,
          subject,
          ledger,
          maybeFields: (runs) => ({ run: refs.task(onlyRun(runs, subject)) }),
          keyConflict: key === undefined ? undefined : (run) => ({ run: refs.task(run) }),
        },
        (repaired) => decodeRepairedWrite(repaired, refs, key !== undefined),
      );
    };

    const notUtf8 = textNotUtf8("key", onceKeyText(key));

    if (notUtf8 !== undefined) {
      return record(notWritten(buildSpec(), "TEXT_NOT_UTF8", "SEND", notUtf8.message, notUtf8.field));
    }

    const optionRefusal = firstSendOptionRefusal(sendOptions, key === undefined ? SEND_KEYS : KEYED_SEND_KEYS);

    if (optionRefusal !== undefined) {
      return record(notWritten(buildSpec(), optionRefusal.code, "SEND", optionRefusal.message, optionRefusal.field));
    }

    let inputBytes: Uint8Array;

    try {
      const encodedInputBytes = encodeSchemaBytes(def._signature.input, input);

      if (!encodedInputBytes.ok) {
        return record(notWritten(buildSpec(), encodeRefusalCode(encodedInputBytes.error, "INPUT_REFUSED"), "SEND", encodedInputBytes.error.message, "input"));
      }

      inputBytes = encodedInputBytes.value;
    } catch (err) {
      return record(notWritten(buildSpec(), "INPUT_REFUSED", "SEND", err, "input"));
    }

    const runLimit = runLimitOrRefusal(def._runLimit, input, "send");

    if (!runLimit.ok) {
      return record(notWritten(buildSpec(), "INPUT_REFUSED", "SEND", runLimit.error.message, "input"));
    }

    const encoded = encodingDurations(() =>
      encodeSendTask({
        task: { name: task.name },
        trace: sendTrace(),
        item: {
          input: inputBytes,
          priority: sendOptions?.priority ?? null,
          queue: sendOptions?.queue?.name ?? null,
          retention: encodeRetentionOption(sendOptions?.retention),
          due: encodeDueOption(sendOptions?.delay),
          deadline: encodeTaskDeadlineOption(sendOptions?.startBy),
          key: encodeOnceOption(key),
          runLimit: runLimit.value,
        },
      }),
    );

    if (encoded instanceof DurationNotWholeMicroseconds) {
      return record(notWritten(buildSpec(), "DURATION_NOT_WHOLE_MICROSECONDS", "SEND", encoded, encoded.field));
    }

    const call = encoded;

    const reply = await unwrapAsync(subject, () => client.runWire(call.meta, call.values));

    if (!reply.answered) {
      return record(failedWrite(refusalFromWireMeta(reply.meta), buildSpec()));
    }

    const ans = decodeSendTaskAnswer(reply.meta, reply.values);

    return record(
      sendAnswer(
        task.ref(makeTaskRunIdFromUuid(ans.item.run)),
        { replayed: ans.item.kind === "replayed", keyed: key !== undefined },
        subject,
      ),
    );
  };

  /** Starts one workflow run (`start`, `startKeyed`). */
  const writeWorkflow = async <I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: I,
    startOptions: StartOptions | KeyedStartOptions | undefined,
    key: Once | undefined,
  ): Promise<object> => {
    const timer = startProducerTimer();

    const record = (outcome: object): object => {
      recordWorkflowStart(workflow.name, outcome, timer);

      return outcome;
    };

    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = workflow as unknown as DurableFunctionDefinitionInternal<I, O, E> | GraphDefinitionInternal<I, O>;
    const subject = key === undefined ? "app.start" : "app.startKeyed";

    const buildSpec = () => {
      const refs: WriteRefs = {
        task: () => failWrite("a start names a task run"),
        workflow: (id) => workflow.ref(workflowIdOf(id)),
      };

      return specWithPlan(
        {
          kinds: { not: "NOT_STARTED", maybe: key !== undefined ? "MAYBE_KEYED_STARTED" : "MAYBE_STARTED" },
          keyed: key !== undefined,
          subject,
          ledger,
          maybeFields: (runs) => ({ run: refs.workflow(onlyRun(runs, subject)) }),
          keyConflict: key === undefined ? undefined : (run) => ({ run: refs.workflow(run) }),
        },
        (repaired) => decodeRepairedWrite(repaired, refs, key !== undefined),
      );
    };

    const notUtf8 = textNotUtf8("key", onceKeyText(key));

    if (notUtf8 !== undefined) {
      return record(notWritten(buildSpec(), "TEXT_NOT_UTF8", "START", notUtf8.message, notUtf8.field));
    }

    const startOptionRefusal = firstSendOptionRefusal(startOptions, key === undefined ? START_KEYS : KEYED_START_KEYS);

    if (startOptionRefusal !== undefined) {
      return record(notWritten(buildSpec(), startOptionRefusal.code, "START", startOptionRefusal.message, startOptionRefusal.field));
    }

    let inputBytes: Uint8Array;

    try {
      const encodedInputBytes = encodeSchemaBytes(def._signature.input, input);

      if (!encodedInputBytes.ok) {
        return record(notWritten(buildSpec(), encodeRefusalCode(encodedInputBytes.error, "INPUT_REFUSED"), "START", encodedInputBytes.error.message, "input"));
      }

      inputBytes = encodedInputBytes.value;
    } catch (err) {
      return record(notWritten(buildSpec(), "INPUT_REFUSED", "START", err, "input"));
    }

    const runLimit = runLimitOrRefusal(def._runLimit, input, "send");

    if (!runLimit.ok) {
      return record(notWritten(buildSpec(), "INPUT_REFUSED", "START", runLimit.error.message, "input"));
    }

    const encoded = encodingDurations(() =>
      encodeStartWorkflow({
        workflow: { name: workflow.name, version: workflow.version, form: workflowFormOnWire(workflow) },
        trace: sendTrace(),
        item: {
          input: inputBytes,
          priority: startOptions?.priority ?? null,
          retention: encodeRetentionOption(startOptions?.retention),
          due: encodeDueOption(startOptions?.delay),
          deadline: encodeWorkflowDeadlineOption(startOptions?.deadline),
          key: encodeOnceOption(key),
          runLimit: runLimit.value,
        },
      }),
    );

    if (encoded instanceof DurationNotWholeMicroseconds) {
      return record(notWritten(buildSpec(), "DURATION_NOT_WHOLE_MICROSECONDS", "START", encoded, encoded.field));
    }

    const call = encoded;

    const reply = await unwrapAsync(subject, () => client.runWire(call.meta, call.values));

    if (!reply.answered) {
      return record(failedWrite(refusalFromWireMeta(reply.meta), buildSpec()));
    }

    const ans = decodeStartWorkflowAnswer(reply.meta, reply.values);
    const item = ans.answer.item;

    return record(
      startAnswer(
        workflow.ref(makeWorkflowRunIdFromUuid(item.run)),
        { replayed: item.kind === "replayed", keyed: key !== undefined },
        subject,
      ),
    );
  };

  /** Sends one batch of task runs (`sendBatch`, `sendBatchKeyed`). */
  const writeTaskBatch = async <I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly (SendItem<I> | KeyedSendItem<I> | undefined)[],
    keyed: boolean,
  ): Promise<object> => {
    const timer = startProducerTimer();
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = task as unknown as TaskDefinitionInternal<I, O, E>;

    const record = (outcome: object): object => {
      if (!producerMetricsActive()) {
        return outcome;
      }

      // SAFETY: a caller bypassing the public signature may pass a database step task, whose `kind` is "DATABASE_STEP_TASK" and which has no `_execution`.
      const isDatabaseStep = (def as { readonly kind?: string }).kind === "DATABASE_STEP_TASK";
      const defaultQueueName = isDatabaseStep ? "(unknown)" : def._execution._queue.name;
      let queueName: string | undefined;

      for (const item of items) {
        const name = item?.queue?.name ?? defaultQueueName;

        if (queueName === undefined) {
          queueName = name;
        } else if (queueName !== name) {
          queueName = "(unknown)";
          break;
        }
      }

      recordTaskSend(task.name, queueName ?? defaultQueueName, outcome, timer);

      return outcome;
    };

    const subject = keyed ? "app.sendBatchKeyed" : "app.sendBatch";

    const buildSpec = () => {
      const refs: WriteRefs = {
        task: (id) => task.ref(taskIdOf(id)),
        workflow: () => failWrite("a send batch names a workflow run"),
      };

      return specWithPlan(
        {
          kinds: { not: "NOT_SENT", maybe: keyed ? "MAYBE_KEYED_BATCH_SENT" : "MAYBE_BATCH_SENT" },
          keyed,
          subject,
          ledger,
          maybeFields: (runs) => ({ runs: runs.map((id) => refs.task(id)) }),
        },
        (repaired) => decodeRepairedWrite(repaired, refs, keyed),
      );
    };

    const wireItems: SendTaskBatchReqItemsItem[] = [];

    for (const [index, item] of items.entries()) {
      if (item === undefined) {
        return record(itemNotWritten(buildSpec(), index, missingBatchItem("SEND_BATCH", index)));
      }

      const refused = firstItemRefusal(item, keyed ? KEYED_SEND_KEYS : SEND_KEYS);

      if (refused !== undefined) {
        return record(itemNotWritten(buildSpec(), index, makeInvalidCall(refused.code, "SEND_BATCH", refused.message, refused.field)));
      }

      const runLimit = runLimitOrRefusal(def._runLimit, item.input, "send");

      try {
        const encodedInputBytes = encodeSchemaBytes(def._signature.input, item.input);

        if (!encodedInputBytes.ok) {
          return record(itemNotWritten(buildSpec(), index, makeInvalidCall(encodeRefusalCode(encodedInputBytes.error, "INPUT_REFUSED"), "SEND_BATCH", encodedInputBytes.error.message, "input")));
        }

        if (!runLimit.ok) {
          return record(itemNotWritten(buildSpec(), index, makeInvalidCall("INPUT_REFUSED", "SEND_BATCH", runLimit.error.message, "input")));
        }

        const inputBytes = encodedInputBytes.value;

        wireItems.push({
          input: inputBytes,
          priority: item.priority ?? null,
          queue: item.queue?.name ?? null,
          retention: encodeRetentionOption(item.retention),
          due: encodeDueOption(item.delay),
          deadline: encodeTaskDeadlineOption(item.startBy),
          key: encodeOnceOption("key" in item ? item.key : undefined),
          runLimit: runLimit.value,
        });
      } catch (err) {
        return record(itemNotWritten(buildSpec(), index, refusedByEncoder("SEND_BATCH", err)));
      }
    }

    const call = encodeSendTaskBatch({ task: { name: task.name }, trace: sendTrace(), items: wireItems });
    const reply = await unwrapAsync(subject, () => client.runWire(call.meta, call.values));

    if (!reply.answered) {
      return record(failedWrite(refusalFromWireMeta(reply.meta), buildSpec()));
    }

    const ans = decodeSendTaskBatchAnswer(reply.meta, reply.values);

    return record(
      sendBatchAnswer(
        ans.items.map((it) =>
          sendAnswer(task.ref(makeTaskRunIdFromUuid(it.run)), { replayed: it.kind === "replayed", keyed }, subject),
        ),
        keyed,
        subject,
      ),
    );
  };

  /** Starts one batch of workflow runs (`startBatch`, `startBatchKeyed`). */
  const writeWorkflowBatch = async <I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    items: readonly (StartItem<I> | KeyedStartItem<I> | undefined)[],
    keyed: boolean,
  ): Promise<object> => {
    const timer = startProducerTimer();

    const record = (outcome: object): object => {
      recordWorkflowStart(workflow.name, outcome, timer);

      return outcome;
    };

    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = workflow as unknown as DurableFunctionDefinitionInternal<I, O, E> | GraphDefinitionInternal<I, O>;
    const subject = keyed ? "app.startBatchKeyed" : "app.startBatch";

    const refs: WriteRefs = {
      task: () => failWrite("a start batch names a task run"),
      workflow: (id) => workflow.ref(workflowIdOf(id)),
    };

    const spec = specWithPlan(
      {
        kinds: { not: "NOT_STARTED", maybe: keyed ? "MAYBE_KEYED_BATCH_STARTED" : "MAYBE_BATCH_STARTED" },
        keyed,
        subject,
        ledger,
        maybeFields: (runs) => ({ runs: runs.map((id) => refs.workflow(id)) }),
      },
      (repaired) => decodeRepairedWrite(repaired, refs, keyed),
    );

    const wireItems: StartWorkflowBatchReqItemsItem[] = [];

    for (const [index, item] of items.entries()) {
      if (item === undefined) {
        return record(itemNotWritten(spec, index, missingBatchItem("START_BATCH", index)));
      }

      const refused = firstItemRefusal(item, keyed ? KEYED_START_KEYS : START_KEYS);

      if (refused !== undefined) {
        return record(itemNotWritten(spec, index, makeInvalidCall(refused.code, "START_BATCH", refused.message, refused.field)));
      }

      const runLimit = runLimitOrRefusal(def._runLimit, item.input, "send");

      try {
        const encodedInputBytes = encodeSchemaBytes(def._signature.input, item.input);

        if (!encodedInputBytes.ok) {
          return record(itemNotWritten(spec, index, makeInvalidCall(encodeRefusalCode(encodedInputBytes.error, "INPUT_REFUSED"), "START_BATCH", encodedInputBytes.error.message, "input")));
        }

        if (!runLimit.ok) {
          return record(itemNotWritten(spec, index, makeInvalidCall("INPUT_REFUSED", "START_BATCH", runLimit.error.message, "input")));
        }

        const inputBytes = encodedInputBytes.value;

        wireItems.push({
          input: inputBytes,
          priority: item.priority ?? null,
          retention: encodeRetentionOption(item.retention),
          due: encodeDueOption(item.delay),
          deadline: encodeWorkflowDeadlineOption(item.deadline),
          key: encodeOnceOption("key" in item ? item.key : undefined),
          runLimit: runLimit.value,
        });
      } catch (err) {
        return record(itemNotWritten(spec, index, refusedByEncoder("START_BATCH", err)));
      }
    }

    const call = encodeStartWorkflowBatch({
      workflow: { name: workflow.name, version: workflow.version, form: workflowFormOnWire(workflow) },
      trace: sendTrace(),
      items: wireItems,
    });

    const reply = await unwrapAsync(subject, () => client.runWire(call.meta, call.values));

    if (!reply.answered) {
      return record(failedWrite(refusalFromWireMeta(reply.meta), spec));
    }

    const ans = decodeStartWorkflowBatchAnswer(reply.meta, reply.values);

    return record(
      startBatchAnswer(
        ans.answer.items.map((it) =>
          startAnswer(refs.workflow(makeWorkflowRunIdFromUuid(it.run)), { replayed: it.kind === "replayed", keyed }, subject),
        ),
        keyed,
        subject,
      ),
    );
  };

  /** Signals a workflow run (`signal`). `dedupKey` present: the call has a key. */
  const writeSignal = async <N extends string, P, R>(
    run: AnyWorkflowRunRef,
    signalDef: SignalDefinition<N, P, R>,
    payload: P,
    sigOptions: { readonly matchKey?: string | undefined; readonly dedupKey?: string | undefined } | undefined,
  ): Promise<object> => {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const sigInternal = signalDef as unknown as SignalDefinitionInternal<N, P, R>;
    const subject = "app.signal";

    const refs: WriteRefs = {
      task: () => failWrite("a signal names a task run"),
      workflow: (id) => run.form === "GRAPH" ? GraphRunRefValue.ofId(workflowIdOf(id)) : DurableRunRefValue.ofId(workflowIdOf(id)),
      replySchema: sigInternal._replySchema,
    };

    const spec = specWithPlan(
      {
        kinds: { not: "NOT_SIGNALED", maybe: sigOptions?.dedupKey !== undefined ? "MAYBE_KEYED_SIGNALED" : "MAYBE_SIGNALED" },
        keyed: sigOptions?.dedupKey !== undefined,
        subject,
        ledger,
        maybeFields: () => ({}),
      },
      (repaired) => decodeRepairedWrite(repaired, refs, sigOptions?.dedupKey !== undefined),
    );

    const unknownOfSignal = unknownOption(sigOptions, SIGNAL_KEYS);

    if (unknownOfSignal !== undefined) {
      return notWritten(spec, unknownOfSignal.code, "SIGNAL", unknownOfSignal.message, unknownOfSignal.field);
    }

    const notUtf8 = firstTextNotUtf8({ matchKey: sigOptions?.matchKey, dedupKey: sigOptions?.dedupKey });

    if (notUtf8 !== undefined) {
      return notWritten(spec, "TEXT_NOT_UTF8", "SIGNAL", notUtf8.message, notUtf8.field);
    }

    let payloadBytes: Uint8Array;

    try {
      const encodedPayloadBytes = encodeSchemaBytes(sigInternal._payloadSchema, payload);

      if (!encodedPayloadBytes.ok) {
        return notWritten(spec, encodeRefusalCode(encodedPayloadBytes.error, "PAYLOAD_REFUSED"), "SIGNAL", encodedPayloadBytes.error.message, "payload");
      }

      payloadBytes = encodedPayloadBytes.value;
    } catch (err) {
      return notWritten(spec, "PAYLOAD_REFUSED", "SIGNAL", err, "payload");
    }

    const workflowName = knownWorkflowName(run) ?? getWorkflowRefMeta(run).expected;

    const call = encodeSignalWorkflow({
      run: workflowRunIdToUuid(run.id),
      workflow: workflowName,
      form: run.form,
      signal: {
        name: signalDef.name,
        payload: payloadBytes,
        matchKey: matchKeyOnWire(signalDef, sigOptions?.matchKey),
        dedupKey: sigOptions?.dedupKey ?? null,
      },
    });

    const reply = await unwrapAsync(subject, () => client.runWire(call.meta, call.values));

    if (!reply.answered) {
      return failedWrite(refusalFromWireMeta(reply.meta), spec);
    }

    const ans = decodeSignalWorkflowAnswer(reply.meta, reply.values);

    return makeOutcome("SIGNALED", { sent: decodeSignalAnswerObject(ans, run.id, sigInternal._replySchema) }, undefined, subject);
  };

  /** Signals the run of a key, or starts it with the signal (`signalOrStart`). `dedupKey` present: the same call again
   * repairs a lost reply; else `app.repeat` does. */
  const writeSignalOrStart = async <I, O, E, N extends string, P, R>(
    workflow: WorkflowDefinition<I, O, E>,
    input: I,
    signalDef: SignalDefinition<N, P, R>,
    payload: P,
    sosOptions: SignalOrStartOptions,
  ): Promise<object> => {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const wfDef = workflow as unknown as DurableFunctionDefinitionInternal<I, O, E> | GraphDefinitionInternal<I, O>;
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const sigInternal = signalDef as unknown as SignalDefinitionInternal<N, P, R>;
    const subject = "app.signalOrStart";

    const refs: WriteRefs = {
      task: () => failWrite("a signal-or-start names a task run"),
      workflow: (id) => workflow.ref(workflowIdOf(id)),
      replySchema: sigInternal._replySchema,
    };

    const spec = specWithPlan(
      {
        kinds: { not: "NOT_SIGNALED_OR_STARTED", maybe: "MAYBE_SIGNALED_OR_STARTED" },
        keyed: sosOptions.dedupKey !== undefined,
        subject,
        ledger,
        maybeFields: (runs) => ({ run: refs.workflow(onlyRun(runs, subject)) }),
      },
      (repaired) => decodeRepairedWrite(repaired, refs, true),
    );

    const notUtf8 = firstTextNotUtf8({ key: onceKeyText(sosOptions.key), matchKey: sosOptions.matchKey, dedupKey: sosOptions.dedupKey });

    if (notUtf8 !== undefined) {
      return notWritten(spec, "TEXT_NOT_UTF8", "SIGNAL_OR_START", notUtf8.message, notUtf8.field);
    }

    const optionRefusal = firstSendOptionRefusal(sosOptions, SIGNAL_OR_START_KEYS);

    if (optionRefusal !== undefined) {
      return notWritten(spec, optionRefusal.code, "SIGNAL_OR_START", optionRefusal.message, optionRefusal.field);
    }

    let inputBytes: Uint8Array;
    let payloadBytes: Uint8Array;

    try {
      const encodedInputBytes = encodeSchemaBytes(wfDef._signature.input, input);

      if (!encodedInputBytes.ok) {
        return notWritten(spec, encodeRefusalCode(encodedInputBytes.error, "INPUT_REFUSED"), "SIGNAL_OR_START", encodedInputBytes.error.message, "input");
      }

      inputBytes = encodedInputBytes.value;
    } catch (err) {
      return notWritten(spec, "INPUT_REFUSED", "SIGNAL_OR_START", err, "input");
    }

    const runLimit = runLimitOrRefusal(wfDef._runLimit, input, "send");

    if (!runLimit.ok) {
      return notWritten(spec, "INPUT_REFUSED", "SIGNAL_OR_START", runLimit.error.message, "input");
    }

    try {
      const encodedPayloadBytes = encodeSchemaBytes(sigInternal._payloadSchema, payload);

      if (!encodedPayloadBytes.ok) {
        return notWritten(spec, encodeRefusalCode(encodedPayloadBytes.error, "PAYLOAD_REFUSED"), "SIGNAL_OR_START", encodedPayloadBytes.error.message, "payload");
      }

      payloadBytes = encodedPayloadBytes.value;
    } catch (err) {
      return notWritten(spec, "PAYLOAD_REFUSED", "SIGNAL_OR_START", err, "payload");
    }

    const encoded = encodingDurations(() =>
      encodeSignalOrStartWorkflow({
        workflow: { name: workflow.name, version: workflow.version, form: workflowFormOnWire(workflow) },
        trace: sendTrace(),
        item: {
          input: inputBytes,
          priority: sosOptions.priority ?? null,
          retention: encodeRetentionOption(sosOptions.retention),
          due: encodeDueOption(sosOptions.delay),
          deadline: encodeWorkflowDeadlineOption(sosOptions.deadline),
          key: encodeOnceOption(sosOptions.key),
          runLimit: runLimit.value,
        },
        signal: {
          name: signalDef.name,
          payload: payloadBytes,
          matchKey: matchKeyOnWire(signalDef, sosOptions.matchKey),
          dedupKey: sosOptions.dedupKey ?? null,
        },
      }),
    );

    if (encoded instanceof DurationNotWholeMicroseconds) {
      return notWritten(spec, "DURATION_NOT_WHOLE_MICROSECONDS", "SIGNAL_OR_START", encoded, encoded.field);
    }

    const call = encoded;

    const reply = await unwrapAsync(subject, () => client.runWire(call.meta, call.values));

    if (!reply.answered) {
      return failedWrite(refusalFromWireMeta(reply.meta), spec);
    }

    const ans = decodeSignalOrStartWorkflowAnswer(reply.meta, reply.values);

    return signalOrStartOutcome(decodeSignalOrStartAnswerObject(ans, (id) => refs.workflow(id), sigInternal._replySchema), subject);
  };

  /** Reruns a run that ended (`rerun`, `rerunKeyed`). */
  const writeRerun = async <I, O, E>(
    source: TaskRunRef<I, O, E> | DurableRunRefOf<I, O, E> | GraphRunRefOf<I, O>,
    rerunOptions: { readonly reason: string; readonly key?: Once | undefined },
  ): Promise<object> => {
    const keyed = rerunOptions.key !== undefined;
    const subject = keyed ? "app.rerunKeyed" : "app.rerun";
    const isTask = isTaskRunRefValue(source);

    const refs: WriteRefs = {
      task: (id) => (isTask ? taskRefOfSameDefinition(source, taskIdOf(id)) : failWrite("the rerun of a workflow run names a task run")),
      workflow: (id) => (isTask ? failWrite("the rerun of a task run names a workflow run") : workflowRefOfSameDefinition(source, workflowIdOf(id))),
    };

    const refOf = (id: TaskRunId | WorkflowRunId): object => (isTask ? refs.task(id) : refs.workflow(id));

    const spec = specWithPlan(
      {
        kinds: { not: "NOT_RERUN", maybe: keyed ? "MAYBE_KEYED_RERUN" : "MAYBE_RERUN" },
        keyed,
        subject,
        ledger,
        maybeFields: (runs) => ({ run: refOf(onlyRun(runs, subject)) }),
        keyConflict: keyed ? (run) => ({ run: refOf(run) }) : undefined,
      },
      (repaired) => decodeRepairedWrite(repaired, refs, keyed),
    );

    const unknownOfRerun = unknownOption(rerunOptions, keyed ? RERUN_KEYED_KEYS : RERUN_KEYS);

    if (unknownOfRerun !== undefined) {
      return notWritten(spec, unknownOfRerun.code, "RERUN", unknownOfRerun.message, unknownOfRerun.field);
    }

    const notUtf8 = firstTextNotUtf8({ reason: rerunOptions.reason, key: onceKeyText(rerunOptions.key) });

    if (notUtf8 !== undefined) {
      return notWritten(spec, "TEXT_NOT_UTF8", "RERUN", notUtf8.message, notUtf8.field);
    }

    const rerunKey = encodingDurations(() => encodeOnceOption(rerunOptions.key));

    if (rerunKey instanceof DurationNotWholeMicroseconds) {
      return notWritten(spec, "DURATION_NOT_WHOLE_MICROSECONDS", "RERUN", rerunKey, rerunKey.field);
    }

    if (isTask) {
      const call = encodeRerunTaskRun({
        source: taskRunIdToUuid(source.id),
        reason: rerunOptions.reason,
        key: rerunKey,
        trace: sendTrace(),
        task: knownTaskName(source) ?? null,
      });

      const reply = await unwrapAsync(subject, () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        return failedWrite(refusalFromWireMeta(reply.meta), spec);
      }

      const ans = decodeRerunTaskRunAnswer(reply.meta, reply.values);

      return rerunAnswer(refs.task(makeTaskRunIdFromUuid(ans.run)), { replayed: rerunReplayed(ans), keyed }, subject);
    }

    const workflowName = knownWorkflowName(source);
    const workflowVersion = knownWorkflowVersion(source);

    const workflowForm =
      source.form === "GRAPH" ? ({ kind: "graph" } as const) : ({ kind: "durable_function" } as const);

    const call = encodeRerunWorkflowRun({
      source: workflowRunIdToUuid(source.id),
      reason: rerunOptions.reason,
      key: rerunKey,
      trace: sendTrace(),
      workflow:
        workflowName !== undefined && workflowVersion !== undefined
          ? { name: workflowName, version: workflowVersion, form: workflowForm }
          : null,
      form: workflowForm,
    });

    const reply = await unwrapAsync(subject, () => client.runWire(call.meta, call.values));

    if (!reply.answered) {
      return failedWrite(refusalFromWireMeta(reply.meta), spec);
    }

    const inner = decodeRerunWorkflowRunAnswer(reply.meta, reply.values).answer;

    return rerunAnswer(
      refs.workflow(makeWorkflowRunIdFromUuid(inner.run)),
      { replayed: rerunReplayed(inner), keyed },
      subject,
    );
  };

  /** The reason of a write that refused its input before any wire call: `NOT_...` with an `InvalidCall`. */
  const notWritten = (
    spec: FailedWriteSpec,
    code: InvalidCallCode,
    call: CallName,
    cause: unknown,
    field: string,
  ): object =>
    makeOutcome(
      spec.kinds.not,
      { reason: makeInvalidCall(code, call, cause instanceof Error ? cause.message : String(cause), field) },
      spec.ledger,
      spec.subject,
    );

  /** The outcome of a batch with an item that the client refuses before the call: the item from 0 and its check. */
  const itemNotWritten = (spec: FailedWriteSpec, item: number, cause: InvalidCall): object =>
    makeOutcome(spec.kinds.not, { reason: makeBatchItemRefused(item, cause) }, spec.ledger, spec.subject);

  /** The reply of a call: the refusal of an argument that the wire cannot carry, or the reply of the core to the call
   * that `encode` builds. */
  const replyTo = async (
    subject: string,
    name: CallName,
    args: CheckedArguments,
    encode: () => { readonly meta: Uint8Array; readonly values: Uint8Array },
  ): Promise<NativeWireReply> => {
    const refused = firstRefusedArgument(args);

    if (refused !== undefined) {
      return refusedReply(name, refused);
    }

    const call = encode();

    return unwrapAsync(subject, () => client.runWire(call.meta, call.values));
  };

  /** Runs one command: the answer of the core, or the failed outcome of the command. */
  const runCommand = async (
    subject: string,
    name: CallName,
    options: { readonly reason: string; readonly version?: number | undefined },
    known: Readonly<Record<string, true>>,
    encode: () => { readonly meta: Uint8Array; readonly values: Uint8Array },
    onAnswer: (reply: { readonly meta: Uint8Array; readonly values: Uint8Array }) => object,
  ): Promise<object> => {
    const reply = await replyTo(subject, name, { options: { given: options, known }, texts: { reason: options.reason }, counts: { version: options.version } }, encode);

    if (!reply.answered) {
      return failedCommand(refusalFromWireMeta(reply.meta), subject, ledger);
    }

    return onAnswer(reply);
  };

  /** The `NOT_READ` outcome of a read with an option that it does not take, or `undefined`. */
  const unknownRead = (options: object | undefined, known: Readonly<Record<string, true>>, name: CallName, subject: string): object | undefined => {
    const unknown = unknownOption(options, known);

    return unknown === undefined ? undefined : notReadOfRefusal(refusedReply(name, unknown).meta, subject, ledger);
  };

  const app: PerennialApp = {
    schedules,
    queues,
    tasks,
    limits,
    feed,
    ops,

    async send<I, O, E>(
      task: TaskDefinition<I, O, E>,
      input: NoInfer<I>,
      sendOptions?: SendOptions,
    ) {
      // SAFETY: the result is the exact `SendOutcome` of the call; the engine builds it from the reply.
      return (await writeTask(task, input, sendOptions, undefined)) as SendOutcome<TaskRunRef<I, O, E>>;
    },

    async sendKeyed<I, O, E>(
      task: TaskDefinition<I, O, E>,
      input: NoInfer<I>,
      sendOptions: KeyedSendOptions,
    ) {
      // SAFETY: the result is the exact `KeyedSendOutcome` of the call; the engine builds it from the reply.
      return (await writeTask(task, input, sendOptions, sendOptions.key)) as KeyedSendOutcome<TaskRunRef<I, O, E>>;
    },

    async start<I, O, E>(
      workflow: WorkflowDefinition<I, O, E>,
      input: NoInfer<I>,
      startOptions?: StartOptions,
    ) {
      // SAFETY: the result is the exact `StartOutcome` of the call; the engine builds it from the reply.
      return (await writeWorkflow(workflow, input, startOptions, undefined)) as never;
    },

    async startKeyed<I, O, E>(
      workflow: WorkflowDefinition<I, O, E>,
      input: NoInfer<I>,
      startOptions: KeyedStartOptions,
    ) {
      // SAFETY: the result is the exact `KeyedStartOutcome` of the call; the engine builds it from the reply.
      return (await writeWorkflow(workflow, input, startOptions, startOptions.key)) as never;
    },

    async sendBatch<I, O, E>(task: TaskDefinition<I, O, E>, items: readonly SendItem<NoInfer<I>>[]) {
      // SAFETY: the result is the exact `BatchSendOutcome` of the call.
      return (await writeTaskBatch(task, items, false)) as BatchSendOutcome<TaskRunRef<I, O, E>>;
    },

    async sendBatchKeyed<I, O, E>(task: TaskDefinition<I, O, E>, items: readonly KeyedSendItem<NoInfer<I>>[]) {
      // SAFETY: the result is the exact `KeyedBatchSendOutcome` of the call.
      return (await writeTaskBatch(task, items, true)) as KeyedBatchSendOutcome<TaskRunRef<I, O, E>>;
    },

    async startBatch<I, O, E>(workflow: WorkflowDefinition<I, O, E>, items: readonly StartItem<NoInfer<I>>[]) {
      // SAFETY: the result is the exact `BatchStartOutcome` of the call.
      return (await writeWorkflowBatch(workflow, items, false)) as never;
    },

    async startBatchKeyed<I, O, E>(
      workflow: WorkflowDefinition<I, O, E>,
      items: readonly KeyedStartItem<NoInfer<I>>[],
    ) {
      // SAFETY: the result is the exact `KeyedBatchStartOutcome` of the call.
      return (await writeWorkflowBatch(workflow, items, true)) as never;
    },

    // SAFETY: `signal` and `signalOrStart` have one overload per workflow form and reply type; one body serves all.
    signal: (async (
      run: AnyWorkflowRunRef,
      signalDef: SignalDefinition<string, unknown, unknown>,
      payload: unknown,
      sigOptions?: { readonly matchKey?: string | undefined; readonly dedupKey?: string | undefined },
    ): Promise<object> => writeSignal(run, signalDef, payload, sigOptions)) as unknown as Perennial["signal"],

    // SAFETY: the implementation covers the overloads of `signalOrStart` in the public type.
    signalOrStart: (async (
      workflow: WorkflowDefinition<unknown, unknown, unknown>,
      input: unknown,
      signalDef: SignalDefinition<string, unknown, unknown>,
      payload: unknown,
      sosOptions: SignalOrStartOptions,
    ): Promise<object> => writeSignalOrStart(workflow, input, signalDef, payload, sosOptions)) as unknown as Perennial["signalOrStart"],

    async rerun<I, O, E>(
      source: TaskRunRef<I, O, E> | DurableRunRefOf<I, O, E> | GraphRunRefOf<I, O>,
      rerunOptions: { readonly reason: string },
    ) {
      // SAFETY: the result is the exact `RerunOutcome` of the call.
      return (await writeRerun<I, O, E>(source, rerunOptions)) as never;
    },

    async rerunKeyed<I, O, E>(
      source: TaskRunRef<I, O, E> | DurableRunRefOf<I, O, E> | GraphRunRefOf<I, O>,
      rerunOptions: { readonly reason: string; readonly key: Once },
    ) {
      // SAFETY: the result is the exact `KeyedRerunOutcome` of the call.
      return (await writeRerun<I, O, E>(source, rerunOptions)) as never;
    },

    async repeat<O>(maybe: Repeatable<O>): Promise<O> {
      const subject = "app.repeat";
      // SAFETY: a lost call with no plan came from `parseLostCall`, `parseLostSend` or `parseLostStart`: a `MAYBE_` outcome.
      const plan = repeatPlanOf(maybe) ?? parsedRepeatPlan(maybe as ParsedLostWrite<O>, ledger);
      const text = maybe.toText();
      const call = encodeRepeat({ lost: UTF8_ENCODER.encode(text) });
      const reply = await unwrapAsync(subject, () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the plan builds the failed outcome of the verb, which is a member of `O`.
        return plan.failed(refusalFromWireMeta(reply.meta), text) as O;
      }

      const ans = decodeRepeatAnswer(reply.meta, reply.values);

      // SAFETY: the plan builds the happened outcome of the verb, which is a member of `O`.
      return plan.decode(ans.repaired) as O;
    },

    async runForKey<I, O, E>(
      definition: TaskDefinition<I, O, E> | WorkflowDefinition<I, O, E>,
      key: string,
    ): Promise<never> {
      const isTask = definition.kind === "TASK";
      const notUtf8 = firstTextNotUtf8({ key });

      if (notUtf8 !== undefined) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the overload.
        return notReadOfTextNotUtf8(notUtf8, "RUN_FOR_KEY", "app.runForKey", ledger) as never;
      }

      const call = isTask
        ? encodeTaskRunForKey({ task: definition.name, key })
        : encodeWorkflowRunForKey({ workflow: definition.name, key });

      const reply = await unwrapAsync("app.runForKey", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the overload.
        return notReadOfRefusal(reply.meta, "app.runForKey", ledger) as never;
      }

      const found =
        definition.kind === "TASK"
          ? taskRunOfKey(definition, decodeTaskRunForKeyAnswer(reply.meta, reply.values))
          : workflowRunOfKey(definition, decodeWorkflowRunForKeyAnswer(reply.meta, reply.values));

      if (found === undefined) {
        // SAFETY: the answer is `NO_RUN_FOR_KEY` of the overload.
        return makeOutcome("NO_RUN_FOR_KEY", {}, ledger, "app.runForKey") as never;
      }

      const { run, end } = found;

      const keyed: KeyedRun<unknown> =
        end !== null ? { kind: "ENDED", run, end, text: `ENDED ${end}` } : { kind: "OPEN", run, text: "OPEN" };

      // SAFETY: the answer is `FOUND` of the overload.
      return makeOutcome("FOUND", { value: keyed }, undefined, "app.runForKey") as never;
    },

    // SAFETY: `createInTransaction` builds the overloaded `inTransaction` of the public type.
    inTransaction: createInTransaction(client, definitions, { valueCodec: options.valueCodec }) as never,

    async heldAnswer(callRef: HeldCall): Promise<never> {
      const subject = "app.heldAnswer";
      // SAFETY: every held call (made by this client or parsed from a text) is a `HeldCallInternal`.
      const call = callRef as unknown as HeldCallInternal;
      const wireCall = encodeCallAnswer({ call: callRef.toText() });
      const reply = await unwrapAsync(subject, () => client.runWire(wireCall.meta, wireCall.values));

      if (!reply.answered) {
        const wire = refusalFromWireMeta(reply.meta);

        if (wire.kind === "TRANSIENT_ERROR" || wire.kind === "DEPLOY_ERROR" || wire.kind === "INVALID_CALL") {
          // SAFETY: a refusal of the call itself (transient, deployment, an invalid text) is the reason of the read.
          return makeOutcome("NOT_READ", { reason: wire }, ledger, subject) as never;
        }

        // SAFETY: any other refusal is the refusal that the apply stored; the outcome of the verb reads it.
        return heldRefusalOutcome(call, wire, refsOfHeldCall(call), ledger, subject) as never;
      }

      const ans = decodeCallAnswerAnswer(reply.meta, reply.values);

      // SAFETY: the three pending answers belong to every verb's answer type; the overloads of `heldAnswer` give each
      // verb its own, so the implementation returns them through `never`.
      const pending = (kind: "CALL_NOT_COMMITTED_YET" | "CALL_NOT_YET_APPLIED" | "CALL_NOT_COMMITTED"): never =>
        makeOutcome(kind, {}, ledger, subject) as never;

      switch (ans.kind) {
        case "not_committed_yet":
          return pending("CALL_NOT_COMMITTED_YET");
        case "not_yet_applied":
          return pending("CALL_NOT_YET_APPLIED");
        case "not_committed":
          return pending("CALL_NOT_COMMITTED");
        case "applied":
          // SAFETY: the held outcome is decoded with the refs of the held call, so its type is the answer of its verb.
          return decodeAppliedHeldOutcome(call.kind, ans.outcome, refsOfHeldCall(call)) as never;
      }
    },

    async wait<I, O, E>(
      run: TaskRunRef<I, O, E> | DurableRunRef<I, O, E> | GraphRunRef<I, O>,
      waitOptions: { readonly maxWait: Duration },
    ): Promise<never> {
      const unknown = unknownRead(waitOptions, WAIT_KEYS, "WAIT", "app.wait");

      if (unknown !== undefined) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return unknown as never;
      }

      // `maxWait` of zero reads the current answer once (the core gives that answer; the client sends it as it is).
      const maxWaitUs = waitBoundMicros(waitOptions.maxWait);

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
        form: run.form,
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
      const unknown = unknownRead(changeOptions, WAIT_CHANGE_KEYS, "WAIT_CHANGE", "app.waitChange");

      if (unknown !== undefined) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return unknown as never;
      }

      const meta = getWorkflowRefMeta(run);
      const maxWaitUs = waitBoundMicros(changeOptions.maxWait);

      const call =
        changeOptions.after === undefined
          ? encodeWaitChange({ run: workflowRunIdToUuid(run.id), expected: meta.expected, form: run.form, maxWait: maxWaitUs })
          : encodeWaitChangeAfter({
              run: workflowRunIdToUuid(run.id),
              expected: meta.expected,
              form: run.form,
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
      const unknown = unknownRead(pubOptions, WAIT_PUBLISHED_KEYS, "WAIT_PUBLISHED", "app.waitPublished");

      if (unknown !== undefined) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return unknown as never;
      }

      // SAFETY: the value was declared by this package with its schema.
      const pubInternal = published as unknown as PublishedValueInternal<V>;
      const maxWaitUs = waitBoundMicros(pubOptions.maxWait);

      const after = pubOptions.after;

      const seen = (value: Uint8Array, token: string, skipped: number): never => {
        const decoded = decodeSchemaBytes(pubInternal._schema, value);

        if (!decoded.ok) {
          // SAFETY: the answer is the `NOT_READ` outcome of the overload.
          return notReadUnreadable("WAIT_PUBLISHED", decoded.error, ledger) as never;
        }

        // SAFETY: the answer is `SEEN` of the overload.
        return makeOutcome(
          "SEEN",
          { value: decoded.value, token: makeChangeToken(token), skipped },
          undefined,
          "app.waitPublished",
        ) as never;
      };

      // SAFETY: the answer is `NO_MORE_VALUES` of the overload.
      const noMoreValues = (end: RunEndKind): never =>
        makeOutcome("NO_MORE_VALUES", { end }, undefined, "app.waitPublished") as never;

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

        switch (ans.kind) {
          case "published":
            return seen(ans.value, ans.token, ans.skipped);
          case "no_more_values":
            return noMoreValues(ans.end);
          case "timed_out":
            return noNewValue(ans.lastState);
        }
      }

      const meta = getWorkflowRefMeta(run);
      const base = { run: workflowRunIdToUuid(run.id), expected: meta.expected, form: run.form, value: published.name, maxWait: maxWaitUs };
      const call = after === undefined ? encodeWaitWorkflowPublished(base) : encodeWaitWorkflowPublishedAfter({ ...base, after: after.toText() });
      const reply = await unwrapAsync("app.waitPublished", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        return refused(reply.meta);
      }

      const ans =
        after === undefined
          ? decodeWaitWorkflowPublishedAnswer(reply.meta, reply.values)
          : decodeWaitWorkflowPublishedAfterAnswer(reply.meta, reply.values);

      switch (ans.kind) {
        case "published":
          return seen(ans.value, ans.token, ans.skipped);
        case "no_more_values":
          return noMoreValues(ans.end);
        case "timed_out":
          return noNewValue(ans.state);
      }
    },

    async waitReply<R>(sent: SignalAwaitingReply<R>, replyOptions: { readonly maxWait: Duration }): Promise<never> {
      const unknown = unknownRead(replyOptions, WAIT_REPLY_KEYS, "WAIT_REPLY", "app.waitReply");

      if (unknown !== undefined) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return unknown as never;
      }

      // SAFETY: the value was made by this package with its internal metadata.
      const internal = sent as unknown as SignalAwaitingReplyInternal<R>;

      const replyMaxWait = waitBoundMicros(replyOptions.maxWait);

      const call = encodeWaitReply({
        sent: {
          receiver: {
            workflowRunId: workflowRunIdToUuid(sent.runId),
            retentionClassId: internal._retentionClassId,
          },
          dedupDigest: internal._dedupDigest,
        },
        maxWait: replyMaxWait,
      });

      const reply = await unwrapAsync("app.waitReply", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return notReadOfRefusal(reply.meta, "app.waitReply", ledger) as never;
      }

      const ans = decodeWaitReplyAnswer(reply.meta, reply.values);

      if (ans.kind === "replied") {
        const decodedReply =
          internal._replySchema !== undefined
            ? decodeSchemaBytes(internal._replySchema, ans.value)
            : decodeEncodedValue(ans.value);

        if (!decodedReply.ok) {
          // SAFETY: the answer is the `NOT_READ` outcome of the call.
          return notReadUnreadable("WAIT_REPLY", decodedReply.error, ledger) as never;
        }

        const value = decodedReply.value;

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
      const unknown = unknownRead(outputOptions, WAIT_OUTPUT_KEYS, "WAIT_OUTPUT", "app.waitOutput");

      if (unknown !== undefined) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return unknown as never;
      }

      const meta = getTaskRefMeta(run);

      const outputMaxWait = waitBoundMicros(outputOptions.maxWait);

      const call = encodeWaitOutput({
        run: taskRunIdToUuid(run.id),
        expected: meta.expected,
        after:
          outputOptions.after !== undefined
            ? { attempt: outputOptions.after.attempt, number: outputOptions.after.number }
            : null,
        maxWait: outputMaxWait,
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

      if (ans.kind === "cut") {
        // SAFETY: the answer is `OUTPUT_CUT` of the call.
        return makeOutcome("OUTPUT_CUT", { position: { attempt: ans.attempt, number: ans.seq } }, undefined, "app.waitOutput") as never;
      }

      const chunks: OutputChunk[] = [];

      for (const item of ans.chunks) {
        if (item.data.kind === "erased") {
          // SAFETY: the answer is the `NOT_READ` outcome of the call.
          return notReadErased("WAIT_OUTPUT", ledger) as never;
        }

        if (item.data.kind === "decoded") {
          // A copy: the bytes of a reply are a view into the buffer of the whole reply, and user code holds no view of it.
          chunks.push({ number: item.seq, data: item.data.bytes.slice() });
        }
      }

      // SAFETY: the answer is `OUTPUT_READ` of the call.
      return makeOutcome(
        "OUTPUT_READ",
        { attempt: ans.attempt, chunks },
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
      form: run.form,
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
      const call = encodeReadWorkflowDefinition({ run: workflowRunIdToUuid(id) });
      const reply = await unwrapAsync("app.workflowRun", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return notReadOfRefusal(reply.meta, "app.workflowRun", ledger) as never;
      }

      const found = decodeReadWorkflowDefinitionAnswer(reply.meta, reply.values);

      const ref = makeWorkflowRunRef<EncodedValue, EncodedValue, EncodedError>(
        id,
        { name: found.workflowName, version: found.version },
        true,
        found.form,
      );

      // SAFETY: the answer is `FOUND` of the call.
      return makeOutcome("FOUND", { value: ref }, undefined, "app.workflowRun") as never;
    },

    async input(run: AnyRunRef): Promise<never> {
      if (isTaskRunRefValue(run)) {
        const meta = getTaskRefMeta(run);
        const call = encodeReadTaskInput({ run: taskRunIdToUuid(run.id), expected: meta.expected });
        const reply = await unwrapAsync("app.input", () => client.runWire(call.meta, call.values));

        if (!reply.answered) {
          // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
          return notReadOfRefusal(reply.meta, "app.input", ledger) as never;
        }

        const raw = decodeReadTaskInputAnswer(reply.meta, reply.values);

        const decodedInput =
          meta.isUntyped || meta.inputSchema === undefined
            ? decodeEncodedValue(raw)
            : decodeSchemaBytes(meta.inputSchema, raw);

        if (!decodedInput.ok) {
          // SAFETY: the answer is the `NOT_READ` outcome of the call.
          return notReadUnreadable("INPUT", decodedInput.error, ledger) as never;
        }

        const value = decodedInput.value;

        // SAFETY: the answer is `FOUND` of the call.
        return makeOutcome("FOUND", { value }, undefined, "app.input") as never;
      }

      const meta = getWorkflowRefMeta(run);
      const call = encodeReadWorkflowInput({ run: workflowRunIdToUuid(run.id), expected: meta.expected, form: run.form });
      const reply = await unwrapAsync("app.input", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return notReadOfRefusal(reply.meta, "app.input", ledger) as never;
      }

      const raw = decodeReadWorkflowInputAnswer(reply.meta, reply.values);

      const decodedInput =
        meta.isUntyped || meta.inputSchema === undefined
          ? decodeEncodedValue(raw)
          : decodeSchemaBytes(meta.inputSchema, raw);

      if (!decodedInput.ok) {
        // SAFETY: the answer is the `NOT_READ` outcome of the call.
        return notReadUnreadable("INPUT", decodedInput.error, ledger) as never;
      }

      const value = decodedInput.value;

      // SAFETY: the answer is `FOUND` of the call.
      return makeOutcome("FOUND", { value }, undefined, "app.input") as never;
    },

    async published<V>(run: AnyRunRef, published: PublishedValue<V>): Promise<never> {
      // SAFETY: the value was declared by this package with its schema.
      const pubInternal = published as unknown as PublishedValueInternal<V>;

      // SAFETY: each branch makes `NOT_PUBLISHED_YET` or `PUBLISHED`, outcomes that `published` gives.
      const finish = (ans: ReadTaskPublishedAns | ReadWorkflowPublishedAns): never => {
        if (ans.kind === "not_published_yet") {
          // SAFETY: the answer is `NOT_PUBLISHED_YET` of the call.
          return makeOutcome("NOT_PUBLISHED_YET", {}, undefined, "app.published") as never;
        }

        const decoded = decodeSchemaBytes(pubInternal._schema, ans.value);

        if (!decoded.ok) {
          // SAFETY: the answer is the `NOT_READ` outcome of the call.
          return notReadUnreadable("PUBLISHED", decoded.error, ledger) as never;
        }

        // SAFETY: the answer is `PUBLISHED` of the call.
        return makeOutcome("PUBLISHED", { value: decoded.value }, undefined, "app.published") as never;
      };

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
      const call = encodeReadWorkflowPublished({ run: workflowRunIdToUuid(run.id), expected: meta.expected, form: run.form, value: published.name });
      const reply = await unwrapAsync("app.published", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return notReadOfRefusal(reply.meta, "app.published", ledger) as never;
      }

      return finish(decodeReadWorkflowPublishedAnswer(reply.meta, reply.values));
    },

    async attempts(run: AnyTaskRunRef): Promise<Found<readonly AttemptFacts[]> | NotRead<AttemptsReadReason>> {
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

      const list: AttemptFacts[] = [];

      for (const item of ans.attempts) {
        const facts = decodeAttemptFacts(item);

        if (!facts.ok) {
          return makeOutcome("NOT_READ", { reason: makeRunValueUnreadable("ATTEMPTS", facts.error.message) }, ledger, "app.attempts");
        }

        list.push(facts.value);
      }

      // SAFETY: the answer is `FOUND` of the call.
      return makeOutcome("FOUND", { value: list }, undefined, "app.attempts") as never;
    },

    async steps(run: AnyWorkflowRunRef, pageOptions: PageOptions): Promise<never> {
      const unknown = unknownRead(pageOptions, PAGE_KEYS, "STEPS", "app.steps");

      if (unknown !== undefined) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return unknown as never;
      }

      const meta = getWorkflowRefMeta(run);

      const encode = () => encodeReadSteps({
        run: workflowRunIdToUuid(run.id),
        expected: meta.expected,
        form: run.form,
        page: {
          size: pageOptions.pageSize,
          after: pageOptions.after?.toText() ?? null,
        },
      });

      const reply = await replyTo("app.steps", "STEPS", { counts: { pageSize: pageOptions.pageSize } }, encode);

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
        | WorkflowDefinition<I, O, E>
        | SignalDefinition<string, O, never>,
    ): Promise<never> {
      const meta = getWorkflowRefMeta(run);
      const read = stepReadOf(definition);

      const encode = () => encodeReadStep({
        run: workflowRunIdToUuid(run.id),
        expected: meta.expected,
        form: run.form,
        step: typeof stepId === "string" ? { kind: "node", node: stepId } : { kind: "number", number: stepId },
        definition: read.definition,
      });

      const reply = await replyTo("app.step", "STEP", { texts: { step: typeof stepId === "string" ? stepId : undefined } }, encode);

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the overload.
        return notReadOfRefusal(reply.meta, "app.step", ledger) as never;
      }

      const ans = decodeReadStepAnswer(reply.meta, reply.values);
      const facts = decodeStepFacts(ans);

      const decoded = decodeStepOutcome(
        ans.outcome,
        ans.endedAt === null ? null : microsToInstant(ans.endedAt),
        ans.stepSeq,
        read.output,
        read.errors,
        "STEP",
      );

      if (decoded.erased) {
        // SAFETY: the answer is the `NOT_READ` outcome of the overload.
        return notReadErased("STEP", ledger) as never;
      }

      if (decoded.unreadable) {
        // SAFETY: the answer is the `NOT_READ` outcome of the overload.
        return notReadUnreadable("STEP", decoded.failure, ledger) as never;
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
      const unknown = unknownRead(hookOptions, END_HOOKS_KEYS, "END_HOOKS", "app.endHooks");

      if (unknown !== undefined) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return unknown as never;
      }

      const meta = getWorkflowRefMeta(run);

      const target =
        hookOptions?.step !== undefined
          ? ({ kind: "number", number: hookOptions.step } as const)
          : hookOptions?.node !== undefined
            ? ({ kind: "node", node: hookOptions.node } as const)
            : undefined;

      const encode = () =>
        target === undefined
          ? encodeReadRunEndHooks({ run: workflowRunIdToUuid(run.id), expected: meta.expected, form: run.form })
          : encodeReadStepEndHooks({ run: workflowRunIdToUuid(run.id), expected: meta.expected, form: run.form, step: target });

      const reply = await replyTo("app.endHooks", "END_HOOKS", { texts: { step: hookOptions?.node } }, encode);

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
      const unknown = unknownRead(pageOptions, PAGE_KEYS, "HISTORY", "app.history");

      if (unknown !== undefined) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return unknown as never;
      }

      const meta = getWorkflowRefMeta(run);

      const encode = () => encodeReadHistory({
        run: workflowRunIdToUuid(run.id),
        expected: meta.expected,
        form: run.form,
        page: {
          size: pageOptions.pageSize,
          after: pageOptions.after?.toText() ?? null,
        },
      });

      const reply = await replyTo("app.history", "HISTORY", { counts: { pageSize: pageOptions.pageSize } }, encode);

      if (!reply.answered) {
        // SAFETY: the refusal gives the `NOT_READ` outcome of the call.
        return notReadOfRefusal(reply.meta, "app.history", ledger) as never;
      }

      const ans = decodeReadHistoryAnswer(reply.meta, reply.values);

      const items: { readonly at: Instant; readonly event: WorkflowRunEvent }[] = ans.items.map((it) => ({
        at: microsToInstant(it.at),
        event: decodeWorkflowRunEventRaw(it.notice),
      }));

      const page: Page<{ readonly at: Instant; readonly event: WorkflowRunEvent }> = {
        items,
        ...(ans.next !== null ? { nextPage: makePageCursor(ans.next) } : {}),
      };

      // SAFETY: the answer is `FOUND` of the call.
      return makeOutcome("FOUND", { value: page }, undefined, "app.history") as never;
    },

    async cancel(
      run: AnyTaskRunRef | AnyWorkflowRunRef,
      cancelOptions:
        | { readonly reason: string; readonly scope: CancelScope }
        | { readonly reason: string; readonly runningSteps: RunningSteps },
    ) {
      const subject = "app.cancel";

      if (isTaskRunRefValue(run)) {
        const encodeTaskCancel = () => encodeCancelTaskRun({
          run: taskRunIdToUuid(run.id),
          expected: getTaskRefMeta(run).expected,
          scope: requiredCancelOption(
            "scope" in cancelOptions ? cancelOptions.scope : undefined,
            "the cancel of a task run must name its scope",
          ),
          reason: cancelOptions.reason,
        });

        // SAFETY: the result is the exact outcome of a command.
        return (await runCommand(subject, "CANCEL_RUN", cancelOptions, CANCEL_TASK_KEYS, encodeTaskCancel, (reply) =>
          appliedOutcome(decodeCancelTaskRunAnswer(reply.meta, reply.values), subject),
        )) as never;
      }

      const encode = () => encodeCancelWorkflowRun({
        run: workflowRunIdToUuid(run.id),
        expected: getWorkflowRefMeta(run).expected,
        form: run.form,
        runningSteps: requiredCancelOption(
          "runningSteps" in cancelOptions ? cancelOptions.runningSteps : undefined,
          "the cancel of a workflow run must name its runningSteps",
        ),
        reason: cancelOptions.reason,
      });

      // SAFETY: the result is the exact outcome of a command.
      return (await runCommand(subject, "CANCEL_RUN", cancelOptions, CANCEL_WORKFLOW_KEYS, encode, (reply) =>
        appliedOutcome(decodeCancelWorkflowRunAnswer(reply.meta, reply.values), subject),
      )) as never;
    },

    async pause(run: AnyWorkflowRunRef, pauseOptions: CommandOptions) {
      const subject = "app.pause";

      const encode = () => encodePauseWorkflowRun({
        run: workflowRunIdToUuid(run.id),
        expected: getWorkflowRefMeta(run).expected,
        form: run.form,
        reason: pauseOptions.reason,
      });

      // SAFETY: the result is the exact outcome of a command.
      return (await runCommand(subject, "PAUSE_WORKFLOW_RUN", pauseOptions, COMMAND_KEYS, encode, (reply) =>
        appliedOutcome(decodePauseWorkflowRunAnswer(reply.meta, reply.values), subject),
      )) as never;
    },

    async resume(run: AnyWorkflowRunRef, resumeOptions: CommandOptions) {
      const subject = "app.resume";

      const encode = () => encodeResumeWorkflowRun({
        run: workflowRunIdToUuid(run.id),
        expected: getWorkflowRefMeta(run).expected,
        form: run.form,
        reason: resumeOptions.reason,
      });

      // SAFETY: the result is the exact outcome of a command.
      return (await runCommand(subject, "RESUME_WORKFLOW_RUN", resumeOptions, COMMAND_KEYS, encode, (reply) =>
        appliedOutcome(decodeResumeWorkflowRunAnswer(reply.meta, reply.values), subject),
      )) as never;
    },

    async unblock(run: AnyWorkflowRunRef, unblockOptions: CommandOptions & { readonly quarantine: QuarantineId }) {
      const subject = "app.unblock";

      const encode = () => encodeUnblockWorkflowRun({
        run: workflowRunIdToUuid(run.id),
        expected: getWorkflowRefMeta(run).expected,
        form: run.form,
        quarantine: parseQuarantineEventSeq(unblockOptions.quarantine.toText()),
        reason: unblockOptions.reason,
      });

      // SAFETY: the result is the exact outcome of a command.
      return (await runCommand(subject, "UNBLOCK_WORKFLOW_RUN", unblockOptions, UNBLOCK_KEYS, encode, (reply) =>
        appliedOutcome(decodeUnblockWorkflowRunAnswer(reply.meta, reply.values), subject),
      )) as never;
    },

    async fail(run: AnyWorkflowRunRef, failOptions: CommandOptions & { readonly runningSteps: RunningSteps }) {
      const subject = "app.fail";

      const encode = () => encodeFailWorkflowRun({
        run: workflowRunIdToUuid(run.id),
        expected: getWorkflowRefMeta(run).expected,
        form: run.form,
        runningSteps: failOptions.runningSteps,
        reason: failOptions.reason,
      });

      // SAFETY: the result is the exact outcome of a command.
      return (await runCommand(subject, "FAIL_WORKFLOW_RUN", failOptions, FAIL_KEYS, encode, (reply) =>
        appliedOutcome(decodeFailWorkflowRunAnswer(reply.meta, reply.values), subject),
      )) as never;
    },

    async requestEnd(run: AnyDurableRunRef, endOptions: CommandOptions & { readonly window: Duration }) {
      const subject = "app.requestEnd";

      const window = wholeMicrosOrRefusal(endOptions.window, "window");

      if (window instanceof DurationNotWholeMicroseconds) {
        // SAFETY: the refusal gives the failed outcome of the command.
        return failedCommand(makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "REQUEST_WORKFLOW_END", window.message, window.field), subject, ledger) as never;
      }

      const encode = () => encodeRequestWorkflowEnd({
        run: workflowRunIdToUuid(run.id),
        expected: getWorkflowRefMeta(run).expected,
        form: run.form,
        window,
        reason: endOptions.reason,
      });

      // SAFETY: the result is the exact outcome of a command.
      return (await runCommand(subject, "REQUEST_WORKFLOW_END", endOptions, REQUEST_END_KEYS, encode, (reply) => {
        const ans = decodeRequestWorkflowEndAnswer(reply.meta, reply.values);

        return makeOutcome(
          ans.earlierRequestKept ? "EARLIER_END_REQUEST_KEPT" : "END_REQUEST_RECORDED",
          { windowEndsAt: microsToInstant(ans.windowEndsAt) },
          undefined,
          subject,
        );
      })) as never;
    },

    async moveToVersion(run: AnyDurableRunRef, moveOptions: CommandOptions & { readonly version: number }) {
      const subject = "app.moveToVersion";

      const encode = () => encodeMoveWorkflowToVersion({
        run: workflowRunIdToUuid(run.id),
        expected: getWorkflowRefMeta(run).expected,
        form: run.form,
        version: moveOptions.version,
        reason: moveOptions.reason,
      });

      // SAFETY: the result is the exact outcome of a command.
      return (await runCommand(subject, "MOVE_WORKFLOW_TO_VERSION", moveOptions, MOVE_VERSION_KEYS, encode, (reply) =>
        makeOutcome(
          "VERSION_MOVE_RECORDED",
          { version: decodeMoveWorkflowToVersionAnswer(reply.meta, reply.values).version },
          undefined,
          subject,
        ),
      )) as never;
    },

    serve() {
      return asTheOneServeOfThisProcess(async () => {
        const seatMarker = readSeatMarker();

        if (seatMarker !== undefined) {
          // A worker-thread seat of a shared child runs the program again: its `serve` is the seat protocol, never a
          // new worker.
          const { serveSeatWorker } = await import("./seat_worker.ts");

          return serveSeatWorker({ definitions, valueCodec: options.valueCodec });
        }

        // A marker that the launcher left in the arguments names a worker that is not the parent of this process: the
        // worker is gone. The child host ends such a process (`PARENT_GONE`); it never serves as a worker of its own.
        const childState = readChildProcessState() ?? childMarkerAtEnd(process.argv);

        if (childState !== undefined) {
          // A child of a worker runs the program of the worker again: its `serve` is the child host, never a new worker.
          const { serveChildProcess } = await import("./child_host.ts");
          const command = currentProcessCommand();
          const script = command.argv[1];

          if (script === undefined) {
            throw new PerennialDefect("app.serve", "the program has no script argument to load in a seat worker");
          }

          const code = await serveChildProcess({
            ...childState,
            client,
            definitions,
            valueCodec: options.valueCodec,
            childProcessStart: options.childProcessStart,
            logs: options.logs,
            noticeHandlers,
            seatTarget: { kind: "PROGRAM_SCRIPT", scriptPath: path.resolve(command.workingDirectory, script) },
          });

          process.exit(code);
        }

        const entry = workerEntryOf(currentProcessCommand());

        if (entry.kind === "NOT_RERUNNABLE") {
          const refusal = makeInvalidCall("WORKER_ENTRY_NOT_RERUNNABLE", "SERVE", `${entry.cause}: ${entry.detail}`, "process.argv");

          // SAFETY: the code is one of the invalid-call reasons of `serve`.
          return makeErr(refusal as ServeFaults, ledger, "app.serve");
        }

        applyLogFormat(options.logs ?? "TEXT");

        const addon = getAddon();
        // The worker writes INFO, as its children do, unless the program set the thresholds (`configureLogging`).
        unwrapSync("setDefaultLogLevel", () => addon.setDefaultLogLevel("INFO"));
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
              throw new PerennialDefect("app.serve", "serve returned failure without refusalMeta");
            }

            // SAFETY: the refusal of `serve` is one of its transient, deploy or invalid-call reasons.
            return makeErr(refusalFromWireMeta(outcome.refusalMeta) as ServeFaults, ledger, "app.serve");
          }

          const cause = workerStopCauseOf(outcome.cause);

          if (outcome.stoppedAtUs === undefined || outcome.stoppedAtUs === null) {
            throw new PerennialDefect("app.serve", "core fact missing: a stopped worker names no stop time");
          }

          const stoppedAt = microsToInstant(Number(outcome.stoppedAtUs));

          return ok({ cause, stoppedAt });
        } finally {
          process.off("SIGINT", onStop);
          process.off("SIGTERM", onStop);
        }
      });
    },

    withGiveUpAfter(giveUpAfter: Duration): PerennialApp {
      const micros = giveUpMicros(giveUpAfter);
      const bounded = unwrapSync("app.withGiveUpAfter", () => client.withGiveUpAfter(micros));

      return createPerennialApp(bounded, definitions, { ...options, noticeHandlers });
    },

    close(): Promise<CloseOutcome> {
      return unwrapAsync("app.close", () => client.close());
    },

    async [Symbol.asyncDispose]() {
      await unwrapAsync("app.close", () => client.close());
    },
  };

  // Expose internal metadata non-enumerably for CLI / child host inspection if needed.
  Object.defineProperty(app, "_noticeHandlers", { value: noticeHandlers, enumerable: false });
  Object.defineProperty(app, "_definitions", { value: definitions, enumerable: false });
  Object.defineProperty(app, "_client", { value: client, enumerable: false });
  Object.defineProperty(app, "_valueCodec", { value: options.valueCodec, enumerable: false });
  Object.defineProperty(app, "_childProcessStart", { value: options.childProcessStart, enumerable: false });
  Object.defineProperty(app, "_logs", { value: options.logs, enumerable: false });
  Object.defineProperty(app, "_shutdownWaitLimit", { value: options.shutdownWaitLimit, enumerable: false });

  return app;
}

// =============================================================================
// Perennial namespace
// =============================================================================

/**
 * The problems that keep `create` from the core, as a non-empty list, or `undefined` when it has none: the texts of the
 * definitions that the core cannot read, and the values of the configuration that the bridge cannot read. A refused
 * configuration stands beside the problems that the core finds in the definitions, so one answer holds both. Pure.
 */
function problemsBeforeCreate(
  definitions: Definitions,
  config: { readonly telemetry?: Telemetry | undefined; readonly appDatabases?: readonly AppDatabase[] | undefined },
): readonly [ConfigProblem, ...ConfigProblem[]] | undefined {
  const unreadableDefinitions = problemsBeforeCore(definitions);

  const ofConfig = [
    ...unknownConfigKeys(config),
    ...metricsEndpointProblems(config.telemetry?.metrics),
    // The value codec is an object of the program and stays in this process: only the rest goes to the bridge.
    ...configProblemsBeforeCore({ ...config, valueCodec: undefined }),
    ...(bridgeConfigProblems(config) ?? []),
  ];

  if (ofConfig.length === 0) {
    return unreadableDefinitions;
  }

  const checked = unreadableDefinitions === undefined ? check(definitions) : undefined;
  const ofDefinitions = checked?.kind === "ERR" ? checked.error.problems : (unreadableDefinitions ?? []);
  const [first, ...rest] = [...ofDefinitions, ...ofConfig];

  return first === undefined ? undefined : [first, ...rest];
}

export const Perennial: PerennialApi = Object.freeze({
  create(
    definitions: Definitions,
    config: {
      readonly database: Database;
      readonly giveUpAfter?: Duration | undefined;
      readonly worker?: Worker | undefined;
      readonly scheduler?: Scheduler | undefined;
      readonly appDatabases?: readonly AppDatabase[] | undefined;
      readonly telemetry?: Telemetry | undefined;
      readonly valueCodec?: ValueCodec | undefined;
      readonly refuseSendsAndStarts?: boolean | undefined;
    },
  ): Ok<PerennialApp> | Err<InvalidConfig> {
    const refused = problemsBeforeCreate(definitions, config);

    if (refused !== undefined) {
      return makeErr(invalidConfig(refused, "CREATE"), undefined, "Perennial.create");
    }

    const serialized = serializeDefinitions(definitions, {
      bodies: config.worker === undefined ? "NOT_RUN_BY_THIS_PROCESS" : "RUN_BY_THIS_PROCESS",
      valueCodec: config.valueCodec,
      parseProgram: parseWithAcorn,
      readSource: readSourceFile,
    });

    let codeManifestJson = serialized.codeManifestJson;

    if (config.worker?.childProcessStart !== undefined) {
      codeManifestJson = withChildStartHook(codeManifestJson);
    }

    const giveUpAfterMicros = config.giveUpAfter === undefined ? null : durationToMicros(config.giveUpAfter, "giveUpAfter");
    const configJson = serializeAppConfigForBridge(config, giveUpAfterMicros);

    // The worker process runs no body and has no host loop: the marks are off.
    const callbacks = createHostCallbacks(
      definitions,
      LOOP_MARKS_OFF,
      config.valueCodec,
      config.worker?.childProcessStart?.run,
    );

    const outcome = unwrapSync("createCoreClient", () =>
      getAddon().createCoreClient(configJson, serialized.bundleJson, codeManifestJson, callbacks),
    );

    if (!outcome.ok || outcome.client === null || outcome.client === undefined) {
      return makeErr(invalidConfig(problemsOfRefusedCheck(outcome.problems, "Perennial.create"), "CREATE"), undefined, "Perennial.create");
    }

    return makeOk(
      createPerennialApp(outcome.client, definitions, {
        valueCodec: config.valueCodec,
        childProcessStart: config.worker?.childProcessStart?.run,
        logs: config.telemetry?.logs,
        shutdownWaitLimit: config.worker?.shutdownWaitLimit,
      }),
    );
  },
});

export type Perennial = PerennialApp;
