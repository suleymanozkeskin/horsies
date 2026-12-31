// Section 9: Definitions (`Cap`, `Queue`, `Retention`, `Execution`,
// `WorkflowExecution`, `defineError`, `Retry`, `FirstAttempt`, `EveryAttempt`, `Once`,
// `definePublishedValue`, `RunLimit`, `defineSignal`, `EndRequest`, `Patch`,
// `EndHook`, `defineTask`, `defineDatabaseStepTask`, `defineDurableFunction`,
// `defineGraph`, `implement`, `SchedulePattern`, `Schedule`, `Definitions`).

import { QUEUE_DEFAULT_PRIORITY, WORKFLOW_MAX_STEPS_PER_SEGMENT } from "../_catalog/defaults.ts";
import { DEFAULT_RETENTION_DAYS } from "./generated_defaults.ts";
import { getAddon, LARGEST_BRIDGE_COUNT, unwrapSync } from "./bridge.ts";
import type { NativeFireTimesOutcome } from "./bridge.ts";
import { callerSite, type SourceSite } from "./caller_site.ts";
import { makeOutcome } from "../api/outcomes.ts";
import { makeTaskRunRef, makeWorkflowRunRef } from "./ids.ts";
import { err, PerennialDefect, lostCallText, makeInvalidCall, ok, parseLostCallTextForm, PROCESS_LOSS_CODES } from "./results.ts";
import type { ExpectedLostCall, LostRunsFacts } from "./results.ts";
import { ARRIVAL_KEYS, CLUSTER_KEYS, DAILY_KEYS, DATABASE_STEP_TASK_KEYS, DEFINITIONS_KEYS, DURABLE_FUNCTION_KEYS, END_HOOK_KEYS, GRAPH_BODY_KEYS, GRAPH_KEYS, HOURLY_KEYS, MONTHLY_KEYS, ONCE_KEYS, PER_KEY_KEYS, PUBLISHED_VALUE_KEYS, QUEUE_KEYS, RETRY_EXPONENTIAL_KEYS, RETRY_FIXED_KEYS, RUN_LIMIT_KEYS, SCHEDULE_KEYS, SCHEDULE_SET_KEYS, SIGNAL_DECLARATION_KEYS, TASK_KEYS, WEEKLY_KEYS } from "./definition_keys.ts";
import { FIRE_TIMES_KEYS, requireKnownOptions, unknownOption } from "./option_keys.ts";
import { durationToMicros, MICROS_PER_SECOND } from "./units.ts";
import { brand } from "./types.ts";
import type {
  AnyErrorDefinition,
  AnyPublishedValue,
  AnyTaskDefinition,
  AnyWorkflowDefinition,
  ScheduleDeclaration,
  AnySignal,
  EncodedError,
  EncodedValue,
  BuiltInCode,
  RetryableBuiltInCode,
  Cap as CapType,
  IdleClose as IdleCloseType,
  IdleCloseApi,
  OutputLimit as OutputLimitType,
  StoredValueLimit as StoredValueLimitType,
  RunDeadline as RunDeadlineType,
  RunDeadlineApi,
  CapApi,
  OutputLimitApi,
  StoredValueLimitApi,
  PlaceReuseDelay as PlaceReuseDelayType,
  PlaceReuseDelayApi,
  defineDatabaseStepTaskApi,
  defineDurableFunctionApi,
  defineGraphApi,
  defineTaskApi,
  implementApi,
  DatabaseStepTaskDefinition,
  EveryAttempt as EveryAttemptType,
  FirstAttempt as FirstAttemptType,
  Cluster,
  Definitions as DefinitionsType,
  DurableFunctionDefinition,
  Duration,
  EndHook as EndHookType,
  EndHookApi,
  EndRequestApi,
  ErrorDefinition,
  ErrorOf,
  ExecutionKind,
  GraphBody,
  GraphDefinition,
  InvalidCall,
  InvalidCallCode,
  KeyedRunLimit,
  DurableRunRef,
  Err,
  FireTimesInvalid,
  GraphRunRef,
  LostCall,
  LostReply,
  Ok,
  ParseLostInvalid,
  OnStopRequest,
  Once as OnceType,
  OnceApi,
  Patch as PatchType,
  PublishedValue,
  Queue as QueueType,
  Retention as RetentionType,
  RetentionApi,
  Retry as RetryType,
  RetryApi,
  RunEndHookInput,
  RunLimit as RunLimitType,
  Schedule as ScheduleType,
  ScheduleSet as ScheduleSetType,
  SchedulePattern as SchedulePatternType,
  SchedulePatternApi,
  Schema,
  SignalDefinition,
  Signature,
  StepEndHookInput,
  TaskDefinition,
  TaskImplementation,
  TaskResult,
  TaskRunId,
  TaskRunRef,
  Weekday,
  WhenFull,
  MatchKey,
  WorkflowContext,
  WorkflowDefinition,
  WorkflowImplementation,
  WorkflowResult,
  WorkflowRunId,
} from "./types.ts";
import { Instant, exactMicros, isTime, timeToMicros } from "./value_kinds.ts";

// ---- Internal runtime metadata shapes ----

export interface RunDeadlineInternal extends RunDeadlineType {
  /** The length from the due time of a run; `null`: no deadline. */
  readonly _length: Duration | null;
}

export interface StoredValueLimitInternal extends StoredValueLimitType {
  readonly _limit: { readonly kind: "AT_MOST_BYTES"; readonly bytes: number } | { readonly kind: "LARGEST_STORABLE" };
}

export interface OutputLimitInternal extends OutputLimitType {
  /** The most stored bytes of one attempt; `null`: no limit. */
  readonly _limit: number | null;
}

export interface CapInternal extends CapType {
  readonly _limit: number | null;
  readonly _stripes?: number | undefined;
}

export interface IdleCloseInternal extends IdleCloseType {
  readonly _close: { readonly kind: "NEVER" } | { readonly kind: "AFTER"; readonly wait: Duration };
}

export interface QueueInternal extends QueueType {
  readonly _priority: number;
  readonly _cap: CapInternal;
  readonly _site?: SourceSite | undefined;
}

export interface RetentionInternal extends RetentionType {
  readonly _kind: "FOREVER" | "PERIOD";
  readonly _days?: number | undefined;
}

/** Where a task runs: its kind, its queue, and the stop and grace settings of its kind. */
export interface ExecutionInternal {
  readonly _mode: ExecutionKind;
  readonly _queue: QueueInternal;
  readonly _queueIsSet?: boolean | undefined;
  readonly _onStopRequest?: OnStopRequest | undefined;
  readonly _onStopRequestIsSet?: boolean | undefined;
  readonly _grace?: Duration | undefined;
  readonly _graceIsSet?: boolean | undefined;
}

/** Where a workflow runs: its kind and its queue. */
export interface WorkflowExecutionInternal {
  readonly _mode: ExecutionKind;
  readonly _queue: QueueInternal;
  readonly _queueIsSet?: boolean | undefined;
}

export interface RetryInternal<X extends AnyErrorDefinition> extends RetryType<X> {
  readonly _kind: "NONE" | "FIXED" | "EXPONENTIAL";
  /** The attempts as declared (the first attempt and its retries; 1 for no retry). The core refuses a policy
   * outside 2 to 32,767 attempts; the client never coerces the count. */
  readonly _maxAttempts: number;
  readonly _intervals?: readonly Duration[] | undefined;
  readonly _base?: Duration | undefined;
  readonly _maxDelay?: Duration | undefined;
  readonly _jitterPct: number;
  readonly _on: readonly (BuiltInCode | AnyErrorDefinition)[];
}

/** The time of a start bound: an instant, or a length from the due time of the run. */
type StartByTime =
  | { readonly _kind: "AT"; readonly _instant: Date | Instant }
  | { readonly _kind: "AFTER"; readonly _duration: Duration };

export type FirstAttemptInternal = FirstAttemptType & StartByTime;

export type EveryAttemptInternal = EveryAttemptType & StartByTime;

export interface OnceInternal extends OnceType {
  readonly _key: string;
  readonly _windowKind: "FOREVER" | "PERIOD";
  readonly _window?: Duration | undefined;
}

export interface PublishedValueInternal<V> extends PublishedValue<V> {
  readonly _schema: Schema<V>;
  readonly _site?: SourceSite | undefined;
}

export interface PlaceReuseDelayInternal extends PlaceReuseDelayType {
  readonly _delay: Duration;
  readonly _countsFrom: "TAKE" | "HOLDER_END";
}

export interface RunLimitInternal extends RunLimitType {
  readonly _initialMaxOpen: number;
  readonly _whenFull: WhenFull;
  readonly _placeReuseDelay?: PlaceReuseDelayInternal | undefined;
  readonly _scope: "WHOLE_LIMIT" | "INPUT_FIELD" | "CREATING_RUN";
  readonly _keyField?: string | undefined;
  readonly _site?: SourceSite | undefined;
}

export interface SignalDefinitionInternal<N extends string, P, R, M extends MatchKey = MatchKey>
  extends SignalDefinition<N, P, R, M> {
  readonly _payloadSchema: Schema<P>;
  readonly _replySchema?: Schema<R> | undefined;
  readonly _bufferLimit: number;
  readonly _site?: SourceSite | undefined;
}

export interface EndHookInternal<H> extends EndHookType<H> {
  readonly _kind: "TASK" | "WORKFLOW";
  readonly _taskName?: string | undefined;
  readonly _startWithin?: Duration | undefined;
  readonly _workflowName?: string | undefined;
  readonly _workflowVersion?: number | undefined;
}

export interface TaskDefinitionInternal<I, O, E> extends TaskDefinition<I, O, E> {
  readonly _signature: Signature<I, O, AnyErrorDefinition>;
  readonly _execution: ExecutionInternal;
  readonly _timeout: Duration;
  readonly _retry: RetryInternal<AnyErrorDefinition>;
  readonly _retryIsSet?: boolean | undefined;
  readonly _retention: RetentionInternal | undefined;
  readonly _outputLimit: OutputLimitInternal | undefined;
  readonly _published: readonly AnyPublishedValue[];
  readonly _runLimit?: RunLimitInternal | undefined;
  readonly _runLimitKeyField?: string | undefined;
  readonly _maxAttempts: number;
  readonly _site?: SourceSite | undefined;
}

export interface DatabaseStepTaskDefinitionInternal<I, O, E>
  extends DatabaseStepTaskDefinition<I, O, E> {
  readonly _signature: Signature<I, O, AnyErrorDefinition>;
  readonly _timeout: Duration;
  readonly _retry?: RetryInternal<AnyErrorDefinition> | undefined;
  readonly _retryIsSet?: boolean | undefined;
  readonly _site?: SourceSite | undefined;
}

export interface DurableFunctionDefinitionInternal<I, O, E>
  extends DurableFunctionDefinition<I, O, E> {
  readonly _signature: Signature<I, O, AnyErrorDefinition>;
  readonly _execution: WorkflowExecutionInternal;
  readonly _deadline: RunDeadlineInternal;
  readonly _retention: RetentionInternal | undefined;
  readonly _signals: readonly AnySignal[];
  readonly _published: readonly AnyPublishedValue[];
  readonly _endHooks: readonly EndHookInternal<unknown>[];
  readonly _runLimit?: RunLimitInternal | undefined;
  readonly _runLimitKeyField?: string | undefined;
  readonly _patches: readonly PatchType[];
  readonly _maxStepsPerSegment: number;
  readonly _otherTargets: readonly (
    | TaskDefinition<unknown, unknown, unknown>
    | DatabaseStepTaskDefinition<unknown, unknown, unknown>
    | WorkflowDefinition<unknown, unknown, unknown>
  )[];
  readonly _site?: SourceSite | undefined;
}

export interface GraphDefinitionInternal<I, O> extends GraphDefinition<I, O> {
  readonly _signature: Signature<I, O, never>;
  readonly _execution: WorkflowExecutionInternal;
  readonly _deadline: RunDeadlineInternal;
  readonly _retention: RetentionInternal | undefined;
  readonly _signals: readonly AnySignal[];
  readonly _published: readonly AnyPublishedValue[];
  readonly _endHooks: readonly EndHookInternal<unknown>[];
  readonly _runLimit?: RunLimitInternal | undefined;
  readonly _runLimitKeyField?: string | undefined;
  readonly _otherTargets: readonly (
    | TaskDefinition<unknown, unknown, unknown>
    | WorkflowDefinition<unknown, unknown, unknown>
  )[];
  readonly _site?: SourceSite | undefined;
}

export interface TaskImplementationInternal extends TaskImplementation {
  readonly _kind: "TASK" | "DATABASE_STEP";
  readonly _definition:
    | TaskDefinitionInternal<unknown, unknown, unknown>
    | DatabaseStepTaskDefinitionInternal<unknown, unknown, unknown>;
  /** Absent: a definition with no body, of a process that runs none. */
  readonly _body?: ((handle: unknown, input: unknown) => Promise<TaskResult<unknown, unknown>>) | undefined;
}

export interface WorkflowImplementationInternal extends WorkflowImplementation {
  readonly _kind: "DURABLE_FUNCTION" | "GRAPH";
  readonly _definition:
    | DurableFunctionDefinitionInternal<unknown, unknown, unknown>
    | GraphDefinitionInternal<unknown, unknown>;
  readonly _durableBody?:
    | ((ctx: WorkflowContext, input: unknown) => Promise<WorkflowResult<unknown, unknown>>)
    | undefined;
  readonly _graphBody?: GraphBody<unknown, unknown> | undefined;
  /** The `implement` call: where the body stands. */
  readonly _site?: SourceSite | undefined;
}

export interface SchedulePatternInternal extends SchedulePatternType {
  readonly _patternJson: string;
  readonly _patternText?: string | undefined;
}

export interface ScheduleInternal extends ScheduleType {
  readonly _target:
    | TaskDefinitionInternal<unknown, unknown, unknown>
    | DurableFunctionDefinitionInternal<unknown, unknown, unknown>
    | GraphDefinitionInternal<unknown, unknown>;
  readonly _input: unknown;
  readonly _pattern: SchedulePatternInternal;
  readonly _timeZone: string;
  readonly _catchUp: number;
  readonly _retention?: RetentionInternal | undefined;
  readonly _startWithin?: Duration | undefined;
  readonly _priority?: number | undefined;
  readonly _site?: SourceSite | undefined;
}

export interface ScheduleSetInternal extends ScheduleSetType {
  readonly _schedules: readonly ScheduleInternal[];
  readonly _site?: SourceSite | undefined;
}

export interface DefinitionsInternal extends DefinitionsType {
  /** The retention of a definition that names none (default 7 days). */
  readonly _defaultRetention: RetentionInternal;
  readonly _defaultRetentionIsSet?: boolean | undefined;
  readonly _tasks: readonly TaskImplementationInternal[];
  readonly _workflows: readonly WorkflowImplementationInternal[];
  /** Absent: the app owns no code schedule. */
  readonly _scheduleSet?: ScheduleSetInternal | undefined;
  /** Absent: the defaults of `Cluster`. */
  readonly _cluster?: Cluster | undefined;
  readonly _site?: SourceSite | undefined;
}

/** The schedules of the schedule set of `defs`; none for definitions with no set. Pure. */
export function codeSchedulesOf(defs: DefinitionsInternal): readonly ScheduleInternal[] {
  return defs._scheduleSet?._schedules ?? [];
}

// ---- Public value implementations ----

const UNLIMITED_CAP: CapInternal = Object.freeze({ [brand]: "Cap" as const, _limit: null });

export const Cap: CapApi = Object.freeze({
  UNLIMITED: UNLIMITED_CAP,
  atMost(limit: number): CapType {
    const cap: CapInternal = { [brand]: "Cap", _limit: limit };

    return Object.freeze(cap);
  },
});

const NEVER_CLOSE_IDLE: IdleCloseInternal = Object.freeze({ [brand]: "IdleClose" as const, _close: { kind: "NEVER" as const } });

export const IdleClose: IdleCloseApi = Object.freeze({
  NEVER: NEVER_CLOSE_IDLE,
  after(wait: Duration): IdleCloseType {
    const after: IdleCloseInternal = { [brand]: "IdleClose", _close: { kind: "AFTER", wait } };

    return Object.freeze(after);
  },
});

// A limit in a unit names its unit (`atMostBytes`); a limit of a count does not (`Cap.atMost`).

const LARGEST_STORABLE_VALUE: StoredValueLimitInternal = Object.freeze({
  [brand]: "StoredValueLimit" as const,
  _limit: Object.freeze({ kind: "LARGEST_STORABLE" as const }),
});

export const StoredValueLimit: StoredValueLimitApi = Object.freeze({
  LARGEST_STORABLE: LARGEST_STORABLE_VALUE,
  atMostBytes(limit: number): StoredValueLimitType {
    const atMost: StoredValueLimitInternal = {
      [brand]: "StoredValueLimit",
      _limit: Object.freeze({ kind: "AT_MOST_BYTES", bytes: limit }),
    };

    return Object.freeze(atMost);
  },
});

const NO_RUN_DEADLINE: RunDeadlineInternal = Object.freeze({ [brand]: "RunDeadline" as const, _length: null });

export const RunDeadline: RunDeadlineApi = Object.freeze({
  NO_DEADLINE: NO_RUN_DEADLINE,
  after(length: Duration): RunDeadlineType {
    const after: RunDeadlineInternal = { [brand]: "RunDeadline", _length: length };

    return Object.freeze(after);
  },
});

/** The deadline that a definition gave. Another value, `null` too, is a defect of the caller: a program in JavaScript has no
 * type that refuses it. */
function declaredRunDeadline(call: string, deadline: RunDeadlineType): RunDeadlineInternal {
  // SAFETY: the value of an untyped caller has any type, so it is judged as an unknown one; only `RunDeadline` sets this brand.
  const given = deadline as unknown as { readonly [brand]?: unknown } | null | undefined;

  if (given?.[brand] !== "RunDeadline") {
    throw new PerennialDefect(call, "deadline is not RunDeadline.after(length) or RunDeadline.NO_DEADLINE");
  }

  // SAFETY: a run deadline is made by `RunDeadline`, which builds a `RunDeadlineInternal`.
  return deadline as unknown as RunDeadlineInternal;
}

const UNLIMITED_OUTPUT: OutputLimitInternal = Object.freeze({ [brand]: "OutputLimit" as const, _limit: null });

export const OutputLimit: OutputLimitApi = Object.freeze({
  UNLIMITED: UNLIMITED_OUTPUT,
  atMostBytes(limit: number): OutputLimitType {
    const atMost: OutputLimitInternal = { [brand]: "OutputLimit", _limit: limit };

    return Object.freeze(atMost);
  },
});

export function Queue(
  name: string,
  options: { readonly priority: number; readonly cap?: CapType | undefined },
): QueueType {
  requireKnownOptions(`Queue ${JSON.stringify(name)}`, options, QUEUE_KEYS);

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const cap = (options.cap ?? UNLIMITED_CAP) as unknown as CapInternal;

  const q: QueueInternal = {
    [brand]: "Queue",
    name,
    _priority: options.priority,
    _cap: cap,
    _site: callerSite(),
  };

  return Object.freeze(q);
}

export const Retention: RetentionApi = Object.freeze({
  forever(): RetentionType {
    const ret: RetentionInternal = { [brand]: "Retention", _kind: "FOREVER" };

    return Object.freeze(ret);
  },
  days(count: number): RetentionType {
    const ret: RetentionInternal = { [brand]: "Retention", _kind: "PERIOD", _days: count };

    return Object.freeze(ret);
  },
});

/** The retention of a definition that names none, when `Definitions` names no default. */
export { DEFAULT_RETENTION_DAYS };

export const SUPPORTED_EXECUTION_KINDS: readonly ExecutionKind[] = Object.freeze([
  "ISOLATED",
  "SHARED_ASYNC",
  "SHARED_THREAD",
]);

/** The queue that a definition names none uses: name `default`, priority 50, no cap. */
export const DEFAULT_QUEUE: QueueType = Queue("default", { priority: QUEUE_DEFAULT_PRIORITY });

function taskExecutionOf(parts: {
  readonly execution: ExecutionKind;
  readonly queue?: QueueType | undefined;
  readonly cancelGrace?: Duration | undefined;
  readonly onStopRequest?: OnStopRequest | undefined;
}): ExecutionInternal {
  // SAFETY: a queue is made by `Queue`, which builds a `QueueInternal`.
  const queue = (parts.queue ?? DEFAULT_QUEUE) as unknown as QueueInternal;
  const queueIsSet = parts.queue !== undefined;
  const graceIsSet = parts.cancelGrace !== undefined;
  const onStopRequestIsSet = parts.onStopRequest !== undefined;

  switch (parts.execution) {
    case "SHARED_ASYNC":
      return Object.freeze({
        _mode: "SHARED_ASYNC",
        _queue: queue,
        _queueIsSet: queueIsSet,
        _grace: parts.cancelGrace,
        _graceIsSet: graceIsSet,
      });
    case "SHARED_THREAD":
      // No default grace: a thread cannot be cancelled. A declared grace is kept, and the check refuses it
      // (`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`).
      return Object.freeze({
        _mode: "SHARED_THREAD",
        _queue: queue,
        _queueIsSet: queueIsSet,
        _grace: parts.cancelGrace,
        _graceIsSet: graceIsSet,
      });
    case "ISOLATED":
      return Object.freeze({
        _mode: "ISOLATED",
        _queue: queue,
        _queueIsSet: queueIsSet,
        _onStopRequest: parts.onStopRequest,
        _onStopRequestIsSet: onStopRequestIsSet,
        _grace: parts.cancelGrace,
        _graceIsSet: graceIsSet,
      });
  }
}

function workflowExecutionOf(execution: ExecutionKind, queue: QueueType | undefined): WorkflowExecutionInternal {
  // SAFETY: a queue is made by `Queue`, which builds a `QueueInternal`.
  return Object.freeze({
    _mode: execution,
    _queue: (queue ?? DEFAULT_QUEUE) as unknown as QueueInternal,
    _queueIsSet: queue !== undefined,
  });
}

export function defineError<const C extends string>(code: C): ErrorDefinition<C, void>;
export function defineError<const C extends string, D>(
  code: C,
  data: Schema<D>,
): ErrorDefinition<C, D>;
export function defineError(code: string, data?: Schema<unknown>): AnyErrorDefinition {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const fn = ((payload?: unknown) => {
    if (payload !== undefined && payload !== null && typeof payload === "object") {
      return Object.freeze({ kind: code, ...(/* SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here. */ payload as Record<string, unknown>) });
    }

    return Object.freeze({ kind: code });
  }) as unknown as {
    readonly [brand]: "ErrorDefinition";
    readonly code: string;
    readonly _dataSchema?: Schema<unknown> | undefined;
    (payload?: unknown): unknown;
  };

  Object.defineProperty(fn, brand, { value: "ErrorDefinition", enumerable: false });
  Object.defineProperty(fn, "code", { value: code, enumerable: true });
  Object.defineProperty(fn, "_dataSchema", { value: data, enumerable: false });
  Object.defineProperty(fn, "_site", { value: callerSite(), enumerable: false });

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  return fn as unknown as AnyErrorDefinition;
}

function retryFixed(options: {
  readonly maxAttempts: number;
  readonly delay: Duration;
  readonly on: readonly RetryableBuiltInCode[];
  readonly jitterPct?: number | undefined;
}): RetryType<never>;
function retryFixed<X extends AnyErrorDefinition>(options: {
  readonly maxAttempts: number;
  readonly delay: Duration;
  readonly on: readonly (X | RetryableBuiltInCode)[];
  readonly jitterPct?: number | undefined;
}): RetryType<X>;
function retryFixed<X extends AnyErrorDefinition = never>(options: {
  readonly maxAttempts: number;
  readonly delay: Duration;
  readonly on: readonly (X | RetryableBuiltInCode)[];
  readonly jitterPct?: number | undefined;
}): RetryType<X> {
  requireKnownOptions("Retry.fixed", options, RETRY_FIXED_KEYS);

  const r: RetryInternal<X> = {
    [brand]: "Retry",
    _kind: "FIXED",
    _maxAttempts: options.maxAttempts,
    _intervals: [options.delay],
    _jitterPct: options.jitterPct ?? 0,
    _on: [...options.on],
  };

  return Object.freeze(r);
}

function retryExponential(options: {
  readonly maxAttempts: number;
  readonly base: Duration;
  readonly maxDelay: Duration;
  readonly jitterPct: number;
  readonly on: readonly RetryableBuiltInCode[];
}): RetryType<never>;
function retryExponential<X extends AnyErrorDefinition>(options: {
  readonly maxAttempts: number;
  readonly base: Duration;
  readonly maxDelay: Duration;
  readonly jitterPct: number;
  readonly on: readonly (X | RetryableBuiltInCode)[];
}): RetryType<X>;
function retryExponential<X extends AnyErrorDefinition = never>(options: {
  readonly maxAttempts: number;
  readonly base: Duration;
  readonly maxDelay: Duration;
  readonly jitterPct: number;
  readonly on: readonly (X | RetryableBuiltInCode)[];
}): RetryType<X> {
  requireKnownOptions("Retry.exponential", options, RETRY_EXPONENTIAL_KEYS);

  const r: RetryInternal<X> = {
    [brand]: "Retry",
    _kind: "EXPONENTIAL",
    _maxAttempts: options.maxAttempts,
    _base: options.base,
    _maxDelay: options.maxDelay,
    _jitterPct: options.jitterPct,
    _on: [...options.on],
  };

  return Object.freeze(r);
}

export const Retry: RetryApi = Object.freeze({
  none(): RetryType<never> {
    const r: RetryInternal<never> = {
      [brand]: "Retry",
      _kind: "NONE",
      _maxAttempts: 1,
      _jitterPct: 0,
      _on: [],
    };

    return Object.freeze(r);
  },
  fixed: retryFixed,
  exponential: retryExponential,
});

function startByFacts(time: Duration | Date | Instant): StartByTime {
  return isTime(time) ? { _kind: "AT", _instant: time } : { _kind: "AFTER", _duration: time };
}

export function FirstAttempt(time: Duration | Date | Instant): FirstAttemptType {
  const bound: FirstAttemptInternal = { [brand]: "FirstAttempt", ...startByFacts(time) };

  return Object.freeze(bound);
}

export function EveryAttempt(time: Duration | Date | Instant): EveryAttemptType {
  const bound: EveryAttemptInternal = { [brand]: "EveryAttempt", ...startByFacts(time) };

  return Object.freeze(bound);
}

function onceFn(key: string, options: { readonly keep: Duration }): OnceType {
  requireKnownOptions(`Once ${JSON.stringify(key)}`, options, ONCE_KEYS);

  const o: OnceInternal = {
    [brand]: "Once",
    _key: key,
    _windowKind: "PERIOD",
    _window: options.keep,
  };

  return Object.freeze(o);
}

export const Once: OnceApi = Object.freeze(
  Object.assign(onceFn, {
    forever(key: string): OnceType {
      const o: OnceInternal = { [brand]: "Once", _key: key, _windowKind: "FOREVER" };

      return Object.freeze(o);
    },
  }),
);


// The facts that the option builders `FirstAttempt`, `EveryAttempt`, `Once` and `Retention` put into a value. An option that was not built
// by its builder holds no facts: the encoders must refuse it instead of sending a made-up value.

export type StartByScope = "BEFORE_FIRST_ATTEMPT" | "BEFORE_EVERY_ATTEMPT";

export type StartByFact =
  | { readonly kind: "AT"; readonly instant: Date | Instant; readonly scope: StartByScope }
  | { readonly kind: "AFTER"; readonly duration: Duration; readonly scope: StartByScope };

export type OnceKeep =
  | { readonly kind: "FOREVER" }
  | { readonly kind: "PERIOD"; readonly duration: Duration };

export interface OnceFact {
  readonly key: string;
  readonly keep: OnceKeep;
}

export type RetentionFact =
  | { readonly kind: "FOREVER" }
  | { readonly kind: "PERIOD"; readonly days: number };

function optionObject(value: unknown, owner: string, builder: string): Record<string, unknown> {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new PerennialDefect(owner, `expected a value built by ${builder}`);
  }

  // SAFETY: the check above narrowed the option to a non-null, non-array object.
  return value as Record<string, unknown>;
}

/** The facts of a start bound built by `FirstAttempt` or `EveryAttempt`. */
export function startByFact(startBy: unknown): StartByFact {
  const bound = optionObject(startBy, "StartBy", START_BY_BUILDERS);
  // SAFETY: the brand is an own member of a value of the builders; `startByScope` refuses any other value of it.
  const scope = startByScope((bound as { readonly [brand]?: unknown })[brand]);
  const kind = bound["_kind"];

  if (kind === "AT") {
    const instant = bound["_instant"];

    if (!isTime(instant) || Number.isNaN(timeToMicros(instant))) {
      throw new PerennialDefect("StartBy", `a start bound of kind AT names no valid instant: it was not built by ${START_BY_BUILDERS}`);
    }

    return { kind: "AT", instant, scope };
  }

  if (kind === "AFTER") {
    const duration = bound["_duration"];

    if (duration === undefined || duration === null) {
      throw new PerennialDefect("StartBy", `a start bound of kind AFTER names no duration: it was not built by ${START_BY_BUILDERS}`);
    }

    // SAFETY: the field is a Duration of the builder; `durationToMicros` checks its shape.
    return { kind: "AFTER", duration: duration as Duration, scope };
  }

  throw new PerennialDefect("StartBy", `the start bound has kind ${String(kind)}, which is neither AT nor AFTER`);
}

const START_BY_BUILDERS = "FirstAttempt(time) / EveryAttempt(time)";

/** The attempts that a start bound covers, from the brand of the value. */
function startByScope(kind: unknown): StartByScope {
  if (kind === "FirstAttempt") {
    return "BEFORE_FIRST_ATTEMPT";
  }

  if (kind === "EveryAttempt") {
    return "BEFORE_EVERY_ATTEMPT";
  }

  throw new PerennialDefect("StartBy", `a start bound was not built by ${START_BY_BUILDERS}`);
}

/** The facts of a `Once` built by `Once(...)` or `Once.forever`. */
export function onceFact(key: unknown): OnceFact {
  const k = optionObject(key, "Once", "Once(key, { keep }) / Once.forever(key)");
  const keyText = k["_key"];

  if (typeof keyText !== "string") {
    throw new PerennialDefect("Once", "a key names no key text: it was not built by Once / Once.forever");
  }

  const windowKind = k["_windowKind"];

  if (windowKind === "FOREVER") {
    return { key: keyText, keep: { kind: "FOREVER" } };
  }

  if (windowKind === "PERIOD") {
    const duration = k["_window"];

    if (duration === undefined || duration === null) {
      throw new PerennialDefect("Once", "a period key names no window: it was not built by Once(key, { keep })");
    }

    // SAFETY: the field is a Duration of the builder; `durationToMicros` checks its shape.
    return { key: keyText, keep: { kind: "PERIOD", duration: duration as Duration } };
  }

  throw new PerennialDefect("Once", `the key has window kind ${String(windowKind)}, which is neither FOREVER nor PERIOD`);
}

/** The facts of a `Retention` built by `Retention.days` or `Retention.forever`. */
export function retentionFact(retention: unknown): RetentionFact {
  const r = optionObject(retention, "Retention", "Retention.days / Retention.forever");

  if (r["_kind"] === "FOREVER") {
    return { kind: "FOREVER" };
  }

  if (r["_kind"] !== "PERIOD") {
    throw new PerennialDefect("Retention", `the retention has kind ${String(r["_kind"])}, which is neither FOREVER nor PERIOD`);
  }

  const days = r["_days"];

  if (typeof days !== "number") {
    throw new PerennialDefect("Retention", "a period retention holds no days: it was not built by Retention.days");
  }

  return { kind: "PERIOD", days };
}

export function definePublishedValue<V>(declaration: {
  readonly name: string;
  readonly value: Schema<V>;
}): PublishedValue<V> {
  requireKnownOptions(`definePublishedValue ${JSON.stringify(declaration.name)}`, declaration, PUBLISHED_VALUE_KEYS);

  const pv: PublishedValueInternal<V> = {
    name: declaration.name,
    _schema: declaration.value,
    _site: callerSite(),
  };

  return Object.freeze(pv);
}

function placeReuseDelay(delay: Duration, countsFrom: "TAKE" | "HOLDER_END"): PlaceReuseDelayType {
  const reuse: PlaceReuseDelayInternal = { [brand]: "PlaceReuseDelay", _delay: delay, _countsFrom: countsFrom };

  return Object.freeze(reuse);
}

export const PlaceReuseDelay: PlaceReuseDelayApi = Object.freeze({
  fromTake: (delay: Duration) => placeReuseDelay(delay, "TAKE"),
  fromEnd: (delay: Duration) => placeReuseDelay(delay, "HOLDER_END"),
});

function makeRunLimitObject(
  name: string,
  initialMaxOpen: number,
  whenFull: WhenFull,
  placeReuseDelay: PlaceReuseDelayInternal | undefined,
  scope: "WHOLE_LIMIT" | "INPUT_FIELD" | "CREATING_RUN",
  keyField?: string,
): RunLimitInternal {
  const base: RunLimitInternal = {
    [brand]: "RunLimit",
    name,
    _initialMaxOpen: initialMaxOpen,
    _whenFull: whenFull,
    _placeReuseDelay: placeReuseDelay,
    _scope: scope,
    _keyField: keyField,
    _site: callerSite(),
    perKey<const F extends string>(options: { readonly field: F }): KeyedRunLimit<{ readonly [K in F]: string | number | bigint }> {
      requireKnownOptions(`perKey of the run limit ${JSON.stringify(name)}`, options, PER_KEY_KEYS);

      const keyed = {
        limit: base,
        name,
        _initialMaxOpen: initialMaxOpen,
        _whenFull: whenFull,
        _placeReuseDelay: placeReuseDelay,
        _scope: "INPUT_FIELD" as const,
        _keyField: options.field,
      };

      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      return Object.freeze(keyed) as unknown as KeyedRunLimit<{ readonly [K in F]: string | number | bigint }>;
    },
    perCreatingRun(): KeyedRunLimit<unknown> {
      const keyed = {
        limit: base,
        name,
        _initialMaxOpen: initialMaxOpen,
        _whenFull: whenFull,
        _placeReuseDelay: placeReuseDelay,
        _scope: "CREATING_RUN" as const,
      };

      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      return Object.freeze(keyed) as unknown as KeyedRunLimit<unknown>;
    },
  };

  return Object.freeze(base);
}

export function RunLimit(
  name: string,
  options: {
    readonly initialMaxOpen: number;
    readonly whenFull: WhenFull;
    readonly placeReuseDelay?: PlaceReuseDelayType | undefined;
  },
): RunLimitType {
  requireKnownOptions(`RunLimit ${JSON.stringify(name)}`, options, RUN_LIMIT_KEYS);

  return makeRunLimitObject(
    name,
    options.initialMaxOpen,
    options.whenFull,
    // SAFETY: a delay is made by `PlaceReuseDelay`, which builds a `PlaceReuseDelayInternal`.
    options.placeReuseDelay as PlaceReuseDelayInternal | undefined,
    "WHOLE_LIMIT",
  );
}

/** The match key of one send or one wait on the wire, beside the declaration of its signal: the core compares the two. */
export function matchKeyOnWire(
  signal: { readonly matchKey: MatchKey },
  key: string | undefined,
): { readonly declared: MatchKey; readonly key: string | null } {
  return { declared: signal.matchKey, key: key ?? null };
}

export function defineSignal<const N extends string, P, R = never, const M extends MatchKey = "NOT_TAKEN">(declaration: {
  readonly name: N;
  readonly payload: Schema<P>;
  readonly reply?: Schema<R> | undefined;
  readonly bufferLimit: number;
  readonly matchKey?: M | undefined;
}): SignalDefinition<N, P, R, M> {
  requireKnownOptions(`defineSignal ${JSON.stringify(declaration.name)}`, declaration, SIGNAL_DECLARATION_KEYS);

  const sig: SignalDefinitionInternal<N, P, R, M> = {
    name: declaration.name,
    // SAFETY: with no `matchKey` in the declaration, `M` is its default `"NOT_TAKEN"`.
    matchKey: declaration.matchKey ?? ("NOT_TAKEN" as M),
    _payloadSchema: declaration.payload,
    _replySchema: declaration.reply,
    _bufferLimit: declaration.bufferLimit,
    _site: callerSite(),
    arrival(...[options]: readonly [{ readonly matchKey?: string | undefined }?]) {
      requireKnownOptions(`arrival of the signal ${JSON.stringify(declaration.name)}`, options, ARRIVAL_KEYS);

      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      return Object.freeze({
        [brand]: "SignalArrival" as const,
        _waitKind: "SIGNAL" as const,
        _signal: sig,
        _matchKey: options?.matchKey,
      }) as unknown as ReturnType<SignalDefinition<N, P, R, M>["arrival"]>;
    },
  };

  return Object.freeze(sig);
}

export const EndRequest: EndRequestApi = Object.freeze({
  arrival() {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    return Object.freeze({
      [brand]: "SignalArrival" as const,
      _waitKind: "END_REQUEST" as const,
    }) as unknown as ReturnType<EndRequestApi["arrival"]>;
  },
});

export function Patch(name: string): PatchType {
  return Object.freeze({ [brand]: "Patch" as const, name, _site: callerSite() });
}

export const EndHook: EndHookApi = Object.freeze({
  task<H>(
    task: TaskDefinition<H, unknown, unknown>,
    options?: { readonly startWithin?: Duration | null | undefined },
  ): EndHookType<H> {
    requireKnownOptions(`EndHook.task ${JSON.stringify(task.name)}`, options, END_HOOK_KEYS);

    const hook: EndHookInternal<H> = {
      [brand]: "EndHook",
      _kind: "TASK",
      _taskName: task.name,
      _startWithin: options?.startWithin ?? undefined,
    };

    return Object.freeze(hook);
  },
  workflow<H>(workflow: WorkflowDefinition<H, unknown, unknown>): EndHookType<H> {
    const hook: EndHookInternal<H> = {
      [brand]: "EndHook",
      _kind: "WORKFLOW",
      _workflowName: workflow.name,
      _workflowVersion: workflow.version,
    };

    return Object.freeze(hook);
  },
});

/** The operation of a lost call that `app.repeat` takes, as the core names it. */
type RepeatableSubtag =
  | "TASK_SEND"
  | "TASK_SEND_BATCH"
  | "WORKFLOW_START"
  | "WORKFLOW_START_BATCH"
  | "SIGNAL"
  | "SIGNAL_OR_START"
  | "TASK_RERUN"
  | "WORKFLOW_RERUN";

/** The `LostCall` kinds of each operation that `app.repeat` takes, of a call with no key and of a call with one, and the
 * run field of both. */
const LOST_CALL_OUTCOMES: Readonly<
  Record<RepeatableSubtag, { readonly kind: LostCall["kind"]; readonly keyedKind: LostCall["kind"] | undefined; readonly runField: "run" | "runs" | "none" }>
> = {
  TASK_SEND: { kind: "MAYBE_SENT", keyedKind: "MAYBE_KEYED_SENT", runField: "run" },
  TASK_SEND_BATCH: { kind: "MAYBE_BATCH_SENT", keyedKind: "MAYBE_KEYED_BATCH_SENT", runField: "runs" },
  WORKFLOW_START: { kind: "MAYBE_STARTED", keyedKind: "MAYBE_KEYED_STARTED", runField: "run" },
  WORKFLOW_START_BATCH: { kind: "MAYBE_BATCH_STARTED", keyedKind: "MAYBE_KEYED_BATCH_STARTED", runField: "runs" },
  SIGNAL: { kind: "MAYBE_SIGNALED", keyedKind: "MAYBE_KEYED_SIGNALED", runField: "none" },
  SIGNAL_OR_START: { kind: "MAYBE_SIGNALED_OR_STARTED", keyedKind: undefined, runField: "run" },
  TASK_RERUN: { kind: "MAYBE_RERUN", keyedKind: "MAYBE_KEYED_RERUN", runField: "run" },
  WORKFLOW_RERUN: { kind: "MAYBE_RERUN", keyedKind: "MAYBE_KEYED_RERUN", runField: "run" },
};

function isRepeatableSubtag(subtag: string): subtag is RepeatableSubtag {
  return Object.hasOwn(LOST_CALL_OUTCOMES, subtag);
}

/** The definition that a typed parse reads a lost call as: a task or a workflow, which makes the refs of the runs. */
interface LostCallDefinition {
  readonly kind: "TASK" | "DURABLE_FUNCTION" | "GRAPH";
  readonly name: string;
  readonly version?: number | undefined;
  ref(id: TaskRunId | WorkflowRunId): unknown;
}

/** The refusal of a lost call text that a typed parse of `definition` reads: its runs are runs of `found`, another task,
 * workflow, version or form. Pure. */
function runsOfAnotherDefinition(definition: LostCallDefinition, found: string): Err<InvalidCall<ParseLostInvalid>> {
  const expected =
    definition.kind === "TASK" ? `task ${definition.name}` : `workflow ${definition.name} version ${String(definition.version)} (${definition.kind})`;

  return err(
    // SAFETY: TEXT_OF_ANOTHER_DEFINITION is a code of the parse of a lost call.
    makeInvalidCall(
      "TEXT_OF_ANOTHER_DEFINITION",
      "PARSE",
      `expected a lost call of ${expected}, the text is of ${found}`,
      "text",
    ) as InvalidCall<ParseLostInvalid & InvalidCallCode>,
  );
}

/** The refs of the runs that a lost call text names: of `definition` when a typed parse names one, else of what the
 * text says (the name of the task, or the name, version and form of the workflow). */
function lostRefsOf(named: LostRunsFacts, definition: LostCallDefinition | undefined): readonly unknown[] | Err<InvalidCall<ParseLostInvalid>> {
  switch (named.kind) {
    case "TASK": {
      if (definition === undefined) {
        return named.runs.map((id) => makeTaskRunRef<EncodedValue, EncodedValue, EncodedError>(id, undefined, true, named.taskName));
      }

      if (definition.kind !== "TASK" || definition.name !== named.taskName) {
        return runsOfAnotherDefinition(definition, `task ${named.taskName}`);
      }

      return named.runs.map((id) => definition.ref(id));
    }

    case "WORKFLOW": {
      const found = `workflow ${named.workflowName} version ${named.workflowVersion} (${named.form})`;

      if (definition === undefined) {
        const names = { workflowName: named.workflowName, workflowVersion: named.workflowVersion };

        return named.runs.map((id) => makeWorkflowRunRef<EncodedValue, EncodedValue, EncodedError>(id, undefined, true, named.form, names));
      }

      if (definition.kind !== named.form || definition.name !== named.workflowName || definition.version !== named.workflowVersion) {
        return runsOfAnotherDefinition(definition, found);
      }

      return named.runs.map((id) => definition.ref(id));
    }

    case "SIGNAL_TARGET":
      return [];
  }
}

/**
 * Reads the text of a lost write as the `MAYBE_...` outcome of its operation (`expected`, when given, is the
 * operation that the caller expects and whether the call had a key; `definition`, when given, is the task or workflow that the runs must be runs of).
 * The runs are the refs of the runs that the call made, with the definition that the core reads from the text.
 * A text of an operation that `app.repeat` does not take is refused as a text of another kind.
 */
export function parseLostWrite(
  text: string,
  expected?: ExpectedLostCall & { readonly subtag: RepeatableSubtag },
  definition?: LostCallDefinition,
): Ok<{ readonly kind: LostCall["kind"]; readonly reason: LostReply; toText(): string }> | Err<InvalidCall<ParseLostInvalid>> {
  const parsed = parseLostCallTextForm(text, expected);

  if (parsed.kind !== "OK") {
    return parsed;
  }

  const { subtag, keyed, reason, named } = parsed.value;

  if (!isRepeatableSubtag(subtag)) {
    throw new PerennialDefect("parseLostCall", `the core named the lost call operation ${subtag}, which this client does not know`);
  }

  const lostCall = LOST_CALL_OUTCOMES[subtag];
  const targetKind = keyed ? lostCall.keyedKind : lostCall.kind;

  if (targetKind === undefined) {
    return err(
      // SAFETY: TEXT_OF_ANOTHER_KIND is a code of every parse of a stored text.
      makeInvalidCall(
        "TEXT_OF_ANOTHER_KIND",
        "PARSE",
        `the text is of a ${subtag} call with a key, which app.repeat does not take`,
        "text",
      ) as InvalidCall<ParseLostInvalid & InvalidCallCode>,
    );
  }

  const refs = lostRefsOf(named, definition);

  if (!Array.isArray(refs)) {
    // SAFETY: a non-array is the refusal of `lostRefsOf`.
    return refs as Err<InvalidCall<ParseLostInvalid>>;
  }

  const outcome = makeOutcome(targetKind, { reason, toText: (): string => lostCallText(reason) }, undefined, "parseLost");

  switch (lostCall.runField) {
    case "run":
      Object.defineProperty(outcome, "run", { enumerable: true, value: refs[0] });
      break;
    case "runs":
      Object.defineProperty(outcome, "runs", { enumerable: true, value: Object.freeze([...refs]) });
      break;
    case "none":
      break;
  }

  return ok(outcome);
}

function defineTaskImpl<I, O, X extends AnyErrorDefinition>(declaration: {
  readonly name: string;
  readonly input: Schema<I>;
  readonly output: Schema<O>;
  readonly errors?: readonly X[] | undefined;
  readonly timeout: Duration;
  readonly queue?: QueueType | undefined;
  readonly retry?: RetryType<NoInfer<X>> | undefined;
  readonly retention?: RetentionType | undefined;
  readonly published?: readonly AnyPublishedValue[] | undefined;
  readonly runLimit?: RunLimitType | KeyedRunLimit<NoInfer<I>> | undefined;
  readonly execution: ExecutionKind;
  readonly cancelGrace?: Duration | undefined;
  readonly onStopRequest?: OnStopRequest | undefined;
  readonly outputLimit?: OutputLimitType | undefined;
}): TaskDefinition<I, O, ErrorOf<X>> {
  requireKnownOptions(`defineTask ${JSON.stringify(declaration.name)}`, declaration, TASK_KEYS);

  // SAFETY: a retry is made by `Retry`, which builds a `RetryInternal`; absent means no retry.
  const retry = (declaration.retry ?? Retry.none()) as unknown as RetryInternal<AnyErrorDefinition>;
  // SAFETY: a run limit is made by `RunLimit` or `perKey`, which build a `RunLimitInternal`.
  const limit = declaration.runLimit as unknown as RunLimitInternal | undefined;

  const signature: Signature<I, O, AnyErrorDefinition> = {
    input: declaration.input,
    output: declaration.output,
    errors: declaration.errors,
  };

  const def: TaskDefinitionInternal<I, O, ErrorOf<X>> = {
    kind: "TASK",
    name: declaration.name,
    _signature: signature,
    _execution: taskExecutionOf(declaration),
    _timeout: declaration.timeout,
    _retry: retry,
    _retryIsSet: declaration.retry !== undefined,
    // SAFETY: a retention is made by `Retention`, which builds a `RetentionInternal`; absent: the default of `Definitions`.
    _retention: declaration.retention as unknown as RetentionInternal | undefined,
    // SAFETY: an output limit is made by `OutputLimit`, which builds an `OutputLimitInternal`.
    _outputLimit: declaration.outputLimit as unknown as OutputLimitInternal | undefined,
    _published: [...(declaration.published ?? [])],
    _runLimit: limit,
    _runLimitKeyField: limit?._keyField,
    _maxAttempts: retry._maxAttempts,
    _site: callerSite(),
    ref(id: TaskRunId): TaskRunRef<I, O, ErrorOf<X>> {
      return makeTaskRunRef<I, O, ErrorOf<X>>(id, def);
    },
    parseLostSend(text: string) {
      // SAFETY: the parsed outcome is the lost send of this task; its run is a ref of this task.
      return parseLostWrite(text, { subtag: "TASK_SEND", keyed: false }, def) as ReturnType<TaskDefinition<I, O, ErrorOf<X>>["parseLostSend"]>;
    },

    parseLostKeyedSend(text: string) {
      // SAFETY: the parsed outcome is the lost send of this task; its run is a ref of this task.
      return parseLostWrite(text, { subtag: "TASK_SEND", keyed: true }, def) as ReturnType<TaskDefinition<I, O, ErrorOf<X>>["parseLostKeyedSend"]>;
    },
  };

  return Object.freeze(def);
}

// SAFETY: `defineTaskImpl` takes the same declaration as `defineTaskApi` with the internal form of the execution; the public type is the contract.
export const defineTask: defineTaskApi = defineTaskImpl as unknown as defineTaskApi;

export const defineDatabaseStepTask: defineDatabaseStepTaskApi = function defineDatabaseStepTask<
  I,
  O,
  X extends AnyErrorDefinition = never,
>(declaration: {
  readonly name: string;
  readonly input: Schema<I>;
  readonly output: Schema<O>;
  readonly errors?: readonly X[] | undefined;
  readonly timeout: Duration;
  readonly retry?: RetryType<NoInfer<X>> | undefined;
}): DatabaseStepTaskDefinition<I, O, ErrorOf<X>> {
  requireKnownOptions(`defineDatabaseStepTask ${JSON.stringify(declaration.name)}`, declaration, DATABASE_STEP_TASK_KEYS);

  const def: DatabaseStepTaskDefinitionInternal<I, O, ErrorOf<X>> = {
    kind: "DATABASE_STEP_TASK",
    name: declaration.name,
    _signature: { input: declaration.input, output: declaration.output, errors: declaration.errors },
    _timeout: declaration.timeout,
    // SAFETY: a retry is made by `Retry`, which builds a `RetryInternal`.
    _retry: declaration.retry as unknown as RetryInternal<AnyErrorDefinition> | undefined,
    _retryIsSet: declaration.retry !== undefined,
    _site: callerSite(),
  };

  return Object.freeze(def);
};

// SAFETY: the implementation takes the d.ts declaration and builds the internal definition that `defineDurableFunctionApi` names.
export const defineDurableFunction: defineDurableFunctionApi = function defineDurableFunction<
  I,
  O,
  X extends AnyErrorDefinition = never,
>(declaration: Parameters<defineDurableFunctionApi>[0] & { readonly input: Schema<I>; readonly output: Schema<O>; readonly errors?: readonly X[] | undefined }): DurableFunctionDefinition<I, O, ErrorOf<X>> {
  requireKnownOptions(`defineDurableFunction ${JSON.stringify(declaration.name)}`, declaration, DURABLE_FUNCTION_KEYS);

  // SAFETY: a run limit is made by `RunLimit` or `perKey`, which build a `RunLimitInternal`.
  const limit = declaration.runLimit as unknown as RunLimitInternal | undefined;

  const def: DurableFunctionDefinitionInternal<I, O, ErrorOf<X>> = {
    kind: "DURABLE_FUNCTION",
    name: declaration.name,
    version: declaration.version,
    _signature: { input: declaration.input, output: declaration.output, errors: declaration.errors },
    _execution: workflowExecutionOf(declaration.execution, declaration.queue),
    _deadline: declaredRunDeadline("defineDurableFunction", declaration.deadline),
    // SAFETY: a retention is made by `Retention`; absent: the default of `Definitions`.
    _retention: declaration.retention as unknown as RetentionInternal | undefined,
    _signals: [...(declaration.signals ?? [])],
    _published: [...(declaration.published ?? [])],
    // SAFETY: an end hook is made by `EndHook`, which builds an `EndHookInternal`.
    _endHooks: [...((declaration.endHooks ?? []) as unknown as EndHookInternal<unknown>[])],
    _runLimit: limit,
    _runLimitKeyField: limit?._keyField,
    _patches: [...(declaration.patches ?? [])],
    _maxStepsPerSegment: declaration.maxStepsPerSegment ?? WORKFLOW_MAX_STEPS_PER_SEGMENT,
    _otherTargets: [...(declaration.otherTargets ?? [])],
    _site: callerSite(),
    ref(id: WorkflowRunId): DurableRunRef<I, O, ErrorOf<X>> {
      // SAFETY: the definition is a durable function, so the ref has the form DURABLE_FUNCTION.
      return makeWorkflowRunRef<I, O, ErrorOf<X>>(id, def) as DurableRunRef<I, O, ErrorOf<X>>;
    },
    parseLostStart(text: string) {
      // SAFETY: the parsed outcome is the lost start of this workflow.
      return parseLostWrite(text, { subtag: "WORKFLOW_START", keyed: false }, def) as ReturnType<DurableFunctionDefinition<I, O, ErrorOf<X>>["parseLostStart"]>;
    },

    parseLostKeyedStart(text: string) {
      // SAFETY: the parsed outcome is the lost start of this workflow.
      return parseLostWrite(text, { subtag: "WORKFLOW_START", keyed: true }, def) as ReturnType<DurableFunctionDefinition<I, O, ErrorOf<X>>["parseLostKeyedStart"]>;
    },
  };

  return Object.freeze(def);
} as unknown as defineDurableFunctionApi;

// SAFETY: the implementation takes the d.ts declaration and builds the internal definition that `defineGraphApi` names.
export const defineGraph: defineGraphApi = function defineGraph<I, O>(
  declaration: Parameters<defineGraphApi>[0] & { readonly input: Schema<I>; readonly output: Schema<O> },
): GraphDefinition<I, O> {
  requireKnownOptions(`defineGraph ${JSON.stringify(declaration.name)}`, declaration, GRAPH_KEYS);

  // SAFETY: a run limit is made by `RunLimit` or `perKey`, which build a `RunLimitInternal`.
  const limit = declaration.runLimit as unknown as RunLimitInternal | undefined;

  const def: GraphDefinitionInternal<I, O> = {
    kind: "GRAPH",
    name: declaration.name,
    version: declaration.version,
    _signature: { input: declaration.input, output: declaration.output },
    _execution: workflowExecutionOf(declaration.execution, declaration.queue),
    _deadline: declaredRunDeadline("defineGraph", declaration.deadline),
    // SAFETY: a retention is made by `Retention`; absent: the default of `Definitions`.
    _retention: declaration.retention as unknown as RetentionInternal | undefined,
    _signals: [...(declaration.signals ?? [])],
    _published: [...(declaration.published ?? [])],
    // SAFETY: an end hook is made by `EndHook`, which builds an `EndHookInternal`.
    _endHooks: [...((declaration.endHooks ?? []) as unknown as EndHookInternal<unknown>[])],
    _runLimit: limit,
    _runLimitKeyField: limit?._keyField,
    _otherTargets: [...(declaration.otherTargets ?? [])],
    _site: callerSite(),
    ref(id: WorkflowRunId): GraphRunRef<I, O> {
      // SAFETY: the definition is a graph, so the ref has the form GRAPH.
      return makeWorkflowRunRef<I, O, never>(id, def) as GraphRunRef<I, O>;
    },
    parseLostStart(text: string) {
      // SAFETY: the parsed outcome is the lost start of this graph.
      return parseLostWrite(text, { subtag: "WORKFLOW_START", keyed: false }, def) as ReturnType<GraphDefinition<I, O>["parseLostStart"]>;
    },

    parseLostKeyedStart(text: string) {
      // SAFETY: the parsed outcome is the lost start of this graph.
      return parseLostWrite(text, { subtag: "WORKFLOW_START", keyed: true }, def) as ReturnType<GraphDefinition<I, O>["parseLostKeyedStart"]>;
    },
  };

  return Object.freeze(def);
} as unknown as defineGraphApi;

function implementImpl(
  definition:
    | TaskDefinition<unknown, unknown, unknown>
    | DatabaseStepTaskDefinition<unknown, unknown, unknown>
    | DurableFunctionDefinition<unknown, unknown, unknown>
    | GraphDefinition<unknown, unknown>,
  body: unknown,
): TaskImplementation | WorkflowImplementation {
  if (definition.kind === "TASK" || definition.kind === "DATABASE_STEP_TASK") {
    const impl: TaskImplementationInternal = {
      [brand]: "TaskImplementation",
      name: definition.name,
      _kind: definition.kind === "TASK" ? "TASK" : "DATABASE_STEP",
      _definition: /* SAFETY: public branded handle was constructed by this package with its internal metadata. */ definition as
        | TaskDefinitionInternal<unknown, unknown, unknown>
        | DatabaseStepTaskDefinitionInternal<unknown, unknown, unknown>,
      _body: /* SAFETY: runtime discriminant and codec validation match the narrowed result type. */ body as (handle: unknown, input: unknown) => Promise<TaskResult<unknown, unknown>>,
    };

    return Object.freeze(impl);
  }

  if (definition.kind === "DURABLE_FUNCTION") {
    const impl: WorkflowImplementationInternal = {
      [brand]: "WorkflowImplementation",
      name: definition.name,
      version: definition.version,
      _kind: "DURABLE_FUNCTION",
      _definition: /* SAFETY: public branded handle was constructed by this package with its internal metadata. */ definition as DurableFunctionDefinitionInternal<unknown, unknown, unknown>,
      _durableBody: /* SAFETY: runtime discriminant and codec validation match the narrowed result type. */ body as (
        ctx: WorkflowContext,
        input: unknown,
      ) => Promise<WorkflowResult<unknown, unknown>>,
      _site: callerSite(),
    };

    return Object.freeze(impl);
  }

  // SAFETY: the body of a graph is an object, and only its keys are read.
  requireKnownOptions(`implement ${definition.name}`, body as object, GRAPH_BODY_KEYS);

  const impl: WorkflowImplementationInternal = {
    [brand]: "WorkflowImplementation",
    name: definition.name,
    version: definition.version,
    _kind: "GRAPH",
    _definition: /* SAFETY: public branded handle was constructed by this package with its internal metadata. */ definition as GraphDefinitionInternal<unknown, unknown>,
    _graphBody: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ body as GraphBody<unknown, unknown>,
    _site: callerSite(),
  };

  return Object.freeze(impl);
}

/** Gives a definition its body. The type of the body follows the definition (`implementApi`); the check is made at the call. */
// SAFETY: `implementImpl` accepts every body form of `implementApi`; the overloads of the public type pick the form.
export const implement: implementApi = implementImpl as implementApi;

/** A part of a time of day with two digits. A number that is not whole stands in the text as it is, so the core refuses
 * the time and nothing is cut. */
function formatTwoDigits(value: number): string {
  return String(value).padStart(2, "0");
}

function formatHms(hour: number, minute: number, second: number): string {
  return `${formatTwoDigits(hour)}:${formatTwoDigits(minute)}:${formatTwoDigits(second)}`;
}

function formatIso8601Seconds(totalSeconds: number): string {
  if (!Number.isFinite(totalSeconds) || totalSeconds <= 0) {
    return "PT0S";
  }

  const whole = Math.trunc(totalSeconds);
  const days = Math.trunc(whole / 86_400);
  let rem = whole % 86_400;
  const hours = Math.trunc(rem / 3_600);
  rem %= 3_600;
  const minutes = Math.trunc(rem / 60);
  const seconds = rem % 60;

  let out = "P";

  if (days > 0) {
    out += `${days}D`;
  }

  if (hours > 0 || minutes > 0 || seconds > 0) {
    out += "T";

    if (hours > 0) {
      out += `${hours}H`;
    }

    if (minutes > 0) {
      out += `${minutes}M`;
    }

    if (seconds > 0) {
      out += `${seconds}S`;
    }
  }

  return out;
}

/** The ISO 8601 text of a length with a part of a second, for example 1.5 s as `PT1.5S`. Pure. */
function fractionalIsoSeconds(microseconds: number): string {
  const whole = Math.trunc(microseconds / 1_000_000);
  const part = String(microseconds - whole * 1_000_000).padStart(6, "0").replace(/0+$/u, "");

  return `PT${String(whole)}.${part}S`;
}

/** The refusal of `fireTimes`: the code of the core and the argument that it is for. */
function refusedFireTimes(code: FireTimesInvalid, field: string, detail: string): Err<InvalidCall<FireTimesInvalid>> {
  // SAFETY: `makeInvalidCall` keeps the code that it gets, and `code` is one of the declared refusals of `fireTimes`.
  return err(makeInvalidCall(code, "PARSE", detail, field) as InvalidCall<FireTimesInvalid>);
}

/** The argument of `fireTimes` that a refusal with `code` is for. `instant`: the one that the core cannot hold, when the
 * bridge names one. Defect: a code that no check of these arguments gives. Pure. */
function fieldOfFireTimesCode(
  code: FireTimesInvalid,
  instant: NativeFireTimesOutcome["field"],
): "pattern" | "timezone" | "start" | "end" | "limit" {
  switch (code) {
    case "TEXT_FORM_MALFORMED":
      return "pattern";
    case "TIME_ZONE_MISSING":
      return "timezone";
    case "COUNT_OUT_OF_RANGE":
      return "limit";
    case "WINDOW_ENDS_BEFORE_START":
      return "end";
    case "DURATION_OUT_OF_RANGE":
      if (instant === null || instant === undefined) {
        throw new PerennialDefect("SchedulePattern.fireTimes", "core fact missing: the refusal of an instant does not say which one it is for");
      }

      return instant;
    case "TIME_BEFORE_MINIMUM":
    case "TIME_NOT_WHOLE_MICROSECONDS":
    case "TEXT_OF_ANOTHER_KIND":
    case "TEXT_FROM_NEWER_FORMAT":
    case "DURATION_OVER_MAXIMUM":
    case "DURATION_NOT_WHOLE_MICROSECONDS":
    case "OPTION_KEY_UNKNOWN":
    default:
      throw new PerennialDefect("SchedulePattern.fireTimes", `the core refused the arguments with ${code}, a code that none of its checks gives`);
  }
}

/** The refusal of `fireTimes` that the bridge gave. Defect: a refusal with no code or no text. Pure. */
function refusalOfFireTimes({ code, detail, field }: NativeFireTimesOutcome): Err<InvalidCall<FireTimesInvalid>> {
  if (typeof code !== "string" || typeof detail !== "string") {
    throw new PerennialDefect("SchedulePattern.fireTimes", "core fact missing: the refusal of the arguments has no code or no text");
  }

  // SAFETY: `fieldOfFireTimesCode` refuses a text that is none of the codes.
  const refused = code as FireTimesInvalid;

  return refusedFireTimes(refused, fieldOfFireTimesCode(refused, field), detail);
}

function makeSchedulePattern(
  patternDoc: Record<string, unknown> | string,
): SchedulePatternType {
  const patternJson = JSON.stringify(patternDoc);
  const patternText = typeof patternDoc === "string" ? patternDoc : patternJson;

  const pat: SchedulePatternInternal = {
    [brand]: "SchedulePattern",
    _patternJson: patternJson,
    _patternText: patternText,
    fireTimes(options: {
      readonly timezone: string;
      readonly start: Date | Instant;
      readonly end: Date | Instant;
      readonly limit: number;
    }): Ok<readonly Instant[]> | Err<InvalidCall<FireTimesInvalid>> {
      const unknown = unknownOption(options, FIRE_TIMES_KEYS);

      if (unknown !== undefined) {
        return refusedFireTimes(unknown.code, unknown.field, unknown.message);
      }

      if (!Number.isInteger(options.limit) || options.limit < 0 || options.limit > LARGEST_BRIDGE_COUNT) {
        return refusedFireTimes("COUNT_OUT_OF_RANGE", "limit", `limit ${String(options.limit)} is not a whole number from 0 to ${LARGEST_BRIDGE_COUNT}`);
      }

      for (const [field, time] of [["start", options.start], ["end", options.end]] as const) {
        if (Number.isNaN(timeToMicros(time))) {
          return refusedFireTimes("DURATION_OUT_OF_RANGE", field, `${field} is no valid Date`);
        }
      }

      const startUs = exactMicros(options.start);
      const endUs = exactMicros(options.end);

      const res = unwrapSync("scheduleFireTimes", () =>
        getAddon().scheduleFireTimes(
          patternText,
          options.timezone,
          startUs,
          endUs,
          options.limit,
        ),
      );

      if (!res.ok) {
        return refusalOfFireTimes(res);
      }

      if (res.timesUs === null || res.timesUs === undefined) {
        throw new PerennialDefect("SchedulePattern.fireTimes", "core fact missing: the answer holds no fire times");
      }

      return ok(res.timesUs.map((us) => Instant.fromEpochMicroseconds(us)));
    },
  };

  return Object.freeze(pat);
}

export const SchedulePattern: SchedulePatternApi = Object.freeze({
  interval(every: Duration): SchedulePatternType {
    // A part of a second and a sign stand in the text as they are, so the core refuses them and nothing is cut.
    const length = Math.abs(every.microseconds);
    const wholeSeconds = Math.trunc(length / MICROS_PER_SECOND);
    const text = length === wholeSeconds * MICROS_PER_SECOND ? formatIso8601Seconds(wholeSeconds) : fractionalIsoSeconds(length);

    return makeSchedulePattern({ kind: "interval", every: every.microseconds < 0 ? `-${text}` : text });
  },
  hourly(options: { readonly minute: number; readonly second?: number | undefined }): SchedulePatternType {
    requireKnownOptions("SchedulePattern.hourly", options, HOURLY_KEYS);

    return makeSchedulePattern({
      kind: "hourly",
      minute: options.minute,
      second: options.second ?? 0,
    });
  },
  daily(options: { readonly hour: number; readonly minute: number }): SchedulePatternType {
    requireKnownOptions("SchedulePattern.daily", options, DAILY_KEYS);

    return makeSchedulePattern({
      kind: "daily",
      time: formatHms(options.hour, options.minute, 0),
    });
  },
  weekly(options: {
    readonly days: readonly Weekday[];
    readonly hour: number;
    readonly minute: number;
  }): SchedulePatternType {
    requireKnownOptions("SchedulePattern.weekly", options, WEEKLY_KEYS);

    return makeSchedulePattern({
      kind: "weekly",
      weekdays: options.days.map((d) => d.toLowerCase()),
      time: formatHms(options.hour, options.minute, 0),
    });
  },
  monthly(options: {
    readonly day: number;
    readonly hour: number;
    readonly minute: number;
  }): SchedulePatternType {
    requireKnownOptions("SchedulePattern.monthly", options, MONTHLY_KEYS);

    return makeSchedulePattern({
      kind: "monthly",
      day_of_month: options.day,
      time: formatHms(options.hour, options.minute, 0),
    });
  },
  cron(expression: string): SchedulePatternType {
    return makeSchedulePattern(expression);
  },
});

export function Schedule<T extends AnyTaskDefinition | AnyWorkflowDefinition>(
  declaration: ScheduleDeclaration<T>,
): ScheduleType {
  requireKnownOptions(`Schedule ${JSON.stringify(declaration.name)}`, declaration, SCHEDULE_KEYS);

  const sched: ScheduleInternal = {
    [brand]: "Schedule",
    name: declaration.name,
    _target: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ declaration.target as unknown as ScheduleInternal["_target"],
    _input: declaration.input,
    _pattern: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ declaration.pattern as unknown as SchedulePatternInternal,
    _timeZone: declaration.timezone,
    _catchUp: declaration.catchUp,
    _retention: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ declaration.retention as unknown as RetentionInternal | undefined,
    _startWithin: declaration.startWithin,
    _priority: declaration.priority,
    _site: callerSite(),
  };

  return Object.freeze(sched);
}

export function ScheduleSet(declaration: {
  readonly name: string;
  readonly schedules: readonly ScheduleType[];
}): ScheduleSetType {
  requireKnownOptions(`ScheduleSet ${JSON.stringify(declaration.name)}`, declaration, SCHEDULE_SET_KEYS);

  const set: ScheduleSetInternal = {
    [brand]: "ScheduleSet",
    name: declaration.name,
    // SAFETY: a schedule is made by `Schedule`, which builds a `ScheduleInternal`.
    _schedules: [...(declaration.schedules as unknown as ScheduleInternal[])],
    _site: callerSite(),
  };

  return Object.freeze(set);
}

/**
 * The entry of a registry for one item of `tasks` or `workflows`. A definition with no body becomes an implementation
 * whose body member is absent, at the site of the definition. A process that runs bodies (a worker, a test runtime)
 * refuses it with `IMPLEMENTATION_NOT_LISTED`.
 */
function registryEntry<I extends TaskImplementation | WorkflowImplementation>(
  entry: I | AnyTaskDefinition | DatabaseStepTaskDefinition<unknown, unknown, unknown> | AnyWorkflowDefinition,
): I {
  if (!("kind" in entry)) {
    return entry;
  }

  // SAFETY: a definition of a list gives an implementation of the kind of that list; the public type of `Definitions`
  // takes task definitions in `tasks` and workflow definitions in `workflows` only.
  const definition = entry as Parameters<typeof implementImpl>[0];
  const bare = implementImpl(definition, undefined);
  // SAFETY: public branded handle was constructed by this package with its internal metadata.
  const site = (definition as unknown as { readonly _site: SourceSite })._site;

  // SAFETY: `bare` is the implementation of a definition of the list of `entry`, so it is of the kind `I`.
  return Object.freeze({ ...bare, _site: site }) as unknown as I;
}

export function Definitions(bundle: {
  readonly tasks?: readonly (TaskImplementation | AnyTaskDefinition | DatabaseStepTaskDefinition<unknown, unknown, unknown>)[] | undefined;
  readonly workflows?: readonly (WorkflowImplementation | AnyWorkflowDefinition)[] | undefined;
  readonly schedules?: ScheduleSetType | undefined;
  readonly defaultRetention?: RetentionType | undefined;
  readonly cluster?: Cluster | undefined;
}): DefinitionsType {
  requireKnownOptions("Definitions", bundle, DEFINITIONS_KEYS);
  requireKnownOptions("Definitions, cluster", bundle.cluster, CLUSTER_KEYS);

  const defs: DefinitionsInternal = {
    [brand]: "Definitions",
    // SAFETY: a retention is made by `Retention`, which builds a `RetentionInternal`.
    _defaultRetention: (bundle.defaultRetention ?? Retention.days(DEFAULT_RETENTION_DAYS)) as unknown as RetentionInternal,
    _defaultRetentionIsSet: bundle.defaultRetention !== undefined,
    // SAFETY: each entry is an implementation that `implement` made, with its internal metadata.
    _tasks: (bundle.tasks ?? []).map((entry) => registryEntry<TaskImplementation>(entry)) as unknown as TaskImplementationInternal[],
    // SAFETY: each entry is an implementation that `implement` made, with its internal metadata.
    _workflows: (bundle.workflows ?? []).map((entry) => registryEntry<WorkflowImplementation>(entry)) as unknown as WorkflowImplementationInternal[],
    // SAFETY: a schedule set is made by `ScheduleSet`, which builds a `ScheduleSetInternal`.
    _scheduleSet: bundle.schedules as unknown as ScheduleSetInternal | undefined,
    _cluster: bundle.cluster,
    _site: callerSite(),
  };

  return Object.freeze(defs);
}

// Keep unused type imports referenced cleanly if needed.
export type _RefHelpers<I, O, E> = RunEndHookInput<I, O, E> | StepEndHookInput<I, O, E>;

export type Cap = CapType;

export type IdleClose = IdleCloseType;

export type OutputLimit = OutputLimitType;

export type StoredValueLimit = StoredValueLimitType;

export type RunDeadline = RunDeadlineType;

export type Definitions = DefinitionsType;

export type EndHook<H> = EndHookType<H>;

export type Once = OnceType;

export type Patch = PatchType;

export type Queue = QueueType;

export type Retention = RetentionType;

export type Retry<X extends AnyErrorDefinition = never> = RetryType<X>;

export type RunLimit = RunLimitType;

export type Schedule = ScheduleType;

export type ScheduleSet = ScheduleSetType;

export type SchedulePattern = SchedulePatternType;

export { durationToMicros, PROCESS_LOSS_CODES };
