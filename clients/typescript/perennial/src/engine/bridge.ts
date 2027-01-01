// Typed native addon bridge wrapper: loads the addon once (respecting the
// main-thread rule), unwraps NativeEnvelope<T> into values or PerennialDefect,
// and wraps JS callbacks with settleCallbackReturned / settleCallbackThrew.

import { loadAddon } from "../native/load.ts";
import type { CloseOutcome, LoggerName, LogLevel, LogThreshold } from "../api/types.ts";
import type { NativeEnvelope, NativeThrown } from "../native/call/envelope.ts";
import { thrownFacts } from "../thrown-facts.ts";
import type { PanicRule } from "../thrown-errors.ts";
import { LoopTurns, type TurnUse } from "./loop_turns.ts";
import { PerennialDefect } from "./results.ts";

/** The largest count that the bridge reads: an unsigned number of 32 bits. The addon would cut a fraction, wrap a number
 * outside this range and read `NaN` as 0 with no error, so the package refuses such a count before the call. The core
 * judges every smaller bound. */
export const LARGEST_BRIDGE_COUNT = 4_294_967_295;

export interface NativeWireReply {
  readonly answered: boolean;
  readonly meta: Uint8Array;
  readonly values: Uint8Array;
}

export interface NativeCheckProblem {
  readonly code: string;
  readonly severity: string;
  readonly subject: string;
  readonly detail: string;
  readonly locationKind?: string | null | undefined;
  readonly locationFile?: string | null | undefined;
  readonly locationLine?: number | null | undefined;
  readonly locationColumn?: number | null | undefined;
  readonly locationCause?: string | null | undefined;
}

/** The name of a code schedule and the text of its pattern, as the core parses it. */
export interface NativeSchedulePatternText {
  readonly name: string;
  readonly text: string;
}

export interface NativeTextOutcome {
  readonly ok: boolean;
  readonly value?: string | null;
  readonly code?: string | null;
  readonly detail?: string | null;
}

/** The runs that a lost call text names and what they are runs of; `form` says which of the other fields are set. */
export interface NativeLostCallRunsOutcome {
  readonly ok: boolean;
  readonly form?: string | null;
  readonly runs?: readonly string[] | null;
  readonly taskName?: string | null;
  readonly workflowName?: string | null;
  readonly workflowVersion?: number | null;
  readonly workflowForm?: string | null;
  readonly code?: string | null;
  readonly detail?: string | null;
}

/** The facts of a held call text: its verb and what its runs are; `form` says which of the other fields are set. */
export interface NativeDeferredCallOutcome {
  readonly ok: boolean;
  readonly verb?: string | null;
  readonly form?: string | null;
  readonly taskName?: string | null;
  readonly workflowName?: string | null;
  readonly workflowVersion?: number | null;
  readonly workflowForm?: string | null;
  readonly code?: string | null;
  readonly detail?: string | null;
}

/** The name of a held verb on the wire from the core. */
export type DeferredVerbName =
  | "TASK_SEND"
  | "TASK_SEND_KEYED"
  | "TASK_SEND_BATCH"
  | "TASK_SEND_BATCH_KEYED"
  | "TASK_RERUN"
  | "TASK_RERUN_KEYED"
  | "WORKFLOW_START"
  | "WORKFLOW_START_KEYED"
  | "WORKFLOW_START_BATCH"
  | "WORKFLOW_START_BATCH_KEYED"
  | "WORKFLOW_RERUN"
  | "WORKFLOW_RERUN_KEYED"
  | "SIGNAL"
  | "SIGNAL_OR_START";

export interface NativeQuarantineId {
  readonly ok: boolean;
  readonly eventSeq?: bigint | null;
  readonly workflowRunId?: string | null;
  readonly code?: string | null;
  readonly detail?: string | null;
}

export interface NativeWorkerId {
  readonly ok: boolean;
  readonly value?: number | null;
  readonly code?: string | null;
  readonly detail?: string | null;
}

export interface NativeFeedPosition {
  readonly ok: boolean;
  readonly kind?: string | null;
  readonly group?: bigint | null;
  readonly index?: number | null;
  readonly code?: string | null;
  readonly detail?: string | null;
}

/** What a change token names; `kind` is `"STATE"` or `"PUBLISHED"`, the wait that made the token. */
export interface NativeChangeTokenFacts {
  readonly ok: boolean;
  readonly kind?: string | null;
  readonly runUuid?: string | null;
  readonly position?: number | null;
  readonly code?: string | null;
  readonly detail?: string | null;
}

export interface NativeFireTimesOutcome {
  readonly ok: boolean;
  readonly timesUs?: ReadonlyArray<bigint> | null;
  readonly code?: string | null;
  readonly detail?: string | null;
  /** The instant that the core cannot hold: only a refusal with the code `DURATION_OUT_OF_RANGE` names one. */
  readonly field?: "start" | "end" | null;
}

export interface NativeCheckOutcome {
  readonly ok: boolean;
  readonly definitions?: number | null;
  readonly buildersRun?: number | null;
  /** The findings of a check that passed; none for a check that failed. */
  readonly findings?: ReadonlyArray<NativeCheckProblem> | null;
  /** The defaults that each definition uses, of a check that passed; none for a check that failed. */
  readonly defaults?: ReadonlyArray<NativeDefinitionDefaults> | null;
  readonly problems?: ReadonlyArray<NativeCheckProblem> | null;
}

/** One default that a definition uses: the wire text of its option and its value as `check` prints it. */
export interface NativeUsedDefault {
  readonly option: string;
  readonly value: string;
}

/** The defaults that one definition uses: the text of its subject, and at least one default. */
export interface NativeDefinitionDefaults {
  readonly subject: string;
  readonly used: ReadonlyArray<NativeUsedDefault>;
}

export interface NativeResetOutcome {
  readonly kind: string;
  readonly previous?: string | null;
  readonly current?: string | null;
  readonly stored?: string | null;
  readonly message?: string | null;
}

export interface NativeAttemptMeta {
  readonly taskRunId: string;
  readonly taskName: string;
  readonly attempt: number;
  readonly maxAttempts?: number | null;
  readonly operationKey: string;
  readonly workflowRunId?: string | null;
  readonly workerId?: number | null;
  readonly retentionClassId?: number | null;
  readonly fencingToken?: bigint | null;
  readonly originJson?: string | null;
  readonly rootOriginJson?: string | null;
}

export interface NativeStopRequested {
  readonly cause?: string | null;
  readonly requestedAtUs?: bigint | null;
}

export interface NativeDurableContextMeta {
  readonly input: Uint8Array;
  readonly originJson: string;
  readonly rootOriginJson: string;
}

export interface NativeStepParam {
  readonly kind: string;
  readonly textValue?: string | null;
  readonly bytesValue?: Uint8Array | null;
  readonly intValue?: bigint | null;
  readonly floatValue?: number | null;
  readonly boolValue?: boolean | null;
}

export interface NativeStepCell {
  readonly kind: string;
  readonly textValue?: string | null;
  readonly bytesValue?: Uint8Array | null;
  readonly intValue?: bigint | null;
  readonly floatValue?: number | null;
  readonly boolValue?: boolean | null;
}

/** The count of the command of a statement: `ROWS` with `rows`, or `NO_COUNT` for a command that has none. */
export interface NativeCommandCount {
  readonly kind: string;
  readonly rows?: bigint | null;
}

/** An outcome of the kind `ROWS` has `rows` and `count`. */
export interface NativeStepOutcome {
  readonly kind: string;
  readonly rows?: ReadonlyArray<ReadonlyArray<NativeStepCell>> | null;
  readonly count?: NativeCommandCount | null;
  readonly failure?: string | null;
  readonly sqlstate?: string | null;
  readonly refusal?: string | null;
  readonly message?: string | null;
}

export interface NativeCallerParam {
  readonly kind: string;
  readonly boolValue?: boolean | null;
  readonly intValue?: bigint | null;
  readonly textValue?: string | null;
  readonly bytesValue?: Uint8Array | null;
  readonly intArray?: ReadonlyArray<bigint> | null;
  readonly textArray?: ReadonlyArray<string> | null;
  readonly bytesArray?: ReadonlyArray<Uint8Array> | null;
}

export interface NativeCallerColumn {
  readonly name: string;
  readonly valueType: string;
}

export interface NativeCallerStatement {
  readonly name: string;
  readonly sql: string;
  readonly parameters: ReadonlyArray<NativeCallerParam>;
  readonly columns: ReadonlyArray<NativeCallerColumn>;
  readonly "shape": string;
  readonly rowBound: number;
}

export interface NativeCallerCell {
  readonly isNull: boolean;
  readonly boolValue?: boolean | null;
  readonly intValue?: bigint | null;
  readonly textValue?: string | null;
  readonly bytesValue?: Uint8Array | null;
  readonly intArray?: ReadonlyArray<bigint> | null;
  readonly textArray?: ReadonlyArray<string> | null;
  readonly bytesArray?: ReadonlyArray<Uint8Array> | null;
}

export interface NativeCallerAnswer {
  readonly ok: boolean;
  readonly rowsAffected?: bigint | null;
  readonly rows?: ReadonlyArray<ReadonlyArray<NativeCallerCell>> | null;
  readonly sqlstate?: string | null;
  readonly lostConnection?: boolean | null;
  readonly message?: string | null;
}

/** Whose code a body is on the event loop of its process: a task run, or the wake-up of a workflow run (its durable body or
 * its graph builder, or an inline step or a database step that runs inside it). The core names it when that code blocks the
 * loop. */
export type NativeLoopOccupant =
  | { readonly kind: "taskRun"; readonly taskRunId: string }
  | { readonly kind: "wakeUp"; readonly workflowRunId: string };

/** The mark of whose code the loop runs, as the package writes it (`loop_holder.ts`): the memory and the numbers of core
 * `HolderCell`. */
export interface NativeLoopHolderCell {
  /** Words of 32 bits: the state, then the id of the run or the wake-up in four words. */
  readonly memory: ArrayBuffer;
  /** The codes of a state. */
  readonly noRun: number;
  readonly run: number;
  readonly wakeUp: number;
  readonly beingWritten: number;
  /** What a state grows by for each new id. */
  readonly versionStep: number;
}

/** The place of a body in its process. */
export interface NativeBodyPlace {
  readonly occupant: NativeLoopOccupant;
  /** The token of the work of the run or the wake-up of this body; absent or null outside of one. */
  readonly runWorkToken?: bigint | null | undefined;
}

export interface NativeTaskInvocation {
  readonly taskName: string;
  readonly attempt: NativeCoreAttempt;
  readonly input: Uint8Array;
  readonly place: NativeBodyPlace;
}

export interface NativeDbStepInvocation {
  readonly taskName: string;
  readonly tx: NativeCoreStepTx;
  readonly input: Uint8Array;
  readonly place: NativeBodyPlace;
}

export interface NativeTaskAnswer {
  readonly kind: string;
  readonly output?: Uint8Array | null;
  readonly errorCode?: string | null;
  readonly errorMessage?: string | null;
  readonly errorData?: Uint8Array | null;
  readonly message?: string | null;
  /** The call and the outcome kind of a failed body end (`UNHANDLED_FAILED_OUTCOME`, `UNHANDLED_MAYBE_OUTCOME`,
   * `FAILED_OUTCOME_RETURNED`). */
  readonly call?: string | null;
  readonly outcome?: string | null;
  /** The reason code of the returned outcome of a `FAILED_OUTCOME_RETURNED` end. */
  readonly reasonCode?: string | null;
}

export interface NativeDurableInvocation {
  readonly workflowName: string;
  readonly version: number;
  readonly context: NativeCoreDurableContext;
  readonly place: NativeBodyPlace;
}

export interface NativeDurableAnswer {
  readonly kind: string;
  readonly output?: Uint8Array | null;
  readonly errorCode?: string | null;
  readonly errorMessage?: string | null;
  readonly errorData?: Uint8Array | null;
  readonly carry?: Uint8Array | null;
  readonly targetVersion?: number | null;
  readonly commandId?: string | null;
  readonly errorType?: string | null;
  readonly message?: string | null;
  /** The call and the outcome kind of a failed body end (`UNHANDLED_FAILED_OUTCOME`, `UNHANDLED_MAYBE_OUTCOME`,
   * `FAILED_OUTCOME_RETURNED`). */
  readonly call?: string | null;
  readonly outcome?: string | null;
  /** The reason code of the returned outcome of a `FAILED_OUTCOME_RETURNED` end. */
  readonly reasonCode?: string | null;
  /** The record and the declared type of a `RECORD_UNREADABLE` end, and why the record does not decode. */
  readonly record?: string | null;
  readonly declaredType?: string | null;
  readonly cause?: string | null;
}

export interface NativeGraphInvocation {
  readonly workflowName: string;
  readonly version: number;
  readonly input: Uint8Array;
  readonly originJson: string;
  readonly rootOriginJson: string;
  readonly place: NativeBodyPlace;
}

/** The answer of a graph builder: the blueprint text, the message of an error that the builder code threw, or a stored
 * input that does not decode into the input type (then no builder code ran). */
export type NativeGraphAnswer =
  | { readonly kind: "BLUEPRINT"; readonly blueprintJson: string }
  | { readonly kind: "RAISED"; readonly message: string }
  | { readonly kind: "INPUT_UNREADABLE"; readonly declaredType: string; readonly cause: string };

export interface NativeChildHookInvocation {
  readonly hookName: string;
  readonly processKind: string;
}

export interface NativeChildHookAnswer {
  readonly ok: boolean;
  readonly cause?: string | null;
}

/** The answer to the ask for one more thread seat. `refused`: why it cannot start; absent when it is ready. */
export interface NativeSeatStartAnswer {
  readonly refused?: string;
}

export interface NativeCodecArg {
  readonly op: string;
  readonly data: Uint8Array;
  readonly role: string;
  readonly root: string;
}

export interface NativeCodecAnswer {
  readonly erased: boolean;
  readonly data?: Uint8Array | null;
}

export interface NativeTypeCheckArg {
  readonly ownerKey: string;
  readonly stored: Uint8Array;
}

export interface NativeTypeCheckAnswer {
  readonly ok: boolean;
  readonly detail?: string | null;
}

export interface NativeNoticeInvocation {
  readonly handlerName: string;
  readonly eventJson: string;
}

export interface NativeNoticeAnswer {
  readonly ok: boolean;
  readonly message?: string | null;
}

export interface NativeHostCallbacks {
  readonly taskBody?: (callId: bigint, arg: NativeTaskInvocation) => void;
  readonly dbStepBody?: (callId: bigint, arg: NativeDbStepInvocation) => void;
  readonly durableBody?: (callId: bigint, arg: NativeDurableInvocation) => void;
  readonly graphBuilder?: (callId: bigint, arg: NativeGraphInvocation) => void;
  readonly childStartHook?: (callId: bigint, arg: NativeChildHookInvocation) => void;
  readonly valueCodec?: (callId: bigint, arg: NativeCodecArg) => void;
  readonly typeCheck?: (callId: bigint, arg: NativeTypeCheckArg) => void;
  /** Starts one worker-thread seat; its answer comes when the seat is ready or cannot start. */
  readonly startSeat?: (callId: bigint, arg: undefined) => void;
}

/** What came first for an attempt whose body returned. `ENTERED`: the return, so the timeout of the attempt no longer
 * applies. `ALREADY_STOPPED`: its timeout, a cancel or a lost claim, so the core drops what the body returned. */
export type NativeEndPathAnswer = "ENTERED" | "ALREADY_STOPPED";

/** What ended the wait for a stop request of an attempt: a stop request, or the end of the body. */
export type NativeStopWaitEnd = "STOP_REQUESTED" | "BODY_ENDED";

export interface NativeCoreAttempt {
  metadata(): NativeEnvelope<NativeAttemptMeta>;
  stopRequest(): NativeEnvelope<NativeStopRequested | null>;
  /** Settles when a stop request reaches the attempt, or when `endStopWait` says that the body ended. Called at most
   * once. */
  waitStopRequest(): Promise<NativeEnvelope<NativeStopWaitEnd>>;
  /** The body ended: `waitStopRequest` settles with `BODY_ENDED`. */
  endStopWait(): NativeEnvelope<undefined>;
  /** The body returned a value or an error. The answer comes later in a seat worker, which asks its main thread. */
  enterEndPath(): NativeEnvelope<NativeEndPathAnswer> | Promise<NativeEnvelope<NativeEndPathAnswer>>;
  /** One piece of the encode of the result is done, after `enterEndPath` answered `ENTERED`. A run that shows no progress
   * after its return is ended. */
  endPathStep(): NativeEnvelope<undefined>;
  runWire(meta: Uint8Array, values: Uint8Array): Promise<NativeEnvelope<NativeWireReply>>;
}

export interface NativeCoreDurableContext {
  metadata(): NativeEnvelope<NativeDurableContextMeta>;
  dispatchWire(meta: Uint8Array, values: Uint8Array): Promise<NativeEnvelope<NativeWireReply>>;
  segmentStepsLeft(): NativeEnvelope<NativeWireReply>;
  newSegment(meta: Uint8Array, values: Uint8Array): NativeEnvelope<NativeWireReply>;
}

export interface NativeCoreStepTx {
  executeStatement(
    sql: string,
    params: ReadonlyArray<NativeStepParam>,
  ): Promise<NativeEnvelope<NativeStepOutcome>>;
  runCallerWire(meta: Uint8Array, values: Uint8Array): Promise<NativeEnvelope<NativeWireReply>>;
}

export interface NativeCoreStopSignal {
  cancel(): NativeEnvelope<undefined>;
  isCancelled(): NativeEnvelope<boolean>;
}

export interface NativeServeOutcome {
  readonly ok: boolean;
  readonly cause?: string | null;
  readonly stoppedAtUs?: bigint | null;
  readonly refusalMeta?: Uint8Array | null;
}

export interface NativeCoreClient {
  /** The same client with `micros` as the `giveUpAfter` of its app calls. */
  withGiveUpAfter(micros: bigint): NativeEnvelope<NativeCoreClient>;
  runWire(meta: Uint8Array, values: Uint8Array): Promise<NativeEnvelope<NativeWireReply>>;
  runCallerWire(
    meta: Uint8Array,
    values: Uint8Array,
    executeStatement: (callId: bigint, arg: NativeCallerStatement) => void,
  ): Promise<NativeEnvelope<NativeWireReply>>;
  registerNoticeHandler(
    name: string,
    handler: (callId: bigint, arg: NativeNoticeInvocation) => void,
  ): NativeEnvelope<undefined>;
  lostWorkerLine(): NativeEnvelope<string | null>;
  oldestTransactionLine(): Promise<NativeEnvelope<string>>;
  configFindings(): NativeEnvelope<ReadonlyArray<NativeCheckProblem>>;
  serve(stopSignal: NativeCoreStopSignal): Promise<NativeEnvelope<NativeServeOutcome>>;
  close(): Promise<NativeEnvelope<CloseOutcome>>;
}

export interface NativeClientCreateOutcome {
  readonly ok: boolean;
  readonly client?: NativeCoreClient | null;
  readonly problems?: ReadonlyArray<NativeCheckProblem> | null;
}

export interface NativeReplayQuarantineGroup {
  readonly workflowName: string;
  readonly workflowVersion: number;
  readonly firstDifference: string;
  readonly runs: ReadonlyArray<string>;
  readonly total: number;
}

export interface NativeReplayCouldNotTestGroup {
  readonly workflowName: string;
  readonly workflowVersion: number;
  readonly step?: number | null;
  readonly reason: string;
  readonly runs: ReadonlyArray<string>;
  readonly total: number;
}

export interface NativeReplayOutcome {
  readonly ok: boolean;
  readonly tested?: number | null;
  readonly notTested?: number | null;
  readonly groups?: ReadonlyArray<NativeReplayQuarantineGroup> | null;
  readonly couldNotTest?: ReadonlyArray<NativeReplayCouldNotTestGroup> | null;
  readonly refusalMeta?: Uint8Array | null;
}

export interface NativeCoreTestRuntime {
  app(): NativeEnvelope<NativeCoreClient>;
  runWire(meta: Uint8Array, values: Uint8Array): Promise<NativeEnvelope<NativeWireReply>>;
  crashAt(point: string): NativeEnvelope<undefined>;
  loseNextReply(call: string): NativeEnvelope<undefined>;
  loseReplyUntilGiveUp(call: string): NativeEnvelope<undefined>;
  faultsNotMet(): NativeEnvelope<string | null | undefined>;
  withBody(
    taskName: string,
    body: (callId: bigint, arg: NativeTaskInvocation) => void,
  ): NativeEnvelope<undefined>;
  withDatabaseStepBody(
    taskName: string,
    body: (callId: bigint, arg: NativeDbStepInvocation) => void,
  ): NativeEnvelope<undefined>;
  replayTest(maxRuns: number): Promise<NativeEnvelope<NativeReplayOutcome>>;
  deploy(
    deployManifestJson: string,
    durableBody?: ((callId: bigint, arg: NativeDurableInvocation) => void) | null,
    graphBuilder?: ((callId: bigint, arg: NativeGraphInvocation) => void) | null,
  ): NativeEnvelope<undefined>;
  close(): Promise<NativeEnvelope<undefined>>;
}

export interface NativeTestRuntimeCreateOutcome {
  readonly ok: boolean;
  readonly runtime?: NativeCoreTestRuntime | null;
  readonly kind?: string | null;
  readonly problems?: ReadonlyArray<NativeCheckProblem> | null;
  readonly refusalMeta?: Uint8Array | null;
}

export interface NativeWebHeader {
  readonly name: string;
  readonly value: string;
}

/** What the program says about a request before the core serves it. */
export type NativeWebVerdict = "ALLOWED" | "REFUSED" | "NOT_ASKED";

export interface NativeWebRequest {
  readonly method: string;
  readonly path: string;
  readonly rawQuery?: string;
  readonly intentHeader?: string;
  readonly contentType?: string;
  readonly host?: string;
  readonly body: Uint8Array;
  readonly basePath: string;
  readonly viewVerdict: NativeWebVerdict;
  readonly actVerdict: NativeWebVerdict;
}

export interface NativeWebResponse {
  readonly status: number;
  readonly headers: ReadonlyArray<NativeWebHeader>;
  readonly body: Uint8Array;
}

export interface NativeRouteAccess {
  readonly kind: string;
}

export interface NativeSegmentLimit {
  readonly name: string;
  readonly version: number;
  readonly stepLimit: number;
}

/** The options of the page of the web UI. */
export interface NativeWebPage {
  readonly traceLink?: string;
  readonly styleSheetUrl?: string;
}

export interface NativeCoreWebHandler {
  maxRequestBodyBytes(): NativeEnvelope<number>;
  /** The headers of an answer that the client gives itself. */
  headersOfOwnAnswers(): NativeEnvelope<ReadonlyArray<NativeWebHeader>>;
  pathBelowMount(path: string, basePath: string): NativeEnvelope<string>;
  routeAccess(method: string, path: string): NativeEnvelope<NativeRouteAccess>;
  /** The answer to a request whose access rule could not decide. The log gets `cause`. */
  answerToAFailedRule(cause: string): Promise<NativeEnvelope<NativeWebResponse>>;
  handle(request: NativeWebRequest): Promise<NativeEnvelope<NativeWebResponse>>;
}

export interface NativeChildMode {
  readonly mode: string;
  readonly socketFd?: number | null;
  readonly workerPid?: number | null;
  readonly error?: string | null;
  /** The exit code of a child that cannot use its arguments. */
  readonly badArgumentsExitCode: number;
}

/** What became of the report of a child that cannot serve (`reportBootFailure`). */
export interface NativeBootFailureReport {
  /** The code that the process must end with. */
  readonly exitCode: number;
  /** Why the worker gets no cause. Absent: the worker gets it. */
  readonly notSent?: string | null;
}

/** The codes with which the package ends a child itself (`childExitCodes`). */
export interface NativeChildExitCodes {
  /** A child that cannot serve: its boot failed. */
  readonly bootFailed: number;
  /** A defect of Perennial beside the child host. It depends on whether a body of a run began in this child. */
  readonly hostDefect: number;
}

/** What a run answered to the registration of one piece of host-held work. */
export type NativeHostWorkRegistration =
  /** The run waits for the piece until `hostWorkEnd`. */
  | { readonly kind: "registered"; readonly pieceId: bigint }
  /** The run is being stopped: it takes no new piece. */
  | { readonly kind: "runEnding" }
  /** The run holds the most pieces that one run may hold (`hostWorkBound`). */
  | { readonly kind: "tooMuchWork" }
  /** The body settled and every piece ended before: the run waits for nothing any more. */
  | { readonly kind: "runOver" };

export interface BridgeAddon {
  readonly CoreStopSignal: new () => NativeCoreStopSignal;
  settleCallbackReturned<T>(callId: bigint, value: T): NativeEnvelope<string>;
  settleCallbackThrew(callId: bigint, name: string, message: string): NativeEnvelope<string>;
  takeCallback(callId: bigint): NativeEnvelope<"settled" | "unknownCall">;
  setPanicRule(rule: PanicRule): NativeEnvelope<undefined>;
  createCoreClient(
    configJson: string,
    definitionsBundleJson: string,
    codeManifestJson: string,
    callbacks?: NativeHostCallbacks | null,
  ): NativeEnvelope<NativeClientCreateOutcome>;
  checkDefinitionsStatic(
    definitionsBundleJson: string,
    registeredTaskNames: ReadonlyArray<string>,
    registeredBlockingTaskNames: ReadonlyArray<string>,
    registeredDbStepNames: ReadonlyArray<string>,
    registeredDurableKeys: ReadonlyArray<string>,
    registeredGraphKeys: ReadonlyArray<string>,
  ): NativeEnvelope<NativeCheckOutcome>;
  checkExitCodeOfListed(problems: number, findings: number): NativeEnvelope<number>;
  checkExitCodeNamed(name: string): NativeEnvelope<number>;
  workerExitCodeNamed(name: string): NativeEnvelope<number>;
  renderStaticCheckReport(
    ok: boolean,
    definitions: number,
    buildersRun: number,
    problems: readonly NativeCheckProblem[],
    defaults: ReadonlyArray<{ readonly subject: string; readonly option: string; readonly value: string }>,
    lostWorkerLine: string | null,
  ): NativeEnvelope<{
    readonly lines: ReadonlyArray<{ readonly stream: string; readonly text: string }>;
    readonly exitCode: number;
  }>;
  renderLiveCheckReport(
    kind: string,
    installation: string | null | undefined,
    oldestTransactionLine: string | null | undefined,
    staticFindings: readonly NativeCheckProblem[],
    liveProblems: readonly NativeCheckProblem[],
    errorCode?: string | null | undefined,
    errorDetail?: string | null | undefined,
  ): NativeEnvelope<{
    readonly lines: ReadonlyArray<{ readonly stream: string; readonly text: string }>;
    readonly exitCode: number;
  }>;
  createTestRuntime(
    definitionsBundleJson: string,
    codeManifestJson: string,
    callbacks: NativeHostCallbacks | null,
    url: string,
    wakeUpCrashLimit?: number | null,
    giveUpAfterMicros?: number | null,
  ): Promise<NativeEnvelope<NativeTestRuntimeCreateOutcome>>;
  /** `hosts`: the host names that the web UI serves; `null`: every host. */
  createWebHandler(
    client: NativeCoreClient,
    hosts: readonly string[] | null,
    allowCommands: boolean,
    page: NativeWebPage,
    segmentLimits: ReadonlyArray<NativeSegmentLimit>,
  ): NativeEnvelope<NativeCoreWebHandler>;
  parseTaskRunId(text: string): NativeEnvelope<NativeTextOutcome>;
  formatTaskRunId(uuidText: string): NativeEnvelope<NativeTextOutcome>;
  parseWorkflowRunId(text: string): NativeEnvelope<NativeTextOutcome>;
  formatWorkflowRunId(uuidText: string): NativeEnvelope<NativeTextOutcome>;
  parseQuarantineId(text: string): NativeEnvelope<NativeQuarantineId>;
  formatQuarantineId(
    eventSeq: bigint,
    workflowRunId?: string | null,
  ): NativeEnvelope<NativeTextOutcome>;
  parseWorkerId(text: string): NativeEnvelope<NativeWorkerId>;
  formatWorkerId(value: number): NativeEnvelope<NativeTextOutcome>;
  parseChildProcessIncidentId(text: string): NativeEnvelope<NativeTextOutcome>;
  formatChildProcessIncidentId(value: bigint): NativeEnvelope<NativeTextOutcome>;
  parseFeedPosition(text: string): NativeEnvelope<NativeFeedPosition>;
  formatFeedPosition(
    kind: string,
    group: bigint,
    index: number,
  ): NativeEnvelope<NativeTextOutcome>;
  parseChangeToken(text: string): NativeEnvelope<NativeTextOutcome>;
  changeTokenFacts(text: string): NativeEnvelope<NativeChangeTokenFacts>;
  formatStateChangeToken(runUuid: string, stateChangeSeq: number): NativeEnvelope<NativeTextOutcome>;
  formatPublishedChangeToken(
    runUuid: string,
    valueNameId: number,
    publishCount: number,
  ): NativeEnvelope<NativeTextOutcome>;
  parsePageCursor(text: string): NativeEnvelope<NativeTextOutcome>;
  parseTraceLink(text: string): NativeEnvelope<NativeTextOutcome>;
  parseDeferredCall(text: string): NativeEnvelope<NativeDeferredCallOutcome>;
  heldCallId(text: string): NativeEnvelope<NativeTextOutcome>;
  lostCallSubtag(text: string): NativeEnvelope<NativeTextOutcome>;
  /** Whether the call had an idempotency key: `KEYED` or `UNKEYED`. */
  lostCallKey(text: string): NativeEnvelope<NativeTextOutcome>;
  lostCallRuns(text: string): NativeEnvelope<NativeLostCallRunsOutcome>;
  scheduleFireTimes(
    patternJson: string,
    timeZone: string,
    startUs: bigint,
    endUs: bigint,
    limit: number,
  ): NativeEnvelope<NativeFireTimesOutcome>;
  schedulePatternProblems(
    schedules: ReadonlyArray<NativeSchedulePatternText>,
  ): NativeEnvelope<ReadonlyArray<NativeCheckProblem>>;
  parseGraphBlueprintData(text: string): NativeEnvelope<NativeTextOutcome>;
  storedStepOptions(retryJson: string, timeoutMicros: number): NativeEnvelope<NativeTextOutcome>;
  baselineSqlFileTexts(): NativeEnvelope<ReadonlyArray<string>>;
  resetInstallationAsync(
    databaseConfigJson: string,
    currentId: string,
  ): Promise<NativeEnvelope<NativeResetOutcome>>;
  childMode(argv: ReadonlyArray<string>): NativeEnvelope<NativeChildMode>;
  markChildProcess(): NativeEnvelope<undefined>;
  childHostStarted(): NativeEnvelope<boolean>;
  childExitCodes(): NativeEnvelope<NativeChildExitCodes>;
  reportBootFailure(socketFd: number, errno: string | null, errorName: string, detail: string): NativeEnvelope<NativeBootFailureReport>;
  setLogFormat(format: NativeLogFormat): NativeEnvelope<undefined>;
  setLogLevels(levels: NativeLogLevels): NativeEnvelope<undefined>;
  setDefaultLogLevel(level: LogThreshold): NativeEnvelope<undefined>;
  setLogSink(sink: (records: readonly NativeLogRecord[]) => boolean): NativeEnvelope<undefined>;
  resetLogSink(): NativeEnvelope<undefined>;
  serveChild(
    socketFd: number,
    workerPid: number,
    client: NativeCoreClient,
    codeManifestJson: string,
    callbacks: NativeHostCallbacks | null,
    noticeHandlerNames: ReadonlyArray<string>,
    noticeHandlerCallback: ((callId: bigint, arg: NativeNoticeInvocation) => void) | null,
    flushBoundMs: number,
    hostname?: string | null,
  ): Promise<NativeEnvelope<number>>;
  loopTurned(): NativeEnvelope<undefined>;
  /** The memory of the mark of whose code the loop runs. `CLIENT_DEFECT` before the serve, which makes the loop. */
  loopHolder(): NativeEnvelope<NativeLoopHolderCell>;
  setHostWorkStop(stop: (runToken: bigint, pieceId: bigint) => void): NativeEnvelope<undefined>;
  hostWorkBound(): NativeEnvelope<number>;
  hostWorkRegister(runToken: bigint, name: string): NativeEnvelope<NativeHostWorkRegistration>;
  hostWorkEnd(runToken: bigint, pieceId: bigint): NativeEnvelope<undefined>;
  endPathEnter(): NativeEnvelope<undefined>;
  endPathLeave(): NativeEnvelope<undefined>;
  userCodeEnter(): NativeEnvelope<undefined>;
  userCodeLeave(): NativeEnvelope<undefined>;
  endAtMemoryLimit(boundMb: number, measuredMb: number): never;
  /** Ends this child at once with the core's code `SEAT_LOST` (85): a seat was lost while the child held runs. */
  endAtSeatLoss(cause: string): never;
  /** Ends this child at once with the core's code `CORE_STOPPED` (80): the seat protocol broke while a seat held a run, a
   * defect that blames no run. */
  endAtSeatDefect(cause: string): never;
  /** Takes a lost idle seat out of the count of the ready seats. */
  idleSeatLost(): NativeEnvelope<undefined>;
  /** Notes that a run is posted to a seat of this child, so a body begins here: a later defect of Perennial ends the
   * child with its own code and blames a lone run of a fresh child; before it, the child ends with
   * `DEFECT_BEFORE_ANY_BODY` (86) and blames none. */
  noteABodyBegan(): NativeEnvelope<undefined>;
  /** Ends this child at once, before it is ready, with the core's code `BAD_ARGUMENTS` (73): its seats cannot start. */
  endAtSeatSetupRefused(cause: string): never;
  /** Shared compiled type plan and byte checker in the core. */
  readonly NativeTypePlan: NativeTypePlanStatic;
}

/** A check that passed. */
export interface NativeCheckPassed {
  readonly ok: true;
  /** The places that `JSON.parse` does not keep. Absent when there is none. */
  readonly hazardsBuf?: Uint8Array;
  /** The member names that `hazardsBuf` and `splits` name by index. Absent when both are. */
  readonly pathKeys?: readonly string[];
  /** The split points for a parse in ranges. Absent when there is none. */
  readonly splits?: Uint32Array;
  /** Present when an object of the text has its members in another order than its schema. */
  readonly otherMemberOrder?: true;
}

/** The bytes are no strict JSON text. */
export type NativeStrictJsonRefusal =
  | {
      readonly ok: false;
      readonly code:
        | "NOT_UTF8"
        | "BYTES_NOT_JSON"
        | "LONE_SURROGATE"
        | "NON_STANDARD_CONSTANT"
        | "NON_FINITE_FLOAT"
        | "INTEGER_TOO_LONG"
        | "TOO_DEEP"
        | "ENGINE_KEY";
      readonly reason: string;
    }
  | { readonly ok: false; readonly code: "DUPLICATE_KEY"; readonly reason: string; readonly byteOffset: number };

/** The bytes are strict JSON text that does not fit the plan. `nodeId` is the node of the plan that refused. */
export type NativeTypeRefusal =
  | {
      readonly ok: false;
      readonly code: "MEMBER_MISSING";
      readonly path: string;
      readonly nodeId: number;
      readonly member: string;
    }
  | {
      readonly ok: false;
      readonly code: "NO_UNION_BRANCH";
      readonly path: string;
      readonly nodeId: number;
      readonly ambiguous: boolean;
    }
  | {
      readonly ok: false;
      readonly code: "WRONG_KIND" | "VALUE_REFUSED" | "MEMBER_NOT_IN_TYPE";
      readonly path: string;
      readonly nodeId: number;
    };

/** Compact answer of `NativeTypePlan.checkBytesPacked` and `NativeCheckStepper.step`. */
export type NativePackedCheckResult = NativeCheckPassed | NativeStrictJsonRefusal | NativeTypeRefusal;

/** Time-budgeted resumable byte checker over a caller-held `Uint8Array`. */
export interface NativeCheckStepperHandle {
  step(stored: Uint8Array, budgetUs?: number | null): NativePackedCheckResult | null;
}

/** Immutable compiled type plan handle held per TypeScript `Schema`. */
export interface NativeTypePlanHandle {
  readonly nodeCount: number;
  checkBytesPacked(
    stored: Uint8Array,
    mode?: string | null,
    emitIntegralFloatInAny?: boolean | null,
  ): NativePackedCheckResult;
  startCheckPacked(
    expectedLen: number,
    rangeMaximum: number,
    mode?: string | null,
    emitIntegralFloatInAny?: boolean | null,
  ): NativeCheckStepperHandle;
}

export interface NativeTypePlanStatic {
  compile(descJson: string): NativeTypePlanHandle;
}

/** The format of the stderr lines of the core log records, as the addon names it: text, or one JSON object per line. */
export type NativeLogFormat = "textLogs" | "jsonLogs";

/** The thresholds as the addon takes them: a default for every logger, then one for each named logger. */
export interface NativeLogLevels {
  readonly defaultLevel: LogThreshold;
  readonly loggers: ReadonlyArray<{ readonly logger: LoggerName; readonly level: LogThreshold }>;
}

/** One core log record, as the addon gives it to the sink. */
export interface NativeLogRecord {
  readonly logger: LoggerName;
  readonly level: LogLevel;
  readonly message: string;
  readonly fields: ReadonlyArray<{
    readonly name: string;
    readonly value:
      | { readonly kind: "flag"; readonly value: boolean }
      | { readonly kind: "integer"; readonly value: bigint }
      | { readonly kind: "float"; readonly value: number }
      | { readonly kind: "text"; readonly text: string };
  }>;
  readonly epochMicros: bigint;
  readonly thread: string;
  readonly source: { readonly kind: "known"; readonly file: string; readonly line: number } | { readonly kind: "unknown" };
}

let cachedAddon: BridgeAddon | null = null;

/** Return the loaded native addon, throwing `PerennialDefect` if unavailable. */
export function getAddon(): BridgeAddon {
  if (cachedAddon !== null) {
    return cachedAddon;
  }

  // The first load of the process is kept: a test that loaded the dev addon first (`tests/support/dev_addon_preload.ts`) is answered here.
  const loaded = loadAddon();

  if (loaded.kind !== "loaded") {
    const cause =
      loaded.kind === "outsideMainThread"
        ? `native addon cannot load on worker_threads isolate ${loaded.threadId}`
        : loaded.kind === "platformUnsupported"
          ? `unsupported platform ${loaded.host}`
          : `failed to load native addon: ${loaded.cause}`;

    throw new PerennialDefect("perennial.native", cause);
  }

  // SAFETY: verified by bridge/index.d.ts and native declaration tests.
  cachedAddon = loaded.exports as BridgeAddon;

  return cachedAddon;
}

function defectFromThrown(thrown: NativeThrown): PerennialDefect {
  switch (thrown.code) {
    case "CORE_STOPPED":
      return new PerennialDefect(thrown.subject, `core stopped: ${thrown.cause}`);
    case "RUNTIME_START_FAILED":
      return new PerennialDefect("perennial.runtime", thrown.cause);
    case "FORKED_AFTER_CORE_START":
      return new PerennialDefect(
        "perennial.process",
        `forked after core start (core pid ${thrown.corePid}, child pid ${thrown.thisPid})`,
      );
    case "MANIFEST_REFUSED":
      return new PerennialDefect(thrown.fieldPath, thrown.cause);
    case "PANIC_RULE_FIXED":
      return new PerennialDefect("perennial.panic_rule", `panic rule already fixed to ${thrown.current}`);
    case "CORE_PANIC":
      return new PerennialDefect(thrown.subject, thrown.cause);
    case "CLIENT_DEFECT":
      return new PerennialDefect(thrown.subject, thrown.rule);
  }
}

/** Unwrap a synchronous `NativeEnvelope<T>`, throwing `PerennialDefect` on thrown codes. */
export function unwrapSync<T>(subject: string, call: () => NativeEnvelope<T>): T {
  let envelope: NativeEnvelope<T>;

  try {
    envelope = call();
  } catch (err) {
    throw new PerennialDefect(subject, err instanceof Error ? err.message : String(err));
  }

  if (envelope.kind === "value") {
    return envelope.value;
  }

  throw defectFromThrown(envelope.thrown);
}

/**
 * The value of an async call of the addon. In a served child the answer takes a turn of the event loop: the answers that come
 * together set one body going in each turn. An answer that comes alone goes on at once.
 */
export async function unwrapAsync<T>(
  subject: string,
  call: () => NativeEnvelope<T> | Promise<NativeEnvelope<T>>,
): Promise<T> {
  const envelope = await envelopeOf(subject, call);
  const turn = answersTakeTurns ? loopTurns.take() : undefined;

  if (turn !== undefined) {
    await turn;
  }

  return valueOf(envelope);
}

/** `unwrapAsync` for an answer that never waits for a turn: a stop request, the end of a body, the end of the serve, and a call
 * on an open transaction. A wait would hold that transaction and its connection; the connections bound how many of these
 * answers come together. */
export async function unwrapAsyncAtOnce<T>(
  subject: string,
  call: () => NativeEnvelope<T> | Promise<NativeEnvelope<T>>,
): Promise<T> {
  return valueOf(await envelopeOf(subject, call));
}

async function envelopeOf<T>(
  subject: string,
  call: () => NativeEnvelope<T> | Promise<NativeEnvelope<T>>,
): Promise<NativeEnvelope<T>> {
  try {
    return await call();
  } catch (err) {
    throw new PerennialDefect(subject, err instanceof Error ? err.message : String(err));
  }
}

function valueOf<T>(envelope: NativeEnvelope<T>): T {
  if (envelope.kind === "value") {
    return envelope.value;
  }

  throw defectFromThrown(envelope.thrown);
}

/**
 * Wrap a sync or async JS callback so it settles via `settleCallbackReturned`
 * or `settleCallbackThrew` and never throws into Node-API. A call that the core
 * ended before this thread took it (its attempt ended while another body held
 * the thread) does not run `fn`.
 */
export function wrapNativeCallback<Arg, Ans>(
  fn: (arg: Arg) => Ans | PromiseLike<Ans>,
): (callId: bigint, arg: Arg) => void {
  const call = settledCall(fn);

  return (callId: bigint, arg: Arg): void => {
    call(callId, arg);
  };
}

/** The turns of the event loop of this thread. */
const loopTurns = new LoopTurns();

/** A later turn of the event loop of this thread, behind the bodies that wait to begin or to go on. */
export function laterLoopTurn(showProgress?: () => void): Promise<void> {
  return loopTurns.later(showProgress);
}

/** Whether the answers of calls take turns of the loop: only on the main thread of a served child, where the worker watches the
 * loop. The code of an app beside it gets its answers as they come. */
let answersTakeTurns = false;

/** This thread serves a child from now on: each answer to a call of a body takes a turn of the loop (`unwrapAsync`). */
export function takeTurnsForAnswers(): void {
  answersTakeTurns = true;
}

/**
 * `wrapNativeCallback` for the code of an app that the core starts for a run: `fn` starts in a turn of the event loop in which
 * no other body starts. A call that the core ended while it waited for its turn does not run `fn`.
 */
export function wrapBodyCallback<Arg, Ans>(
  fn: (arg: Arg) => Ans | PromiseLike<Ans>,
): (callId: bigint, arg: Arg) => void {
  const call = settledCall(fn);

  return (callId: bigint, arg: Arg): void => {
    loopTurns.add(() => call(callId, arg));
  };
}

/** The call of `fn` for `wrapNativeCallback`, which says whether it started `fn`. */
function settledCall<Arg, Ans>(
  fn: (arg: Arg) => Ans | PromiseLike<Ans>,
): (callId: bigint, arg: Arg) => TurnUse {
  const addon = getAddon();

  return (callId: bigint, arg: Arg): TurnUse => {
    const settleErr = (cause: unknown): void => {
      // Both are texts for every thrown value: a settle call that fails would leave the core waiting with no bound.
      const { name, message } = thrownFacts(cause);

      try {
        addon.settleCallbackThrew(callId, name, message);
      } catch {
        // Never throw into Node-API.
      }
    };

    let result: Ans | PromiseLike<Ans>;

    try {
      if (unwrapSync("takeCallback", () => addon.takeCallback(callId)) === "unknownCall") {
        return "NOT_TAKEN";
      }

      result = fn(arg);
    } catch (cause) {
      settleErr(cause);

      return "TAKEN";
    }

    if (
      result !== null &&
      typeof result === "object" &&
      "then" in result &&
      typeof (/* SAFETY: unanswered/refusal branch returned earlier; remaining value matches the wire answer. */ result as PromiseLike<Ans>).then === "function"
    ) {
      Promise.resolve(result).then(
        (value) => {
          try {
            addon.settleCallbackReturned(callId, value);
          } catch (cause) {
            settleErr(cause);
          }
        },
        (cause: unknown) => {
          settleErr(cause);
        },
      );

      return "TAKEN";
    }

    try {
      addon.settleCallbackReturned(callId, /* SAFETY: unanswered/refusal branch returned earlier; remaining value matches the wire answer. */ result as Ans);
    } catch (cause) {
      settleErr(cause);
    }

    return "TAKEN";
  };
}
