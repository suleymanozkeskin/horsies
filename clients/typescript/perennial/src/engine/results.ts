// Results (`ok`, `err`), `PerennialDefect`, `PROCESS_LOSS_CODES`, `TIMEOUT_CODES`, `OutcomeUnknown`,
// and wire refusal-record decoding into the closed 60-member v9 `Refusal` union.

import { PerennialDefect } from "../defect.ts";
import { type BuiltInCode, PROCESS_LOSS_CODES as CORE_PROCESS_LOSS_CODES, TIMEOUT_CODES as CORE_TIMEOUT_CODES } from "../_catalog/catalog.ts";
import { decodeRefusalRecord } from "../_catalog/wire_common.ts";
import type { DomainRefusalRecord, RefusalRecord, WireJson, WireJsonObject } from "../_catalog/wire_common.ts";
import { makeErr, makeOk } from "../api/outcomes.ts";
import { runEndKindOf } from "./end_kind.ts";
import { isAnyReasonCode } from "./reason_codes.ts";
import type { SchemaFailure } from "./schema.ts";
import type {
  RetryableBuiltInCode,
  CallerTransactionCode,
  CallName,
  DeployCode,
  DeployError,
  Err,
  FeedPosition,
  BatchItemRefused,
  InvalidCall,
  InvalidCallCode,
  NameKind,
  NamedTarget,
  Ok,
  ReplyLost,
  RepeatRefusalCode,
  LostReply,
  WhyUnknown,
  LostReplyRetry,
  ParseLostInvalid,
  Reason,
  ReasonSubject,
  QuarantineId,
  RunAlreadyEnded,
  RunEndKind,
  SchemaVersions,
  TaskRunId,
  TaskRunStateCode,
  TransientCode,
  WorkflowRunId,
  WorkflowRunStateCode,
} from "./types.ts";
import { Instant } from "./value_kinds.ts";

export { PerennialDefect };

/** The code of a read whose stored value does not decode: `RUN_ERROR_CODE_UNKNOWN` for an error that the definition of
 * the reader does not declare, `RUN_VALUE_UNREADABLE` for any other value that does not fit its declared type. */
type ValueUnreadableCode = "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN";

function valueUnreadableCodeOf(failure: SchemaFailure): ValueUnreadableCode {
  switch (failure.kind) {
    case "ERROR_CODE_NOT_DECLARED":
      return "RUN_ERROR_CODE_UNKNOWN";
    case "VALUE_DOES_NOT_FIT":
    case "VALUE_NOT_STORABLE":
    case "MEMBER_MISSING":
    case "BYTES_NOT_JSON":
    case "HOOK_INPUT_MALFORMED":
    case "ERROR_DATA_NOT_STORED":
    case "VALUE_TOO_LARGE":
      return "RUN_VALUE_UNREADABLE";
    case "TEXT_ABOVE_LIMIT":
      throw new PerennialDefect("the read of a stored value", `a read has no text limit: ${failure.message}`);
  }
}

/** The reason of a read whose stored value does not decode into the declared type. The value in the database is
 * unchanged; a deployment change (a type that fits it, a definition that declares the error) lets the same read work. */
export function makeValueUnreadable(call: CallName, failure: SchemaFailure): DeployError<ValueUnreadableCode> {
  return unreadable(call, valueUnreadableCodeOf(failure), failure.message);
}

/** The reason of a read whose stored value does not decode, for a read that knows no declared error. */
export function makeRunValueUnreadable(call: CallName, detail: string): DeployError<"RUN_VALUE_UNREADABLE"> {
  return unreadable(call, "RUN_VALUE_UNREADABLE", detail);
}

function unreadable<Code extends ValueUnreadableCode>(call: CallName, code: Code, detail: string): DeployError<Code> {
  return { kind: "DEPLOY_ERROR", code, retry: "AFTER_DEPLOYMENT_CHANGE", subject: { call }, detail };
}

/** Facts of `RunAlreadyEnded` that the core may not have sent. */
export interface RunAlreadyEndedFacts {
  readonly subject: ReasonSubject;
  readonly detail: string;
  /** How the run ended; `undefined` when the core did not send it. */
  readonly end: RunEndKind | undefined;
  /** When the run ended; `undefined` when the core did not send it. */
  readonly endedAt: Instant | undefined;
}

/**
 * Builds a `RunAlreadyEnded`. A fact that the core did not send is not made up: reading `end` or `endedAt` of that
 * answer throws a `PerennialDefect` that names the missing fact. The missing member is not enumerable, so a log of the
 * answer does not throw.
 */
export function makeRunAlreadyEnded(facts: RunAlreadyEndedFacts): RunAlreadyEnded {
  const answer = {
    kind: "RUN_ALREADY_ENDED",
    code: "RUN_ALREADY_ENDED",
    retry: "NEVER",
    subject: facts.subject,
    detail: facts.detail,
  } as const;

  const withEnd =
    facts.end === undefined
      ? Object.defineProperty(answer, "end", {
          enumerable: false,
          get(): never {
            throw new PerennialDefect("RunAlreadyEnded.end", "the core did not send how the run ended");
          },
        })
      : Object.defineProperty(answer, "end", { enumerable: true, value: facts.end });

  const withEndedAt =
    facts.endedAt === undefined
      ? Object.defineProperty(withEnd, "endedAt", {
          enumerable: false,
          get(): never {
            throw new PerennialDefect("RunAlreadyEnded.endedAt", "the core did not send when the run ended");
          },
        })
      : Object.defineProperty(withEnd, "endedAt", { enumerable: true, value: facts.endedAt });

  // SAFETY: both members are defined above, by value or by a getter that throws.
  return withEndedAt as unknown as RunAlreadyEnded;
}

/** `ok(value)`: the call worked, or the body ends with `value`. */
export function ok<T>(value: T): Ok<T> {
  return makeOk(value);
}

/** `err(error)`: the call failed, or the body ends with the declared error `error`. */
export function err<E>(error: E): Err<E> {
  return makeErr(error, undefined, "err");
}

/** The codes that no retry policy can name. The type makes the list complete. */
const CODES_OF_NO_POLICY: Readonly<Record<Exclude<BuiltInCode, RetryableBuiltInCode>, true>> = {
  UNHANDLED_MAYBE_OUTCOME: true,
  STORED_INPUT_UNREADABLE: true,
  TASK_RUN_RECORD_UNREADABLE: true,
  TASK_RUN_BEGIN_REFUSED: true,
  RESULT_TOO_LARGE: true,
  STEP_INPUT_REFUSED: true,
  RUN_LIMIT_FULL: true,
  CHILD_DEPTH_LIMIT_REACHED: true,
  SIGNAL_WAIT_TIMED_OUT: true,
};

/** The codes of `set` that a retry policy can name. */
function retryableCodes(set: readonly BuiltInCode[]): readonly RetryableBuiltInCode[] {
  return Object.freeze(set.filter((code): code is RetryableBuiltInCode => !Object.hasOwn(CODES_OF_NO_POLICY, code)));
}

/** The process-loss codes of the core catalog. */
export const PROCESS_LOSS_CODES: readonly RetryableBuiltInCode[] = retryableCodes(CORE_PROCESS_LOSS_CODES);

/** The timeout codes of the core catalog. */
export const TIMEOUT_CODES: readonly RetryableBuiltInCode[] = retryableCodes(CORE_TIMEOUT_CODES);

/** Factory for building an `InvalidCall` reason directly from TypeScript pure checks. */
export function makeInvalidCall(
  code: InvalidCallCode,
  call: CallName,
  detail: string,
  field?: string,
  target?: NamedTarget,
): InvalidCall {
  const subject: ReasonSubject = target !== undefined ? { call, target } : { call };

  return {
    kind: "INVALID_CALL",
    code,
    retry: "AFTER_CALL_CHANGE",
    subject,
    detail,
    ...(field !== undefined ? { field } : {}),
  };
}

/** The reason of a batch that wrote nothing because the client refuses one item before the call: the index of the item
 * from 0, and its check. The core gives the same reason for an item that fails a check of the core. */
export function makeBatchItemRefused(item: number, cause: InvalidCall): BatchItemRefused {
  return {
    kind: "BATCH_ITEM_REFUSED",
    code: "BATCH_ITEM_REFUSED",
    retry: "AFTER_CALL_CHANGE",
    subject: cause.subject,
    detail: `item ${item}: ${cause.detail}`,
    item,
    cause,
  };
}

/** What the core said about a write whose reply was lost: the stored call text (what `toText()` gives) and the run
 * ids that the call pre-assigned. */
export interface LostCallFacts {
  /** The text form of the lost call; absent when the reply carried none. */
  readonly text: string | undefined;
  readonly runs: readonly (TaskRunId | WorkflowRunId)[];
}

/** The reason of every lost reply; it holds no data. */
export const REPLY_LOST: ReplyLost = { kind: "REPLY_LOST" };

const LOST_CALL_FACTS: WeakMap<object, LostCallFacts> = new WeakMap();

/**
 * A `LostReply` reason: the reply of a write was lost after every repeat inside `giveUpAfter`. The lost call text and the
 * pre-assigned run ids stay out of the reason; `lostCallOf` reads them.
 */
export function makeLostReply<R extends LostReplyRetry>(
  subject: ReasonSubject,
  detail: string,
  options: {
    readonly retry: R;
    readonly why: WhyUnknown;
    readonly text?: string | undefined;
    readonly runs?: readonly (TaskRunId | WorkflowRunId)[];
  },
): LostReply<R> {
  const reason: LostReply<R> = {
    kind: "LOST_REPLY",
    code: "LOST_REPLY",
    retry: options.retry,
    subject,
    detail,
    why: options.why,
  };

  LOST_CALL_FACTS.set(reason, { text: options.text, runs: options.runs ?? [] });

  return reason;
}

/** The lost call facts of a `LostReply` that the client made. A reason built elsewhere has none (a defect). */
export function lostCallOf(reason: LostReply): LostCallFacts {
  const facts = LOST_CALL_FACTS.get(reason);

  if (facts === undefined) {
    throw new PerennialDefect("lostCallOf", "this LostReply was not made by the client, so it holds no lost call facts");
  }

  return facts;
}

/** The text form of a lost call, for `toText()` of a `MAYBE_...` outcome. */
export function lostCallText(reason: LostReply): string {
  const { text } = lostCallOf(reason);

  if (text === undefined) {
    throw new PerennialDefect("toText", "the core gave no text form for this lost call");
  }

  return text;
}

/** A wire refusal that names a key conflict: the call site turns it into `KEY_CONFLICT` of its call. */
export interface WireKeyConflict {
  readonly kind: "KEY_CONFLICT";
  /** The run that the key already names. */
  readonly run: TaskRunId | WorkflowRunId;
  readonly subject: ReasonSubject;
  readonly detail: string;
}

/** A wire refusal that names a schedule name in use: the call site turns it into `SCHEDULE_NAME_TAKEN`. */
export interface WireScheduleNameTaken {
  readonly kind: "SCHEDULE_NAME_TAKEN";
  readonly subject: ReasonSubject;
  readonly detail: string;
}

/** A wire refusal of the v9 core that v10 has no reason for (the type system refuses the call, or v10 handles the
 * event as a defect or a recorded failure): the call site decides. `wireCode` is the code that the core sent. */
export interface WireDefect {
  readonly kind: "DEFECT";
  readonly wireCode: string;
  readonly subject: ReasonSubject;
  readonly detail: string;
}

/** What `refusalFromWireMeta` decodes: a v10 `Reason`, or one of three wire facts that no v10 reason has. */
export type WireRefusal = Reason | WireKeyConflict | WireScheduleNameTaken | WireDefect;

/** The wire facts that are not a reason of a call: a key conflict, a taken schedule name, a defect of the core. */
export type WireFact = WireKeyConflict | WireScheduleNameTaken | WireDefect;

/** True when `wire` is a reason (not one of the wire facts). */
export function isWireReason(wire: WireRefusal): wire is Reason {
  return wire.kind !== "KEY_CONFLICT" && wire.kind !== "SCHEDULE_NAME_TAKEN" && wire.kind !== "DEFECT";
}

/** The core answers the run of an earlier call only for a call with a key: a replay of a call with no key is its defect. */
export function requireKeyOfReplay(isKeyed: boolean, subject: string): void {
  if (!isKeyed) {
    throw new PerennialDefect(subject, "a call with no key answered the run of an earlier call");
  }
}

// Wired lazily to `bridge.lostCallSubtag` via `registerLostCallParser` to avoid a circular import between
// results.ts and ids.ts.
/** A stored lost call text, read for its operation: the subtag of the core (`TASK_SEND`, `WORKFLOW_START`, ...). */
export interface ParsedLostCall {
  readonly subtag: string;
  /** Whether the call had a key (a signal: a dedup key). */
  readonly keyed: boolean;
  readonly reason: LostReply<"ONLY_AS_REPEAT"> | LostReply<"SAME_CALL_AGAIN">;
  readonly named: LostRunsFacts;
}

/** The lost call that a typed parse reads: its operation, and whether the call had a key. */
export interface ExpectedLostCall {
  readonly subtag: string;
  readonly keyed: boolean;
}

/** The runs that a lost call text names and what they are runs of, as the core reads them from the text. A signal
 * names the run it went to and no definition of it. */
export type LostRunsFacts =
  | { readonly kind: "TASK"; readonly runs: readonly TaskRunId[]; readonly taskName: string }
  | {
      readonly kind: "WORKFLOW";
      readonly runs: readonly WorkflowRunId[];
      readonly workflowName: string;
      readonly workflowVersion: number;
      readonly form: "GRAPH" | "DURABLE_FUNCTION";
    }
  | { readonly kind: "SIGNAL_TARGET"; readonly runs: readonly WorkflowRunId[] };

let parseLostCallFn: ((text: string, expected?: ExpectedLostCall) => Ok<ParsedLostCall> | Err<InvalidCall<ParseLostInvalid>>) | null = null;

export function registerLostCallParser(
  fn: (text: string, expected?: ExpectedLostCall) => Ok<ParsedLostCall> | Err<InvalidCall<ParseLostInvalid>>,
): void {
  parseLostCallFn = fn;
}

/** Reads the text form of a lost call. Registered by `ids.ts`. */
export function parseLostCallTextForm(
  text: string,
  expected?: ExpectedLostCall,
): Ok<ParsedLostCall> | Err<InvalidCall<ParseLostInvalid>> {
  if (parseLostCallFn === null) {
    throw new PerennialDefect("parseLostCall", "parser not initialized");
  }

  return parseLostCallFn(text, expected);
}

// Lazily registered ID constructors so `refusalFromWireMeta` returns branded IDs.
export interface RefusalIdMakers {
  taskRunId(text: string): TaskRunId;
  workflowRunId(text: string): WorkflowRunId;
  quarantineId(text: string): QuarantineId;
  quarantineIdFromParts(eventSeq: bigint, workflowRunUuid?: string): QuarantineId;
  workflowRunUuid(id: WorkflowRunId): string;
  feedPosition(text: string): FeedPosition;
}

let idMakers: RefusalIdMakers | null = null;

export function registerRefusalIdMakers(makers: RefusalIdMakers): void {
  idMakers = makers;
}

function reqIdMakers(): RefusalIdMakers {
  if (idMakers === null) {
    throw new PerennialDefect("refusalFromWireMeta", "ID constructors not initialized");
  }

  return idMakers;
}

function isWireObj(val: WireJson | undefined): val is WireJsonObject {
  return val !== null && val !== undefined && typeof val === "object" && !Array.isArray(val);
}

const REFUSAL_SUBJECT = "wire.refusal";

/** The text at `key` of a record that the core writes. A key that is not there, or is no text, is a defect: the core always gives it. */
function recordText(obj: WireJsonObject, key: string): string {
  const val = obj[key];

  if (typeof val !== "string") {
    throw new PerennialDefect(REFUSAL_SUBJECT, `core fact missing: the record of the core has no text at key ${key}`);
  }

  return val;
}

/** The whole number at `key` of a record that the core writes. A key that is not there, or is no whole number, is a defect. */
function recordCount(obj: WireJsonObject, key: string): number {
  const val = obj[key];

  if (typeof val !== "number" || !Number.isSafeInteger(val)) {
    throw new PerennialDefect(REFUSAL_SUBJECT, `core fact missing: the record of the core has no whole number at key ${key}`);
  }

  return val;
}

/** The member `key` of a record that the core writes, as a record. A key that is not there, or is no record, is a defect. */
function recordObject(obj: WireJsonObject, key: string): WireJsonObject {
  const val = obj[key];

  if (!isWireObj(val)) {
    throw new PerennialDefect(REFUSAL_SUBJECT, `core fact missing: the record of the core has no record at key ${key}`);
  }

  return val;
}

/** An instant that the core writes as whole microseconds since the epoch. Anything else is a defect. */
function instantOf(val: WireJson | undefined, key: string): Instant {
  if (typeof val !== "number" || !Number.isSafeInteger(val)) {
    throw new PerennialDefect(REFUSAL_SUBJECT, `core fact missing: the record of the core has no instant (whole microseconds) at key ${key}`);
  }

  return Instant.fromEpochMicroseconds(BigInt(val));
}

function recordInstant(obj: WireJsonObject, key: string): Instant {
  return instantOf(obj[key], key);
}

/** Why the outcome is unknown whose record is `why`. */
function whyUnknownOf(why: WireJsonObject): WhyUnknown {
  const kind = recordText(why, "kind");

  switch (kind) {
    case "REPLY_LOST":
      return REPLY_LOST;
    case "WORK_ENDED_WITH_NO_ANSWER":
      return { kind };
    case "REPEAT_REFUSED_FIRST_MAY_ARRIVE":
      return { kind, refusal: refusedRepeatCode(why), finalFrom: recordInstant(why, "final_from") };
    case "REPEAT_REFUSED_FIRST_STILL_RUNS":
      return { kind, refusal: refusedRepeatCode(why) };
    default:
      throw new PerennialDefect(REFUSAL_SUBJECT, `core fact unknown: ${kind} is no reason of an unknown outcome`);
  }
}

function refusedRepeatCode(why: WireJsonObject): RepeatRefusalCode {
  const code = recordText(why, "refusal");

  if (code === "KEY_CONFLICT") {
    return code;
  }

  if (isAnyReasonCode(code)) {
    return code;
  }

  throw new PerennialDefect(REFUSAL_SUBJECT, `core fact unknown: ${code} is no refusal code of a repeat`);
}

/** The instant at `key`, or `undefined` when the record has no such key (the spec names a run end whose time is not known). */
function optionalRecordInstant(obj: WireJsonObject, key: string): Instant | undefined {
  const val = obj[key];

  return val === undefined || val === null ? undefined : instantOf(val, key);
}

/** The end kind at `key`, or `undefined` when the record has no such key. */
function optionalRunEndKind(obj: WireJsonObject, key: string): RunEndKind | undefined {
  const raw = obj[key];

  return raw === undefined || raw === null ? undefined : runEndKindOf(recordText(obj, key), REFUSAL_SUBJECT);
}

const NAME_KINDS: readonly NameKind[] = ["TASK", "WORKFLOW", "SCHEDULE", "QUEUE", "RUN_LIMIT"];

function parseNamedTarget(raw: WireJsonObject): NamedTarget {
  const kind = recordText(raw, "name_kind");
  const nameKind = NAME_KINDS.find((candidate) => candidate === kind);

  if (nameKind === undefined) {
    throw new PerennialDefect(REFUSAL_SUBJECT, `core fact unknown: the name kind ${kind} is none of ${NAME_KINDS.join(", ")}`);
  }

  return { kind: nameKind, name: recordText(raw, "name") };
}

/** A run id as the core writes it: `{ kind: "task" | "workflow", id }`. */
function parseRunId(raw: WireJson | undefined, key: string): TaskRunId | WorkflowRunId {
  const makers = reqIdMakers();

  if (!isWireObj(raw)) {
    throw new PerennialDefect(REFUSAL_SUBJECT, `core fact missing: the record of the core has no run id record at key ${key}`);
  }

  const id = recordText(raw, "id");
  const kind = recordText(raw, "kind");

  switch (kind) {
    case "task":
      return makers.taskRunId(id);
    case "workflow":
      return makers.workflowRunId(id);
    default:
      throw new PerennialDefect(REFUSAL_SUBJECT, `core fact unknown: the run kind ${kind} is neither task nor workflow`);
  }
}

function parseRunIdList(raw: WireJson | undefined, key: string): readonly (TaskRunId | WorkflowRunId)[] {
  if (!Array.isArray(raw)) {
    throw new PerennialDefect(REFUSAL_SUBJECT, `core fact missing: the record of the core has no list of run ids at key ${key}`);
  }

  return raw.map((item) => parseRunId(item, key));
}

function parseSchemaVersions(raw: WireJsonObject): SchemaVersions {
  const oldestServed = raw["oldest_served"];

  return {
    kind: "SCHEMA_VERSIONS",
    found: recordCount(raw, "found"),
    build: recordCount(raw, "build"),
    ...(typeof oldestServed === "number" ? { oldestServed } : {}),
  };
}

function parseSubjectTarget(
  raw: WireJsonObject | null,
): TaskRunId | WorkflowRunId | NamedTarget | SchemaVersions | undefined {
  if (raw === null) {
    return undefined;
  }

  const kind = recordText(raw, "kind");

  switch (kind) {
    case "run":
      return parseRunId(raw["run"], "run");
    case "schema_versions":
      return parseSchemaVersions(raw);
    case "named":
      return parseNamedTarget(recordObject(raw, "named"));
    default:
      throw new PerennialDefect(REFUSAL_SUBJECT, `core fact unknown: the subject target kind ${kind} is none of run, named, schema_versions`);
  }
}

function decodeSubject(record: RefusalRecord): ReasonSubject {
  const target = parseSubjectTarget(record.target);

  return target !== undefined ? { call: record.call, target } : { call: record.call };
}

/** Decode wire refusal JSON metadata bytes into a `WireRefusal`. */
export function refusalFromWireMeta(meta: Uint8Array): WireRefusal {
  const record = decodeRefusalRecord(meta);

  return refusalFromRecord(record);
}

/** Convert a decoded `RefusalRecord` into the `WireRefusal` of its code: a v10 `Reason`, or one of the three wire
 * facts that a call site turns into the outcome of its own call. */
export function refusalFromRecord(record: RefusalRecord): WireRefusal {
  const subject = decodeSubject(record);
  const detail = record.detail;

  // The class names the shared list that holds the code. A test of the generator compares the three lists with the core,
  // and `tsc` compares them with the three types (`reason_codes.ts`).
  switch (record.refusalClass) {
    case "Transient":
      // SAFETY: the class names the list of the type.
      return { kind: "TRANSIENT_ERROR", code: record.code as TransientCode, retry: "LATER", subject, detail };
    case "Deploy":
      // SAFETY: the class names the list of the type.
      return { kind: "DEPLOY_ERROR", code: record.code as DeployCode, retry: "AFTER_DEPLOYMENT_CHANGE", subject, detail };
    case "InvalidCall":
      // SAFETY: the class names the list of the type.
      return { kind: "INVALID_CALL", code: record.code as InvalidCallCode, retry: "AFTER_CALL_CHANGE", subject, detail, field: record.field };
    case "Domain":
      return domainRefusalOf(record, subject);
  }
}

/** The `WireRefusal` of a refusal with a code of its own. Defect: a record that lacks a fact of its code. */
function domainRefusalOf(record: DomainRefusalRecord, subject: ReasonSubject): WireRefusal {
  const detail = record.detail;
  const p = record.payload;
  const makers = reqIdMakers();

  switch (record.code) {
    case "KEY_CONFLICT":
      return {
        kind: "KEY_CONFLICT",
        run: parseRunId(p["existing"], "existing"),
        subject,
        detail,
      };
    case "RUN_OF_ANOTHER_DEFINITION": {
      const found = parseNamedTarget(recordObject(p, "found"));

      return {
        kind: "RUN_OF_ANOTHER_DEFINITION",
        code: "RUN_OF_ANOTHER_DEFINITION",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        found,
      };
    }

    case "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN":
      return {
        kind: "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN",
        code: "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        workflowRun: makers.workflowRunId(
          recordText(p, "workflow_run"),
        ),
      };
    case "SIGNAL_DEDUP_KEY_CONFLICT":
      return {
        kind: "SIGNAL_DEDUP_KEY_CONFLICT",
        code: "SIGNAL_DEDUP_KEY_CONFLICT",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        firstSentAt: recordInstant(p, "first_sent_at"),
      };
    case "SCHEDULE_NAME_TAKEN":
      return { kind: "SCHEDULE_NAME_TAKEN", subject, detail };
    case "ITEM_LIMIT_REACHED":
      return {
        kind: "ITEM_LIMIT_REACHED",
        code: "ITEM_LIMIT_REACHED",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        items: recordCount(p, "items"),
      };
    case "RERUN_SOURCE_IS_CHILD":
      return {
        kind: "RERUN_SOURCE_IS_CHILD",
        code: "RERUN_SOURCE_IS_CHILD",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        root: makers.workflowRunId(recordText(p, "root")),
      };
    case "TOKEN_OF_ANOTHER_RUN":
      return {
        kind: "TOKEN_OF_ANOTHER_RUN",
        code: "TOKEN_OF_ANOTHER_RUN",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
      };
    case "WAIT_TARGET_RUNS_INSIDE_WAKE_UP":
      return {
        kind: "WAIT_TARGET_RUNS_INSIDE_WAKE_UP",
        code: "WAIT_TARGET_RUNS_INSIDE_WAKE_UP",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
      };
    case "COMMAND_ON_OWN_RUN":
      return {
        kind: "COMMAND_ON_OWN_RUN",
        code: "COMMAND_ON_OWN_RUN",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
      };
    case "COMMAND_ID_REUSED":
      // The client makes a new command id for each call, so no program can cause this refusal.
      throw new PerennialDefect(REFUSAL_SUBJECT, `the command id of the call was used for another command: ${detail}`);
    case "NEW_SEGMENT_WITH_OPEN_STEPS":
      return {
        kind: "NEW_SEGMENT_WITH_OPEN_STEPS",
        code: "NEW_SEGMENT_WITH_OPEN_STEPS",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        openSteps: recordCount(p, "open_steps"),
      };
    case "VERSION_MOVE_CHANGES_RUN_LIMIT":
      return {
        kind: "VERSION_MOVE_CHANGES_RUN_LIMIT",
        code: "VERSION_MOVE_CHANGES_RUN_LIMIT",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
      };
    case "VERSION_MOVE_DROPS_BUFFERED_SIGNAL":
      return {
        kind: "VERSION_MOVE_DROPS_BUFFERED_SIGNAL",
        code: "VERSION_MOVE_DROPS_BUFFERED_SIGNAL",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        signal: recordText(p, "signal"),
      };
    case "FIRE_TIME_TAKEN_BY_ANOTHER_RUN":
      return {
        kind: "FIRE_TIME_TAKEN_BY_ANOTHER_RUN",
        code: "FIRE_TIME_TAKEN_BY_ANOTHER_RUN",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        runId: parseRunId(p["run"], "run"),
      };
    case "FEED_POSITION_AHEAD_OF_READER":
      return {
        kind: "FEED_POSITION_AHEAD_OF_READER",
        code: "FEED_POSITION_AHEAD_OF_READER",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
      };
    case "SCHEDULE_OWNED_BY_CODE":
      return {
        kind: "SCHEDULE_OWNED_BY_CODE",
        code: "SCHEDULE_OWNED_BY_CODE",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
      };
    case "BATCH_ITEM_KEY_CONFLICT":
      return {
        kind: "BATCH_ITEM_KEY_CONFLICT",
        code: "BATCH_ITEM_KEY_CONFLICT",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        item: recordCount(p, "item"),
        existing: parseRunId(p["existing"], "existing"),
      };
    case "BATCH_ITEM_REFUSED": {
      const rawCause = recordObject(p, "cause");
      const causeClass = recordText(rawCause, "class");

      if (causeClass !== "InvalidCall") {
        throw new PerennialDefect(REFUSAL_SUBJECT, `core fact unknown: the cause class ${causeClass} of a refused batch item is not InvalidCall`);
      }

      const cause: InvalidCall = {
        kind: "INVALID_CALL",
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        code: recordText(rawCause, "code") as InvalidCallCode,
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        field: recordText(rawCause, "field"),
      };

      return {
        kind: "BATCH_ITEM_REFUSED",
        code: "BATCH_ITEM_REFUSED",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        item: recordCount(p, "item"),
        cause,
      };
    }

    case "RUN_NOT_FOUND":
      return {
        kind: "RUN_NOT_FOUND",
        code: "RUN_NOT_FOUND",
        retry: "NEVER",
        subject,
        detail,
      };
    case "RUN_DROPPED_BY_RETENTION":
      return {
        kind: "RUN_DROPPED_BY_RETENTION",
        code: "RUN_DROPPED_BY_RETENTION",
        retry: "NEVER",
        subject,
        detail,
      };
    case "RUN_DROPPED_OUTSIDE_RETENTION":
      return {
        kind: "RUN_DROPPED_OUTSIDE_RETENTION",
        code: "RUN_DROPPED_OUTSIDE_RETENTION",
        retry: "NEVER",
        subject,
        detail,
      };
    case "RUN_ALREADY_ENDED":
      return makeRunAlreadyEnded({
        subject,
        detail,
        end: optionalRunEndKind(p, "end"),
        endedAt: optionalRecordInstant(p, "ended_at"),
      });

    case "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING":
      return {
        kind: "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
        code: "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
        retry: "NEVER",
        subject,
        detail,
      };
    case "ATTEMPT_LOST_CLAIM":
      return {
        kind: "ATTEMPT_LOST_CLAIM",
        code: "ATTEMPT_LOST_CLAIM",
        retry: "NEVER",
        subject,
        detail,
      };
    case "OUTPUT_AFTER_LIMIT":
      return { kind: "DEFECT", wireCode: "OUTPUT_AFTER_LIMIT", subject, detail };
    case "INLINE_STEP_HAS_NO_OUTPUT":
      return { kind: "DEFECT", wireCode: "INLINE_STEP_HAS_NO_OUTPUT", subject, detail };
    case "SIGNAL_ALREADY_REPLIED":
      return { kind: "DEFECT", wireCode: "SIGNAL_ALREADY_REPLIED", subject, detail };
    case "SCHEDULE_WAS_REMOVED":
      return {
        kind: "SCHEDULE_WAS_REMOVED",
        code: "SCHEDULE_WAS_REMOVED",
        retry: "NEVER",
        subject,
        detail,
      };
    case "REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED":
      return {
        kind: "REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED",
        code: "REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED",
        retry: "NEVER",
        subject,
        detail,
      };
    case "NOT_QUARANTINED":
      return {
        kind: "NOT_QUARANTINED",
        code: "NOT_QUARANTINED",
        retry: "NEVER",
        subject,
        detail,
      };
    case "QUARANTINE_NOT_CURRENT": {
      const rawCurrent = recordObject(p, "current");
      const currentKind = recordText(rawCurrent, "kind");
      let current: QuarantineId | undefined;

      switch (currentKind) {
        case "quarantine": {
          const workflowTarget =
            subject.target !== undefined && "kind" in subject.target && subject.target.kind === "WORKFLOW_RUN_ID"
              ? makers.workflowRunUuid(/* SAFETY: the guard above checked that the target kind is WORKFLOW_RUN_ID. */ subject.target as WorkflowRunId)
              : undefined;

          current = makers.quarantineIdFromParts(BigInt(recordText(rawCurrent, "quarantine_id")), workflowTarget);
          break;
        }

        case "no_quarantine":
          current = undefined;
          break;
        default:
          throw new PerennialDefect(REFUSAL_SUBJECT, `core fact unknown: the current quarantine kind ${currentKind} is neither quarantine nor no_quarantine`);
      }

      return {
        kind: "QUARANTINE_NOT_CURRENT",
        code: "QUARANTINE_NOT_CURRENT",
        retry: "NEVER",
        subject,
        detail,
        ...(current !== undefined ? { current } : {}),
      };
    }

    case "RERUN_REFUSED_SOURCE_COMPLETED":
      return {
        kind: "RERUN_REFUSED_SOURCE_COMPLETED",
        code: "RERUN_REFUSED_SOURCE_COMPLETED",
        retry: "NEVER",
        subject,
        detail,
      };
    case "STEP_NOT_IN_GRAPH":
      return {
        kind: "STEP_NOT_IN_GRAPH",
        code: "STEP_NOT_IN_GRAPH",
        retry: "NEVER",
        subject,
        detail,
      };
    case "FEED_GAP":
      return {
        kind: "FEED_GAP",
        code: "FEED_GAP",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        lowestPosition: reqIdMakers().feedPosition(recordText(recordObject(p, "lowest_position"), "text")),
      };

    case "ID_RANGE_CLOSED":
      return {
        kind: "ID_RANGE_CLOSED",
        code: "ID_RANGE_CLOSED",
        retry: "NEVER",
        subject,
        detail,
      };
    case "WORKER_NOT_FOUND":
      return {
        kind: "WORKER_NOT_FOUND",
        code: "WORKER_NOT_FOUND",
        retry: "NEVER",
        subject,
        detail,
      };
    case "WORKER_ALREADY_DECLARED_DEAD":
      return {
        kind: "WORKER_ALREADY_DECLARED_DEAD",
        code: "WORKER_ALREADY_DECLARED_DEAD",
        retry: "NEVER",
        subject,
        detail,
        deadAt: recordInstant(p, "dead_at"),
      };
    case "VALUE_ERASED":
      return {
        kind: "VALUE_ERASED",
        code: "VALUE_ERASED",
        retry: "NEVER",
        subject,
        detail,
      };
    case "RUN_LIMIT_FULL":
      return {
        kind: "RUN_LIMIT_FULL",
        code: "RUN_LIMIT_FULL",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
        limit: recordText(p, "limit"),
        maxOpen: recordCount(p, "max_open"),
      };
    case "BATCH_ITEM_RUN_LIMIT_FULL":
      return {
        kind: "BATCH_ITEM_RUN_LIMIT_FULL",
        code: "BATCH_ITEM_RUN_LIMIT_FULL",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
        item: recordCount(p, "item"),
        limit: recordText(p, "limit"),
      };
    case "RUN_NOT_FOUND_MAY_STILL_COMMIT":
      return {
        kind: "RUN_NOT_FOUND_MAY_STILL_COMMIT",
        code: "RUN_NOT_FOUND_MAY_STILL_COMMIT",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
      };
    case "COMMAND_NOT_ALLOWED_IN_STATE": {
      const stateStr = recordText(recordObject(p, "state"), "state");

      return {
        kind: "COMMAND_NOT_ALLOWED_IN_STATE",
        code: "COMMAND_NOT_ALLOWED_IN_STATE",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
        state: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ stateStr as TaskRunStateCode | WorkflowRunStateCode,
      };
    }

    case "CANCEL_REFUSED_TASK_RUNNING":
      return {
        kind: "CANCEL_REFUSED_TASK_RUNNING",
        code: "CANCEL_REFUSED_TASK_RUNNING",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
      };
    case "SIGNAL_BUFFER_FULL":
      return {
        kind: "SIGNAL_BUFFER_FULL",
        code: "SIGNAL_BUFFER_FULL",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
        bufferLimit: recordCount(p, "buffer_limit"),
      };
    case "RERUN_REFUSED_SOURCE_NOT_ENDED":
      return {
        kind: "RERUN_REFUSED_SOURCE_NOT_ENDED",
        code: "RERUN_REFUSED_SOURCE_NOT_ENDED",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
      };
    case "KEY_RUN_ENDING":
      return {
        kind: "KEY_RUN_ENDING",
        code: "KEY_RUN_ENDING",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
        runId: makers.workflowRunId(recordText(p, "run")),
      };
    case "KEY_RUN_ENDED_INSIDE_WINDOW":
      return {
        kind: "KEY_RUN_ENDED_INSIDE_WINDOW",
        code: "KEY_RUN_ENDED_INSIDE_WINDOW",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
        endedRun: makers.workflowRunId(recordText(p, "ended_run")),
        windowEndsAt: recordInstant(p, "window_ends_at"),
      };
    case "KEY_RUN_ENDED_KEY_KEPT_FOREVER":
      return {
        kind: "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
        code: "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        endedRun: makers.workflowRunId(recordText(p, "ended_run")),
      };
    case "STEP_NOT_RECORDED_YET":
      return {
        kind: "STEP_NOT_RECORDED_YET",
        code: "STEP_NOT_RECORDED_YET",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
      };
    case "GRAPH_NOT_BUILT_YET":
      return {
        kind: "GRAPH_NOT_BUILT_YET",
        code: "GRAPH_NOT_BUILT_YET",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
      };
    case "FEED_READER_NOT_REGISTERED":
      return {
        kind: "FEED_READER_NOT_REGISTERED",
        code: "FEED_READER_NOT_REGISTERED",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
      };
    case "APPLY_REFUSED": {
      const rawCause = recordObject(p, "cause");
      const causeClass = recordText(rawCause, "class");
      let cause: DeployError | InvalidCall;

      switch (causeClass) {
        case "Deploy":
          cause = {
            kind: "DEPLOY_ERROR",
            code: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ recordText(rawCause, "code") as DeployCode,
            retry: "AFTER_DEPLOYMENT_CHANGE",
            subject,
            detail,
          };
          break;
        case "InvalidCall":
          cause = {
            kind: "INVALID_CALL",
            code: /* SAFETY: core refusal envelope narrows to the declared refusal union for this operation. */ recordText(rawCause, "code") as InvalidCallCode,
            retry: "AFTER_CALL_CHANGE",
            subject,
            detail,
            field: recordText(rawCause, "field"),
          };
          break;
        default:
          throw new PerennialDefect(REFUSAL_SUBJECT, `core fact unknown: the cause class ${causeClass} of a refused apply is neither Deploy nor InvalidCall`);
      }

      return {
        kind: "APPLY_REFUSED",
        code: "APPLY_REFUSED",
        retry: "AFTER_DEPLOYMENT_CHANGE",
        subject,
        detail,
        cause,
      };
    }

    case "OUTCOME_UNKNOWN": {
      const rawLostCall = recordObject(p, "lost_call");
      const rawKeying = recordText(rawLostCall, "keying");
      const text = recordText(rawLostCall, "text");
      const runs = parseRunIdList(rawLostCall["new_runs"], "new_runs");
      const why = whyUnknownOf(recordObject(p, "why"));

      switch (rawKeying) {
        case "KEYED":
          return makeLostReply(subject, detail, { retry: "SAME_CALL_AGAIN", why, text, runs });
        case "UNKEYED":
          return makeLostReply(subject, detail, { retry: "ONLY_AS_REPEAT", why, text, runs });
        default:
          throw new PerennialDefect(
            REFUSAL_SUBJECT,
            `core fact unknown: the lost call keying ${rawKeying} is neither KEYED nor UNKEYED`,
          );
      }
    }

    case "OUTCOME_UNKNOWN_CALL_AGAIN":
      return makeLostReply(subject, detail, { retry: "SAME_CALL_AGAIN", why: REPLY_LOST });
    case "OUTCOME_UNKNOWN_READS_THE_STATE":
      return makeLostReply(subject, detail, { retry: "SAME_CALL_READS_THE_STATE", why: REPLY_LOST });
    case "OUTCOME_UNKNOWABLE": {
      const rawRunIds = recordObject(p, "run_ids");
      const runIdsKind = recordText(rawRunIds, "kind");
      let runIds: readonly (TaskRunId | WorkflowRunId)[];

      switch (runIdsKind) {
        case "runs":
          runIds = parseRunIdList(rawRunIds["runs"], "runs");
          break;
        case "no_run_exists":
          runIds = [];
          break;
        default:
          throw new PerennialDefect(REFUSAL_SUBJECT, `core fact unknown: the run ids kind ${runIdsKind} is neither runs nor no_run_exists`);
      }

      return {
        kind: "OUTCOME_UNKNOWABLE",
        code: "OUTCOME_UNKNOWABLE",
        retry: "RECONCILE_BY_IDS",
        subject,
        detail,
        runIds,
      };
    }

    case "CALLER_TRANSACTION_FAILED": {
      // The class of the cause (`Transient`, `Deploy`, `CallerTransaction`) selects the catalog of its code; the public
      // cause is that code.
      const rawCause = recordObject(p, "cause");
      // SAFETY: core refusal envelope narrows the code of each cause class to the declared catalogs.
      const cause = recordText(rawCause, "code") as TransientCode | DeployCode | CallerTransactionCode;

      return {
        kind: "CALLER_TRANSACTION_FAILED",
        code: "CALLER_TRANSACTION_FAILED",
        retry: "AFTER_CALLER_TRANSACTION_RESTART",
        subject,
        detail,
        cause,
      };
    }

    case "CHILD_STEP_KEPT_RUNNING":
    case "TRANSACTION_ALREADY_ABORTED":
    case "SQLSTATE_NOT_CLASSIFIED":
    case "CALLER_DRIVER_FAILED":
      // The core refuses no call with these codes: the first is how a step ended, the others are causes of
      // `CALLER_TRANSACTION_FAILED`.
      throw new PerennialDefect(REFUSAL_SUBJECT, `core fact unknown: a call was refused with ${record.code}, which is no refusal of a call`);
  }
}

