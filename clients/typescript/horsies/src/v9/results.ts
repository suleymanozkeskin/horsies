// Results (`ok`, `err`), `HorsiesDefect`, `PROCESS_LOSS_CODES`, `OutcomeUnknown`,
// and wire refusal-record decoding into the closed 60-member v9 `Refusal` union.

import { HorsiesDefect } from "../defect.ts";
import { BuiltInCode, PROCESS_LOSS_CODES as CORE_PROCESS_LOSS_CODES } from "../_catalog/catalog.ts";
import { decodeRefusalRecord } from "../_catalog/wire_common.ts";
import type { RefusalRecord, WireJson, WireJsonObject } from "../_catalog/wire_common.ts";
import { makeErr, makeOk } from "../api/outcomes.ts";
import type { SchemaFailure } from "./schema.ts";
import { brand } from "./types.ts";
import type {
  RetryableBuiltInCode,
  CallName,
  DeployCode,
  DeployError,
  Err,
  FeedPosition,
  InvalidCall,
  InvalidCallCode,
  NameKind,
  NamedTarget,
  Ok,
  LostReply,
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

export { HorsiesDefect };

/** The reason of a read whose stored value does not decode into the declared type: `RUN_VALUE_UNREADABLE`. The
 * value in the database is unchanged; a deployment change (a type that fits it) lets the same read work. */
export function makeValueUnreadable(call: CallName, failure: SchemaFailure): DeployError<"RUN_VALUE_UNREADABLE"> {
  return {
    kind: "DEPLOY_ERROR",
    code: "RUN_VALUE_UNREADABLE",
    retry: "AFTER_DEPLOYMENT_CHANGE",
    subject: { call },
    detail: failure.message,
  };
}

/** Facts of `RunAlreadyEnded` that the core may not have sent. */
export interface RunAlreadyEndedFacts {
  readonly subject: ReasonSubject;
  readonly detail: string;
  /** How the run ended; `undefined` when the core did not send it. */
  readonly end: RunEndKind | undefined;
  /** When the run ended; `undefined` when the core did not send it. */
  readonly endedAt: Date | undefined;
}

/**
 * Builds a `RunAlreadyEnded`. A fact that the core did not send is not made up: reading `end` or `endedAt` of that
 * answer throws a `HorsiesDefect` that names the missing fact. The missing member is not enumerable, so a log of the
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
            throw new HorsiesDefect("RunAlreadyEnded.end", "the core did not send how the run ended");
          },
        })
      : Object.defineProperty(answer, "end", { enumerable: true, value: facts.end });

  const withEndedAt =
    facts.endedAt === undefined
      ? Object.defineProperty(withEnd, "endedAt", {
          enumerable: false,
          get(): never {
            throw new HorsiesDefect("RunAlreadyEnded.endedAt", "the core did not send when the run ended");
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

/** The process-loss codes of the core catalog. No retry takes `UNHANDLED_MAYBE_OUTCOME`, so it is never in this list. */
export const PROCESS_LOSS_CODES: readonly RetryableBuiltInCode[] = Object.freeze(
  CORE_PROCESS_LOSS_CODES.filter(
    (code): code is RetryableBuiltInCode => code !== BuiltInCode.UNHANDLED_MAYBE_OUTCOME,
  ),
);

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
    field: field ?? "",
  };
}

/** What the core said about a write whose reply was lost: the stored call text (what `toText()` gives) and the run
 * ids that the call pre-assigned. */
export interface LostCallFacts {
  /** The text form of the lost call; absent when the reply carried none. */
  readonly text: string | undefined;
  readonly runs: readonly (TaskRunId | WorkflowRunId)[];
}

const LOST_CALL_FACTS: WeakMap<object, LostCallFacts> = new WeakMap();

/**
 * A `LostReply` reason: the reply of a write was lost after every repeat inside `giveUpAfter`. `retry` follows the
 * key of the call: `"SAME_CALL_AGAIN"` with a key, `"ONLY_AS_REPEAT"` without one. The lost call text and the
 * pre-assigned run ids stay out of the reason; `lostCallOf` reads them.
 */
export function makeLostReply(
  subject: ReasonSubject,
  detail: string,
  options: { readonly keyed: true; readonly text?: string | undefined; readonly runs?: readonly (TaskRunId | WorkflowRunId)[] },
): LostReply<"SAME_CALL_AGAIN">;
export function makeLostReply(
  subject: ReasonSubject,
  detail: string,
  options: { readonly keyed: false; readonly text?: string | undefined; readonly runs?: readonly (TaskRunId | WorkflowRunId)[] },
): LostReply<"ONLY_AS_REPEAT">;
export function makeLostReply(
  subject: ReasonSubject,
  detail: string,
  options: { readonly keyed: boolean; readonly text?: string | undefined; readonly runs?: readonly (TaskRunId | WorkflowRunId)[] },
): LostReply {
  const reason: LostReply = {
    kind: "LOST_REPLY",
    code: "LOST_REPLY",
    retry: options.keyed ? "SAME_CALL_AGAIN" : "ONLY_AS_REPEAT",
    subject,
    detail,
  };

  LOST_CALL_FACTS.set(reason, { text: options.text, runs: options.runs ?? [] });

  return reason;
}

/** The lost call facts of a `LostReply` that the client made. A reason built elsewhere has none (a defect). */
export function lostCallOf(reason: LostReply): LostCallFacts {
  const facts = LOST_CALL_FACTS.get(reason);

  if (facts === undefined) {
    throw new HorsiesDefect("lostCallOf", "this LostReply was not made by the client, so it holds no lost call facts");
  }

  return facts;
}

/** The text form of a lost call, for `toText()` of a `MAYBE_...` outcome. */
export function lostCallText(reason: LostReply): string {
  const { text } = lostCallOf(reason);

  if (text === undefined) {
    throw new HorsiesDefect("toText", "the core gave no text form for this lost call");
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

// Wired lazily to `bridge.lostCallSubtag` via `registerLostCallParser` to avoid a circular import between
// results.ts and ids.ts.
/** A stored lost call text, read for its operation: the subtag of the core (`TASK_SEND`, `WORKFLOW_START`, ...). */
export interface ParsedLostCall {
  readonly subtag: string;
  readonly reason: LostReply<"ONLY_AS_REPEAT">;
  readonly named: LostRunsFacts;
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

let parseLostCallFn: ((text: string, expectedSubtag?: string) => Ok<ParsedLostCall> | Err<InvalidCall<ParseLostInvalid>>) | null = null;

export function registerLostCallParser(
  fn: (text: string, expectedSubtag?: string) => Ok<ParsedLostCall> | Err<InvalidCall<ParseLostInvalid>>,
): void {
  parseLostCallFn = fn;
}

/** Reads the text form of a lost call. Registered by `ids.ts`. */
export function parseLostCallTextForm(
  text: string,
  expectedSubtag?: string,
): Ok<ParsedLostCall> | Err<InvalidCall<ParseLostInvalid>> {
  if (parseLostCallFn === null) {
    throw new HorsiesDefect("parseLostCall", "parser not initialized");
  }

  return parseLostCallFn(text, expectedSubtag);
}

// Lazily registered ID constructors so `refusalFromWireMeta` returns branded IDs.
export interface RefusalIdMakers {
  taskRunId(text: string): TaskRunId;
  workflowRunId(text: string): WorkflowRunId;
  quarantineId(text: string): QuarantineId;
}

let idMakers: RefusalIdMakers | null = null;

export function registerRefusalIdMakers(makers: RefusalIdMakers): void {
  idMakers = makers;
}

function reqIdMakers(): RefusalIdMakers {
  if (idMakers === null) {
    throw new HorsiesDefect("refusalFromWireMeta", "ID constructors not initialized");
  }

  return idMakers;
}

function makeFeedPositionInline(text: string): FeedPosition {
  return Object.freeze({
    [brand]: "FeedPosition" as const,
    toText(): string {
      return text;
    },
  });
}

function isWireObj(val: WireJson | undefined): val is WireJsonObject {
  return val !== null && val !== undefined && typeof val === "object" && !Array.isArray(val);
}

function strField(obj: WireJsonObject, key: string): string {
  const val = obj[key];

  return typeof val === "string" ? val : "";
}

/** The text at `key` of a record that the core writes. A key that is not there, or is no text, is a defect: the core always gives it. */
function requiredStrField(obj: WireJsonObject, key: string, subject: string): string {
  const val = obj[key];

  if (typeof val !== "string") {
    throw new HorsiesDefect(subject, `core fact missing: the record of the core has no text at key ${key}`);
  }

  return val;
}

function optStrField(obj: WireJsonObject, key: string): string | undefined {
  const val = obj[key];

  return typeof val === "string" ? val : undefined;
}

function numField(obj: WireJsonObject, key: string): number {
  const val = obj[key];

  return typeof val === "number" ? val : 0;
}

function dateFromMicrosValue(val: WireJson | undefined): Date {
  if (typeof val === "number") {
    return new Date(Math.trunc(val / 1_000));
  }

  if (typeof val === "string") {
    const parsed = Date.parse(val);

    if (!Number.isNaN(parsed)) {
      return new Date(parsed);
    }
  }

  return new Date(0);
}

function dateFromMicrosField(obj: WireJsonObject, ...keys: string[]): Date {
  for (const key of keys) {
    if (obj[key] !== undefined && obj[key] !== null) {
      return dateFromMicrosValue(obj[key]);
    }
  }

  return new Date(0);
}

function optionalDateFromMicrosField(obj: WireJsonObject, ...keys: string[]): Date | undefined {
  for (const key of keys) {
    if (obj[key] !== undefined && obj[key] !== null) {
      return dateFromMicrosValue(obj[key]);
    }
  }

  return undefined;
}

const RUN_END_KINDS: readonly RunEndKind[] = ["COMPLETED", "FAILED", "CANCELLED", "DEADLINE_PASSED"];

function optionalRunEndKind(obj: WireJsonObject, key: string): RunEndKind | undefined {
  const raw = obj[key];

  return RUN_END_KINDS.find((kind) => kind === raw);
}

function parseNamedTarget(raw: WireJson | null | undefined): NamedTarget | undefined {
  if (!isWireObj(raw ?? undefined)) {
    return undefined;
  }

  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  const obj = raw as WireJsonObject;
  const kind = obj["name_kind"] ?? obj["kind"];
  const name = obj["name"];

  if (typeof kind === "string" && typeof name === "string") {
    return { kind: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ kind as NameKind, name };
  }

  return undefined;
}

function parseRunId(raw: WireJson | undefined, kindHint?: string): TaskRunId | WorkflowRunId {
  const makers = reqIdMakers();

  if (typeof raw === "string") {
    if (raw.startsWith("wf_") || kindHint === "WORKFLOW") {
      return makers.workflowRunId(raw);
    }

    return makers.taskRunId(raw);
  }

  if (isWireObj(raw)) {
    const id = strField(raw, "id");
    const kind = strField(raw, "kind").toLowerCase();

    return kind === "workflow" || id.startsWith("wf_")
      ? makers.workflowRunId(id)
      : makers.taskRunId(id);
  }

  return makers.taskRunId("");
}

function parseRunIdList(raw: WireJson | undefined): readonly (TaskRunId | WorkflowRunId)[] {
  if (!Array.isArray(raw)) {
    return [];
  }

  return raw.map((item) => parseRunId(item));
}

function parseSchemaVersions(raw: WireJsonObject): SchemaVersions {
  const oldestServed = raw["oldest_served"];

  return {
    kind: "SCHEMA_VERSIONS",
    found: numField(raw, "found"),
    build: numField(raw, "build"),
    ...(typeof oldestServed === "number" ? { oldestServed } : {}),
  };
}

function parseSubjectTarget(
  raw: WireJsonObject | null,
): TaskRunId | WorkflowRunId | NamedTarget | SchemaVersions | undefined {
  if (raw === null) {
    return undefined;
  }

  const kind = raw["kind"];

  if (kind === "run" && raw["run"] !== undefined) {
    return parseRunId(raw["run"]);
  }

  if (kind === "schema_versions") {
    return parseSchemaVersions(raw);
  }

  if (kind === "named" && isWireObj(raw["named"])) {
    return parseNamedTarget(raw["named"]);
  }

  return parseNamedTarget(raw);
}

function decodeSubject(record: RefusalRecord): ReasonSubject {
  const target = parseSubjectTarget(record.target);
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const call = record.call as CallName;

  return target !== undefined ? { call, target } : { call };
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
  const p = record.payload;
  const makers = reqIdMakers();

  switch (record.refusalClass) {
    case "Transient":
    case "TRANSIENT_ERROR":
      return {
        kind: "TRANSIENT_ERROR",
        code: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ record.code as TransientCode,
        retry: "LATER",
        subject,
        detail,
      };
    case "Deploy":
    case "DEPLOY_ERROR":
      return {
        kind: "DEPLOY_ERROR",
        code: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ record.code as DeployCode,
        retry: "AFTER_DEPLOYMENT_CHANGE",
        subject,
        detail,
      };
    case "InvalidCall":
    case "INVALID_CALL":
      return {
        kind: "INVALID_CALL",
        code: /* SAFETY: core refusal envelope narrows to the declared refusal union for this operation. */ record.code as InvalidCallCode,
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        field: record.field ?? "",
      };
    default:
      break;
  }

  switch (record.code) {
    case "KEY_CONFLICT":
      return {
        kind: "KEY_CONFLICT",
        run: parseRunId(p["existing"] ?? p["existing_run"] ?? p["existingRun"]),
        subject,
        detail,
      };
    case "RUN_OF_ANOTHER_DEFINITION": {
      const found = parseNamedTarget(p["found"]) ?? {
        kind: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ "TASK" as NameKind,
        name: strField(p, "actual_name") || strField(p, "actualName"),
      };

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
          strField(p, "workflow_run") || strField(p, "workflowRun"),
        ),
      };
    case "GRAPH_RUN_REFUSES_END_REQUEST":
      return { kind: "DEFECT", wireCode: "GRAPH_RUN_REFUSES_END_REQUEST", subject, detail };
    case "SIGNAL_DEDUP_KEY_CONFLICT":
      return {
        kind: "SIGNAL_DEDUP_KEY_CONFLICT",
        code: "SIGNAL_DEDUP_KEY_CONFLICT",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        firstSentAt: dateFromMicrosField(p, "first_sent_at", "first_sent_at_us", "firstSentAt"),
      };
    case "SCHEDULE_NAME_TAKEN":
      return { kind: "SCHEDULE_NAME_TAKEN", subject, detail };
    case "STEP_LIMIT_REACHED":
      return {
        kind: "STEP_LIMIT_REACHED",
        code: "STEP_LIMIT_REACHED",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        steps: numField(p, "steps") || numField(p, "limit"),
      };
    case "RERUN_SOURCE_IS_CHILD":
      return {
        kind: "RERUN_SOURCE_IS_CHILD",
        code: "RERUN_SOURCE_IS_CHILD",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        root: makers.workflowRunId(strField(p, "root") || strField(p, "parent")),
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
    case "NEW_SEGMENT_WITH_OPEN_STEPS":
      return {
        kind: "NEW_SEGMENT_WITH_OPEN_STEPS",
        code: "NEW_SEGMENT_WITH_OPEN_STEPS",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        openSteps: numField(p, "open_steps") || numField(p, "openSteps"),
      };
    case "VERSION_MOVE_OF_GRAPH_RUN":
      return { kind: "DEFECT", wireCode: "VERSION_MOVE_OF_GRAPH_RUN", subject, detail };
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
        signal: strField(p, "signal"),
      };
    case "FIRE_TIME_TAKEN_BY_ANOTHER_RUN":
      return {
        kind: "FIRE_TIME_TAKEN_BY_ANOTHER_RUN",
        code: "FIRE_TIME_TAKEN_BY_ANOTHER_RUN",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        run: parseRunId(p["run"] ?? p["existing_run"] ?? p["existingRun"]),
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
    case "BATCH_ITEM_REFUSED": {
      const item = typeof p["item"] === "number" ? p["item"] : numField(p, "index");
      const rawCause = p["cause"];

      if (isWireObj(rawCause) && strField(rawCause, "class") === "KeyConflict") {
        return {
          kind: "BATCH_ITEM_KEY_CONFLICT",
          code: "BATCH_ITEM_KEY_CONFLICT",
          retry: "AFTER_CALL_CHANGE",
          subject,
          detail,
          item,
          existing: parseRunId(rawCause["existing"]),
        };
      }

      const cause: InvalidCall = isWireObj(rawCause)
        ? {
            kind: "INVALID_CALL",
            // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
            code: requiredStrField(rawCause, "code", "wire.refusal") as InvalidCallCode,
            retry: "AFTER_CALL_CHANGE",
            subject,
            detail,
            field: strField(rawCause, "field"),
          }
        : {
            kind: "INVALID_CALL",
            // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
            code: (optStrField(p, "inner_code") ?? optStrField(p, "innerCode") ?? "INPUT_REFUSED") as InvalidCallCode,
            retry: "AFTER_CALL_CHANGE",
            subject,
            detail,
            field: optStrField(p, "inner_field") ?? optStrField(p, "innerField") ?? "",
          };

      return {
        kind: "BATCH_ITEM_REFUSED",
        code: "BATCH_ITEM_REFUSED",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        item,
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
    case "RUN_ALREADY_ENDED":
      return makeRunAlreadyEnded({
        subject,
        detail,
        end: optionalRunEndKind(p, "end"),
        endedAt: optionalDateFromMicrosField(p, "ended_at", "ended_at_us", "endedAt"),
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
      return { kind: "DEFECT", wireCode: "ATTEMPT_LOST_CLAIM", subject, detail };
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
      const rawCurrent = p["current"];
      let current: QuarantineId | undefined;

      if (typeof rawCurrent === "string" && rawCurrent.length > 0) {
        current = makers.quarantineId(rawCurrent);
      } else if (isWireObj(rawCurrent) && strField(rawCurrent, "kind") === "quarantine") {
        const qid = strField(rawCurrent, "quarantine_id") || strField(rawCurrent, "id");

        if (qid.length > 0) {
          current = makers.quarantineId(qid);
        }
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
    case "FEED_GAP": {
      const rawPos = p["lowest_position"] ?? p["lowestPosition"];
      let posText: string;

      if (isWireObj(rawPos)) {
        posText = strField(rawPos, "text");
      } else if (typeof rawPos === "string") {
        posText = rawPos;
      } else {
        posText =
          strField(p, "earliest_available_position") ||
          strField(p, "earliestAvailablePosition");
      }

      return {
        kind: "FEED_GAP",
        code: "FEED_GAP",
        retry: "NEVER",
        subject,
        detail,
        lowestPosition: makeFeedPositionInline(posText),
      };
    }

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
        deadAt: dateFromMicrosField(p, "dead_at", "dead_at_us", "deadAt"),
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
        limit: strField(p, "limit"),
        maxOpen: numField(p, "max_open") || numField(p, "maxOpen"),
      };
    case "BATCH_ITEM_RUN_LIMIT_FULL":
      return {
        kind: "BATCH_ITEM_RUN_LIMIT_FULL",
        code: "BATCH_ITEM_RUN_LIMIT_FULL",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
        item: typeof p["item"] === "number" ? p["item"] : numField(p, "index"),
        limit: strField(p, "limit"),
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
      const rawState = p["state"];

      const stateStr = isWireObj(rawState)
        ? strField(rawState, "state")
        : typeof rawState === "string"
          ? rawState
          : "ENDED";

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
        bufferLimit: numField(p, "buffer_limit") || numField(p, "bufferLimit"),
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
        run: makers.workflowRunId(strField(p, "run")),
      };
    case "KEY_RUN_ENDED_INSIDE_WINDOW":
      return {
        kind: "KEY_RUN_ENDED_INSIDE_WINDOW",
        code: "KEY_RUN_ENDED_INSIDE_WINDOW",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
        endedRun: makers.workflowRunId(strField(p, "ended_run") || strField(p, "run")),
        windowEndsAt: dateFromMicrosField(
          p,
          "window_ends_at",
          "window_ends_at_us",
          "windowEndsAt",
        ),
      };
    case "KEY_RUN_ENDED_KEY_KEPT_FOREVER":
      return {
        kind: "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
        code: "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        endedRun: makers.workflowRunId(strField(p, "ended_run") || strField(p, "run")),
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
      const rawCause = p["cause"] ?? p["refusal"];
      let cause: DeployError | InvalidCall;

      if (isWireObj(rawCause) && strField(rawCause, "class") === "Deploy") {
        cause = {
          kind: "DEPLOY_ERROR",
          code: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ requiredStrField(rawCause, "code", "wire.refusal") as DeployCode,
          retry: "AFTER_DEPLOYMENT_CHANGE",
          subject,
          detail,
        };
      } else if (isWireObj(rawCause)) {
        cause = {
          kind: "INVALID_CALL",
          code: /* SAFETY: core refusal envelope narrows to the declared refusal union for this operation. */ requiredStrField(rawCause, "code", "wire.refusal") as InvalidCallCode,
          retry: "AFTER_CALL_CHANGE",
          subject,
          detail,
          field: strField(rawCause, "field"),
        };
      } else {
        cause = makeInvalidCall("INPUT_REFUSED", subject.call, detail);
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
      const rawLostCall = p["lost_call"];
      let lostCallText: string | undefined;
      let newRuns: readonly (TaskRunId | WorkflowRunId)[] = [];

      if (isWireObj(rawLostCall)) {
        lostCallText = optStrField(rawLostCall, "text");
        newRuns = parseRunIdList(rawLostCall["new_runs"]);
      } else {
        lostCallText = optStrField(p, "lost_call_text") ?? optStrField(p, "lostCallText");
        newRuns = parseRunIdList(p["new_runs"] ?? p["newRuns"]);
      }

      return makeLostReply(subject, detail, { keyed: false, text: lostCallText, runs: newRuns });
    }

    case "OUTCOME_UNKNOWN_CALL_AGAIN":
      return makeLostReply(subject, detail, { keyed: true });
    case "OUTCOME_UNKNOWABLE": {
      const rawRunIds = p["run_ids"] ?? p["runIds"];
      let runIds: readonly (TaskRunId | WorkflowRunId)[] = [];

      if (isWireObj(rawRunIds) && strField(rawRunIds, "kind") === "runs") {
        runIds = parseRunIdList(rawRunIds["runs"]);
      } else if (Array.isArray(rawRunIds)) {
        runIds = parseRunIdList(rawRunIds);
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
      const rawCause = p["cause"];
      let cause: TransientCode | DeployCode;

      if (isWireObj(rawCause)) {
        cause = /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ requiredStrField(rawCause, "code", "wire.refusal") as
          | TransientCode
          | DeployCode;
      } else if (typeof rawCause === "string" && rawCause.length > 0) {
        cause = /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ rawCause as TransientCode | DeployCode;
      } else {
        cause = "DATABASE_TRANSACTION_ROLLED_BACK";
      }

      return {
        kind: "CALLER_TRANSACTION_FAILED",
        code: "CALLER_TRANSACTION_FAILED",
        retry: "AFTER_CALLER_TRANSACTION_RESTART",
        subject,
        detail,
        cause,
      };
    }

    default:
      throw new HorsiesDefect(
        "refusalFromRecord",
        `unrecognized wire refusal class=${record.refusalClass} code=${record.code}`,
      );
  }
}

