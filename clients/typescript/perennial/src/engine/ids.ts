// Branded IDs, refs, tokens, cursors, and HeldCall wired directly to
// perennial-core text-form parsers and formatters via the native bridge.

import type { ExpectedLostCall, LostRunsFacts, ParsedLostCall } from "./results.ts";
import { getAddon, unwrapSync, type DeferredVerbName, type NativeTextOutcome } from "./bridge.ts";
import {
  err,
  PerennialDefect,
  makeInvalidCall,
  REPLY_LOST,
  makeLostReply,
  ok,
  registerLostCallParser,
  registerRefusalIdMakers,
} from "./results.ts";
import { brand } from "./types.ts";
import type {
  ChangeToken as ChangeTokenType,
  ChangeTokenApi,
  HeldCall as HeldCallType,
  HeldCallApi,
  EncodedError,
  ErrorDataErased,
  EncodedValue,
  FeedPosition as FeedPositionType,
  FeedPositionApi,
  InvalidCall,
  InvalidCallCode,
  Err,
  Ok,
  DurableRunRef as DurableRunRefType,
  GraphRunRef as GraphRunRefType,
  ParseHeldCallInvalid,
  ParseInvalid,
  ParseLostInvalid,
  GraphRunRefApi,
  DurableRunRefApi,
  PageCursor as PageCursorType,
  PageCursorApi,
  TraceLink as TraceLinkType,
  TraceLinkApi,
  QuarantineId as QuarantineIdType,
  QuarantineIdApi,
  TaskRunId as TaskRunIdType,
  TaskRunIdApi,
  TaskRunRef as TaskRunRefType,
  TaskRunRefApi,
  ChildProcessIncidentId as ChildProcessIncidentIdType,
  WorkerId as WorkerIdType,
  ChildProcessIncidentIdApi,
  WorkerIdApi,
  WorkflowRunId as WorkflowRunIdType,
  WorkflowRunIdApi,
  WorkflowRunRef as WorkflowRunRefType,
} from "./types.ts";

/** The prefix of the text form of a task run id and of a workflow run id (`TextFormKind::prefix` of the core). */
export const TASK_RUN_ID_PREFIX = "tr_";
export const WORKFLOW_RUN_ID_PREFIX = "wr_";

const UTF8_DECODER: TextDecoder = new TextDecoder("utf-8", { fatal: true });
const UTF8_ENCODER: TextEncoder = new TextEncoder();

interface TextBrandedInternal {
  readonly _text: string;
  readonly _uuid?: string | undefined;
}

/** What a run ref keeps for the package alone: the definition that made it (`undefined` for a ref from an id, or the name
 * facts read from a run), and whether its values stay encoded. */
export interface RunRefFacts {
  readonly definition: unknown;
  readonly isUntyped: boolean | undefined;
}

type AnyRunRefType = TaskRunRefType<unknown, unknown, unknown> | WorkflowRunRefType<unknown, unknown, unknown>;

/** A run ref. The facts of the package are private: a definition can name itself, and no text, log or comparison of an
 * answer may walk into it. */
class RunRefValue<Id extends TaskRunIdType | WorkflowRunIdType> {
  readonly id: Id;
  readonly #facts: RunRefFacts;

  constructor(id: Id, facts: RunRefFacts) {
    this.id = id;
    this.#facts = facts;
  }

  static factsOf(ref: object): RunRefFacts | undefined {
    return #facts in ref ? ref.#facts : undefined;
  }

  /** The id of the run in its text form (`tr_...`, `wr_...`), so that `JSON.stringify` of an answer names the run. */
  toJSON(): string {
    return this.id.toText();
  }
}

class TaskRunRefValue extends RunRefValue<TaskRunIdType> {
  readonly taskName: TaskRunRefType<unknown, unknown, unknown>["taskName"];

  constructor(id: TaskRunIdType, taskName: string | undefined, facts: RunRefFacts) {
    super(id, facts);
    this.taskName = taskName ?? NOT_KNOWN;
    Object.freeze(this);
  }
}

class WorkflowRunRefValue extends RunRefValue<WorkflowRunIdType> {
  readonly form: "DURABLE_FUNCTION" | "GRAPH";
  readonly workflowName: WorkflowRunRefType<unknown, unknown, unknown>["workflowName"];
  readonly workflowVersion: WorkflowRunRefType<unknown, unknown, unknown>["workflowVersion"];

  constructor(
    id: WorkflowRunIdType,
    named: { readonly form: "DURABLE_FUNCTION" | "GRAPH"; readonly name: string | undefined; readonly version: number | undefined },
    facts: RunRefFacts,
  ) {
    super(id, facts);
    this.form = named.form;
    this.workflowName = named.name ?? NOT_KNOWN;
    this.workflowVersion = named.version ?? NOT_KNOWN;
    Object.freeze(this);
  }
}

const NO_FACTS: RunRefFacts = Object.freeze({ definition: undefined, isUntyped: undefined });

/** The private facts of `ref`. An object that this package did not make has none, so its values stay encoded. Pure. */
export function runRefFactsOf(ref: AnyRunRefType): RunRefFacts {
  return RunRefValue.factsOf(ref) ?? NO_FACTS;
}

/** The kind of a held call: one per held verb (`SEND`, `SEND_KEYED`, ...). */
export type HeldVerb = HeldCallType["kind"];

/** What the runs of a held call are runs of, as the core records it in the call. */
export type HeldRunsOf =
  | { readonly kind: "TASK"; readonly taskName: string }
  | {
      readonly kind: "WORKFLOW";
      readonly workflowName: string;
      readonly workflowVersion: number;
      readonly form: "GRAPH" | "DURABLE_FUNCTION";
    }
  | { readonly kind: "SIGNAL_TARGET" }
  | { readonly kind: "TASK_BY_ID" }
  | { readonly kind: "WORKFLOW_BY_ID"; readonly form: "GRAPH" | "DURABLE_FUNCTION" };

/** What the client knows about the runs of a call that it made. `WORKFLOW_OF_ANY_VERSION`: the run of a rerun, which has the
 * version of its source run. The ref of the source can name another one: a run keeps its workflow when it moves to another
 * version, and a newer definition makes a ref of a stored id. */
export type ExpectedRunsOf =
  | HeldRunsOf
  | { readonly kind: "WORKFLOW_OF_ANY_VERSION"; readonly workflowName: string; readonly form: "GRAPH" | "DURABLE_FUNCTION" };

/** The definition of the runs of a held call in a wire answer of a caller transaction. */
export type WireHeldDefinition =
  | { readonly kind: "task"; readonly taskName: string }
  | {
      readonly kind: "workflow";
      readonly workflowName: string;
      readonly version: number;
      readonly form: { readonly kind: "graph" | "durable_function" };
    }
  | { readonly kind: "signal_target" }
  | { readonly kind: "task_by_id" }
  | {
      readonly kind: "workflow_by_id";
      readonly form: { readonly kind: "graph" | "durable_function" };
    };

/** The `call` member of a held answer: its text, its verb and the definition of its runs. */
export interface WireHeldCall {
  readonly text: string;
  readonly verb: { readonly kind: string };
  readonly definition: WireHeldDefinition;
}

export interface HeldCallInternal {
  readonly kind: HeldVerb;
  /** The id of the call, read from its text. */
  readonly id: string;
  readonly _text: string;
  /** What the runs of the call are runs of: the refs of the answer of `app.heldAnswer` carry it. */
  readonly _runsOf: HeldRunsOf;
  /** The definition of the target of a call that this client made (a task, a workflow); absent for a parsed call. */
  readonly _targetDef?: unknown;
  /** The definition of the signal of a call that this client made; absent for a parsed call. */
  readonly _signalDef?: unknown;
  toText(): string;
}

/** The held verbs by the name that the core gives them. */
const HELD_VERB_OF_CORE_NAME: Readonly<Record<DeferredVerbName, HeldVerb>> = Object.freeze({
  TASK_SEND: "SEND",
  TASK_SEND_KEYED: "SEND_KEYED",
  TASK_SEND_BATCH: "SEND_BATCH",
  TASK_SEND_BATCH_KEYED: "SEND_BATCH_KEYED",
  TASK_RERUN: "RERUN",
  TASK_RERUN_KEYED: "RERUN_KEYED",
  WORKFLOW_START: "START",
  WORKFLOW_START_KEYED: "START_KEYED",
  WORKFLOW_START_BATCH: "START_BATCH",
  WORKFLOW_START_BATCH_KEYED: "START_BATCH_KEYED",
  WORKFLOW_RERUN: "RERUN",
  WORKFLOW_RERUN_KEYED: "RERUN_KEYED",
  SIGNAL: "SIGNAL",
  SIGNAL_OR_START: "SIGNAL_OR_START",
});

function heldVerbOfCoreName(name: string, subject: string): HeldVerb {
  // SAFETY: the table is read by a name that the core gave, so the name may be one that it has no entry for.
  const verb = (HELD_VERB_OF_CORE_NAME as Readonly<Record<string, HeldVerb | undefined>>)[name];

  if (verb === undefined) {
    throw new PerennialDefect(subject, `the core named the held verb ${name}, which this client does not know`);
  }

  return verb;
}

/** What the runs of a call are runs of, as the core records it in the call. Pure. */
export function heldRunsOfWire(definition: WireHeldDefinition): HeldRunsOf {
  switch (definition.kind) {
    case "task":
      return { kind: "TASK", taskName: definition.taskName };
    case "workflow":
      return {
        kind: "WORKFLOW",
        workflowName: definition.workflowName,
        workflowVersion: definition.version,
        form: definition.form.kind === "graph" ? "GRAPH" : "DURABLE_FUNCTION",
      };
    case "signal_target":
      return { kind: "SIGNAL_TARGET" };
    case "task_by_id":
      return { kind: "TASK_BY_ID" };
    case "workflow_by_id":
      return {
        kind: "WORKFLOW_BY_ID",
        form: definition.form.kind === "graph" ? "GRAPH" : "DURABLE_FUNCTION",
      };
  }
}

/** Whether the runs that the core `held` are the runs that the client expects. Pure. */
function areRunsOf(held: HeldRunsOf, expected: ExpectedRunsOf): boolean {
  switch (expected.kind) {
    case "TASK":
      return held.kind === "TASK" && held.taskName === expected.taskName;
    case "WORKFLOW":
      return (
        held.kind === "WORKFLOW" &&
        held.workflowName === expected.workflowName &&
        held.workflowVersion === expected.workflowVersion &&
        held.form === expected.form
      );
    case "WORKFLOW_OF_ANY_VERSION":
      return held.kind === "WORKFLOW" && held.workflowName === expected.workflowName && held.form === expected.form;
    case "SIGNAL_TARGET":
      return held.kind === "SIGNAL_TARGET";
    case "TASK_BY_ID":
      return held.kind === "TASK_BY_ID";
    case "WORKFLOW_BY_ID":
      return held.kind === "WORKFLOW_BY_ID" && held.form === expected.form;
  }
}

/**
 * The held call of a held answer of this client: the verb and the definition that the core records in the call are
 * checked against the verb and the definition of the call that was made. A different verb or definition is a defect.
 */
export function heldCallOfAnswer(
  call: WireHeldCall,
  expected: { readonly verb: HeldVerb; readonly runsOf?: ExpectedRunsOf | undefined },
  subject: string,
  targetDef?: unknown,
  signalDef?: unknown,
): HeldCallInternal {
  const verb = heldVerbOfCoreName(call.verb.kind.toUpperCase(), subject);
  const runsOf = heldRunsOfWire(call.definition);

  if (verb !== expected.verb) {
    throw new PerennialDefect(subject, `the call is a ${expected.verb}, and the core held it as ${verb}`);
  }

  if (expected.runsOf !== undefined && !areRunsOf(runsOf, expected.runsOf)) {
    throw new PerennialDefect(
      subject,
      `the call is of ${JSON.stringify(expected.runsOf)}, and the core held runs of ${JSON.stringify(runsOf)}`,
    );
  }

  return makeHeldCall(call.text, verb, runsOf, targetDef, signalDef);
}

/** Prototype-backed branded text ID for kinds whose text form is known at construction (0 per-ID closures). */
class TextIdValue<B extends string> {
  readonly [brand]: B;
  readonly _text: string;

  constructor(tag: B, text: string) {
    this[brand] = tag;
    this._text = text;
    Object.freeze(this);
  }

  toText(): string {
    return this._text;
  }

  toJSON(): string {
    return this._text;
  }
}

/** Prototype-backed `TaskRunId` with lazy core text formatting and lazy UUID parsing (0 eager N-API calls, 0 per-ID closures). */
class TaskRunIdValue {
  readonly [brand] = "TaskRunId" as const;
  readonly kind = "TASK_RUN_ID" as const;
  readonly _uuid: string | undefined;
  #text: string | undefined;
  #parsedUuid: string | undefined;

  constructor(text: string | undefined, uuid: string | undefined) {
    this.#text = text;
    this._uuid = uuid;
    this.#parsedUuid = uuid;
    Object.freeze(this);
  }

  toText(): string {
    if (this.#text === undefined) {
      const uuid = this._uuid ?? "";
      const formatted = unwrapSync("formatTaskRunId", () => getAddon().formatTaskRunId(uuid));

      this.#text = formatted.ok && formatted.value !== null && formatted.value !== undefined ? formatted.value : uuid;
    }

    return this.#text;
  }

  toJSON(): string {
    return this.toText();
  }

  static uuidOf(id: TaskRunIdType): string | undefined {
    if (id instanceof TaskRunIdValue) {
      if (id.#parsedUuid !== undefined && id.#parsedUuid.length > 0) {
        return id.#parsedUuid;
      }

      const text = id.#text;

      if (text !== undefined && text.startsWith(TASK_RUN_ID_PREFIX)) {
        const parsed = unwrapSync("parseTaskRunId", () => getAddon().parseTaskRunId(text));

        if (parsed.ok && typeof parsed.value === "string") {
          id.#parsedUuid = parsed.value;

          return parsed.value;
        }
      }

      return text;
    }

    return undefined;
  }
}

/** Prototype-backed `WorkflowRunId` with lazy core text formatting and lazy UUID parsing (0 eager N-API calls, 0 per-ID closures). */
class WorkflowRunIdValue {
  readonly [brand] = "WorkflowRunId" as const;
  readonly kind = "WORKFLOW_RUN_ID" as const;
  readonly _uuid: string | undefined;
  #text: string | undefined;
  #parsedUuid: string | undefined;

  constructor(text: string | undefined, uuid: string | undefined) {
    this.#text = text;
    this._uuid = uuid;
    this.#parsedUuid = uuid;
    Object.freeze(this);
  }

  toText(): string {
    if (this.#text === undefined) {
      const uuid = this._uuid ?? "";
      const formatted = unwrapSync("formatWorkflowRunId", () => getAddon().formatWorkflowRunId(uuid));

      this.#text = formatted.ok && formatted.value !== null && formatted.value !== undefined ? formatted.value : uuid;
    }

    return this.#text;
  }

  toJSON(): string {
    return this.toText();
  }

  static uuidOf(id: WorkflowRunIdType): string | undefined {
    if (id instanceof WorkflowRunIdValue) {
      if (id.#parsedUuid !== undefined && id.#parsedUuid.length > 0) {
        return id.#parsedUuid;
      }

      const text = id.#text;

      if (text !== undefined && text.startsWith(WORKFLOW_RUN_ID_PREFIX)) {
        const parsed = unwrapSync("parseWorkflowRunId", () => getAddon().parseWorkflowRunId(text));

        if (parsed.ok && typeof parsed.value === "string") {
          id.#parsedUuid = parsed.value;

          return parsed.value;
        }
      }

      return text;
    }

    return undefined;
  }
}

/** Prototype-backed `WorkerId` with lazy core text formatting (0 eager N-API calls, 0 per-ID closures). */
class WorkerIdValue {
  readonly [brand] = "WorkerId" as const;
  readonly _workerNumber: number | undefined;
  #text: string | undefined;

  constructor(text: string | undefined, workerNumber: number | undefined) {
    this.#text = text;
    this._workerNumber = workerNumber;
    Object.freeze(this);
  }

  toText(): string {
    if (this.#text === undefined) {
      const workerNumber = this._workerNumber;

      if (workerNumber === undefined) {
        throw new PerennialDefect("formatWorkerId", "a WorkerId has neither text nor worker number");
      }

      const formatted = unwrapSync("formatWorkerId", () => getAddon().formatWorkerId(workerNumber));

      if (!formatted.ok || typeof formatted.value !== "string") {
        throw new PerennialDefect("formatWorkerId", `the core could not write the text form of the worker ${String(workerNumber)}`);
      }

      this.#text = formatted.value;
    }

    return this.#text;
  }

  toJSON(): string {
    return this.toText();
  }
}

/** Prototype-backed `ChildProcessIncidentId` with lazy core text formatting (0 eager N-API calls, 0 per-ID closures). */
class ChildProcessIncidentIdValue {
  readonly [brand] = "ChildProcessIncidentId" as const;
  #text: string | undefined;
  readonly #incident: bigint | undefined;

  constructor(text: string | undefined, incident: bigint | undefined) {
    this.#text = text;
    this.#incident = incident;
    Object.freeze(this);
  }

  toText(): string {
    if (this.#text === undefined) {
      const incident = this.#incident;

      if (incident === undefined) {
        throw new PerennialDefect("formatChildProcessIncidentId", "a ChildProcessIncidentId has neither text nor number");
      }

      const formatted = unwrapSync("formatChildProcessIncidentId", () => getAddon().formatChildProcessIncidentId(incident));

      if (!formatted.ok || typeof formatted.value !== "string") {
        throw new PerennialDefect(
          "formatChildProcessIncidentId",
          `the core could not write the text form of the incident ${String(incident)}`,
        );
      }

      this.#text = formatted.value;
    }

    return this.#text;
  }

  toJSON(): string {
    return this.toText();
  }
}

/** Build a branded `TaskRunId` from its canonical UUID. Formats lazily on `toText()` / `toJSON()`. */
export function makeTaskRunIdFromUuid(uuid: string): TaskRunIdType {
  return new TaskRunIdValue(undefined, uuid);
}

/** Build a branded `TaskRunId` from a validated or wire text form (or UUID). */
export function makeTaskRunIdFromWire(textOrUuid: string): TaskRunIdType {
  if (textOrUuid.startsWith(TASK_RUN_ID_PREFIX)) {
    return new TaskRunIdValue(textOrUuid, undefined);
  }

  return new TaskRunIdValue(undefined, textOrUuid);
}

function makeTaskRunIdRaw(text: string, uuid?: string): TaskRunIdType {
  return new TaskRunIdValue(text, uuid);
}

/** Extract the raw canonical UUID string from a branded `TaskRunId`. */
export function taskRunIdToUuid(id: TaskRunIdType): string {
  const cached = TaskRunIdValue.uuidOf(id);

  if (cached !== undefined) {
    return cached;
  }

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const internal = id as unknown as TextBrandedInternal;

  if (typeof internal._uuid === "string" && internal._uuid.length > 0) {
    return internal._uuid;
  }

  const text = id.toText();

  if (text.startsWith(TASK_RUN_ID_PREFIX)) {
    const parsed = unwrapSync("parseTaskRunId", () => getAddon().parseTaskRunId(text));

    if (parsed.ok && typeof parsed.value === "string") {
      return parsed.value;
    }
  }

  return text;
}

/** Build a branded `WorkflowRunId` from its canonical UUID. Formats lazily on `toText()` / `toJSON()`. */
export function makeWorkflowRunIdFromUuid(uuid: string): WorkflowRunIdType {
  return new WorkflowRunIdValue(undefined, uuid);
}

/** Build a branded `WorkflowRunId` from a wire text form or UUID. */
export function makeWorkflowRunIdFromWire(textOrUuid: string): WorkflowRunIdType {
  if (textOrUuid.startsWith(WORKFLOW_RUN_ID_PREFIX)) {
    return new WorkflowRunIdValue(textOrUuid, undefined);
  }

  return new WorkflowRunIdValue(undefined, textOrUuid);
}

function makeWorkflowRunIdRaw(text: string, uuid?: string): WorkflowRunIdType {
  return new WorkflowRunIdValue(text, uuid);
}

/** Extract the raw canonical UUID string from a branded `WorkflowRunId`. */
export function workflowRunIdToUuid(id: WorkflowRunIdType): string {
  const cached = WorkflowRunIdValue.uuidOf(id);

  if (cached !== undefined) {
    return cached;
  }

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const internal = id as unknown as TextBrandedInternal;

  if (typeof internal._uuid === "string" && internal._uuid.length > 0) {
    return internal._uuid;
  }

  const text = id.toText();

  if (text.startsWith(WORKFLOW_RUN_ID_PREFIX)) {
    const parsed = unwrapSync("parseWorkflowRunId", () => getAddon().parseWorkflowRunId(text));

    if (parsed.ok && typeof parsed.value === "string") {
      return parsed.value;
    }
  }

  return text;
}

export function makeQuarantineId(text: string): QuarantineIdType {
  return new TextIdValue("QuarantineId", text);
}

export function makeQuarantineIdFromParts(eventSeq: number | bigint, workflowRunUuid?: string): QuarantineIdType {
  const formatted = unwrapSync("formatQuarantineId", () =>
    getAddon().formatQuarantineId(BigInt(eventSeq), workflowRunUuid ?? null),
  );

  if (!formatted.ok || typeof formatted.value !== "string") {
    throw new PerennialDefect("formatQuarantineId", `the core could not write the text form of the quarantine of event ${String(eventSeq)}`);
  }

  return makeQuarantineId(formatted.value);
}

export function makeWorkerId(workerNumber: number): WorkerIdType {
  return new WorkerIdValue(undefined, workerNumber);
}

export function makeWorkerIdFromText(text: string, workerNumber?: number): WorkerIdType {
  return new WorkerIdValue(text, workerNumber);
}

export function makeChildProcessIncidentIdFromText(text: string): ChildProcessIncidentIdType {
  return new ChildProcessIncidentIdValue(text, undefined);
}

/** The id of the incident that the database numbers `incident`. Formats lazily on `toText()` / `toJSON()`. */
export function makeChildProcessIncidentId(incident: bigint): ChildProcessIncidentIdType {
  return new ChildProcessIncidentIdValue(undefined, incident);
}

export function workerIdToNumber(id: WorkerIdType): number {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const internal = id as unknown as { readonly _workerNumber?: number | undefined };

  if (typeof internal._workerNumber === "number") {
    return internal._workerNumber;
  }

  const parsed = unwrapSync("parseWorkerId", () => getAddon().parseWorkerId(id.toText()));

  if (parsed.ok && typeof parsed.value === "number") {
    return parsed.value;
  }

  return 0;
}

export function makeFeedPosition(text: string): FeedPositionType {
  return new TextIdValue("FeedPosition", text);
}

export function makeChangeToken(text: string): ChangeTokenType {
  return new TextIdValue("ChangeToken", text);
}

/**
 * What a change token names: the run, the wait that made the token (`STATE` or `PUBLISHED`), and the position that the
 * wait saw (the state change number, or the publish count).
 */
export type ChangeTokenFacts =
  | { readonly kind: "STATE" | "PUBLISHED"; readonly runUuid: string; readonly position: number }
  | { readonly kind: "NOT_READABLE"; readonly detail: string };

/** The facts that `token` names. A token whose text the core cannot read names none. */
export function changeTokenFacts(token: ChangeTokenType): ChangeTokenFacts {
  const facts = unwrapSync("changeTokenFacts", () => getAddon().changeTokenFacts(token.toText()));

  if (!facts.ok) {
    return { kind: "NOT_READABLE", detail: facts.detail ?? "the core gave no detail" };
  }

  if ((facts.kind !== "STATE" && facts.kind !== "PUBLISHED") || typeof facts.runUuid !== "string" || typeof facts.position !== "number") {
    throw new PerennialDefect("ChangeToken", "core fact missing: the facts of a change token name no kind, no run or no position");
  }

  return { kind: facts.kind, runUuid: facts.runUuid, position: facts.position };
}

/** The token of a state wait that saw the state change number `stateChangeSeq` of the run `runUuid`. */
export function makeStateChangeToken(runUuid: string, stateChangeSeq: number): ChangeTokenType {
  return changeTokenOfText(unwrapSync("formatStateChangeToken", () => getAddon().formatStateChangeToken(runUuid, stateChangeSeq)));
}

/** The token of a wait that saw the publish number `publishCount` of the value `valueNameId` of the run `runUuid`. */
export function makePublishedChangeToken(runUuid: string, valueNameId: number, publishCount: number): ChangeTokenType {
  return changeTokenOfText(
    unwrapSync("formatPublishedChangeToken", () => getAddon().formatPublishedChangeToken(runUuid, valueNameId, publishCount)),
  );
}

function changeTokenOfText(formatted: NativeTextOutcome): ChangeTokenType {
  if (!formatted.ok || typeof formatted.value !== "string") {
    throw new PerennialDefect("ChangeToken", `the core cannot write the text of a change token: ${formatted.detail ?? "no detail"}`);
  }

  return makeChangeToken(formatted.value);
}

export function makePageCursor(text: string): PageCursorType {
  return new TextIdValue("PageCursor", text);
}

/** The offset of the first invalid UTF-8 sequence, or `undefined` when the bytes are valid UTF-8. Pure. */
function firstInvalidUtf8Byte(bytes: Uint8Array): number | undefined {
  let offset = 0;

  while (offset < bytes.length) {
    const lead = bytes[offset] ?? 0;

    if (lead <= 0x7f) {
      offset += 1;

      continue;
    }

    let continuations: number;
    let low = 0x80;
    let high = 0xbf;

    if (lead >= 0xc2 && lead <= 0xdf) {
      continuations = 1;
    } else if (lead >= 0xe0 && lead <= 0xef) {
      continuations = 2;

      if (lead === 0xe0) {
        low = 0xa0;
      } else if (lead === 0xed) {
        high = 0x9f;
      }
    } else if (lead >= 0xf0 && lead <= 0xf4) {
      continuations = 3;

      if (lead === 0xf0) {
        low = 0x90;
      } else if (lead === 0xf4) {
        high = 0x8f;
      }
    } else {
      return offset;
    }

    if (offset + continuations >= bytes.length) {
      return offset;
    }

    const first = bytes[offset + 1] ?? 0;

    if (first < low || first > high) {
      return offset;
    }

    for (let next = 2; next <= continuations; next += 1) {
      const continuation = bytes[offset + next] ?? 0;

      if (continuation < 0x80 || continuation > 0xbf) {
        return offset;
      }
    }

    offset += continuations + 1;
  }

  return undefined;
}

/** The defect of bytes that are not UTF-8, or `undefined` when the bytes are valid UTF-8. Pure. */
export function encodedValueDefect(bytes: Uint8Array): PerennialDefect | undefined {
  const invalid = firstInvalidUtf8Byte(bytes);

  if (invalid === undefined) {
    return undefined;
  }

  const byte = bytes[invalid] ?? 0;

  return new PerennialDefect(
    "EncodedValue",
    `the stored value is not UTF-8 at byte offset ${String(invalid)} (0x${byte.toString(16).padStart(2, "0")}); the value has ${String(bytes.byteLength)} bytes`,
  );
}

/** The stored value of UTF-8 text, or a defect that names its value and the offset of its first invalid byte. */
export function makeEncodedValue(bytes: Uint8Array): EncodedValue {
  try {
    return Object.freeze({
      text: UTF8_DECODER.decode(bytes),
      sizeBytes: bytes.byteLength,
    });
  } catch {
    throw (
      encodedValueDefect(bytes) ??
      new PerennialDefect("EncodedValue", `the stored value is not UTF-8; the value has ${String(bytes.byteLength)} bytes`)
    );
  }
}

export function makeErrorDataErased(): ErrorDataErased {
  return Object.freeze({ kind: "ERROR_DATA_ERASED" as const });
}

/** The error `code` of the app, for a reader that knows no declaration of it. `data`: its stored data as text, or erased;
 * absent for an error with no data. */
export function makeEncodedError(code: string, data?: EncodedValue | ErrorDataErased): EncodedError {
  return Object.freeze({
    kind: "ENCODED_ERROR" as const,
    code,
    ...(data === undefined ? {} : { data }),
  });
}

/** Returned by a run ref getter (`taskName`, `workflowName`, `workflowVersion`) when the ref was made from an id alone. */
export const NOT_KNOWN: { readonly kind: "NOT_KNOWN" } = Object.freeze({ kind: "NOT_KNOWN" as const });

export function makeTaskRunRef<I, O, E>(
  id: TaskRunIdType,
  definition?: unknown,
  isUntyped?: boolean,
  taskName?: string,
): TaskRunRefType<I, O, E> {
  // SAFETY: a definition (or the name facts read from a run) is an object with an optional `name`.
  const name = taskName ?? (definition as { readonly name?: string } | undefined)?.name;

  return new TaskRunRefValue(id, name, { definition, isUntyped });
}

/** The facts that a copy of `ref` takes as its definition when `ref` has none: its name (and version), or none. Pure. */
export function factsDefinitionOf(ref: TaskRunRefType<unknown, unknown, unknown> | WorkflowRunRefType<unknown, unknown, unknown>): { readonly name: string; readonly version?: number } | undefined {
  if (runRefFactsOf(ref).definition !== undefined) {
    return undefined;
  }

  if ("form" in ref) {
    const name = knownWorkflowName(ref);
    const version = knownWorkflowVersion(ref);

    return name === undefined || version === undefined ? undefined : { name, version };
  }

  const name = knownTaskName(ref);

  return name === undefined ? undefined : { name };
}

/** The name of the task of `ref`, or `undefined` when the ref was made from an id alone. Pure. */
export function knownTaskName(ref: TaskRunRefType<unknown, unknown, unknown>): string | undefined {
  return typeof ref.taskName === "string" ? ref.taskName : undefined;
}

/** The name of the workflow of `ref`, or `undefined` when the ref was made from an id alone. Pure. */
export function knownWorkflowName(ref: WorkflowRunRefType<unknown, unknown, unknown>): string | undefined {
  return typeof ref.workflowName === "string" ? ref.workflowName : undefined;
}

/** The version of the workflow of `ref`, or `undefined` when the ref was made from an id alone. Pure. */
export function knownWorkflowVersion(ref: WorkflowRunRefType<unknown, unknown, unknown>): number | undefined {
  return typeof ref.workflowVersion === "number" ? ref.workflowVersion : undefined;
}

/** The form of a workflow definition: a graph, or a durable function. */
function formOf(definition: { readonly kind?: string } | undefined): "DURABLE_FUNCTION" | "GRAPH" {
  switch (definition?.kind) {
    case "GRAPH":
      return "GRAPH";
    case "DURABLE_FUNCTION":
      return "DURABLE_FUNCTION";
    case undefined:
    default:
      throw new PerennialDefect(
        "WorkflowRunRef",
        `core fact unknown: the definition of a workflow run ref has kind ${String(definition?.kind)}, which is neither GRAPH nor DURABLE_FUNCTION`,
      );
  }
}

/**
 * A ref to a workflow run. `form` follows `definition.kind` (a graph or a durable function); a ref from an id
 * (`DurableRunRef.ofId`, `GraphRunRef.ofId`) names its form in `form`.
 */
export function makeWorkflowRunRef<I, O, E>(
  id: WorkflowRunIdType,
  definition?: unknown,
  isUntyped?: boolean,
  form?: "DURABLE_FUNCTION" | "GRAPH",
  /** The facts of the run when they are not those of the definition; a version that is not known is `undefined`. */
  named?: { readonly workflowName: string; readonly workflowVersion: number | undefined },
): WorkflowRunRefType<I, O, E> {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const defObj = definition as { readonly name?: string; readonly version?: number; readonly kind?: string } | undefined;

  const ref = new WorkflowRunRefValue(
    id,
    {
      form: form ?? formOf(defObj),
      name: named?.workflowName ?? defObj?.name,
      version: named === undefined ? defObj?.version : named.workflowVersion,
    },
    { definition, isUntyped },
  );

  // SAFETY: the object has the fields of the ref type of its form.
  return ref as WorkflowRunRefType<I, O, E>;
}

/** The id that the text of a held call holds. The core wrote or read the text, so a text that does not read is a defect. */
function idOfHeldCallText(text: string): string {
  const res = unwrapSync("heldCallId", () => getAddon().heldCallId(text));

  if (!res.ok || typeof res.value !== "string") {
    throw new PerennialDefect("HeldCall.id", `the text of a held call does not read: ${res.detail ?? "the core gave no detail"}`);
  }

  return res.value;
}

/** A held call of one held verb whose runs are runs of `runsOf`. */
export function makeHeldCall(
  text: string,
  kind: HeldVerb,
  runsOf: HeldRunsOf,
  targetDef?: unknown,
  signalDef?: unknown,
): HeldCallInternal {
  const call: HeldCallInternal = {
    kind,
    get id(): string {
      return idOfHeldCallText(text);
    },
    _text: text,
    _runsOf: runsOf,
    toText(): string {
      return text;
    },
  };

  // Not enumerable: a program that lists or prints the call does not read its text again.
  Object.defineProperty(call, "id", { enumerable: false });

  // Not enumerable: a definition can name itself, and no text of an answer may walk into it.
  Object.defineProperty(call, "_targetDef", { value: targetDef });
  Object.defineProperty(call, "_signalDef", { value: signalDef });

  return Object.freeze(call);
}

/** The code or the detail that the core gives with a refused text form. A missing one is a defect. */
function requiredParseFact(value: string | null | undefined, fact: string): string {
  if (value === null || value === undefined) {
    throw new PerennialDefect("ids.parse", `core fact missing: the answer of a refused text form has no ${fact}`);
  }

  return value;
}

/** The codes of a refused text for each kind of parse. The types make each list complete. */
const PARSE_CODES: Readonly<Record<ParseInvalid, true>> = {
  TEXT_FORM_MALFORMED: true,
  TEXT_OF_ANOTHER_KIND: true,
  TEXT_FROM_NEWER_FORMAT: true,
};

const PARSE_LOST_CODES: Readonly<Record<ParseLostInvalid, true>> = { ...PARSE_CODES, TEXT_OF_ANOTHER_DEFINITION: true };

const PARSE_HELD_CALL_CODES: Readonly<Record<ParseHeldCallInvalid, true>> = {
  ...PARSE_CODES,
  CALL_OF_ANOTHER_DATABASE: true,
  CALL_STORAGE_MISMATCH: true,
};

/** The refusal of a text that the core did not read, with one of the `codes` of its parse. A text above the bound of its
 * kind is no text that Perennial ever wrote, so it is malformed; the detail of the core names its size and the bound. Defect:
 * another code, and a refusal with no code or no detail. Pure. */
function invalidTextCall<C extends ParseLostInvalid | ParseHeldCallInvalid>(
  codes: Readonly<Record<C, true>>,
  refused: { readonly code?: string | null; readonly detail?: string | null },
): Err<InvalidCall<C>> {
  const named = requiredParseFact(refused.code, "code");
  const code = named === "TEXT_SIZE_OUT_OF_RANGE" ? "TEXT_FORM_MALFORMED" : named;

  if (!Object.hasOwn(codes, code)) {
    throw new PerennialDefect("ids.parse", `the core refused a text with ${named}, which is no code of this parse`);
  }

  // SAFETY: `codes` holds the code, and it lists the codes of `C`.
  return err(makeInvalidCall(code as C, "PARSE", requiredParseFact(refused.detail, "detail"), "text") as InvalidCall<C>);
}

export const TaskRunId: TaskRunIdApi = Object.freeze({
  parse(text: string): Ok<TaskRunIdType> | Err<InvalidCall<ParseInvalid>> {
    const res = unwrapSync("parseTaskRunId", () => getAddon().parseTaskRunId(text));

    if (!res.ok || typeof res.value !== "string") {
      return invalidTextCall(PARSE_CODES, res);
    }

    return ok(makeTaskRunIdRaw(text, res.value));
  },
});

export const WorkflowRunId: WorkflowRunIdApi = Object.freeze({
  parse(text: string): Ok<WorkflowRunIdType> | Err<InvalidCall<ParseInvalid>> {
    const res = unwrapSync("parseWorkflowRunId", () => getAddon().parseWorkflowRunId(text));

    if (!res.ok || typeof res.value !== "string") {
      return invalidTextCall(PARSE_CODES, res);
    }

    return ok(makeWorkflowRunIdRaw(text, res.value));
  },
});

export const QuarantineId: QuarantineIdApi = Object.freeze({
  parse(text: string): Ok<QuarantineIdType> | Err<InvalidCall<ParseInvalid>> {
    const res = unwrapSync("parseQuarantineId", () => getAddon().parseQuarantineId(text));

    if (!res.ok) {
      return invalidTextCall(PARSE_CODES, res);
    }

    return ok(makeQuarantineId(text));
  },
});

export const WorkerId: WorkerIdApi = Object.freeze({
  parse(text: string): Ok<WorkerIdType> | Err<InvalidCall<ParseInvalid>> {
    const res = unwrapSync("parseWorkerId", () => getAddon().parseWorkerId(text));

    if (!res.ok || typeof res.value !== "number") {
      return invalidTextCall(PARSE_CODES, res);
    }

    return ok(makeWorkerIdFromText(text, res.value));
  },
});

export const ChildProcessIncidentId: ChildProcessIncidentIdApi = Object.freeze({
  parse(text: string): Ok<ChildProcessIncidentIdType> | Err<InvalidCall<ParseInvalid>> {
    const res = unwrapSync("parseChildProcessIncidentId", () => getAddon().parseChildProcessIncidentId(text));

    if (!res.ok) {
      return invalidTextCall(PARSE_CODES, res);
    }

    return ok(makeChildProcessIncidentIdFromText(text));
  },
});

export const FeedPosition: FeedPositionApi = Object.freeze({
  parse(text: string): Ok<FeedPositionType> | Err<InvalidCall<ParseInvalid>> {
    const res = unwrapSync("parseFeedPosition", () => getAddon().parseFeedPosition(text));

    if (!res.ok) {
      return invalidTextCall(PARSE_CODES, res);
    }

    return ok(makeFeedPosition(text));
  },
});

export const ChangeToken: ChangeTokenApi = Object.freeze({
  parse(text: string): Ok<ChangeTokenType> | Err<InvalidCall<ParseInvalid>> {
    const res = unwrapSync("parseChangeToken", () => getAddon().parseChangeToken(text));

    if (!res.ok || typeof res.value !== "string") {
      return invalidTextCall(PARSE_CODES, res);
    }

    return ok(makeChangeToken(res.value));
  },
});

export const PageCursor: PageCursorApi = Object.freeze({
  parse(text: string): Ok<PageCursorType> | Err<InvalidCall<ParseInvalid>> {
    const res = unwrapSync("parsePageCursor", () => getAddon().parsePageCursor(text));

    if (!res.ok || typeof res.value !== "string") {
      return invalidTextCall(PARSE_CODES, res);
    }

    return ok(makePageCursor(res.value));
  },
});

export const TraceLink: TraceLinkApi = Object.freeze({
  parse(text: string): Ok<TraceLinkType> | Err<InvalidCall<ParseInvalid>> {
    const res = unwrapSync("parseTraceLink", () => getAddon().parseTraceLink(text));

    if (!res.ok || typeof res.value !== "string") {
      return invalidTextCall(PARSE_CODES, res);
    }

    return ok(new TextIdValue("TraceLink", res.value));
  },
});

export const TaskRunRef: TaskRunRefApi = Object.freeze({
  ofId(id: TaskRunIdType): TaskRunRefType<EncodedValue, EncodedValue, EncodedError> {
    return makeTaskRunRef<EncodedValue, EncodedValue, EncodedError>(id, undefined, true);
  },
});

export const DurableRunRef: DurableRunRefApi = Object.freeze({
  ofId(id: WorkflowRunIdType): DurableRunRefType<EncodedValue, EncodedValue, EncodedError> {
    // SAFETY: `form` is DURABLE_FUNCTION, so the ref is a durable run ref.
    return makeWorkflowRunRef<EncodedValue, EncodedValue, EncodedError>(id, undefined, true, "DURABLE_FUNCTION") as DurableRunRefType<EncodedValue, EncodedValue, EncodedError>;
  },
});

export const GraphRunRef: GraphRunRefApi = Object.freeze({
  ofId(id: WorkflowRunIdType): GraphRunRefType<EncodedValue, EncodedValue> {
    // SAFETY: `form` is GRAPH, so the ref is a graph run ref.
    return makeWorkflowRunRef<EncodedValue, EncodedValue, never>(id, undefined, true, "GRAPH") as GraphRunRefType<EncodedValue, EncodedValue>;
  },
});

export const HeldCall: HeldCallApi = Object.freeze({
  parse(text: string): Ok<HeldCallType> | Err<InvalidCall<ParseHeldCallInvalid>> {
    const res = unwrapSync("parseDeferredCall", () => getAddon().parseDeferredCall(text));

    if (!res.ok) {
      return invalidTextCall(PARSE_HELD_CALL_CODES, res);
    }

    if (typeof res.verb !== "string") {
      throw new PerennialDefect("parseDeferredCall", "the core read a held call text and named no verb");
    }

    const verb = heldVerbOfCoreName(res.verb, "HeldCall.parse");
    const runsOf = heldRunsOfFacts(res, "parseDeferredCall");

    // SAFETY: a parsed call is one of the per-verb held calls, of the verb that the core read from the text.
    return ok(makeHeldCall(text, verb, runsOf) as unknown as HeldCallType);
  },
});

/** What the runs of a call are runs of, from the facts of the core (`form` says which of the other fields are set). */
function heldRunsOfFacts(
  facts: {
    readonly form?: string | null;
    readonly taskName?: string | null;
    readonly workflowName?: string | null;
    readonly workflowVersion?: number | null;
    readonly workflowForm?: string | null;
  },
  subject: string,
): HeldRunsOf {
  switch (facts.form) {
    case "TASK": {
      if (typeof facts.taskName !== "string") {
        throw new PerennialDefect(subject, "the core named task runs and no task name");
      }

      return { kind: "TASK", taskName: facts.taskName };
    }

    case "WORKFLOW": {
      if (
        typeof facts.workflowName !== "string" ||
        typeof facts.workflowVersion !== "number" ||
        (facts.workflowForm !== "GRAPH" && facts.workflowForm !== "DURABLE_FUNCTION")
      ) {
        throw new PerennialDefect(subject, "the core named workflow runs and no workflow name, version and form");
      }

      return {
        kind: "WORKFLOW",
        workflowName: facts.workflowName,
        workflowVersion: facts.workflowVersion,
        form: facts.workflowForm,
      };
    }

    case "SIGNAL_TARGET":
      return { kind: "SIGNAL_TARGET" };
    case "TASK_BY_ID":
      return { kind: "TASK_BY_ID" };
    case "WORKFLOW_BY_ID": {
      if (facts.workflowForm !== "GRAPH" && facts.workflowForm !== "DURABLE_FUNCTION") {
        throw new PerennialDefect(subject, "the core named workflow runs by id and no form");
      }

      return { kind: "WORKFLOW_BY_ID", form: facts.workflowForm };
    }

    case null:
    case undefined:
      throw new PerennialDefect(subject, "the core named runs and no form");
    default:
      throw new PerennialDefect(subject, `the core named runs of the form ${String(facts.form)}`);
  }
}

/** The facts that the core reads from a lost call text: the runs and what they are runs of. */
function lostRunsOf(text: string): Ok<LostRunsFacts> | Err<InvalidCall<ParseLostInvalid>> {
  const found = unwrapSync("lostCallRuns", () => getAddon().lostCallRuns(text));

  if (!found.ok) {
    return invalidTextCall(PARSE_LOST_CODES, found);
  }

  const runs = found.runs ?? [];

  switch (found.form) {
    case "TASK": {
      if (typeof found.taskName !== "string") {
        throw new PerennialDefect("lostCallRuns", "the core named task runs and no task name");
      }

      return ok({ kind: "TASK", runs: runs.map(makeTaskRunIdFromWire), taskName: found.taskName });
    }

    case "WORKFLOW": {
      if (
        typeof found.workflowName !== "string" ||
        typeof found.workflowVersion !== "number" ||
        (found.workflowForm !== "GRAPH" && found.workflowForm !== "DURABLE_FUNCTION")
      ) {
        throw new PerennialDefect("lostCallRuns", "the core named workflow runs and no workflow name, version and form");
      }

      return ok({
        kind: "WORKFLOW",
        runs: runs.map(makeWorkflowRunIdFromWire),
        workflowName: found.workflowName,
        workflowVersion: found.workflowVersion,
        form: found.workflowForm,
      });
    }

    case "SIGNAL_TARGET":
      return ok({ kind: "SIGNAL_TARGET", runs: runs.map(makeWorkflowRunIdFromWire) });

    case null:
    case undefined:
      throw new PerennialDefect("lostCallRuns", "the core named the runs of a lost call and no form");

    default:
      throw new PerennialDefect("lostCallRuns", `the core named the runs of a lost call with the form ${String(found.form)}`);
  }
}

/** The refusal of a text of a lost call that the parse call does not read. */
function textOfAnotherKind(detail: string): Err<InvalidCall<ParseLostInvalid>> {
  return err(
    // SAFETY: TEXT_OF_ANOTHER_KIND is a code of every parse of a stored text.
    makeInvalidCall("TEXT_OF_ANOTHER_KIND", "PARSE", detail, "text") as InvalidCall<ParseLostInvalid & InvalidCallCode>,
  );
}

/** Reads the text form of a lost call, checks its operation and its key (`expected`, when given) and reads what its runs
 * are runs of. */
function parseLostCallText(
  text: string,
  expected?: ExpectedLostCall,
): Ok<ParsedLostCall> | Err<InvalidCall<ParseLostInvalid>> {
  const res = unwrapSync("lostCallSubtag", () => getAddon().lostCallSubtag(text));

  if (!res.ok || typeof res.value !== "string") {
    return invalidTextCall(PARSE_LOST_CODES, res);
  }

  if (expected !== undefined && res.value !== expected.subtag) {
    return textOfAnotherKind(`expected lost call subtag ${expected.subtag}, got ${res.value}`);
  }

  const key = unwrapSync("lostCallKey", () => getAddon().lostCallKey(text));

  if (!key.ok) {
    return invalidTextCall(PARSE_LOST_CODES, key);
  }

  const keyed = key.value === "KEYED";

  if (expected !== undefined && keyed !== expected.keyed) {
    const found = keyed ? "a key: a parseLostKeyed... call reads it" : "no key: a parseLost... call reads it";

    return textOfAnotherKind(`the text is of a ${res.value} call with ${found}`);
  }

  const named = lostRunsOf(text);

  if (named.kind !== "OK") {
    return named;
  }

  return ok({
    subtag: res.value,
    keyed,
    reason: keyed
      ? makeLostReply({ call: "PARSE" }, "parsed lost call", { retry: "SAME_CALL_AGAIN", why: REPLY_LOST, text })
      : makeLostReply({ call: "PARSE" }, "parsed lost call", { retry: "ONLY_AS_REPEAT", why: REPLY_LOST, text }),
    named: named.value,
  });
}

// Register ID makers and OutcomeUnknown.parse with results.ts.
registerRefusalIdMakers({
  taskRunId: makeTaskRunIdFromWire,
  workflowRunId: makeWorkflowRunIdFromWire,
  quarantineId: makeQuarantineId,
  quarantineIdFromParts: makeQuarantineIdFromParts,
  workflowRunUuid: workflowRunIdToUuid,
  feedPosition: makeFeedPosition,
});

registerLostCallParser(parseLostCallText);

export type ChangeToken = ChangeTokenType;

export type ChildProcessIncidentId = ChildProcessIncidentIdType;

export type HeldCall = HeldCallType;

export type FeedPosition = FeedPositionType;

export type PageCursor = PageCursorType;

export type QuarantineId = QuarantineIdType;

export type TaskRunId = TaskRunIdType;

export type TraceLink = TraceLinkType;

export type TaskRunRef<I, O, E> = TaskRunRefType<I, O, E>;

export type WorkerId = WorkerIdType;

export type WorkflowRunId = WorkflowRunIdType;

export type WorkflowRunRef<I, O, E> = WorkflowRunRefType<I, O, E>;

export { UTF8_DECODER, UTF8_ENCODER };
