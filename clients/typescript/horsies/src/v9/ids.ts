// Branded IDs, refs, tokens, cursors, and DeferredCall wired directly to
// horsies-core text-form parsers and formatters via the native bridge.

import type { ParsedLostCall } from "./results.ts";
import { getAddon, unwrapSync } from "./bridge.ts";
import {
  err,
  HorsiesDefect,
  makeInvalidCall,
  makeLostReply,
  ok,
  registerLostCallParser,
  registerRefusalIdMakers,
} from "./results.ts";
import { brand } from "./types.ts";
import type {
  ChangeToken as ChangeTokenType,
  ChangeTokenApi,
  DeferredCall as DeferredCallType,
  DeferredCallApi,
  EncodedError,
  EncodedValue,
  FeedPosition as FeedPositionType,
  FeedPositionApi,
  InvalidCall,
  InvalidCallCode,
  Err,
  Ok,
  DurableRunRef as DurableRunRefType,
  GraphRunRef as GraphRunRefType,
  ParseDeferredInvalid,
  ParseInvalid,
  ParseLostInvalid,
  GraphRunRefApi,
  DurableRunRefApi,
  PageCursor as PageCursorType,
  PageCursorApi,
  QuarantineId as QuarantineIdType,
  QuarantineIdApi,
  TaskRunId as TaskRunIdType,
  TaskRunIdApi,
  TaskRunRef as TaskRunRefType,
  TaskRunRefApi,
  WorkerId as WorkerIdType,
  WorkerIdApi,
  WorkflowRunId as WorkflowRunIdType,
  WorkflowRunIdApi,
  WorkflowRunRef as WorkflowRunRefType,
} from "./types.ts";

const UTF8_DECODER: TextDecoder = new TextDecoder("utf-8", { fatal: true });
const UTF8_ENCODER: TextEncoder = new TextEncoder();

interface TextBrandedInternal {
  readonly _text: string;
  readonly _uuid?: string | undefined;
}

export interface TaskRunRefInternal<I, O, E> extends TaskRunRefType<I, O, E> {
  readonly _definition?: unknown;
  readonly _isUntyped?: boolean | undefined;
}

/** A workflow run ref with the definition that made it (absent for a ref from an id). */
export type WorkflowRunRefInternal<I, O, E> = WorkflowRunRefType<I, O, E> & {
  readonly _definition?: unknown;
  readonly _isUntyped?: boolean | undefined;
};

/** The kind of a held call: one per held verb (`SEND`, `SEND_KEYED`, ...). */
export type DeferredVerb = DeferredCallType["kind"];

export interface DeferredCallInternal<A> {
  readonly kind: DeferredVerb;
  readonly _text: string;
  /** Turns the applied outcome of the core into the v10 outcome of the held verb (`app.callAnswer`). */
  readonly _decodeOutcome?: ((outcome: unknown) => A) | undefined;
  toText(): string;
}

/** Build a branded `TaskRunId` from its canonical UUID or text form. */
export function makeTaskRunIdFromUuid(uuid: string): TaskRunIdType {
  const formatted = unwrapSync("formatTaskRunId", () => getAddon().formatTaskRunId(uuid));
  const text = formatted.ok && formatted.value !== null && formatted.value !== undefined ? formatted.value : uuid;

  return makeTaskRunIdRaw(text, uuid);
}

/** Build a branded `TaskRunId` from a validated or wire text form (or UUID). */
export function makeTaskRunIdFromWire(textOrUuid: string): TaskRunIdType {
  if (textOrUuid.startsWith("tr_")) {
    const parsed = unwrapSync("parseTaskRunId", () => getAddon().parseTaskRunId(textOrUuid));

    return makeTaskRunIdRaw(textOrUuid, parsed.value ?? undefined);
  }

  return makeTaskRunIdFromUuid(textOrUuid);
}

function makeTaskRunIdRaw(text: string, uuid?: string): TaskRunIdType {
  const obj = {
    [brand]: "TaskRunId" as const,
    kind: "TASK_RUN_ID" as const,
    _text: text,
    _uuid: uuid,
    toText(): string {
      return text;
    },
  };

  return Object.freeze(obj);
}

/** Extract the raw canonical UUID string from a branded `TaskRunId`. */
export function taskRunIdToUuid(id: TaskRunIdType): string {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const internal = id as unknown as TextBrandedInternal;

  if (typeof internal._uuid === "string" && internal._uuid.length > 0) {
    return internal._uuid;
  }

  const text = id.toText();

  if (text.startsWith("tr_")) {
    const parsed = unwrapSync("parseTaskRunId", () => getAddon().parseTaskRunId(text));

    if (parsed.ok && typeof parsed.value === "string") {
      return parsed.value;
    }
  }

  return text;
}

/** Build a branded `WorkflowRunId` from its canonical UUID. */
export function makeWorkflowRunIdFromUuid(uuid: string): WorkflowRunIdType {
  const formatted = unwrapSync("formatWorkflowRunId", () => getAddon().formatWorkflowRunId(uuid));
  const text = formatted.ok && formatted.value !== null && formatted.value !== undefined ? formatted.value : uuid;

  return makeWorkflowRunIdRaw(text, uuid);
}

/** Build a branded `WorkflowRunId` from a wire text form or UUID. */
export function makeWorkflowRunIdFromWire(textOrUuid: string): WorkflowRunIdType {
  if (textOrUuid.startsWith("wf_")) {
    const parsed = unwrapSync("parseWorkflowRunId", () => getAddon().parseWorkflowRunId(textOrUuid));

    return makeWorkflowRunIdRaw(textOrUuid, parsed.value ?? undefined);
  }

  return makeWorkflowRunIdFromUuid(textOrUuid);
}

function makeWorkflowRunIdRaw(text: string, uuid?: string): WorkflowRunIdType {
  const obj = {
    [brand]: "WorkflowRunId" as const,
    kind: "WORKFLOW_RUN_ID" as const,
    _text: text,
    _uuid: uuid,
    toText(): string {
      return text;
    },
  };

  return Object.freeze(obj);
}

/** Extract the raw canonical UUID string from a branded `WorkflowRunId`. */
export function workflowRunIdToUuid(id: WorkflowRunIdType): string {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const internal = id as unknown as TextBrandedInternal;

  if (typeof internal._uuid === "string" && internal._uuid.length > 0) {
    return internal._uuid;
  }

  const text = id.toText();

  if (text.startsWith("wf_")) {
    const parsed = unwrapSync("parseWorkflowRunId", () => getAddon().parseWorkflowRunId(text));

    if (parsed.ok && typeof parsed.value === "string") {
      return parsed.value;
    }
  }

  return text;
}

export function makeQuarantineId(text: string): QuarantineIdType {
  return Object.freeze({
    [brand]: "QuarantineId" as const,
    toText(): string {
      return text;
    },
  });
}

export function makeQuarantineIdFromParts(eventSeq: number | bigint, workflowRunUuid?: string): QuarantineIdType {
  const formatted = unwrapSync("formatQuarantineId", () =>
    getAddon().formatQuarantineId(BigInt(eventSeq), workflowRunUuid ?? null),
  );

  const text = formatted.ok && typeof formatted.value === "string" ? formatted.value : String(eventSeq);

  return makeQuarantineId(text);
}

export function makeWorkerId(workerNumber: number): WorkerIdType {
  const formatted = unwrapSync("formatWorkerId", () => getAddon().formatWorkerId(workerNumber));
  const text = formatted.ok && typeof formatted.value === "string" ? formatted.value : String(workerNumber);

  return Object.freeze({
    [brand]: "WorkerId" as const,
    _workerNumber: workerNumber,
    toText(): string {
      return text;
    },
  });
}

export function makeWorkerIdFromText(text: string, workerNumber?: number): WorkerIdType {
  return Object.freeze({
    [brand]: "WorkerId" as const,
    _workerNumber: workerNumber,
    toText(): string {
      return text;
    },
  });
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
  return Object.freeze({
    [brand]: "FeedPosition" as const,
    toText(): string {
      return text;
    },
  });
}

export function makeChangeToken(text: string): ChangeTokenType {
  return Object.freeze({
    [brand]: "ChangeToken" as const,
    toText(): string {
      return text;
    },
  });
}

export function makePageCursor(text: string): PageCursorType {
  return Object.freeze({
    [brand]: "PageCursor" as const,
    toText(): string {
      return text;
    },
  });
}

export function makeEncodedValue(bytes: Uint8Array): EncodedValue {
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

export function makeEncodedError(code: string, _message?: string, dataBytes?: Uint8Array): EncodedError {
  return Object.freeze({
    kind: "ENCODED_ERROR" as const,
    code,
    data: makeEncodedValue(dataBytes ?? new Uint8Array(0)),
  });
}

export function makeTaskRunRef<I, O, E>(
  id: TaskRunIdType,
  definition?: unknown,
  isUntyped?: boolean,
): TaskRunRefType<I, O, E> {
  // SAFETY: a definition (or the name facts read from a run) is an object with an optional `name`.
  const name = (definition as { readonly name?: string } | undefined)?.name;

  const ref: object = { id, _definition: definition, _isUntyped: isUntyped };

  defineFact(ref, "taskName", name, "TaskRunRef.taskName", "a ref from an id carries no task name");

  // SAFETY: the object has the fields of the task run ref type.
  return Object.freeze(ref) as unknown as TaskRunRefType<I, O, E>;
}

/**
 * Defines the fact `field` of a ref: its value when the fact is known; otherwise a getter that raises a defect, so a
 * fact that the ref never had is never read as a made-up value. The field of an unknown fact is not enumerable.
 */
function defineFact(ref: object, field: string, value: string | number | undefined, subject: string, cause: string): void {
  if (value !== undefined) {
    Object.defineProperty(ref, field, { value, enumerable: true });

    return;
  }

  Object.defineProperty(ref, field, {
    enumerable: false,
    get(): never {
      throw new HorsiesDefect(subject, `${cause}; read it with a call that reads the run`);
    },
  });
}

/** The facts that a copy of `ref` takes as its definition when `ref` has none: its name (and version), or none. Pure. */
export function factsDefinitionOf(ref: TaskRunRefType<unknown, unknown, unknown> | WorkflowRunRefType<unknown, unknown, unknown>): { readonly name: string; readonly version?: number } | undefined {
  const internal = ref as TaskRunRefInternal<unknown, unknown, unknown> | WorkflowRunRefInternal<unknown, unknown, unknown>;

  if (internal._definition !== undefined) {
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
  return Object.getOwnPropertyDescriptor(ref, "taskName")?.value as string | undefined;
}

/** The name of the workflow of `ref`, or `undefined` when the ref was made from an id alone. Pure. */
export function knownWorkflowName(ref: WorkflowRunRefType<unknown, unknown, unknown>): string | undefined {
  return Object.getOwnPropertyDescriptor(ref, "workflowName")?.value as string | undefined;
}

/** The version of the workflow of `ref`, or `undefined` when the ref was made from an id alone. Pure. */
export function knownWorkflowVersion(ref: WorkflowRunRefType<unknown, unknown, unknown>): number | undefined {
  return Object.getOwnPropertyDescriptor(ref, "workflowVersion")?.value as number | undefined;
}

/** The form of a workflow definition: a graph, or a durable function. */
function formOf(definition: { readonly kind?: string } | undefined): "DURABLE_FUNCTION" | "GRAPH" {
  return definition?.kind === "GRAPH" ? "GRAPH" : "DURABLE_FUNCTION";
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
): WorkflowRunRefType<I, O, E> {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const defObj = definition as { readonly name?: string; readonly version?: number; readonly kind?: string } | undefined;

  const ref: object = {
    form: form ?? formOf(defObj),
    id,
    _definition: definition,
    _isUntyped: isUntyped,
  };

  defineFact(ref, "workflowName", defObj?.name, "WorkflowRunRef.workflowName", "a ref from an id carries no workflow name");
  defineFact(ref, "workflowVersion", defObj?.version, "WorkflowRunRef.workflowVersion", "a ref from an id carries no workflow version");

  // SAFETY: the object has the fields of the ref type of its form.
  return Object.freeze(ref) as unknown as WorkflowRunRefType<I, O, E>;
}

/**
 * A deferred call of one held verb. `kind` absent: the text form of a parsed call carries no verb, so reading `kind`
 * is a defect until the core text form names it.
 */
export function makeDeferredCall<A>(
  text: string,
  kind: DeferredVerb | undefined,
  decodeOutcome?: (outcome: unknown) => A,
): DeferredCallInternal<A> {
  const call = {
    _text: text,
    _decodeOutcome: decodeOutcome,
    toText(): string {
      return text;
    },
  };

  // `kind` is a getter that is not listed when the object is read as data (`JSON.stringify`, a spread) while it is
  // unknown: listing a getter that throws would make every dump of the call a defect.
  Object.defineProperty(call, "kind", {
    enumerable: kind !== undefined,
    get(): DeferredVerb {
      if (kind === undefined) {
        throw new HorsiesDefect("DeferredCall.kind", "the text form of a parsed deferred call names no verb");
      }

      return kind;
    },
  });

  // SAFETY: the object has the fields of `DeferredCallInternal`; `kind` is a getter.
  return Object.freeze(call) as unknown as DeferredCallInternal<A>;
}

function invalidTextCall<C extends string>(
  code: string | null | undefined,
  detail: string | null | undefined,
): Err<InvalidCall<C & InvalidCallCode>> {
  // SAFETY: the core names the code of the text form check; the call site types it as the codes of its call.
  const invalid = makeInvalidCall(
    (code ?? "TEXT_FORM_MALFORMED") as InvalidCallCode,
    "PARSE",
    detail ?? "invalid text form",
    "text",
  ) as InvalidCall<C & InvalidCallCode>;

  return err(invalid);
}

export const TaskRunId: TaskRunIdApi = Object.freeze({
  parse(text: string): Ok<TaskRunIdType> | Err<InvalidCall<ParseInvalid>> {
    const res = unwrapSync("parseTaskRunId", () => getAddon().parseTaskRunId(text));

    if (!res.ok || typeof res.value !== "string") {
      return invalidTextCall(res.code, res.detail);
    }

    return ok(makeTaskRunIdRaw(text, res.value));
  },
});

export const WorkflowRunId: WorkflowRunIdApi = Object.freeze({
  parse(text: string): Ok<WorkflowRunIdType> | Err<InvalidCall<ParseInvalid>> {
    const res = unwrapSync("parseWorkflowRunId", () => getAddon().parseWorkflowRunId(text));

    if (!res.ok || typeof res.value !== "string") {
      return invalidTextCall(res.code, res.detail);
    }

    return ok(makeWorkflowRunIdRaw(text, res.value));
  },
});

export const QuarantineId: QuarantineIdApi = Object.freeze({
  parse(text: string): Ok<QuarantineIdType> | Err<InvalidCall<ParseInvalid>> {
    const res = unwrapSync("parseQuarantineId", () => getAddon().parseQuarantineId(text));

    if (!res.ok) {
      return invalidTextCall(res.code, res.detail);
    }

    return ok(makeQuarantineId(text));
  },
});

export const WorkerId: WorkerIdApi = Object.freeze({
  parse(text: string): Ok<WorkerIdType> | Err<InvalidCall<ParseInvalid>> {
    const res = unwrapSync("parseWorkerId", () => getAddon().parseWorkerId(text));

    if (!res.ok || typeof res.value !== "number") {
      return invalidTextCall(res.code, res.detail);
    }

    return ok(makeWorkerIdFromText(text, res.value));
  },
});

export const FeedPosition: FeedPositionApi = Object.freeze({
  parse(text: string): Ok<FeedPositionType> | Err<InvalidCall<ParseInvalid>> {
    const res = unwrapSync("parseFeedPosition", () => getAddon().parseFeedPosition(text));

    if (!res.ok) {
      return invalidTextCall(res.code, res.detail);
    }

    return ok(makeFeedPosition(text));
  },
});

export const ChangeToken: ChangeTokenApi = Object.freeze({
  parse(text: string): Ok<ChangeTokenType> | Err<InvalidCall<ParseInvalid>> {
    const res = unwrapSync("parseChangeToken", () => getAddon().parseChangeToken(text));

    if (!res.ok || typeof res.value !== "string") {
      return invalidTextCall(res.code, res.detail);
    }

    return ok(makeChangeToken(res.value));
  },
});

export const PageCursor: PageCursorApi = Object.freeze({
  parse(text: string): Ok<PageCursorType> | Err<InvalidCall<ParseInvalid>> {
    const res = unwrapSync("parsePageCursor", () => getAddon().parsePageCursor(text));

    if (!res.ok || typeof res.value !== "string") {
      return invalidTextCall(res.code, res.detail);
    }

    return ok(makePageCursor(res.value));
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

export const DeferredCall: DeferredCallApi = Object.freeze({
  parse(text: string): Ok<DeferredCallType> | Err<InvalidCall<ParseDeferredInvalid>> {
    const res = unwrapSync("parseDeferredCall", () => getAddon().parseDeferredCall(text));

    if (!res.ok || typeof res.value !== "string") {
      return invalidTextCall(res.code, res.detail);
    }

    // SAFETY: a parsed call is one of the per-verb deferred calls; its verb is read when it is needed.
    return ok(makeDeferredCall<unknown>(res.value, undefined) as unknown as DeferredCallType);
  },
});

/** Reads the text form of a lost call and checks its operation (`expectedSubtag`, when given). The text form holds no run id that the client can read, so the reason carries the text only. */
function parseLostCallText(
  text: string,
  expectedSubtag?: string,
): Ok<ParsedLostCall> | Err<InvalidCall<ParseLostInvalid>> {
  const res = unwrapSync("lostCallSubtag", () => getAddon().lostCallSubtag(text));

  if (!res.ok || typeof res.value !== "string") {
    return invalidTextCall<ParseLostInvalid>(res.code, res.detail);
  }

  if (expectedSubtag !== undefined && res.value !== expectedSubtag) {
    return err(
      // SAFETY: TEXT_OF_ANOTHER_KIND is a code of every parse of a stored text.
      makeInvalidCall(
        "TEXT_OF_ANOTHER_KIND",
        "PARSE",
        `expected lost call subtag ${expectedSubtag}, got ${res.value}`,
        "text",
      ) as InvalidCall<ParseLostInvalid & InvalidCallCode>,
    );
  }

  return ok({
    subtag: res.value,
    reason: makeLostReply({ call: "PARSE" }, "parsed lost call", { keyed: false, text }),
  });
}

// Register ID makers and OutcomeUnknown.parse with results.ts.
registerRefusalIdMakers({
  taskRunId: makeTaskRunIdFromWire,
  workflowRunId: makeWorkflowRunIdFromWire,
  quarantineId: makeQuarantineId,
});

registerLostCallParser(parseLostCallText);

export type ChangeToken = ChangeTokenType;

export type DeferredCall = DeferredCallType;

export type FeedPosition = FeedPositionType;

export type PageCursor = PageCursorType;

export type QuarantineId = QuarantineIdType;

export type TaskRunId = TaskRunIdType;

export type TaskRunRef<I, O, E> = TaskRunRefType<I, O, E>;

export type WorkerId = WorkerIdType;

export type WorkflowRunId = WorkflowRunIdType;

export type WorkflowRunRef<I, O, E> = WorkflowRunRefType<I, O, E>;

export { UTF8_DECODER, UTF8_ENCODER };
