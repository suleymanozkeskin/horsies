// Branded IDs, refs, tokens, cursors, and DeferredCall wired directly to
// horsies-core text-form parsers and formatters via the native bridge.

import { getAddon, unwrapSync } from "./bridge.ts";
import {
  makeInvalidCall,
  makeOutcomeUnknown,
  ok,
  registerOutcomeUnknownParser,
  registerRefusalIdMakers,
} from "./results.ts";
import { brand } from "./types.ts";
import type {
  ChangeToken as ChangeTokenType,
  ChangeTokenValueType,
  DeferredCall as DeferredCallType,
  DeferredCallValueType,
  EncodedError,
  EncodedValue,
  FeedPosition as FeedPositionType,
  FeedPositionValueType,
  InvalidCall,
  InvalidCallCode,
  Ok,
  OutcomeUnknown,
  PageCursor as PageCursorType,
  PageCursorValueType,
  QuarantineId as QuarantineIdType,
  QuarantineIdValueType,
  Refusal,
  TaskRunId as TaskRunIdType,
  TaskRunIdValueType,
  TaskRunRef as TaskRunRefType,
  TaskRunRefNamespace,
  WorkerId as WorkerIdType,
  WorkerIdValueType,
  WorkflowRunId as WorkflowRunIdType,
  WorkflowRunIdValueType,
  WorkflowRunRef as WorkflowRunRefType,
  WorkflowRunRefNamespace,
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

export interface WorkflowRunRefInternal<I, O, E> extends WorkflowRunRefType<I, O, E> {
  readonly _definition?: unknown;
  readonly _isUntyped?: boolean | undefined;
}

export interface DeferredCallInternal<S, R extends Refusal> extends DeferredCallType<S, R> {
  readonly _text: string;
  readonly _decodeAnswer?: ((bytes: Uint8Array) => S) | undefined;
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
  const defName = (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ definition as { readonly name?: string } | undefined)?.name ?? "";

  const ref: TaskRunRefInternal<I, O, E> = {
    id,
    taskName: defName,
    _definition: definition,
    _isUntyped: isUntyped,
  };

  return Object.freeze(ref);
}

export function makeWorkflowRunRef<I, O, E>(
  id: WorkflowRunIdType,
  definition?: unknown,
  isUntyped?: boolean,
): WorkflowRunRefType<I, O, E> {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const defObj = definition as { readonly name?: string; readonly version?: number } | undefined;

  const ref: WorkflowRunRefInternal<I, O, E> = {
    id,
    workflowName: defObj?.name ?? "",
    workflowVersion: defObj?.version ?? 0,
    _definition: definition,
    _isUntyped: isUntyped,
  };

  return Object.freeze(ref);
}

export function makeDeferredCall<S, R extends Refusal>(
  text: string,
  decodeAnswer?: (bytes: Uint8Array) => S,
): DeferredCallType<S, R> {
  const call: DeferredCallInternal<S, R> = {
    kind: "DEFERRED_CALL" as const,
    _text: text,
    _decodeAnswer: decodeAnswer,
    toText(): string {
      return text;
    },
  };

  return Object.freeze(call);
}

function invalidTextCall(code: string | null | undefined, detail: string | null | undefined): InvalidCall {
  return makeInvalidCall(
    (/* SAFETY: core refusal envelope narrows to the declared refusal union for this operation. */ (code ?? "TEXT_FORM_MALFORMED") as InvalidCallCode),
    "PARSE",
    detail ?? "invalid text form",
    "text",
  );
}

export const TaskRunId: TaskRunIdValueType = Object.freeze({
  parse(text: string): Ok<TaskRunIdType> | InvalidCall {
    const res = unwrapSync("parseTaskRunId", () => getAddon().parseTaskRunId(text));

    if (!res.ok || typeof res.value !== "string") {
      return invalidTextCall(res.code, res.detail);
    }

    return ok(makeTaskRunIdRaw(text, res.value));
  },
});

export const WorkflowRunId: WorkflowRunIdValueType = Object.freeze({
  parse(text: string): Ok<WorkflowRunIdType> | InvalidCall {
    const res = unwrapSync("parseWorkflowRunId", () => getAddon().parseWorkflowRunId(text));

    if (!res.ok || typeof res.value !== "string") {
      return invalidTextCall(res.code, res.detail);
    }

    return ok(makeWorkflowRunIdRaw(text, res.value));
  },
});

export const QuarantineId: QuarantineIdValueType = Object.freeze({
  parse(text: string): Ok<QuarantineIdType> | InvalidCall {
    const res = unwrapSync("parseQuarantineId", () => getAddon().parseQuarantineId(text));

    if (!res.ok) {
      return invalidTextCall(res.code, res.detail);
    }

    return ok(makeQuarantineId(text));
  },
});

export const WorkerId: WorkerIdValueType = Object.freeze({
  parse(text: string): Ok<WorkerIdType> | InvalidCall {
    const res = unwrapSync("parseWorkerId", () => getAddon().parseWorkerId(text));

    if (!res.ok || typeof res.value !== "number") {
      return invalidTextCall(res.code, res.detail);
    }

    return ok(makeWorkerIdFromText(text, res.value));
  },
});

export const FeedPosition: FeedPositionValueType = Object.freeze({
  parse(text: string): Ok<FeedPositionType> | InvalidCall {
    const res = unwrapSync("parseFeedPosition", () => getAddon().parseFeedPosition(text));

    if (!res.ok) {
      return invalidTextCall(res.code, res.detail);
    }

    return ok(makeFeedPosition(text));
  },
});

export const ChangeToken: ChangeTokenValueType = Object.freeze({
  parse(text: string): Ok<ChangeTokenType> | InvalidCall {
    const res = unwrapSync("parseChangeToken", () => getAddon().parseChangeToken(text));

    if (!res.ok || typeof res.value !== "string") {
      return invalidTextCall(res.code, res.detail);
    }

    return ok(makeChangeToken(res.value));
  },
});

export const PageCursor: PageCursorValueType = Object.freeze({
  parse(text: string): Ok<PageCursorType> | InvalidCall {
    const res = unwrapSync("parsePageCursor", () => getAddon().parsePageCursor(text));

    if (!res.ok || typeof res.value !== "string") {
      return invalidTextCall(res.code, res.detail);
    }

    return ok(makePageCursor(res.value));
  },
});

export const TaskRunRef: TaskRunRefNamespace = Object.freeze({
  ofId(id: TaskRunIdType): TaskRunRefType<EncodedValue, EncodedValue, EncodedError> {
    return makeTaskRunRef<EncodedValue, EncodedValue, EncodedError>(id, undefined, true);
  },
});

export const WorkflowRunRef: WorkflowRunRefNamespace = Object.freeze({
  ofId(id: WorkflowRunIdType): WorkflowRunRefType<EncodedValue, EncodedValue, EncodedError> {
    return makeWorkflowRunRef<EncodedValue, EncodedValue, EncodedError>(id, undefined, true);
  },
});

export const DeferredCall: DeferredCallValueType = Object.freeze({
  parse(text: string): Ok<DeferredCallType<EncodedValue, Refusal>> | InvalidCall {
    const res = unwrapSync("parseDeferredCall", () => getAddon().parseDeferredCall(text));

    if (!res.ok || typeof res.value !== "string") {
      return invalidTextCall(res.code, res.detail);
    }

    return ok(makeDeferredCall<EncodedValue, Refusal>(res.value, (bytes) => makeEncodedValue(bytes)));
  },
});

/** Parse a lost-call text form and verify its subtag matches `expectedSubtag` (if given). */
export function parseLostCallText<S = EncodedValue, R = Refusal>(
  text: string,
  expectedSubtag?: string,
): Ok<OutcomeUnknown<S, R>> | InvalidCall {
  const res = unwrapSync("lostCallSubtag", () => getAddon().lostCallSubtag(text));

  if (!res.ok || typeof res.value !== "string") {
    return invalidTextCall(res.code, res.detail);
  }

  if (expectedSubtag !== undefined && res.value !== expectedSubtag) {
    return makeInvalidCall(
      "TEXT_OF_ANOTHER_KIND",
      "PARSE",
      `expected lost call subtag ${expectedSubtag}, got ${res.value}`,
      "text",
    );
  }

  return ok(makeOutcomeUnknown<S, R>({ call: "PARSE" }, "parsed lost call", text));
}

// Register ID makers and OutcomeUnknown.parse with results.ts.
registerRefusalIdMakers({
  taskRunId: makeTaskRunIdFromWire,
  workflowRunId: makeWorkflowRunIdFromWire,
  quarantineId: makeQuarantineId,
});

registerOutcomeUnknownParser((text: string) => parseLostCallText(text));

export type ChangeToken = ChangeTokenType;

export type DeferredCall<S = EncodedValue, R extends Refusal = Refusal> = DeferredCallType<S, R>;

export type FeedPosition = FeedPositionType;

export type PageCursor = PageCursorType;

export type QuarantineId = QuarantineIdType;

export type TaskRunId = TaskRunIdType;

export type TaskRunRef<I, O, E> = TaskRunRefType<I, O, E>;

export type WorkerId = WorkerIdType;

export type WorkflowRunId = WorkflowRunIdType;

export type WorkflowRunRef<I, O, E> = WorkflowRunRefType<I, O, E>;

export { UTF8_DECODER, UTF8_ENCODER };
