// Outcome views, node values and bound-input digests in the JSON forms of the Python model (`views.py`).

import { BuiltInCode, CancelCause } from "../../../perennial/src/_catalog/catalog.ts";

import { canonicalJson } from "./json.ts";
import type { JsonObject, JsonValue } from "./json.ts";
import type { BoundSpec, NodeOutcome, NodeValue } from "./tasks.ts";

export const PARENT_ENDED_CAUSES: ReadonlySet<string> = new Set([
  "CANCELLED_BY_WORKFLOW_ENDING",
  "CANCELLED_BY_PARENT",
  "CANCELLED_BY_RUN",
]);

const STOPPED_CAUSES: ReadonlySet<string> = new Set(["STOPPED_BY_WORKFLOW_CODE"]);
const OPERATOR_CAUSES: ReadonlySet<string> = new Set(["CANCELLED_BY_OPERATOR"]);
const CANCEL_CODES: ReadonlySet<string> = new Set(Object.values(CancelCause));
const BUILT_IN_CODES: ReadonlySet<string> = new Set(Object.values(BuiltInCode));
const GEN_ERROR_CODE = "GEN_ERROR";
const RETURNED_CODE = /failed outcome \w+ \(([A-Z0-9_]+)\)/;

function isRecord(value: unknown): value is any {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function pyQuote(text: string): string {
  const useDouble = text.includes("'") && !text.includes('"');
  const quote = useDouble ? '"' : "'";

  const body = text
    .replace(/\\/g, "\\\\")
    .replace(/\r/g, "\\r")
    .replace(/\n/g, "\\n")
    .replace(/\t/g, "\\t")
    .replace(useDouble ? /"/g : /'/g, useDouble ? '\\"' : "\\'");

  return `${quote}${body}${quote}`;
}

function pyRepr(value: unknown): string {
  if (value === null) {
    return "None";
  }

  if (typeof value === "boolean") {
    return value ? "True" : "False";
  }

  if (typeof value === "string") {
    return pyQuote(value);
  }

  if (typeof value === "number") {
    return String(value);
  }

  if (Array.isArray(value)) {
    return `[${value.map((item) => pyRepr(item)).join(", ")}]`;
  }

  if (isRecord(value)) {
    const parts = Object.entries(value as any).map(([key, item]) => `${pyQuote(key)}: ${pyRepr(item)}`);

    return `{${parts.join(", ")}}`;
  }

  return String(value);
}

function pythonTypeName(what: unknown): string {
  if (what === null) {
    return "NoneType";
  }

  if (typeof what === "boolean") {
    return "bool";
  }

  if (typeof what === "number") {
    return Number.isInteger(what) ? "int" : "float";
  }

  if (typeof what === "string") {
    return "str";
  }

  if (Array.isArray(what)) {
    return "list";
  }

  if (isRecord(what)) {
    const rec = what as any;
    const kind = typeof rec.kind === "string" ? rec.kind : "";

    switch (kind) {
      case "STILL_OPEN":
        return "StillOpen";
      case "DEADLINE_PASSED":
        return "DeadlinePassed";
      case "CHILD_STEP_KEPT_RUNNING":
        return "ChildStepKeptRunning";
      case "MAYBE_STARTED":
        return "MaybeStarted";
      case "MAYBE_KEYED_STARTED":
        return "MaybeKeyedStarted";
      case "NOT_STARTED":
        return "NotStarted";
      default:
        return "dict";
    }
  }

  return typeof what;
}

export function unmodelled(what: unknown): JsonObject {
  return { class: "unmodelled", type: pythonTypeName(what), text: pyRepr(what) };
}

function viewOfReturnedCode(detail: string): JsonObject {
  const found = RETURNED_CODE.exec(detail);

  if (found === null) {
    return { class: "unmodelled", text: detail };
  }

  const code = found[1] ?? "";

  if (code === GEN_ERROR_CODE) {
    return { class: "declared_error", code: GEN_ERROR_CODE };
  }

  if (CANCEL_CODES.has(code)) {
    if (PARENT_ENDED_CAUSES.has(code)) {
      return { class: "cancelled", cause: "parent_ended" };
    }

    if (STOPPED_CAUSES.has(code)) {
      return { class: "cancelled", cause: "stopped" };
    }

    if (OPERATOR_CAUSES.has(code)) {
      return { class: "cancelled", cause: "operator" };
    }

    return { class: "cancelled", cause: code };
  }

  if (code === "END_JOIN_NOT_MET") {
    return { class: "end_join_not_met" };
  }

  if (code === "FAILED_OUTCOME_RETURNED") {
    return { class: "outcome_returned", cause: { class: "unmodelled", text: detail } };
  }

  if (BUILT_IN_CODES.has(code)) {
    return { class: "system_failure", code };
  }

  return { class: "unmodelled", text: detail };
}

function viewOfReason(reason: unknown): JsonObject {
  if (!isRecord(reason)) {
    return unmodelled(reason);
  }

  const kind = String(reason.kind ?? "");
  const code = String(reason.code ?? "");

  switch (kind) {
    case "FAILED_OUTCOME_RETURNED":
      return typeof reason.detail === "string"
        ? { class: "outcome_returned", cause: viewOfReturnedCode(reason.detail) }
        : unmodelled(reason);
    case "BUILT_IN_FAILURE":
      return { class: "system_failure", code };
    case "CANCELLED":
      switch (code) {
        case "CANCELLED_BY_WORKFLOW_ENDING":
        case "CANCELLED_BY_PARENT":
        case "CANCELLED_BY_RUN":
          return { class: "cancelled", cause: "parent_ended" };
        case "STOPPED_BY_WORKFLOW_CODE":
          return { class: "cancelled", cause: "stopped" };
        case "CANCELLED_BY_OPERATOR":
          return { class: "cancelled", cause: "operator" };
        default:
          return unmodelled(reason);
      }

    case "NODE_SKIPPED":
      return { class: "skipped" };
    case "END_JOIN_NOT_MET":
      return { class: "end_join_not_met" };
    default:
      return unmodelled(reason);
  }
}

function errorCodeOfText(text: string): string {
  const parsed: unknown = JSON.parse(text);
  const code = isRecord(parsed) ? parsed["error_code"] : undefined;

  if (typeof code !== "string") {
    throw new Error(`an encoded GenError without a code: ${text}`);
  }

  return code;
}

export function viewOfOutcome(outcome: unknown): JsonObject {
  if (!isRecord(outcome)) {
    return unmodelled(outcome);
  }

  const kind = String(outcome.kind ?? "");

  switch (kind) {
    case "COMPLETED":
      return { class: "completed" };
    case "NODE_NOT_ENDED":
      return { class: "node_not_ended" };
    case "NOT_COMPLETED":
      return viewOfReason(outcome.reason);
    case GEN_ERROR_CODE:
      if (typeof outcome.error_code === "string") {
        return { class: "declared_error", code: outcome.error_code };
      }

      return unmodelled(outcome);
    case "ENCODED_ERROR":
      if (String(outcome.code ?? "") === GEN_ERROR_CODE && isRecord(outcome.data) && typeof outcome.data.text === "string") {
        return { class: "declared_error", code: errorCodeOfText(outcome.data.text) };
      }

      return unmodelled(outcome);
    default:
      return unmodelled(outcome);
  }
}

export function viewOfBoundOutcome(outcome: unknown): JsonObject {
  return viewOfOutcome(outcome);
}

function exactKeys(record: Record<string, unknown>, names: readonly string[]): boolean {
  const keys = Object.keys(record);

  return keys.length === names.length && names.every((name) => Object.hasOwn(record, name));
}

function valueJson(value: unknown): JsonValue {
  if (!isRecord(value)) {
    return unmodelled(value) as unknown as JsonValue;
  }

  if (exactKeys(value, ["text", "sizeBytes"]) && typeof value["text"] === "string" && typeof value["sizeBytes"] === "number") {
    return JSON.parse(value["text"]) as JsonValue;
  }

  if (exactKeys(value, ["path"]) && typeof value["path"] === "string") {
    return { path: value["path"] };
  }

  if (
    exactKeys(value, ["path", "entries"]) &&
    typeof value["path"] === "string" &&
    Array.isArray(value["entries"]) &&
    value["entries"].every((entry: unknown) => typeof entry === "string")
  ) {
    return {
      path: value["path"],
      entries: (value["entries"] as readonly string[]).map((entry) => JSON.parse(entry) as JsonValue),
    };
  }

  if (exactKeys(value, ["text"]) && typeof value["text"] === "string") {
    return value["text"];
  }

  if (exactKeys(value, ["word"]) && typeof value["word"] === "string") {
    return value["word"];
  }

  return unmodelled(value) as unknown as JsonValue;
}

export { valueJson };

export function payloadText(payload: unknown): string {
  if (typeof payload === "string") {
    return payload;
  }

  if (isRecord(payload)) {
    if (typeof payload.text === "string") {
      return payload.text;
    }

    if (typeof payload.word === "string") {
      return payload.word;
    }

    if (typeof payload.question === "string") {
      return payload.question;
    }
  }

  throw new Error(`unknown signal payload ${JSON.stringify(payload)}`);
}

export function digestOfBound(
  bind: readonly BoundSpec[],
  values: readonly NodeValue[],
  outcomes: readonly NodeOutcome[],
): string | null {
  if (bind.length === 0) {
    return null;
  }

  const items: JsonObject[] = [];
  let valueIndex = 0;
  let outcomeIndex = 0;

  for (const spec of bind) {
    switch (spec.bound) {
      case "value": {
        const value = values[valueIndex];
        valueIndex += 1;
        items.push({ bound: "value", node: spec.node, value: valueJson(value) });
        break;
      }

      case "outcome": {
        const outcome = outcomes[outcomeIndex];
        outcomeIndex += 1;
        items.push({ bound: "outcome", node: spec.node, view: viewOfBoundOutcome(outcome) });
        break;
      }
    }
  }

  return canonicalJson(items);
}
