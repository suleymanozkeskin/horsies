// Outcome views, node values and bound-input digests in the JSON forms of the Python model (`views.py`).

import { canonicalJson } from "./json.ts";
import type { JsonObject, JsonValue } from "./json.ts";

export const PARENT_ENDED_CAUSES: ReadonlySet<string> = new Set([
  "CANCELLED_BY_WORKFLOW_ENDING",
  "CANCELLED_BY_PARENT",
  "CANCELLED_BY_RUN",
]);
const STOPPED_CAUSES: ReadonlySet<string> = new Set(["STOPPED_BY_WORKFLOW_CODE"]);
const OPERATOR_CAUSES: ReadonlySet<string> = new Set(["CANCELLED_BY_OPERATOR"]);
const GEN_ERROR_CODE = "GEN_ERROR";
const RETURNED_CODE = /failed outcome \w+ \(([A-Z0-9_]+)\)/;

function isRecord(value: unknown): value is any {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

export function unmodelled(what: unknown): JsonObject {
  if (isRecord(what)) {
    const kind = typeof what.kind === "string" ? what.kind : typeof what.t === "string" ? what.t : undefined;

    return {
      class: "unmodelled",
      type: kind ?? "object",
      text: JSON.stringify(what),
    };
  }

  return { class: "unmodelled", type: typeof what, text: String(what) };
}

function cancelView(code: unknown): JsonObject {
  const text = String(code);

  if (PARENT_ENDED_CAUSES.has(text)) {
    return { class: "cancelled", cause: "parent_ended" };
  }

  if (STOPPED_CAUSES.has(text)) {
    return { class: "cancelled", cause: "stopped" };
  }

  if (OPERATOR_CAUSES.has(text)) {
    return { class: "cancelled", cause: "operator" };
  }

  return unmodelled(code);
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

  if (PARENT_ENDED_CAUSES.has(code) || STOPPED_CAUSES.has(code) || OPERATOR_CAUSES.has(code)) {
    return cancelView(code);
  }

  if (code === "END_JOIN_NOT_MET") {
    return { class: "end_join_not_met" };
  }

  if (code === "FAILED_OUTCOME_RETURNED") {
    return { class: "outcome_returned", cause: { class: "unmodelled", text: detail } };
  }

  return { class: "system_failure", code };
}

function viewOfReason(reason: unknown): JsonObject {
  if (!isRecord(reason)) {
    return unmodelled(reason);
  }

  const kind = String(reason.kind ?? "");
  const code = reason.code;

  if (kind === "SYSTEM_FAILURE") {
    if (String(code) === "FAILED_OUTCOME_RETURNED") {
      return { class: "outcome_returned", cause: viewOfReturnedCode(String(reason.detail ?? "")) };
    }

    return { class: "system_failure", code: String(code) };
  }

  if (kind === "CANCELLED") {
    return cancelView(code);
  }

  if (kind === "NODE_SKIPPED") {
    return { class: "skipped" };
  }

  if (kind === "END_JOIN_NOT_MET") {
    return { class: "end_join_not_met" };
  }

  return unmodelled(reason);
}

function declaredCodeOf(value: any): string | null {
  if (typeof value.error_code === "string") {
    return value.error_code;
  }

  const data = value.data;

  if (isRecord(data)) {
    if (typeof data.error_code === "string") {
      return data.error_code;
    }

    if (typeof data.text === "string") {
      try {
        const parsed: unknown = JSON.parse(data.text);

        if (isRecord(parsed) && typeof parsed.error_code === "string") {
          return parsed.error_code;
        }
      } catch {
        return null;
      }
    }
  }

  if (typeof value.text === "string") {
    try {
      const parsed: unknown = JSON.parse(value.text);

      if (isRecord(parsed) && typeof parsed.error_code === "string") {
        return parsed.error_code;
      }
    } catch {
      return null;
    }
  }

  return null;
}

export function viewOfOutcome(outcome: unknown): JsonObject {
  if (!isRecord(outcome)) {
    return unmodelled(outcome);
  }

  const kind = String(outcome.kind ?? "");

  if (kind === "COMPLETED") {
    return { class: "completed" };
  }

  if (kind === "NODE_NOT_ENDED") {
    return { class: "node_not_ended" };
  }

  if (kind === "NOT_COMPLETED") {
    return viewOfReason(outcome.reason);
  }

  if (kind === "ENCODED_ERROR") {
    if (String(outcome.code ?? "") === GEN_ERROR_CODE) {
      const code = declaredCodeOf(outcome);

      if (code !== null) {
        return { class: "declared_error", code };
      }
    }

    return unmodelled(outcome);
  }

  if (kind === GEN_ERROR_CODE) {
    const code = declaredCodeOf(outcome);

    if (code !== null) {
      return { class: "declared_error", code };
    }
  }

  if (typeof outcome.error_code === "string") {
    return { class: "declared_error", code: outcome.error_code };
  }

  if (kind === "CANCELLED") {
    return cancelView(outcome.cause ?? outcome.code);
  }

  if (kind === "END_JOIN_NOT_MET" || kind === "NODE_SKIPPED") {
    return viewOfReason(outcome);
  }

  return unmodelled(outcome);
}

export function viewOfBoundOutcome(raw: unknown): JsonObject {
  if (!isRecord(raw)) {
    return unmodelled(raw);
  }

  const kind = String(raw.kind ?? raw.status ?? "");
  const lower = kind.toLowerCase();

  if (lower === "ok" || lower === "completed") {
    return { class: "completed" };
  }

  if (lower === "not_ended" || kind === "NODE_NOT_ENDED") {
    return { class: "node_not_ended" };
  }

  if (lower === "skipped" || kind === "NODE_SKIPPED" || kind === "SKIPPED") {
    return { class: "skipped" };
  }

  if (kind === "NOT_COMPLETED" && isRecord(raw.reason)) {
    return viewOfReason(raw.reason);
  }

  if (lower === "cancelled" || kind === "CANCELLED") {
    return cancelView(raw.cancel_cause ?? raw.cause ?? raw.code);
  }

  if (lower === "err" || lower === "failed" || kind === "FAILED") {
    const code = String(raw.code ?? "");
    const data = raw.data;

    if (code === GEN_ERROR_CODE || (isRecord(data) && typeof data.error_code === "string")) {
      const declared = declaredCodeOf(raw);

      if (declared !== null) {
        return { class: "declared_error", code: declared };
      }
    }

    if (code === "END_JOIN_NOT_MET") {
      return { class: "end_join_not_met" };
    }

    if (code === "FAILED_OUTCOME_RETURNED") {
      return { class: "outcome_returned", cause: viewOfReturnedCode(String(raw.message ?? raw.detail ?? "")) };
    }

    if (PARENT_ENDED_CAUSES.has(code) || STOPPED_CAUSES.has(code) || OPERATOR_CAUSES.has(code)) {
      return cancelView(code);
    }

    if (code === "NODE_SKIPPED") {
      return { class: "skipped" };
    }

    return { class: "system_failure", code };
  }

  if (lower === "end_join_not_met") {
    return { class: "end_join_not_met" };
  }

  return unmodelled(raw);
}

function parseEntry(entry: unknown): JsonValue {
  if (typeof entry === "string") {
    try {
      return JSON.parse(entry) as JsonValue;
    } catch {
      return entry;
    }
  }

  return valueJsonRaw(entry);
}

function valueJsonRaw(value: unknown): JsonValue {
  if (value === null || typeof value === "boolean" || typeof value === "number" || typeof value === "string") {
    return value;
  }

  if (Array.isArray(value)) {
    return value.map((item) => valueJsonRaw(item));
  }

  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    return { class: "unmodelled", type: typeof value, text: String(value) } as unknown as JsonValue;
  }

  const rec: any = value;
  const keys = Object.keys(rec);

  if (typeof rec.text === "string" && "sizeBytes" in rec) {
    try {
      return valueJsonRaw(JSON.parse(rec.text));
    } catch {
      return { class: "unmodelled", type: "EncodedValue", text: String(rec.text) };
    }
  }

  if (keys.length === 1 && keys[0] === "text" && typeof rec.text === "string") {
    return rec.text;
  }

  if (keys.length === 1 && keys[0] === "word" && typeof rec.word === "string") {
    return rec.word;
  }

  if (typeof rec.path === "string") {
    if (Array.isArray(rec.entries)) {
      return { path: rec.path, entries: rec.entries.map((entry: any) => parseEntry(entry)) };
    }

    return { path: rec.path };
  }

  const out: JsonObject = {};

  for (const key of keys) {
    out[key] = valueJsonRaw(rec[key]);
  }

  return out;
}

export function valueJson(value: unknown): JsonValue {
  return valueJsonRaw(value);
}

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

export function digestOfBound(bind: readonly unknown[], values: readonly unknown[], outcomes: readonly unknown[]): string | null {
  if (bind.length === 0) {
    return null;
  }

  const items: JsonObject[] = [];
  let valueIndex = 0;
  let outcomeIndex = 0;

  for (const item of bind) {
    const spec = item as { readonly bound?: unknown; readonly node?: unknown };
    const node = String(spec.node ?? "");

    if (spec.bound === "value") {
      const value = values[valueIndex];
      valueIndex += 1;
      items.push({ bound: "value", node, value: valueJson(value) });
    } else {
      const outcome = outcomes[outcomeIndex];
      outcomeIndex += 1;
      items.push({ bound: "outcome", node, view: viewOfBoundOutcome(outcome) });
    }
  }

  return canonicalJson(items);
}
