// Canonical JSON text: sorted keys, no spaces, ASCII only (the form of case texts, summary entries and observations).

export type JsonValue = null | boolean | number | string | JsonValue[] | { [key: string]: JsonValue };

export type JsonObject = any;

function sortedValue(value: unknown): unknown {
  if (value === null || typeof value === "boolean" || typeof value === "string") {
    return value;
  }

  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      throw new Error(`canonical JSON: a non-finite number ${String(value)}`);
    }

    return value;
  }

  if (Array.isArray(value)) {
    return value.map((item) => sortedValue(item));
  }

  if (typeof value === "object") {
    const record = value as Record<string, unknown>;
    const out: Record<string, unknown> = {};

    for (const key of Object.keys(record).sort()) {
      const item = record[key];

      if (item !== undefined) {
        out[key] = sortedValue(item);
      }
    }

    return out;
  }

  throw new Error(`canonical JSON: cannot encode a ${typeof value}`);
}

function asciiText(text: string): string {
  let out = "";

  for (let index = 0; index < text.length; index += 1) {
    const code = text.charCodeAt(index);

    if (code > 0x7f) {
      out += `\\u${code.toString(16).padStart(4, "0")}`;
    } else {
      out += text[index];
    }
  }

  return out;
}

export function canonicalJson(value: unknown): string {
  return asciiText(JSON.stringify(sortedValue(value)));
}

export function parseJsonObject(text: string): JsonObject {
  const parsed: unknown = JSON.parse(text);

  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error(`expected a JSON object, got ${typeof parsed}`);
  }

  return parsed as JsonObject;
}
