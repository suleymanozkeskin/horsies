// References to runs that no caller ever started.

import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";

import { getAddon, unwrapSync } from "../../../perennial/src/engine/bridge.ts";
import * as H from "../../../perennial/src/index.ts";

import * as helpersH from "./helpers_h.ts";

const TWO_DAYS_MS = 2 * 24 * 60 * 60 * 1000;

/** A UUIDv7 with the birth time of two days ago: the id range of that time is closed, so no start can still make it. */
function uuid7OfTwoDaysAgo(): string {
  const raw = Buffer.alloc(16);

  raw.writeUIntBE(Date.now() - TWO_DAYS_MS, 0, 6);
  randomBytes(10).copy(raw, 6);
  raw[6] = ((raw[6] ?? 0) & 0x0f) | 0x70;
  raw[8] = ((raw[8] ?? 0) & 0x3f) | 0x80;
  const hex = raw.toString("hex");

  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function formattedId(kind: "workflow" | "task"): string {
  const addon = getAddon();
  const uuid = uuid7OfTwoDaysAgo();

  const result = kind === "workflow"
    ? unwrapSync("formatWorkflowRunId", () => addon.formatWorkflowRunId(uuid))
    : unwrapSync("formatTaskRunId", () => addon.formatTaskRunId(uuid));

  const value = result.value;

  assert.ok(value !== undefined && value !== null && value.length > 0, JSON.stringify(result));

  return helpersH.must(value, `no formatted ${kind} id`);
}

export function unknownWorkflowRunRef(): H.GraphRunRef<any, any> {
  const parsed = H.WorkflowRunId.parse(formattedId("workflow"));

  assert.equal(parsed.kind, "OK", JSON.stringify(parsed));

  if (parsed.kind !== "OK") {
    throw new Error(JSON.stringify(parsed));
  }

  return H.GraphRunRef.ofId(parsed.value);
}

export function unknownTaskRunRef(): H.TaskRunRef<any, any, any> {
  const parsed = H.TaskRunId.parse(formattedId("task"));

  assert.equal(parsed.kind, "OK", JSON.stringify(parsed));

  if (parsed.kind !== "OK") {
    throw new Error(JSON.stringify(parsed));
  }

  return H.TaskRunRef.ofId(parsed.value);
}
