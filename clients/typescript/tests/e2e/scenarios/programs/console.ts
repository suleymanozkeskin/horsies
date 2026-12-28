// Scenario OBS-01: the worker app of the CMP-01 program (the shared async plan) with two notice handlers.

import { appendFileSync } from "node:fs";

import type * as H from "../../../../perennial/src/index.ts";

export const NOTICES_VARIABLE = "PERENNIAL_E2E_OBS01_NOTICES";
export const RAISED_TEXT = "the notice handler that raises";

export function raisingHandler(_event: H.FeedEvent): void {
  throw new Error(RAISED_TEXT);
}

export function eventTypeName(kind: H.FeedEvent["kind"]): string {
  /** The event type name as the Python notice handler records it (`type(event).__name__`). */
  return kind
    .toLowerCase()
    .split("_")
    .map((part) => (part.length === 0 ? "" : `${part.charAt(0).toUpperCase()}${part.slice(1)}`))
    .join("");
}

export function recordingHandler(event: H.FeedEvent): void {
  const path = process.env[NOTICES_VARIABLE];

  if (path === undefined) {
    throw new Error(`${NOTICES_VARIABLE} is not set in this process`);
  }

  const runId = (event as { readonly runId?: { toText(): string } }).runId;
  const typeName = eventTypeName(event.kind);

  appendFileSync(path, `${typeName} ${runId === undefined ? "-" : runId.toText()}\n`, "utf8");
}

export function installNoticeHandlers(app: H.Perennial): void {
  app.ops.onNotice(raisingHandler);
  app.ops.onNotice(recordingHandler);
}
