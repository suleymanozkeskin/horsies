// Scenario OBS-01: the worker app of the CMP-01 program (the shared async plan) with two notice handlers.

import { appendFileSync } from "node:fs";

import type * as H from "../../../../horsies/src/index.ts";

export const NOTICES_VARIABLE = "HORSIES_E2E_OBS01_NOTICES";
export const RAISED_TEXT = "the notice handler that raises";

export function raisingHandler(_event: H.FeedEvent): void {
  throw new Error(RAISED_TEXT);
}

export function recordingHandler(event: H.FeedEvent): void {
  const path = process.env[NOTICES_VARIABLE];

  if (path === undefined) {
    throw new Error(`${NOTICES_VARIABLE} is not set in this process`);
  }

  const run = (event as { readonly run?: { toText(): string } }).run;
  const kind = (event as { readonly kind: string }).kind;

  appendFileSync(path, `${kind} ${run === undefined ? "-" : run.toText()}\n`, "utf8");
}

export function installNoticeHandlers(app: H.Horsies): void {
  app.ops.onNotice(raisingHandler);
  app.ops.onNotice(recordingHandler);
}
