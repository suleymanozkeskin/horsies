// Shared reads and waits of the mode-mix scenarios (MIX-01 to MIX-03).

import assert from "node:assert/strict";

import * as H from "../../../perennial/src/index.ts";

import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { STEP_BOUND, waitUntil } from "./harness.ts";
import { refOfDefinition } from "./helpers.ts";

/** The pid of the process that ran start `number` (1-based) of `body` for `key`. */
export async function startPid(url: string, body: string, key: string, number: number): Promise<number> {
  const starts = (await ledger.bodyStarts(url, body)).filter((start) => start.key === key);

  assert.ok(
    starts.length >= number,
    `${body} ${key}: ${String(starts.length)} starts, start ${String(number)} wanted`,
  );

  const found = starts[number - 1];

  if (found === undefined) {
    throw new Error(`${body} ${key}: missing start ${String(number)}`);
  }

  return found.pid;
}

/** Wait for the task run of `step` of `parent`, then read it as `definition`'s ref. */
export async function taskRunOf<T>(
  app: H.Perennial,
  parent: invariants.AnyWorkflowRunRef,
  step: number | string,
  definition: { ref(id: H.TaskRunId): T; readonly kind?: string },
  what: string,
): Promise<T> {
  const made = await waitUntil(
    async () => await invariants.stepRunId(app, parent, step, definition),
    { bound: STEP_BOUND, what },
  );

  return refOfDefinition(definition, made as H.TaskRunId, what);
}

/** Wait for the workflow run of `step` of `parent`, then read it as `definition`'s ref. */
export async function workflowRunOf<T>(
  app: H.Perennial,
  parent: invariants.AnyWorkflowRunRef,
  step: number | string,
  definition: { ref(id: H.WorkflowRunId): T; readonly kind?: string },
  what: string,
): Promise<T> {
  const made = await waitUntil(
    async () => await invariants.stepRunId(app, parent, step, definition),
    { bound: STEP_BOUND, what },
  );

  return refOfDefinition(definition, made as H.WorkflowRunId, what);
}

/** The ended attempt at `index`, with the cause that names it if it did not end. */
export function endedAttempt(
  attempts: readonly H.AttemptFacts[],
  index: number,
  subject: string,
): H.AttemptEnded {
  const attempt = attempts[index];

  assert.ok(
    attempt !== undefined,
    `${subject}: missing attempt ${String(index + 1)}: ${JSON.stringify(attempts)}`,
  );
  assert.equal(attempt.kind, "ENDED", `${subject}: ${JSON.stringify(attempt)}`);

  if (attempt.kind !== "ENDED") {
    throw new Error(`${subject}: ${JSON.stringify(attempt)}`);
  }

  return attempt;
}
