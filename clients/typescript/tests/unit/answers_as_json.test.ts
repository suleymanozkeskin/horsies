// `JSON.stringify` of an answer that holds a run ref: the ref is its id text, and the definition of the run is no part of
// the text. A definition can name itself, and then a text that walks into it cannot be made. The answers are the recorded
// answers and refusals of the core, read by the calls of the app.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";
import { before, describe, it } from "node:test";

import {
  DurableRunRef,
  GraphRunRef,
  TaskRunRef,
  makeFeedPosition,
  makePageCursor,
  makeQuarantineIdFromParts,
  makeStateChangeToken,
  makeTaskRunIdFromUuid,
  makeWorkerId,
  makeWorkerIdFromText,
  makeWorkflowRunIdFromUuid,
} from "../../perennial/src/engine/ids.ts";
import { ATTEMPT_COMMANDS, callOf, recordedAnswers, recordedRefusals, refusalRecords } from "../support/recorded_outcomes.ts";
import type { Json } from "../support/neutral_outcomes.ts";
import { appOver, CALLS, SampleFlow, SampleGraph, SampleTask } from "../support/wire_answer_calls.ts";
import type { Call } from "../support/wire_answer_calls.ts";

const RUN_UUID = "01990000-0000-7000-8000-000000000001";
const TASK_RUN = makeTaskRunIdFromUuid(RUN_UUID);
const WORKFLOW_RUN = makeWorkflowRunIdFromUuid(RUN_UUID);

/** The kinds of the specification whose answer has a run: the member `run` or `runs`, or the answers of a batch. */
function kindsWithARun(): ReadonlySet<string> {
  const spec = readFileSync(path.resolve(import.meta.dirname, "../../../../spec/typescript/perennial.d.ts"), "utf8");

  const kinds = spec.split(/^export interface /mu).flatMap((text) => {
    const [head = "", members = ""] = text.split(/\{\n/u, 2);
    const kind = /extends\s+Outcome<"([A-Z_]+)">\s*$/u.exec(head)?.[1];
    const holdsARun = /^ {2}readonly (?:runs?:|answers: readonly (?:Sent|Started)<)/mu.test(members.split("\n}", 1)[0] ?? "");

    return kind !== undefined && holdsARun ? [kind] : [];
  });

  return new Set(kinds);
}

/** The outcome of `call` when the core gives it the reply `meta`. */
async function rawOutcome(call: Call, answered: boolean, meta: Json, values = ""): Promise<unknown> {
  return call(appOver({ answered, meta: Buffer.from(JSON.stringify(meta)), values: Buffer.from(values, "base64") }));
}

/** The id texts of the run refs in `value`, at any depth. */
function refTexts(value: unknown): readonly string[] {
  if (typeof value !== "object" || value === null) {
    return [];
  }

  if ("id" in value && ("taskName" in value || "workflowName" in value) && "toJSON" in value) {
    return [String((value as { readonly id: { toText(): string } }).id.toText())];
  }

  return Object.values(value).flatMap(refTexts);
}

/** Checks the text of `outcome`, and gives its kind when it holds a run. */
function checkText(outcome: unknown, name: string): string | undefined {
  const text = JSON.stringify(outcome);

  assert.doesNotMatch(text ?? "", /"_(?:definition|targetDef|signalDef|signature|otherTargets)"/u, name);

  const refs = refTexts(outcome);

  for (const ref of refs) {
    assert.ok(text.includes(JSON.stringify(ref)), `${name}: the text has no ${ref}: ${text}`);
  }

  // SAFETY: an outcome is an object with a kind; a plain value of a call holds no ref.
  return refs.length === 0 ? undefined : (outcome as { readonly kind?: string }).kind;
}

describe("JSON.stringify of an answer that holds a run ref", () => {
  before(() => {
    // The definitions name themselves, so a text that walks into one of them throws.
    for (const definition of [SampleFlow, SampleGraph]) {
      // SAFETY: a workflow definition holds the list of its wait targets.
      (definition as unknown as { readonly _otherTargets: unknown[] })._otherTargets.push(definition);
    }

    assert.throws(() => JSON.stringify(SampleFlow), TypeError);
  });

  it("a run ref is its id text, made by a definition or from an id", () => {
    const refs = [SampleTask.ref(TASK_RUN), TaskRunRef.ofId(TASK_RUN)];
    const workflowRefs = [SampleFlow.ref(WORKFLOW_RUN), SampleGraph.ref(WORKFLOW_RUN), DurableRunRef.ofId(WORKFLOW_RUN), GraphRunRef.ofId(WORKFLOW_RUN)];

    assert.deepEqual(refs.map((ref) => JSON.stringify(ref)), refs.map(() => JSON.stringify(TASK_RUN.toText())));
    assert.deepEqual(workflowRefs.map((ref) => JSON.stringify(ref)), workflowRefs.map(() => JSON.stringify(WORKFLOW_RUN.toText())));
  });

  it("an id and a token are their text", () => {
    const quarantine = makeQuarantineIdFromParts(7n, RUN_UUID);
    const worker = makeWorkerId(7);

    const ids = [
      TASK_RUN,
      WORKFLOW_RUN,
      quarantine,
      worker,
      makeWorkerIdFromText(worker.toText()),
      makeStateChangeToken(RUN_UUID, 3),
      makeFeedPosition("a feed position"),
      makePageCursor("a page cursor"),
    ];

    assert.deepEqual(ids.map((id) => JSON.stringify({ id })), ids.map((id) => `{"id":${JSON.stringify(id.toText())}}`));
  });

  it("a run ref shows its public members only", () => {
    assert.deepEqual(Object.keys(SampleTask.ref(TASK_RUN)).toSorted(), ["id", "taskName"]);
    assert.deepEqual(Object.keys(SampleFlow.ref(WORKFLOW_RUN)).toSorted(), ["form", "id", "workflowName", "workflowVersion"]);
  });

  it("every answer kind with a run has a text, with the id of each run and no definition", async () => {
    const met = new Set<string>();
    const refusals = recordedRefusals();

    for (const one of recordedAnswers("outcomes.jsonl")) {
      for (const name of one.outcomes.flatMap(({ calls }) => calls).filter((call) => !ATTEMPT_COMMANDS.test(call))) {
        met.add(checkText(await rawOutcome(callOf(one.operation, name), true, { answer: one.answer }, one.values), name) ?? "");
      }
    }

    // Two refusals of the core hold a run: a lost reply (`MAYBE_...`) and a key with another request.
    const withARun = refusalRecords().filter((record) => record.class.startsWith("OutcomeUnknown") || record.class === "KeyConflict");

    for (const [operation, ofOperation] of Object.entries(CALLS)) {
      for (const name of Object.keys(ofOperation)) {
        for (const record of withARun.filter((one) => refusals.calls[name]?.[one.class] !== undefined)) {
          // A record of a run of the other kind (a task, a workflow) is a defect of the call, and no answer.
          const outcome = await rawOutcome(callOf(operation, name), false, record).catch(() => undefined);

          if (outcome !== undefined) {
            met.add(checkText(outcome, `${name} for ${record.code}`) ?? "");
          }
        }
      }
    }

    assert.deepEqual([...kindsWithARun()].filter((kind) => !met.has(kind)), []);
  });
});
