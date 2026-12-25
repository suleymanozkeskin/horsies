// What the parse of a stored lost call answers. The typed parse of a lost send or start takes the text of its own definition
// only: the same task, or the same workflow, version and form. A text of another definition and a text of another operation
// have a code each. `parseLostCall` takes the text of each call that `app.repeat` takes. A real text needs a lost reply
// (`tests/integration/lost_call_parse.test.ts`), so here the test says what the core reads from the text.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { defineDurableFunction, defineGraph, defineTask, Duration, h, parseLostCall } from "../../horsies/src/index.ts";
import { getAddon } from "../../horsies/src/engine/bridge.ts";
import type { NativeLostCallRunsOutcome } from "../../horsies/src/engine/bridge.ts";

const RUN_UUID = "0192f6b0-0000-7000-8000-0000000000a1";
const VALUES = { input: h.int(), output: h.int() };

const SENT = defineTask({ name: "charge", ...VALUES, execution: "SHARED_ASYNC", timeout: Duration.seconds(5) });
const STARTED = defineDurableFunction({ name: "report", version: 2, ...VALUES, execution: "SHARED_ASYNC", deadline: null });
const STARTED_GRAPH = defineGraph({ name: "report", version: 2, ...VALUES, execution: "SHARED_ASYNC", deadline: null });

type Named = Pick<NativeLostCallRunsOutcome, "form" | "taskName" | "workflowName" | "workflowVersion" | "workflowForm">;

const OF_TASK: Named = { form: "TASK", taskName: "charge" };
const OF_WORKFLOW: Named = { form: "WORKFLOW", workflowName: "report", workflowVersion: 2, workflowForm: "DURABLE_FUNCTION" };
const OF_SIGNAL: Named = { form: "SIGNAL_TARGET" };

/** What `parse` answers for a text that the core reads as the lost `operation` of a run of `named`: the kind of the lost
 * outcome, or the code of the refusal. */
function answerFor(
  operation: string,
  named: Named,
  parse: (text: string) => { readonly kind: string },
  key: "KEYED" | "UNKEYED" = "UNKEYED",
): string {
  // The test gives three functions of the addon the answers for its text, and puts the functions back.
  const addon = getAddon();
  const { lostCallSubtag, lostCallKey, lostCallRuns } = addon;

  addon.lostCallSubtag = () => ({ kind: "value", value: { ok: true, value: operation } });
  addon.lostCallKey = () => ({ kind: "value", value: { ok: true, value: key } });
  addon.lostCallRuns = () => ({ kind: "value", value: { ok: true, runs: [RUN_UUID], ...named } });

  try {
    const parsed = parse("ou_sample") as { readonly kind: string; readonly error?: { readonly code: string }; readonly value?: { readonly kind: string } };

    return parsed.error?.code ?? parsed.value?.kind ?? parsed.kind;
  } finally {
    addon.lostCallSubtag = lostCallSubtag;
    addon.lostCallKey = lostCallKey;
    addon.lostCallRuns = lostCallRuns;
  }
}

describe("the typed parse of a lost send", () => {
  it("takes a send of its task", () => {
    assert.equal(answerFor("TASK_SEND", OF_TASK, SENT.parseLostSend), "MAYBE_SENT");
  });

  it("refuses a send of another task", () => {
    assert.equal(answerFor("TASK_SEND", { ...OF_TASK, taskName: "refund" }, SENT.parseLostSend), "TEXT_OF_ANOTHER_DEFINITION");
  });

  it("refuses a send with a key as another kind", () => {
    assert.equal(answerFor("TASK_SEND", OF_TASK, SENT.parseLostSend, "KEYED"), "TEXT_OF_ANOTHER_KIND");
  });

  it("refuses a text that is no single send as another kind", () => {
    assert.equal(answerFor("TASK_SEND_BATCH", OF_TASK, SENT.parseLostSend), "TEXT_OF_ANOTHER_KIND");
  });
});

describe("the typed parse of a lost start", () => {
  it("takes a start of its workflow, version and form", () => {
    assert.equal(answerFor("WORKFLOW_START", OF_WORKFLOW, STARTED.parseLostStart), "MAYBE_STARTED");
    assert.equal(answerFor("WORKFLOW_START", { ...OF_WORKFLOW, workflowForm: "GRAPH" }, STARTED_GRAPH.parseLostStart), "MAYBE_STARTED");
  });

  it("refuses a start of another workflow, of another version and of the other form", () => {
    for (const other of [{ workflowName: "refund" }, { workflowVersion: 1 }, { workflowForm: "GRAPH" }]) {
      assert.equal(answerFor("WORKFLOW_START", { ...OF_WORKFLOW, ...other }, STARTED.parseLostStart), "TEXT_OF_ANOTHER_DEFINITION", JSON.stringify(other));
    }
  });

  it("refuses a start with a key as another kind", () => {
    assert.equal(answerFor("WORKFLOW_START", OF_WORKFLOW, STARTED.parseLostStart, "KEYED"), "TEXT_OF_ANOTHER_KIND");
  });

  it("refuses a text that is no single start as another kind", () => {
    assert.equal(answerFor("WORKFLOW_START_BATCH", OF_WORKFLOW, STARTED.parseLostStart), "TEXT_OF_ANOTHER_KIND");
  });
});

describe("the parse of any stored lost call", () => {
  const ANSWERS: readonly (readonly [operation: string, named: Named, answer: string])[] = [
    ["TASK_SEND", OF_TASK, "MAYBE_SENT"],
    ["TASK_SEND_BATCH", OF_TASK, "MAYBE_BATCH_SENT"],
    ["TASK_RERUN", OF_TASK, "MAYBE_RERUN"],
    ["WORKFLOW_START", OF_WORKFLOW, "MAYBE_STARTED"],
    ["WORKFLOW_START_BATCH", OF_WORKFLOW, "MAYBE_BATCH_STARTED"],
    ["WORKFLOW_RERUN", OF_WORKFLOW, "MAYBE_RERUN"],
    ["SIGNAL", OF_SIGNAL, "MAYBE_SIGNALED"],
  ];

  for (const [operation, named, answer] of ANSWERS) {
    it(`reads ${operation} as ${answer}`, () => {
      assert.equal(answerFor(operation, named, parseLostCall), answer);
    });
  }

  it("refuses a lost signal-or-start, which `app.repeat` does not take", () => {
    assert.equal(answerFor("SIGNAL_OR_START", OF_WORKFLOW, parseLostCall), "TEXT_OF_ANOTHER_KIND");
  });

  it("an operation that the client does not know is a defect that names it", () => {
    assert.throws(() => answerFor("TASK_COPY", OF_TASK, parseLostCall), { name: "HorsiesDefect", message: /TASK_COPY/u });
  });
});
