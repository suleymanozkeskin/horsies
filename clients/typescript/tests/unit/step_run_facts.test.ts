import assert from "node:assert/strict";
import { describe, it } from "node:test";

import type { ReadStepsAnsItemsItem } from "../../perennial/src/_catalog/wire_ops.ts";
import type { RunEndKind, StepKind } from "../../perennial/src/api/types.ts";
import { PerennialDefect } from "../../perennial/src/engine/results.ts";
import { decodeStepFacts, stepRunRuleOf, type StepRunRule } from "../../perennial/src/engine/step_run.ts";

const RUN_UUID = "00000000-0000-0000-0000-0000000000aa";

const ALL_KINDS: readonly StepKind[] = [
  "TASK", "INLINE_TASK", "DATABASE_STEP", "CHILD", "SLEEP", "SIGNAL_WAIT", "JOIN", "PUBLISHED_VALUE", "RECORDED_VALUE",
  "WAIT_FOR_FIRST", "WAIT_FOR_ALL", "STOP_STEPS", "SEND", "START", "SIGNAL", "SIGNAL_OR_START", "RECORDED_READ", "REPLY",
  "RECORDED_COMMAND",
];

interface RowOptions {
  readonly taskRunId?: string;
  readonly childWorkflowRunId?: string;
  readonly targetWorkflowRunId?: string;
  readonly end?: RunEndKind;
  readonly endedAt?: number | null;
}

function row(kind: ReadStepsAnsItemsItem["kind"], state: ReadStepsAnsItemsItem["state"], options: RowOptions = {}): ReadStepsAnsItemsItem {
  return {
    workflowRunId: "00000000-0000-0000-0000-000000000001",
    stepSeq: 3,
    nodeId: null,
    kind,
    state,
    taskRunId: options.taskRunId ?? null,
    childWorkflowRunId: options.childWorkflowRunId ?? null,
    targetWorkflowRunId: options.targetWorkflowRunId ?? null,
    dueAt: null,
    startedAt: null,
    endedAt: options.endedAt === undefined ? (options.end === undefined ? null : 1_800_000_000_007_000) : options.endedAt,
    recordedAt: 1_800_000_000_000_000,
    end: options.end ?? null,
    endedRank: null,
    remainingDependencies: null,
    succeededDependencies: null,
    failedDependencies: null,
    outcome: null,
  } as ReadStepsAnsItemsItem;
}

describe("the run of a step read", () => {
  it("gives every step kind one run rule", () => {
    const rules = new Map<StepKind, StepRunRule>(ALL_KINDS.map((kind) => [kind, stepRunRuleOf(kind)]));

    assert.equal(rules.size, 19);
    assert.deepEqual(
      ALL_KINDS.filter((kind) => rules.get(kind) === "MAY_MAKE_A_RUN"),
      ["TASK", "INLINE_TASK", "DATABASE_STEP", "CHILD", "SEND", "START", "SIGNAL", "SIGNAL_OR_START", "RECORDED_COMMAND"],
    );
    assert.deepEqual(
      ALL_KINDS.filter((kind) => rules.get(kind) === "NEVER_MAKES_A_RUN"),
      ["SLEEP", "SIGNAL_WAIT", "JOIN", "PUBLISHED_VALUE", "RECORDED_VALUE", "WAIT_FOR_FIRST", "WAIT_FOR_ALL", "STOP_STEPS", "RECORDED_READ", "REPLY"],
    );
  });

  it("an open task step without a run id has not made its run yet", () => {
    const facts = decodeStepFacts(row("TASK", "PENDING"));

    assert.equal(facts.state, "PENDING");
    assert.ok(facts.state === "PENDING");
    assert.deepEqual(facts.run, { kind: "NOT_MADE_YET" });
    assert.equal(facts.text, "OPEN PENDING");
  });

  it("an open task step with a run id has a run", () => {
    const facts = decodeStepFacts(row("TASK", "STARTED", { taskRunId: RUN_UUID }));

    assert.ok(facts.state === "STARTED");
    assert.equal(facts.run.kind, "RUN");
    assert.equal(facts.run.kind === "RUN" ? facts.run.runId.kind : undefined, "TASK_RUN_ID");
  });

  it("an open sleep step has no run", () => {
    const facts = decodeStepFacts(row("SLEEP", "STARTED"));

    assert.ok(facts.state === "STARTED");
    assert.deepEqual(facts.run, { kind: "NO_RUN" });
  });

  it("an ended sleep step has no run", () => {
    const facts = decodeStepFacts(row("SLEEP", "SUCCEEDED", { end: "COMPLETED" }));

    assert.ok(facts.state === "ENDED");
    assert.deepEqual(facts.run, { kind: "NO_RUN" });
    assert.equal(facts.text, "ENDED SUCCEEDED COMPLETED");
  });

  it("an ended task step has its run", () => {
    const facts = decodeStepFacts(row("TASK", "FAILED", { taskRunId: RUN_UUID, end: "FAILED" }));

    assert.ok(facts.state === "ENDED");
    assert.equal(facts.run.kind, "RUN");
    assert.equal(facts.text, "ENDED FAILED FAILED");
  });

  it("an ended step fact carries its end time apart from recordedAt", () => {
    const facts = decodeStepFacts(row("TASK", "SUCCEEDED", { taskRunId: RUN_UUID, end: "COMPLETED", endedAt: 1_800_000_000_123_000 }));

    assert.ok(facts.state === "ENDED");
    assert.equal(facts.recordedAt.toDate().getTime(), 1_800_000_000_000);
    assert.equal(facts.endedAt.toDate().getTime(), 1_800_000_000_123);
  });

  it("an ended step without an end time is a defect that names the step", () => {
    assert.throws(
      () => decodeStepFacts(row("TASK", "SUCCEEDED", { taskRunId: RUN_UUID, end: "COMPLETED", endedAt: null })),
      (error: unknown) => error instanceof PerennialDefect && /step 3 in SUCCEEDED and named no end time/.test(error.message),
    );
  });

  for (const kind of ["TASK", "INLINE_TASK", "DATABASE_STEP", "CHILD"] as const) {
    it(`an ended ${kind} step with no run id has no run`, () => {
      const facts = decodeStepFacts(row(kind, "FAILED", { end: "FAILED" }));

      assert.ok(facts.state === "ENDED");
      assert.deepEqual(facts.run, { kind: "NO_RUN" });
      assert.equal(facts.text, "ENDED FAILED FAILED");
    });
  }

  it("a sleep step that names a run is a defect that names the step", () => {
    assert.throws(
      () => decodeStepFacts(row("SLEEP", "SUCCEEDED", { taskRunId: RUN_UUID, end: "COMPLETED" })),
      (error: unknown) => error instanceof PerennialDefect && /step 3 of kind SLEEP has no run/.test(error.message),
    );
  });

  it("a refused call step has no run and an accepted one has its target", () => {
    const refused = decodeStepFacts(row("START", "FAILED", { end: "FAILED" }));
    const accepted = decodeStepFacts(row("START", "SUCCEEDED", { targetWorkflowRunId: RUN_UUID, end: "COMPLETED" }));

    assert.ok(refused.state === "ENDED" && accepted.state === "ENDED");
    assert.deepEqual(refused.run, { kind: "NO_RUN" });
    assert.equal(accepted.run.kind, "RUN");
  });

  for (const [end, text] of [
    ["COMPLETED", "ENDED SUCCEEDED COMPLETED"],
    ["FAILED", "ENDED FAILED FAILED"],
    ["DEADLINE_PASSED", "ENDED FAILED DEADLINE_PASSED"],
    ["CANCELLED", "ENDED CANCELLED CANCELLED"],
  ] as const) {
    it(`the state word of an ended step is derived from its end ${end}`, () => {
      const facts = decodeStepFacts(row("CHILD", "FAILED", { childWorkflowRunId: RUN_UUID, end }));

      assert.ok(facts.state === "ENDED");
      assert.equal(facts.text, text);
    });
  }
});
