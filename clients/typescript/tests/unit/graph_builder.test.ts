import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import {
  AllOf,
  AnyOf,
  EveryAttempt,
  defineDurableFunction,
  defineError,
  definePublishedValue,
  defineSignal,
  defineTask,
  Duration,
  EndHook,
  h,
  outcomesOf,
  Queue,
  QuorumOf,
  Retention,
  Retry,
  RunDeadline,
  RunLimit,
  valuesOf,
} from "../../perennial/src/index.ts";
import { getAddon, unwrapSync } from "../../perennial/src/engine/bridge.ts";
import { buildGraphBlueprintJson, isWholeValueInput } from "../../perennial/src/engine/graph.ts";
import { GRAPH_BLUEPRINT_DATA_VERSION } from "../../perennial/src/_catalog/defaults.ts";
import type { Origin, WorkNode } from "../../perennial/src/index.ts";
import { Instant } from "../../perennial/src/engine/value_kinds.ts";

interface BlueprintJson {
  readonly data_version: number;
  readonly nodes: readonly {
    readonly step_seq: number;
    readonly node_id: string;
    readonly waits_for: unknown;
    readonly body: unknown;
  }[];
  readonly end: {
    readonly output_step_seq: number;
    readonly completes_when: unknown;
  };
}

const defaultQueue = Queue("default", { priority: 1 });
const StepFailed = defineError("STEP_FAILED", h.object({ reason: h.string() }));
const progressValue = definePublishedValue({ name: "progress", value: h.int() });

const approvalSignal = defineSignal({
  name: "approved",
  payload: h.object({ by: h.string() }),
  bufferLimit: 4,
  matchKey: "REQUIRED",
});

const tenantLimit = RunLimit("tenant_limit", { initialMaxOpen: 5, whenFull: "WAIT" });

const fetchTask = defineTask({
  name: "fetch_item",
  input: h.object({ tenantId: h.string(), id: h.string() }),
    output: h.int(),
    errors: [StepFailed] as const,
  execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: defaultQueue,
  timeout: Duration.seconds(30),
  retry: Retry.fixed({ maxAttempts: 3, delay: Duration.seconds(1), on: [StepFailed] }),
  retention: Retention.days(7),
  published: [progressValue],
  runLimit: tenantLimit.perKey({ field: "tenantId" }),
});

const summarizeTask = defineTask({
  name: "summarize",
  input: h.object({
      first: h.int(),
      allValues: h.array(h.int()),
      allOutcomes: h.array(h.nodeOutcome(fetchTask)),
      singleOutcome: h.nodeOutcome(fetchTask),
      approver: h.object({ by: h.string() }),
      label: h.string(),
    }),
    output: h.string(),
  execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: defaultQueue,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const directBindingTask = defineTask({
  name: "direct_binding",
  input: h.int(),
    output: h.int(),
  execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: defaultQueue,
  timeout: Duration.seconds(10),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const emptyFaninTask = defineTask({
  name: "empty_fanin",
  input: h.object({
      vals: h.array(h.int()),
      outs: h.array(h.nodeOutcome(fetchTask)),
    }),
    output: h.string(),
  execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: defaultQueue,
  timeout: Duration.seconds(10),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const stepHookTask = defineTask({
  name: "step_hook",
  input: h.stepEndHookInput(fetchTask),
    output: h.none(),
  execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: defaultQueue,
  timeout: Duration.seconds(10),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const childWf = defineDurableFunction({
  name: "child_wf",
  version: 2,
  input: h.object({ key: h.string() }),
    output: h.int(),
  execution: "SHARED_ASYNC", queue: defaultQueue,
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(7),
});

const childHookWf = defineDurableFunction({
  name: "child_hook_wf",
  version: 1,
  input: h.stepEndHookInput(childWf),
    output: h.none(),
  execution: "SHARED_ASYNC", queue: defaultQueue,
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(7),
});

function assertCoreAcceptsBlueprint(blueprintJson: string): void {
  const res = unwrapSync("parseGraphBlueprintData", () =>
    getAddon().parseGraphBlueprintData(blueprintJson),
  );

  assert.equal(res.ok, true, `core rejected blueprint JSON: ${res.detail ?? ""}`);
}

describe("a whole-value node with a keyed run limit", () => {
  it("stores no key", () => {
    const tenantOfTask = defineTask({
      name: "tenant_of",
      input: h.object({ id: h.string() }),
      output: h.object({ tenant: h.string() }),
      execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: defaultQueue,
      timeout: Duration.seconds(10),
      retry: Retry.none(),
      retention: Retention.days(7),
    });

    const keyedTask = defineTask({
      name: "keyed_whole_value",
      input: h.object({ tenant: h.string() }),
      output: h.int(),
      execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: defaultQueue,
      timeout: Duration.seconds(10),
      retry: Retry.none(),
      retention: Retention.days(7),
      runLimit: tenantLimit.perKey({ field: "tenant" }),
    });

    const json = buildGraphBlueprintJson(
      {
        checkInputs: [null],
        build(g) {
          const a = g.task("a", tenantOfTask, { id: "1" });
          const b = g.task("b", keyedTask, a.value(), { waitsFor: AllOf([a]) });

          return g.end({ output: b, completesWhen: AllOf([b]) });
        },
      },
      null,
      { kind: "SENT_BY_CALLER" },
      { kind: "SENT_BY_CALLER" },
    );
    // SAFETY: blueprint JSON has the known shape below.

    const bp = JSON.parse(json) as BlueprintJson;
    const body = (bp.nodes[1]!.body as { readonly TASK: Record<string, unknown> }).TASK;
    assert.equal(body["run_limit_key_field"], "tenant");
    assert.equal(body["limit_key_json"], null);
  });
});

describe("buildGraphBlueprintJson v2 blueprint encoding", () => {
  it("encodes AllOf, AnyOf, QuorumOf, .ended(), and 2-level / 3-level nested join trees", () => {
    const json = buildGraphBlueprintJson(
      {
        checkInputs: [null],
        build(g) {
          const a = g.task("a", fetchTask, { tenantId: "t1", id: "1" });
          const b = g.task("b", fetchTask, { tenantId: "t1", id: "2" });
          const c = g.task("c", fetchTask, { tenantId: "t1", id: "3" });
          const d = g.task("d", fetchTask, { tenantId: "t1", id: "4" });

          const level2 = g.join("j2", AllOf([a, AnyOf([b, c])]));

          const level3 = g.join(
            "j3",
            AllOf([level2, QuorumOf(1, [b.ended(), AnyOf([c.ended(), d])])]),
          );

          const finalNode = g.task("final", directBindingTask, a.value(), {
            waitsFor: AllOf([level3]),
          });

          return g.end({
            output: finalNode,
            completesWhen: AllOf([finalNode]),
          });
        },
      },
      null,
      { kind: "SENT_BY_CALLER" },
      { kind: "SENT_BY_CALLER" },
    );

    assertCoreAcceptsBlueprint(json);
    // SAFETY: blueprint JSON just passed native `parseGraphBlueprintData`.
    const bp = JSON.parse(json) as BlueprintJson;

    assert.equal(bp.data_version, GRAPH_BLUEPRINT_DATA_VERSION);
    assert.equal(bp.nodes.length, 7);

    const j2 = bp.nodes[4]!;

    assert.equal(j2.node_id, "j2");
    assert.equal(j2.body, "JOIN");
    assert.deepEqual(j2.waits_for, {
      rule: "ALL_OF",
      members: [
        { STEP: { from_step_seq: 1, allow_failure: false } },
        {
          JOIN: {
            rule: "ANY_OF",
            members: [
              { STEP: { from_step_seq: 2, allow_failure: false } },
              { STEP: { from_step_seq: 3, allow_failure: false } },
            ],
          },
        },
      ],
    });

    const j3 = bp.nodes[5]!;

    assert.equal(j3.node_id, "j3");
    assert.equal(j3.body, "JOIN");
    assert.deepEqual(j3.waits_for, {
      rule: "ALL_OF",
      members: [
        { STEP: { from_step_seq: 5, allow_failure: false } },
        {
          JOIN: {
            rule: { QUORUM_OF: { min_met: 1 } },
            members: [
              { STEP: { from_step_seq: 2, allow_failure: true } },
              {
                JOIN: {
                  rule: "ANY_OF",
                  members: [
                    { STEP: { from_step_seq: 3, allow_failure: true } },
                    { STEP: { from_step_seq: 4, allow_failure: false } },
                  ],
                },
              },
            ],
          },
        },
      ],
    });
  });

  it("encodes node.value(), node.outcome(), valuesOf(), outcomesOf(), and direct top-level bindings", () => {
    const json = buildGraphBlueprintJson(
      {
        checkInputs: [null],
        build(g) {
          const n1 = g.task("n1", fetchTask, { tenantId: "acme", id: "1" });
          const n2 = g.task("n2", fetchTask, { tenantId: "acme", id: "2" });

          const sig = g.signalWait("wait_ok", approvalSignal, {
            until: Duration.minutes(5),
            matchKey: "m-1",
          });

          const direct = g.task("direct", directBindingTask, n1.value(), {
            waitsFor: AllOf([n1]),
          });

          const summary = g.task(
            "summary",
            summarizeTask,
            {
              first: direct.value(),
              allValues: valuesOf([n1, n2]),
              allOutcomes: outcomesOf([n1, n2]),
              singleOutcome: n2.outcome(),
              approver: sig.value(),
              label: "done",
            },
            { waitsFor: AllOf([direct, n1, n2.ended(), sig]) },
          );

          return g.end({
            output: summary,
            completesWhen: AllOf([summary]),
          });
        },
      },
      null,
      { kind: "SENT_BY_CALLER" },
      { kind: "SENT_BY_CALLER" },
    );

    assertCoreAcceptsBlueprint(json);
    // SAFETY: blueprint JSON just passed native `parseGraphBlueprintData`.
    const bp = JSON.parse(json) as BlueprintJson;

    // SAFETY: node 3 is a TASK node verified by native `parseGraphBlueprintData`.
    const directBody = (bp.nodes[3]!.body as { readonly TASK: Record<string, unknown> }).TASK;

    assert.equal(directBody["static_input_json"], null);
    assert.deepEqual(directBody["input_bindings"], [{ NODE_VALUE: { field: "", source_step_seq: 1 } }]);

    // SAFETY: node 4 is a TASK node verified by native `parseGraphBlueprintData`.
    const summaryBody = (bp.nodes[4]!.body as { readonly TASK: Record<string, unknown> }).TASK;

    assert.equal(summaryBody["static_input_json"], JSON.stringify({ label: "done" }));
    assert.deepEqual(summaryBody["input_bindings"], [
      { NODE_VALUE: { field: "first", source_step_seq: 4 } },
      { VALUES_OF: { field: "allValues", source_step_seqs: [1, 2] } },
      { OUTCOMES_OF: { field: "allOutcomes", source_step_seqs: [1, 2] } },
      { NODE_OUTCOME: { field: "singleOutcome", source_step_seq: 2 } },
      { NODE_VALUE: { field: "approver", source_step_seq: 3 } },
    ]);
  });

  it("emits static empty arrays for empty outcomesOf([]) and valuesOf([]) instead of empty bindings", () => {
    const emptyNodes: readonly WorkNode<number, h.infer<typeof StepFailed>>[] = [];
    const emptyVals = valuesOf(emptyNodes);
    const emptyOuts = outcomesOf(emptyNodes);

    assert.deepEqual(emptyVals, []);
    assert.deepEqual(emptyOuts, []);
    assert.ok(Object.isFrozen(emptyVals));
    assert.ok(Object.isFrozen(emptyOuts));

    const json = buildGraphBlueprintJson(
      {
        checkInputs: [null],
        build(g) {
          const node = g.task("empty_node", emptyFaninTask, {
            vals: valuesOf(emptyNodes),
            outs: outcomesOf(emptyNodes),
          });

          return g.end({
            output: node,
            completesWhen: AllOf([node]),
          });
        },
      },
      null,
      { kind: "SENT_BY_CALLER" },
      { kind: "SENT_BY_CALLER" },
    );

    assertCoreAcceptsBlueprint(json);
    // SAFETY: blueprint JSON just passed native `parseGraphBlueprintData`.
    const bp = JSON.parse(json) as BlueprintJson;
    // SAFETY: node 0 is a TASK node verified by native `parseGraphBlueprintData`.
    const body = (bp.nodes[0]!.body as { readonly TASK: Record<string, unknown> }).TASK;

    assert.equal(body["static_input_json"], JSON.stringify({ vals: [], outs: [] }));
    assert.deepEqual(body["input_bindings"], []);
  });

  it("encodes task options (publishAs, deadline, endHooks, keyed runLimit), child, signalWait, sleep, and origins", () => {
    const fixedInstant = new Date("2026-08-01T12:00:00.000Z");

    const expectedOrigin: Origin = {
      kind: "SCHEDULED_FIRE",
      schedule: "nightly",
      fireTime: Instant.fromDate(fixedInstant),
    };

    const expectedRootOrigin: Origin = { kind: "SENT_BY_CALLER" };
    let seenOrigin: Origin | undefined;
    let seenRootOrigin: Origin | undefined;

    const json = buildGraphBlueprintJson(
      {
        checkInputs: [null],
        build(g) {
          seenOrigin = g.origin();
          seenRootOrigin = g.rootOrigin();

          const nap = g.sleep("nap", Duration.seconds(15));
          const napUntil = g.sleep("nap_until", fixedInstant, { waitsFor: AllOf([nap]) });

          const sig = g.signalWait("sig", approvalSignal, {
            waitsFor: AllOf([napUntil]),
            until: fixedInstant,
            matchKey: "k-1",
          });

          const t1 = g.task(
            "t1",
            fetchTask,
            { tenantId: "tenant-42", id: "item-1" },
            {
              waitsFor: AllOf([sig]),
              startBy: EveryAttempt(Duration.seconds(45)),
              publishAs: progressValue,
              endHooks: [EndHook.task(stepHookTask, { startWithin: Duration.minutes(2) })],
            },
          );

          const child = g.child(
            "child_step",
            childWf,
            { key: "sub-1" },
            {
              waitsFor: AllOf([t1]),
              deadline: Duration.minutes(3),
              endHooks: [EndHook.workflow(childHookWf)],
            },
          );

          return g.end({
            output: child,
            completesWhen: AllOf([child]),
          });
        },
      },
      null,
      expectedOrigin,
      expectedRootOrigin,
    );

    assert.deepEqual(seenOrigin, expectedOrigin);
    assert.deepEqual(seenRootOrigin, expectedRootOrigin);
    assertCoreAcceptsBlueprint(json);

    // SAFETY: blueprint JSON just passed native `parseGraphBlueprintData`.
    const bp = JSON.parse(json) as BlueprintJson;

    assert.deepEqual(bp.nodes[0]!.body, {
      SLEEP: { target: { AFTER_DURATION: { duration_micros: 15_000_000 } } },
    });
    assert.deepEqual(bp.nodes[1]!.body, {
      SLEEP: { target: { UNTIL: { instant: fixedInstant.toISOString() } } },
    });
    assert.deepEqual(bp.nodes[2]!.body, {
      SIGNAL_WAIT: {
        signal_name: "approved",
        match_key: { declared: "REQUIRED", key: "k-1" },
        until: { UNTIL: { instant: fixedInstant.toISOString() } },
        publish_as: null,
      },
    });

    // SAFETY: node 3 is a TASK node verified by native `parseGraphBlueprintData`.
    const t1Body = (bp.nodes[3]!.body as { readonly TASK: Record<string, unknown> }).TASK;

    assert.equal(t1Body["task_name"], "fetch_item");
    assert.equal("max_attempts" in t1Body, false);
    assert.equal(t1Body["publish_as"], "progress");
    assert.equal(t1Body["run_limit_key_field"], "tenantId");
    // The key value as a send of the node's input carries it: the plain canonical JSON of the key.
    assert.equal(t1Body["limit_key_json"], JSON.stringify("tenant-42"));
    assert.deepEqual(t1Body["deadline"], {
      AFTER_DUE: { micros: 45_000_000, scope: "BEFORE_EVERY_ATTEMPT" },
    });
    assert.deepEqual(t1Body["end_hooks"], [
      {
        TASK: {
          task_name: "step_hook",
          deadline: { AFTER_END: { micros: 120_000_000 } },
        },
      },
    ]);

    // SAFETY: node 4 is a CHILD_WORKFLOW node verified by native `parseGraphBlueprintData`.
    const childBody = (bp.nodes[4]!.body as { readonly CHILD_WORKFLOW: Record<string, unknown> })
      .CHILD_WORKFLOW;

    assert.equal(childBody["workflow_name"], "child_wf");
    assert.equal(childBody["version"], 2);
    assert.deepEqual(childBody["deadline"], { AFTER_DUE: { micros: 180_000_000 } });
    assert.deepEqual(childBody["end_hooks"], [
      {
        WORKFLOW_VERSION: {
          workflow_name: "child_hook_wf",
          version: 1,
        },
      },
    ]);
    assert.equal(bp.end.output_step_seq, 5);
  });

  it("matches the shared whole-value vectors", () => {
    const fixtureUrl = new URL(
      "../../../../core/tests/fixtures/whole_value/vectors.json",
      import.meta.url,
    );

    const data = JSON.parse(readFileSync(fileURLToPath(fixtureUrl), "utf8")) as {
      readonly vectors: readonly {
        readonly name: string;
        readonly static_input: string | null;
        readonly bindings: readonly { readonly kind: string; readonly field: string }[];
        readonly whole_value: boolean;
      }[];
    };

    for (const vector of data.vectors) {
      const bindings = vector.bindings.map((item, index) => ({
        [item.kind]: { field: item.field, source_step_seq: index + 1 },
      }));

      assert.equal(
        isWholeValueInput(vector.static_input, bindings),
        vector.whole_value,
        vector.name,
      );
    }
  });
});
