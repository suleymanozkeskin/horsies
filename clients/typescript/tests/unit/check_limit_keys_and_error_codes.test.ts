// Two mistakes of a definition that its schemas show: the key field of a run limit that the input does not have
// (`RUN_LIMIT_KEY_OF_ANOTHER_INPUT`), an error whose data has the member `kind` (`ERROR_DATA_MEMBER_RESERVED`), and two different errors of one definition with one code (`ERROR_CODE_REPEATED`).
// The problems of the client need no addon. The cases on `check` need the addon of this tree
// (PERENNIAL_NATIVE_ADDON_PATH). No database is opened.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { serializeDefinitions } from "../../perennial/src/engine/serialize.ts";
import {
  AllOf,
  check,
  defineDatabaseStepTask,
  defineDurableFunction,
  defineError,
  defineGraph,
  Definitions,
  defineTask,
  Duration,
  h,
  implement,
  ok,
  type KeyedRunLimit,
  RunDeadline,
  RunLimit,
  type Schema,
} from "../../perennial/src/index.ts";

const LIMIT = RunLimit("key_field_limit", { initialMaxOpen: 1, whenFull: "REFUSE" });
const BASE = { output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(5) } as const;

/** The code, the subject and the detail of each problem that the client itself finds. */
function hostProblems(definitions: Definitions): readonly { readonly code: string; readonly subject: unknown; readonly detail: string }[] {
  // SAFETY: the bundle is the JSON object that the serializer writes.
  const bundle = JSON.parse(serializeDefinitions(definitions).bundleJson) as {
    readonly host_problems: readonly { readonly code: string; readonly subject: unknown; readonly detail: string }[];
  };

  return bundle.host_problems;
}

/** The problems of a task with the input `input` whose limit has a key for each value of `field`. */
function problemsOfKey<I>(input: Schema<I>, field: string): readonly { readonly code: string; readonly subject: unknown; readonly detail: string }[] {
  // SAFETY: the type refuses this key field; the test gives it to the check at run time.
  const task = defineTask({ name: "keyed_task", ...BASE, input, runLimit: LIMIT.perKey({ field }) as unknown as KeyedRunLimit<unknown> });

  return hostProblems(Definitions({ tasks: [implement(task, async () => ok(1))] }));
}

const Card = h.object({ card: h.string(), tenant: h.string() });
const Cash = h.object({ cents: h.int(), tenant: h.string() });
const Free = h.object({ reason: h.string() });

describe("the key field of a run limit", () => {
  it("is a member of the input", () => {
    assert.deepEqual(problemsOfKey(h.object({ tenant: h.string(), amount: h.int() }), "tenant"), []);
    assert.deepEqual(problemsOfKey(h.optional(Card), "tenant"), []);
    assert.deepEqual(problemsOfKey(h.union([Card, Cash]), "tenant"), []);
  });

  it("that an object does not have is RUN_LIMIT_KEY_OF_ANOTHER_INPUT, with the members that it has", () => {
    const [problem, ...rest] = problemsOfKey(h.object({ customer: h.string(), amount: h.int() }), "tenant");
    assert.deepEqual(rest, []);
    assert.deepEqual([problem?.code, problem?.subject], ["RUN_LIMIT_KEY_OF_ANOTHER_INPUT", { kind: "TASK", name: "keyed_task" }]);
    assert.match(problem?.detail ?? "", /field `tenant`.*customer, amount/u);
  });

  it("that one form of the input does not have is the same problem", () => {
    assert.deepEqual(problemsOfKey(h.union([Card, Free]), "tenant").map((problem) => problem.code), ["RUN_LIMIT_KEY_OF_ANOTHER_INPUT"]);
  });

  it("of an input with no members is the same problem", () => {
    assert.deepEqual(problemsOfKey(h.string(), "value").map((problem) => problem.code), ["RUN_LIMIT_KEY_OF_ANOTHER_INPUT"]);
  });

  it("of an input whose members the schema does not name is not judged", () => {
    assert.deepEqual(problemsOfKey(h.map(h.string()), "tenant"), []);
    assert.deepEqual(problemsOfKey(h.json(), "tenant"), []);
  });

  it("is judged for a workflow too", () => {
    const input = h.object({ customer: h.string() });
    // SAFETY: the type refuses this key field; the test gives it to the check at run time.
    const runLimit = LIMIT.perKey({ field: "tenant" }) as unknown as KeyedRunLimit<unknown>;
    const flow = defineDurableFunction({ name: "keyed_flow", version: 1, input, output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)), runLimit });
    const graph = defineGraph({ name: "keyed_graph", version: 1, input, output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)), runLimit });
    const step = defineTask({ name: "keyed_step", ...BASE, input: h.int() });

    const problems = hostProblems(
      Definitions({
        tasks: [implement(step, async () => ok(1))],
        workflows: [
          implement(flow, async () => ok(1)),
          implement(graph, {
            checkInputs: [{ customer: "c" }],
            build(g) {
              const only = g.task("only", step, 1);

              return g.end({ output: only, completesWhen: AllOf([only]) });
            },
          }),
        ],
      }),
    );

    assert.deepEqual(problems.map((problem) => [problem.code, problem.subject]), [
      ["RUN_LIMIT_KEY_OF_ANOTHER_INPUT", { kind: "WORKFLOW_VERSION", name: "keyed_flow", version: 1 }],
      ["RUN_LIMIT_KEY_OF_ANOTHER_INPUT", { kind: "WORKFLOW_VERSION", name: "keyed_graph", version: 1 }],
    ]);
  });
});

describe("an error whose data has the member `kind`", () => {
  const Labelled = defineError("LABELLED", h.object({ kind: h.string(), reason: h.string() }));
  const LabelledForm = defineError("LABELLED_FORM", h.union([Free, h.object({ kind: h.string() })]));
  const Plain = defineError("PLAIN", h.object({ reason: h.string(), inner: h.object({ kind: h.string() }) }));

  it("is ERROR_DATA_MEMBER_RESERVED once: the member would replace the code of the error", () => {
    const task = defineTask({ name: "labels", ...BASE, input: h.none(), errors: [Labelled, Plain] });
    const later = defineTask({ name: "labels_later", ...BASE, input: h.none(), errors: [Labelled] });
    const step = defineDatabaseStepTask({ name: "labels_in_a_step", input: h.none(), output: h.int(), timeout: Duration.seconds(5), errors: [LabelledForm] });

    const problems = hostProblems(
      Definitions({ tasks: [implement(task, async () => ok(1)), implement(later, async () => ok(1)), implement(step, async () => ok(1))] }),
    );

    assert.deepEqual(problems.map((problem) => [problem.code, problem.subject]), [
      ["ERROR_DATA_MEMBER_RESERVED", { kind: "TASK", name: "labels" }],
      ["ERROR_DATA_MEMBER_RESERVED", { kind: "TASK", name: "labels_in_a_step" }],
    ]);
    assert.match(problems[0]?.detail ?? "", /error LABELLED .*member `kind`/u);
  });

  it("is judged for a durable function too", () => {
    const flow = defineDurableFunction({ name: "labels_flow", version: 2, input: h.none(), output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.NO_DEADLINE, errors: [Labelled] });
    assert.deepEqual(hostProblems(Definitions({ workflows: [implement(flow, async () => ok(1))] })).map((problem) => [problem.code, problem.subject]), [
      ["ERROR_DATA_MEMBER_RESERVED", { kind: "WORKFLOW_VERSION", name: "labels_flow", version: 2 }],
    ]);
  });
});

describe("two errors of one definition with one code", () => {
  const Declined = defineError("PAYMENT_DECLINED", h.object({ reason: h.string() }));
  const DeclinedAgain = defineError("PAYMENT_DECLINED", h.object({ attempts: h.int() }));

  /** The codes and the subjects of the problems of `check`. */
  function problemsOf(definitions: Definitions): readonly string[] {
    const result = check(definitions);

    return result.kind === "ERR" ? result.error.problems.map((problem) => problem.code) : [];
  }

  it("are ERROR_CODE_REPEATED: a reader cannot tell which one a run has", () => {
    const task = defineTask({ name: "pays", ...BASE, input: h.none(), errors: [Declined, DeclinedAgain] });
    const step = defineDatabaseStepTask({ name: "pays_in_a_step", input: h.none(), output: h.int(), timeout: Duration.seconds(5), errors: [Declined, DeclinedAgain] });
    const flow = defineDurableFunction({ name: "pays_flow", version: 1, input: h.none(), output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.NO_DEADLINE, errors: [Declined, DeclinedAgain] });
    assert.deepEqual(problemsOf(Definitions({ tasks: [implement(task, async () => ok(1))] })), ["ERROR_CODE_REPEATED"]);
    assert.deepEqual(problemsOf(Definitions({ tasks: [implement(step, async () => ok(1))] })), ["ERROR_CODE_REPEATED"]);
    assert.deepEqual(problemsOf(Definitions({ workflows: [implement(flow, async () => ok(1))] })), ["ERROR_CODE_REPEATED"]);
  });

  it("are no problem when it is one error, listed twice or used by two definitions", () => {
    const first = defineTask({ name: "pays", ...BASE, input: h.none(), errors: [Declined, Declined] });
    const second = defineTask({ name: "pays_later", ...BASE, input: h.none(), errors: [Declined] });
    assert.deepEqual(problemsOf(Definitions({ tasks: [implement(first, async () => ok(1)), implement(second, async () => ok(1))] })), []);
  });
});
