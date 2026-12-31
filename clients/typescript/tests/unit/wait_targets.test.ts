// The wait targets of a durable function (`perennial/src/engine/wait_targets.ts`) and the `WAIT_TARGETS_NOT_DECLARED` rule:
// named sites plus `otherTargets` only, never expanding unnameable calls to every definition in the build.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import {
  check,
  defineDurableFunction,
  defineTask,
  Definitions,
  Duration,
  h,
  ignore,
  implement,
  ok,
  Queue,
  Retention,
  Retry,
  RunDeadline,
} from "../../perennial/src/index.ts";
import type { NodeMethod, TargetMethod } from "../../perennial/src/check/body_rules.ts";
import type { CallTarget, CallAmong, ContextTargetCall } from "../../perennial/src/check/body_scan.ts";
import { parseWithAcorn } from "../../perennial/src/check/acorn_parser.ts";
import { makeTaskRunIdFromUuid } from "../../perennial/src/engine/ids.ts";
import { serializeDefinitions } from "../../perennial/src/engine/serialize.ts";
import {
  durableStepTargets,
  identifierForm,
  hiddenCalls,
  undeclaredObservedRuns,
  unresolvedCalls,
  type SeenCallSites,
  type TargetCandidate,
  type TargetCandidates,
  type WaitTargetDto,
} from "../../perennial/src/engine/wait_targets.ts";

const candidate = (name: string): TargetCandidate => ({ name, identifierForm: identifierForm(name), declaration: { kind: "NOT_KNOWN" } });

const CANDIDATES: TargetCandidates = {
  tasks: [candidate("send_email"), candidate("charge_card")],
  workflows: [candidate("order_flow"), candidate("refund_flow"), candidate("shipping")],
};

const SELF = "order_flow";

function callOf(method: TargetMethod | NodeMethod, target: CallTarget, among: CallAmong = { kind: "NOT_WRITTEN" }): ContextTargetCall {
  return { method, target, among, position: { kind: "NOT_KNOWN" } };
}

/** The texts of the targets that the scan cannot name, and of the calls that it cannot see. */
function reasonsOf(sites: SeenCallSites): readonly string[] {
  const hidden = hiddenCalls(sites);

  return [...(hidden.kind === "NONE" ? [] : [hidden.reason]), ...unresolvedCalls(sites, CANDIDATES).map((entry) => entry.reason)];
}

function call(method: TargetMethod | NodeMethod, path: string): ContextTargetCall {
  return callOf(method, { kind: "PATH", path });
}

function scanned(calls: readonly ContextTargetCall[], contextUse: "METHOD_CALLS_ONLY" | "PASSED_ON" = "METHOD_CALLS_ONLY"): SeenCallSites {
  return { kind: "SCANNED", calls, contextUse };
}

function targetsOf(sites: SeenCallSites, declared: readonly WaitTargetDto[] = []): readonly string[] {
  return durableStepTargets({ declared, sites, candidates: CANDIDATES, self: SELF }).map((target) => `${target.kind}:${target.name}`);
}

describe("the step targets of a durable function", () => {
  it("a body with no call site lists only what its otherTargets declares", () => {
    assert.deepEqual(targetsOf(scanned([])), []);
    assert.deepEqual(targetsOf(scanned([]), [{ kind: "TASK", name: "send_email" }]), ["TASK:send_email"]);
  });

  it("a call site whose target is named like a definition lists that definition only", () => {
    assert.deepEqual(targetsOf(scanned([call("runStep", "sendEmail")])), ["TASK:send_email"]);
    assert.deepEqual(targetsOf(scanned([call("runChild", "deps.refundFlow")])), ["WORKFLOW:refund_flow"]);
    assert.deepEqual(reasonsOf(scanned([call("runStep", "sendEmail")])), []);
  });

  it("an unnameable task or child call does not expand to every definition", () => {
    const stepSites = scanned([call("startStep", "taskFromElsewhere")]);
    assert.deepEqual(targetsOf(stepSites), []);
    assert.deepEqual(targetsOf(stepSites, [{ kind: "TASK", name: "send_email" }]), ["TASK:send_email"]);
    assert.equal(reasonsOf(stepSites).length, 1);

    const listSites = scanned([call("startSteps", "taskFromElsewhere")]);
    assert.equal(reasonsOf(listSites).length, 1);
    assert.deepEqual(targetsOf(scanned([call("startSteps", "sendEmail")]), [{ kind: "TASK", name: "send_email" }]), ["TASK:send_email"]);

    const childSites = scanned([call("runChild", "child")]);
    assert.deepEqual(targetsOf(childSites), []);
    assert.equal(reasonsOf(childSites).length, 1);
  });

  it("a name that the body sets lists nothing, also when it is the name of a definition", () => {
    const sites = scanned([callOf("runStep", { kind: "SET_IN_BODY", path: "sendEmail" })]);
    assert.deepEqual(targetsOf(sites), []);
    assert.match(reasonsOf(sites)[0] ?? "", /`sendEmail`, a name that the body sets itself/u);
  });

  it("the reason of an unnamed target says what the call gives: an unlisted name or an expression", () => {
    assert.match(
      reasonsOf(scanned([call("runStep", "mailer")]))[0] ?? "",
      /^the body calls runStep at .* with `mailer`, and no listed task is declared under that name;/u,
    );
    assert.match(
      reasonsOf(scanned([callOf("runChild", { kind: "EXPRESSION" })]))[0] ?? "",
      /^the body calls runChild at .* with an expression that names no workflow;/u,
    );
  });

  it("a child call site that names the function itself lists it", () => {
    assert.deepEqual(targetsOf(scanned([call("startChild", "orderFlow")])), ["WORKFLOW:order_flow"]);
  });

  it("a body that passes its context on or was not scanned lists only declared and named targets", () => {
    const passedOn = scanned([call("runChild", "orderFlow")], "PASSED_ON");
    assert.deepEqual(targetsOf(passedOn), ["WORKFLOW:order_flow"]);
    assert.deepEqual(targetsOf(passedOn, [{ kind: "TASK", name: "charge_card" }]), ["TASK:charge_card", "WORKFLOW:order_flow"]);
    assert.equal(reasonsOf(passedOn).length, 1);

    assert.deepEqual(targetsOf({ kind: "NOT_SCANNED" }), []);
    assert.deepEqual(targetsOf({ kind: "NOT_SCANNED" }, [{ kind: "TASK", name: "send_email" }]), ["TASK:send_email"]);
    assert.equal(reasonsOf({ kind: "NOT_SCANNED" }).length, 1);
  });

  it("a node call names its target as a step or child call does", () => {
    const sites = scanned([call("task", "sendEmail"), call("child", "deps.refundFlow"), call("task", "refundFlow")]);

    assert.deepEqual(targetsOf(sites), ["TASK:send_email", "WORKFLOW:refund_flow"]);

    const [reason, ...others] = unresolvedCalls(sites, CANDIDATES, "builder").map((entry) => entry.reason);

    assert.deepEqual(others, []);
    assert.match(reason ?? "", /^the builder calls task at .* with `refundFlow`, and no listed task is declared under that name;/u);
  });

  it("a context passed on hides calls, and it hides no call that the scan sees", () => {
    const picked = callOf("startStep", { kind: "SET_IN_BODY", path: "picked" });
    const texts = reasonsOf(scanned([call("runStep", "sendEmail"), picked, call("runChild", "other")], "PASSED_ON"));

    assert.equal(texts.length, 3);
    assert.match(texts[0] ?? "", /^the body gives its context to code that the check does not read; otherTargets must list/u);
    assert.match(texts[1] ?? "", /^the body calls startStep at .* list each task that this call can start in its `among`/u);
    assert.match(texts[2] ?? "", /^the body calls runChild at .* call it by the name of its declaration, or list it in otherTargets$/u);
  });

  it("the definitions that a call lists in among are its targets, whatever its first argument is", () => {
    const among: CallAmong = {
      kind: "LISTED",
      targets: [
        { kind: "PATH", path: "sendEmail" },
        { kind: "PATH", path: "deps.chargeCard" },
      ],
    };

    const sites = scanned([callOf("runStep", { kind: "SET_IN_BODY", path: "picked" }, among)]);

    assert.deepEqual(targetsOf(sites), ["TASK:send_email", "TASK:charge_card"]);
    assert.deepEqual(reasonsOf(sites), []);
  });

  it("an among that is no written list, and one with a name that no definition has, leave the call unnamed", () => {
    const picked: CallTarget = { kind: "SET_IN_BODY", path: "picked" };

    assert.match(
      reasonsOf(scanned([callOf("runStep", picked, { kind: "NOT_READABLE" })]))[0] ?? "",
      /with an `among` that is no written list of names; list each task/u,
    );
    assert.match(
      reasonsOf(scanned([callOf("runStep", picked, { kind: "LISTED", targets: [{ kind: "PATH", path: "mailer" }] })]))[0] ?? "",
      /with `mailer`, and no listed task is declared under that name;/u,
    );
  });

  it("a target is listed once", () => {
    assert.deepEqual(targetsOf(scanned([call("runStep", "sendEmail"), call("startStep", "sendEmail")]), [{ kind: "TASK", name: "send_email" }]), [
      "TASK:send_email",
    ]);
  });
});

describe("WAIT_TARGETS_NOT_DECLARED in check", () => {
  const queue = Queue("wt_q", { priority: 1 });

  const targetTask = defineTask({
    name: "wt_target_task",
    input: h.int(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    cancelGrace: Duration.seconds(5),
    queue,
    timeout: Duration.seconds(30),
    retry: Retry.none(),
    retention: Retention.days(1),
  });

  const unrelatedTask = defineTask({
    name: "wt_unrelated_task",
    input: h.int(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    cancelGrace: Duration.seconds(5),
    queue,
    timeout: Duration.seconds(30),
    retry: Retry.none(),
    retention: Retention.days(1),
  });

  const pickTask = () => targetTask;

  const undeclaredFlow = defineDurableFunction({
    name: "wt_undeclared",
    version: 1,
    input: h.int(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    queue,
    deadline: RunDeadline.after(Duration.minutes(5)),
    retention: Retention.days(1),
  });

  const declaredFlow = defineDurableFunction({
    name: "wt_declared",
    version: 1,
    input: h.int(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    queue,
    deadline: RunDeadline.after(Duration.minutes(5)),
    retention: Retention.days(1),
    otherTargets: [targetTask],
  });

  it("refuses an unnameable call without otherTargets with WAIT_TARGETS_NOT_DECLARED", () => {
    const defs = Definitions({
      tasks: [implement(targetTask, async (_attempt, x) => ok(x))],
      workflows: [
        implement(undeclaredFlow, async (ctx, x) => {
          const picked = pickTask();
          const res = await ctx.runStep(picked, x);

          return res.kind === "COMPLETED" ? ok(res.value) : ok(-1);
        }),
      ],
    });

    const checked = check(defs);
    assert.equal(checked.kind, "ERR");
    assert.ok(checked.error.problems.some((p) => p.code === "WAIT_TARGETS_NOT_DECLARED"));
  });

  it("refuses a call with a variable that the body sets, also when the variable has the name of a listed task", () => {
    const defs = Definitions({
      tasks: [
        implement(targetTask, async (_attempt, x) => ok(x)),
        implement(unrelatedTask, async (_attempt, x) => ok(x)),
      ],
      workflows: [
        implement(undeclaredFlow, async (ctx, x) => {
          const wtUnrelatedTask = x > 1 ? targetTask : unrelatedTask;
          const res = await ctx.runStep(wtUnrelatedTask, x);

          return res.kind === "COMPLETED" ? ok(res.value) : ok(-1);
        }),
      ],
    });

    const checked = check(defs);
    assert.equal(checked.kind, "ERR");
    assert.ok(checked.error.problems.some((p) => p.code === "WAIT_TARGETS_NOT_DECLARED"));
  });

  it("refuses a body that observes a run and lists no definition, and accepts it with otherTargets", () => {
    const observing = (flow: typeof undeclaredFlow) =>
      check(
        Definitions({
          tasks: [implement(targetTask, async (_attempt, x) => ok(x))],
          workflows: [
            implement(flow, async (ctx, x) => {
              ignore(await ctx.state(targetTask.ref(makeTaskRunIdFromUuid("018f0000-0000-7000-8000-000000000001"))));

              return ok(x);
            }),
          ],
        }),
      );

    const checked = observing(undeclaredFlow);
    assert.equal(checked.kind, "ERR");
    assert.deepEqual(checked.error.problems.map((problem) => problem.code), ["WAIT_TARGETS_NOT_DECLARED"]);
    assert.match(checked.error.problems[0]?.detail ?? "", /ctx\.state/u);
    assert.equal(observing(declaredFlow).kind, "OK");
  });

  it("refuses a run whose definition the call writes and otherTargets does not list", () => {
    const observing = (path: string, definition: CallTarget, declared: readonly WaitTargetDto[]) =>
      undeclaredObservedRuns({
        calls: [{ path, definition }],
        declared,
        candidates: CANDIDATES,
        definitionInFile: (name) => (name === "notInDefinitions" ? { kind: "TASK", name: "not_in_definitions" } : undefined),
      });

    const sendEmail: CallTarget = { kind: "PATH", path: "sendEmail" };
    const otherTask: WaitTargetDto = { kind: "TASK", name: "charge_card" };

    assert.deepEqual(observing("ctx.state", sendEmail, [otherTask]), [
      'the body observes another run (ctx.state), and otherTargets does not list "send_email"; list its definition in otherTargets',
    ]);
    assert.deepEqual(observing("ctx.state", sendEmail, [otherTask, { kind: "TASK", name: "send_email" }]), []);
    assert.match(observing("ChangeOf.end", { kind: "PATH", path: "flows.refundFlow" }, [otherTask])[0] ?? "", /"refund_flow"/u);
    assert.match(observing("ctx.state", { kind: "PATH", path: "notInDefinitions" }, [otherTask])[0] ?? "", /"not_in_definitions"/u);
  });

  it("refuses a run whose definition the call does not write only when otherTargets is empty", () => {
    for (const definition of [{ kind: "EXPRESSION" }, { kind: "SET_IN_BODY", path: "own" }, { kind: "PATH", path: "elsewhere" }] as const) {
      const calls = [{ path: "ChangeOf.end", definition }];
      const rest = { calls, candidates: CANDIDATES, definitionInFile: () => undefined };

      assert.equal(undeclaredObservedRuns({ ...rest, declared: [] }).length, 1);
      assert.deepEqual(undeclaredObservedRuns({ ...rest, declared: [{ kind: "TASK", name: "charge_card" }] }), []);
    }
  });

  it("check refuses a body that observes a run of a definition outside an otherTargets that is not empty", () => {
    const checked = check(
      Definitions({
        tasks: [implement(targetTask, async (_attempt, x) => ok(x)), implement(unrelatedTask, async (_attempt, x) => ok(x))],
        workflows: [
          implement(declaredFlow, async (ctx, x) => {
            ignore(await ctx.state(unrelatedTask.ref(makeTaskRunIdFromUuid("018f0000-0000-7000-8000-000000000001"))));

            return ok(x);
          }),
        ],
      }),
    );

    assert.equal(checked.kind, "ERR");
    assert.deepEqual(checked.error.problems.map((problem) => problem.code), ["WAIT_TARGETS_NOT_DECLARED"]);
    assert.match(checked.error.problems[0]?.detail ?? "", /otherTargets does not list/u);
  });

  it("accepts a call that lists its candidates in among and keeps its edges stable when an unrelated task is added", () => {
    const body = async (ctx: Parameters<Parameters<typeof implement<typeof declaredFlow>>[1]>[0], x: number) => {
      const picked = pickTask();
      const res = await ctx.runStep(picked, x, { among: [targetTask] });

      return res.kind === "COMPLETED" ? ok(res.value) : ok(-1);
    };

    const base = Definitions({
      tasks: [implement(targetTask, async (_attempt, x) => ok(x))],
      workflows: [implement(declaredFlow, body)],
    });

    const withUnrelated = Definitions({
      tasks: [
        implement(targetTask, async (_attempt, x) => ok(x)),
        implement(unrelatedTask, async (_attempt, x) => ok(x)),
      ],
      workflows: [implement(declaredFlow, body)],
    });

    for (const definitions of [base, withUnrelated]) {
      const checked = check(definitions);

      assert.equal(checked.kind, "OK");
      assert.deepEqual(checked.value.findings, []);
    }

    const withoutList = check(
      Definitions({
        tasks: [implement(targetTask, async (_attempt, x) => ok(x))],
        workflows: [
          implement(declaredFlow, async (ctx, x) => {
            const picked = pickTask();
            const res = await ctx.runStep(picked, x);

            return res.kind === "COMPLETED" ? ok(res.value) : ok(-1);
          }),
        ],
      }),
    );

    assert.ok(withoutList.kind === "ERR", "an otherTargets does not replace the list of the call");
    assert.deepEqual(withoutList.error.problems.map((problem) => problem.code), ["WAIT_TARGETS_NOT_DECLARED"]);
    assert.match(withoutList.error.problems[0]?.detail ?? "", /^the body calls runStep at line \d+, column \d+ of the body with `picked`/u);

    const edgesOf = (definitions: Definitions): readonly unknown[] | undefined => {
      // SAFETY: the bundle is the JSON object that the serializer writes.
      const bundle = JSON.parse(serializeDefinitions(definitions, { parseProgram: parseWithAcorn }).bundleJson) as {
        readonly definitions: {
          readonly workflow_versions: readonly { readonly step_definitions: readonly unknown[] }[];
        };
      };

      return bundle.definitions.workflow_versions[0]?.step_definitions;
    };

    const baseEdges = edgesOf(base);
    const extraEdges = edgesOf(withUnrelated);
    assert.deepEqual(baseEdges, [{ kind: "TASK", name: "wt_target_task" }]);
    assert.deepEqual(extraEdges, [{ kind: "TASK", name: "wt_target_task" }]);
  });
});
