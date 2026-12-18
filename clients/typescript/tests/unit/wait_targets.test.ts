// The wait targets of a durable function (`horsies/src/v9/wait_targets.ts`): one test per rule of the list.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import type { ContextTargetCall } from "../../horsies/src/check/body_scan.ts";
import {
  durableStepTargets,
  identifierForm,
  type SeenCallSites,
  type TargetCandidates,
  type WaitTargetDto,
} from "../../horsies/src/v9/wait_targets.ts";

const candidate = (name: string) => ({ name, identifierForm: identifierForm(name) });

const CANDIDATES: TargetCandidates = {
  tasks: [candidate("send_email"), candidate("charge_card")],
  workflows: [candidate("order_flow"), candidate("refund_flow"), candidate("shipping")],
};

const SELF = "order_flow";

function call(method: string, target: string | undefined): ContextTargetCall {
  return { method, target, position: { kind: "NOT_KNOWN" } };
}

function scanned(calls: readonly ContextTargetCall[], contextUse: "METHOD_CALLS_ONLY" | "PASSED_ON" = "METHOD_CALLS_ONLY"): SeenCallSites {
  return { kind: "SCANNED", calls, contextUse };
}

function targetsOf(sites: SeenCallSites, declared: readonly WaitTargetDto[] = []): readonly string[] {
  return durableStepTargets({ declared, sites, candidates: CANDIDATES, self: SELF }).map((target) => `${target.kind}:${target.name}`);
}

describe("the step targets of a durable function", () => {
  it("a body with no call site lists only what its waitsOn declares", () => {
    assert.deepEqual(targetsOf(scanned([])), []);
    assert.deepEqual(targetsOf(scanned([]), [{ kind: "TASK", name: "send_email" }]), ["TASK:send_email"]);
  });

  it("a call site whose target is named like a definition lists that definition only", () => {
    assert.deepEqual(targetsOf(scanned([call("runStep", "sendEmail")])), ["TASK:send_email"]);
    assert.deepEqual(targetsOf(scanned([call("runChild", "deps.refundFlow")])), ["WORKFLOW:refund_flow"]);
  });

  it("a task call site whose target is not named like a definition lists every task and no workflow", () => {
    assert.deepEqual(targetsOf(scanned([call("startStep", "taskFromElsewhere")])), ["TASK:send_email", "TASK:charge_card"]);
    assert.deepEqual(targetsOf(scanned([call("runDatabaseStep", undefined)])), ["TASK:send_email", "TASK:charge_card"]);
  });

  it("a child call site whose target is not named like a definition lists every workflow except the function itself", () => {
    assert.deepEqual(targetsOf(scanned([call("runChild", "child")])), ["WORKFLOW:refund_flow", "WORKFLOW:shipping"]);
  });

  it("a child call site that names the function itself lists it", () => {
    assert.deepEqual(targetsOf(scanned([call("startChild", "orderFlow")])), ["WORKFLOW:order_flow"]);
  });

  it("a body that passes its context on lists every definition except the function itself, and what its calls name", () => {
    assert.deepEqual(targetsOf(scanned([call("runChild", "orderFlow")], "PASSED_ON")), [
      "WORKFLOW:order_flow",
      "TASK:send_email",
      "TASK:charge_card",
      "WORKFLOW:refund_flow",
      "WORKFLOW:shipping",
    ]);
  });

  it("a body that the scan did not read lists every definition except the function itself", () => {
    assert.deepEqual(targetsOf({ kind: "NOT_SCANNED" }), [
      "TASK:send_email",
      "TASK:charge_card",
      "WORKFLOW:refund_flow",
      "WORKFLOW:shipping",
    ]);
  });

  it("a target is listed once", () => {
    assert.deepEqual(targetsOf(scanned([call("runStep", "sendEmail"), call("startStep", "sendEmail")]), [{ kind: "TASK", name: "send_email" }]), [
      "TASK:send_email",
    ]);
  });
});
