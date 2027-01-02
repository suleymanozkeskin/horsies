// A text of the core that stands for one of a closed set: each member has its answer, and a text that the client does not
// know is a defect, not the answer of another member. No database.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { workerStopCauseOf } from "../../perennial/src/engine/app.ts";
import { configProblemOf } from "../../perennial/src/engine/native_problems.ts";
import { webVerdictsOf } from "../../perennial/src/engine/web_access.ts";

const DEFECT = { name: "PerennialDefect" };

describe("the cause that stopped a worker", () => {
  it("is the one that the core names", () => {
    assert.equal(workerStopCauseOf("STOP_SIGNAL"), "STOP_SIGNAL");
    assert.equal(workerStopCauseOf("DRAIN_REQUEST"), "DRAIN_REQUEST");
  });

  it("is a defect when the client does not know it, or when the core names none", () => {
    assert.throws(() => workerStopCauseOf("MOON"), DEFECT);
    assert.throws(() => workerStopCauseOf(null), DEFECT);
    assert.throws(() => workerStopCauseOf(undefined), DEFECT);
  });
});

describe("the verdicts for a request of the web interface", () => {
  for (const [need, level, allowCommands, view, act] of [
    ["PUBLIC", "NO_ACCESS", true, "NOT_ASKED", "NOT_ASKED"],
    ["VIEW", "NO_ACCESS", true, "REFUSED", "NOT_ASKED"],
    ["VIEW", "VIEW", true, "ALLOWED", "NOT_ASKED"],
    ["VIEW_REPORT_ACT", "NO_ACCESS", true, "REFUSED", "NOT_ASKED"],
    ["VIEW_REPORT_ACT", "VIEW", true, "ALLOWED", "REFUSED"],
    ["VIEW_REPORT_ACT", "VIEW_AND_COMMAND", true, "ALLOWED", "ALLOWED"],
    ["VIEW_AND_ACT", "NO_ACCESS", true, "REFUSED", "NOT_ASKED"],
    ["VIEW_AND_ACT", "VIEW", true, "ALLOWED", "REFUSED"],
    ["VIEW_AND_ACT", "VIEW_AND_COMMAND", true, "ALLOWED", "ALLOWED"],
    ["VIEW_AND_ACT", "VIEW_AND_COMMAND", false, "ALLOWED", "REFUSED"],
  ] as const) {
    it(`are ${view} to view and ${act} to act for ${need} at ${level} with allowCommands ${String(allowCommands)}`, () => {
      assert.deepEqual(webVerdictsOf(need, level, allowCommands), { view, act });
    });
  }

  it("are none for a need that the client does not know", () => {
    assert.throws(() => webVerdictsOf("MOON", "VIEW_AND_COMMAND", true), DEFECT);
  });
});

describe("the place of a check problem", () => {
  const PROBLEM = { code: "NAME_INVALID", severity: "PROBLEM", subject: "task t", detail: "d" };

  for (const cause of ["SERVER_SETTING", "RUNTIME_STATE", "REMOVED_FROM_THIS_BUILD", "BUILD_SETTING", "NOT_CAPTURED"]) {
    it(`has no source, with the cause ${cause}`, () => {
      assert.deepEqual(configProblemOf({ ...PROBLEM, locationKind: "NO_SOURCE", locationCause: cause }, "check").location, { cause });
    });
  }

  it("is a defect when the client does not know its kind or its cause", () => {
    assert.throws(() => configProblemOf({ ...PROBLEM, locationKind: "MOON" }, "check"), DEFECT);
    assert.throws(() => configProblemOf({ ...PROBLEM, locationKind: "NO_SOURCE", locationCause: "MOON" }, "check"), DEFECT);
    assert.throws(() => configProblemOf({ ...PROBLEM, locationKind: "NO_SOURCE" }, "check"), DEFECT);
  });

  it("is a defect when it is in the source and names no line", () => {
    assert.throws(() => configProblemOf({ ...PROBLEM, locationKind: "AT_SOURCE", locationFile: "app/tasks.ts", locationColumn: 3 }, "check"), DEFECT);
  });
});
