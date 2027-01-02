// A deep comparison (`assert.deepStrictEqual`, `expect(..).toEqual`) reads the public members of an object. An id keeps its
// text or its number in one of them, so two ids of two runs are never equal.

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { isDeepStrictEqual } from "node:util";

import { ChildProcessIncidentId, TaskRunId, WorkerId, WorkflowRunId } from "../../perennial/src/index.ts";
import {
  makeChildProcessIncidentId,
  makeFeedPosition,
  makeTaskRunIdFromUuid,
  makeTaskRunIdFromWire,
  makeTaskRunRef,
  makeWorkerId,
  makeWorkerIdFromText,
  makeWorkflowRunIdFromUuid,
  makeWorkflowRunIdFromWire,
  makeWorkflowRunRef,
  taskRunIdToUuid,
  workerIdToNumber,
  workflowRunIdToUuid,
} from "../../perennial/src/engine/ids.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { assertOk } from "../support/outcomes.ts";

requireDevAddon();

const ONE_UUID = "01950000-0000-7000-8000-000000000001";
const OTHER_UUID = "01950000-0000-7000-8000-000000000002";

function parsed<T>(answer: { readonly kind: string }): T {
  // SAFETY: `assertOk` gives the value of the `Ok`, which is the id that the caller parsed.
  return assertOk(answer) as T;
}

/** Makes the id of a run or of a worker from the thing that it numbers, in one way. */
type Maker = (which: "ONE" | "OTHER") => object;

const taskText = (which: "ONE" | "OTHER"): string => makeTaskRunIdFromUuid(which === "ONE" ? ONE_UUID : OTHER_UUID).toText();
const workflowText = (which: "ONE" | "OTHER"): string => makeWorkflowRunIdFromUuid(which === "ONE" ? ONE_UUID : OTHER_UUID).toText();
const workerText = (which: "ONE" | "OTHER"): string => makeWorkerId(which === "ONE" ? 1 : 2).toText();
const incidentText = (which: "ONE" | "OTHER"): string => makeChildProcessIncidentId(which === "ONE" ? 1n : 2n).toText();

const MAKERS: Readonly<Record<string, Maker>> = {
  "a task run id of a uuid": (which) => makeTaskRunIdFromUuid(which === "ONE" ? ONE_UUID : OTHER_UUID),
  "a task run id of a text of the core": (which) => makeTaskRunIdFromWire(taskText(which)),
  "a parsed task run id": (which) => parsed<object>(TaskRunId.parse(taskText(which))),
  "a workflow run id of a uuid": (which) => makeWorkflowRunIdFromUuid(which === "ONE" ? ONE_UUID : OTHER_UUID),
  "a workflow run id of a text of the core": (which) => makeWorkflowRunIdFromWire(workflowText(which)),
  "a parsed workflow run id": (which) => parsed<object>(WorkflowRunId.parse(workflowText(which))),
  "a worker id of a number": (which) => makeWorkerId(which === "ONE" ? 1 : 2),
  "a worker id of a text of the core": (which) => makeWorkerIdFromText(workerText(which)),
  "a parsed worker id": (which) => parsed<object>(WorkerId.parse(workerText(which))),
  "an incident id of a number": (which) => makeChildProcessIncidentId(which === "ONE" ? 1n : 2n),
  "a parsed incident id": (which) => parsed<object>(ChildProcessIncidentId.parse(incidentText(which))),
  "a feed position": (which) => makeFeedPosition(`fp_${which}`),
  "a task run ref": (which) => makeTaskRunRef(makeTaskRunIdFromWire(taskText(which)), undefined, true, "a_task"),
  "a workflow run ref": (which) =>
    makeWorkflowRunRef(makeWorkflowRunIdFromWire(workflowText(which)), undefined, true, "GRAPH"),
};

describe("Two ids are deep-equal only when they name the same thing", () => {
  for (const [name, make] of Object.entries(MAKERS)) {
    it(name, () => {
      assert.equal(isDeepStrictEqual(make("ONE"), make("OTHER")), false, "the ids of two things");
      assert.equal(isDeepStrictEqual(make("ONE"), make("ONE")), true, "the ids of one thing");
    });
  }

  it("a read of the text or of the uuid changes no comparison", () => {
    const read = makeTaskRunIdFromUuid(ONE_UUID);
    const fromText = makeTaskRunIdFromWire(read.toText());

    assert.equal(taskRunIdToUuid(fromText), ONE_UUID);
    assert.deepStrictEqual(read, makeTaskRunIdFromUuid(ONE_UUID));
    assert.deepStrictEqual(fromText, makeTaskRunIdFromWire(read.toText()));
  });

  it("the id of a parsed text is the id that the core gave as that text", () => {
    assert.deepStrictEqual(parsed<object>(TaskRunId.parse(taskText("ONE"))), makeTaskRunIdFromWire(taskText("ONE")));
    assert.deepStrictEqual(parsed<object>(WorkflowRunId.parse(workflowText("ONE"))), makeWorkflowRunIdFromWire(workflowText("ONE")));
    assert.deepStrictEqual(parsed<object>(WorkerId.parse(workerText("ONE"))), makeWorkerId(1));
  });

  it("each way to make an id keeps its uuid, its number and its text", () => {
    assert.equal(workflowRunIdToUuid(makeWorkflowRunIdFromWire(workflowText("OTHER"))), OTHER_UUID);
    assert.equal(workerIdToNumber(makeWorkerIdFromText(workerText("OTHER"))), 2);
    assert.equal(makeWorkerIdFromText(workerText("OTHER")).toText(), workerText("OTHER"));
    assert.equal(parsed<WorkerId>(WorkerId.parse(workerText("OTHER"))).toText(), workerText("OTHER"));
  });
});
