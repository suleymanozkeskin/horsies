// The four texts that the core gives for the root of a codec context, and a text of another kind. Needs the addon
// (PERENNIAL_NATIVE_ADDON_PATH); no database is opened.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { codecRootOfText } from "../../perennial/src/engine/codec_root.ts";
import { makeTaskRunIdFromUuid, makeWorkflowRunIdFromUuid, taskRunIdToUuid, workflowRunIdToUuid } from "../../perennial/src/engine/ids.ts";
import { PerennialDefect } from "../../perennial/src/engine/results.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";

requireDevAddon();

const UUID = "0191d3a0-7b1c-7c3e-8b1a-2f4c5d6e7f80";

describe("the root of a codec context", () => {
  test("is the run that the text of a task run id names", () => {
    const text = makeTaskRunIdFromUuid(UUID).toText();
    const root = codecRootOfText(text);

    assert.ok(root.kind === "TASK_RUN_ID", root.kind);
    assert.equal(root.toText(), text);
    assert.equal(taskRunIdToUuid(root), UUID);
  });

  test("is the run that the text of a workflow run id names", () => {
    const text = makeWorkflowRunIdFromUuid(UUID).toText();
    const root = codecRootOfText(text);

    assert.ok(root.kind === "WORKFLOW_RUN_ID", root.kind);
    assert.equal(root.toText(), text);
    assert.equal(workflowRunIdToUuid(root), UUID);
  });

  test("is a schedule or a held call with its uuid as the id", () => {
    const roots = ["sc_", "hc_"].map((prefix) => codecRootOfText(`${prefix}${UUID}`));

    assert.deepEqual(
      roots.map((root) => [root.kind, "id" in root ? root.id : "", root.toText()]),
      [
        ["CODEC_SCHEDULE_ROOT", UUID, `sc_${UUID}`],
        ["CODEC_HELD_CALL_ROOT", UUID, `hc_${UUID}`],
      ],
    );
  });

  for (const text of [`xx_${UUID}`, UUID, "", "wf_abc"]) {
    test(`is a defect for a text of no known kind: ${JSON.stringify(text)}`, () => {
      assert.throws(() => codecRootOfText(text), (cause: unknown) => cause instanceof PerennialDefect && cause.message.includes(JSON.stringify(text)));
    });
  }
});
