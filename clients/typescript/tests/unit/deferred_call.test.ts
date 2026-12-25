import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { makeDeferredCall, makeHeldDeferredCall } from "../../horsies/src/engine/ids.ts";
import { HorsiesDefect } from "../../horsies/src/engine/results.ts";

const SEND_CALL = {
  text: "held:text",
  verb: { kind: "task_send_keyed" },
  definition: { kind: "task", taskName: "pay" },
} as const;

describe("deferred call", () => {
  test("a call lists its verb and the definition of its runs", () => {
    const made = makeDeferredCall("held:text", "SEND", { kind: "TASK", taskName: "pay" });

    assert.equal(made.kind, "SEND");
    assert.equal(Object.keys(made).includes("kind"), true);
    assert.deepEqual(made._runsOf, { kind: "TASK", taskName: "pay" });
  });

  test("the call that the core held is the call that was made", () => {
    const made = makeHeldDeferredCall(SEND_CALL, { verb: "SEND_KEYED", runsOf: { kind: "TASK", taskName: "pay" } }, "tx.afterCommit.sendKeyed");

    assert.equal(made.kind, "SEND_KEYED");
    assert.equal(made.toText(), "held:text");
  });

  test("a call that the core held with another verb is a defect that names both", () => {
    assert.throws(
      () => makeHeldDeferredCall(SEND_CALL, { verb: "SEND", runsOf: { kind: "TASK", taskName: "pay" } }, "tx.now.send"),
      (error: unknown) => error instanceof HorsiesDefect && /SEND.*SEND_KEYED/.test(error.message),
    );
  });

  test("a call that the core held with another definition is a defect", () => {
    assert.throws(
      () => makeHeldDeferredCall(SEND_CALL, { verb: "SEND_KEYED", runsOf: { kind: "TASK", taskName: "ship" } }, "tx.afterCommit.sendKeyed"),
      (error: unknown) => error instanceof HorsiesDefect && /pay/.test(error.message),
    );
  });
});
