// The answers that a caller transaction reads: a boolean cell of the driver in each of its forms, and an answer of the core
// that the client cannot read. The core ran that call, so its transaction can only roll back, also when the body catches
// the defect.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import type { NativeCoreClient, NativeCoreStepTx } from "../../perennial/src/engine/bridge.ts";
import { convertDriverResultToNative, createInTransaction, inDatabaseStep } from "../../perennial/src/engine/caller_tx.ts";
import { makeTaskRunIdFromUuid, makeWorkflowRunIdFromUuid } from "../../perennial/src/engine/ids.ts";
import {
  Definitions,
  Duration,
  Once,
  PerennialDefect,
  Queue,
  RunDeadline,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  type CallerConnection,
  type CallerTransaction,
} from "../../perennial/src/index.ts";

const QUEUE = Queue("tx_answers_q", { priority: 50 });
const nudge = defineSignal({ name: "tx_answers_nudge", payload: h.string(), bufferLimit: 8 });

const work = defineTask({
  name: "tx_answers_work",
  input: h.string(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: QUEUE,
});

const flow = defineDurableFunction({
  name: "tx_answers_flow",
  version: 1,
  input: h.string(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  queue: QUEUE,
  signals: [nudge],
});

const DEFINITIONS = Definitions({
  tasks: [implement(work, async () => ok(null))],
  workflows: [implement(flow, async () => ok(null))],
});

const UUID = "01890a5d-ac96-774b-bcce-b302099a8057";
const TASK_RUN = work.ref(makeTaskRunIdFromUuid(UUID));
const WORKFLOW_RUN = flow.ref(makeWorkflowRunIdFromUuid(UUID));
const key = Once.forever("k");

/** Each call of a caller transaction, with the name that the core has for it. */
const CALLS: ReadonlyArray<readonly [name: string, core: string, make: (tx: CallerTransaction<CallerConnection>) => Promise<unknown>]> = [
  ["send", "SEND", (tx) => tx.now.send(work, "a")],
  ["sendBatch", "SEND_BATCH", (tx) => tx.now.sendBatch(work, [{ input: "a" }])],
  ["start", "START", (tx) => tx.now.start(flow, "a")],
  ["startBatch", "START_BATCH", (tx) => tx.now.startBatch(flow, [{ input: "a" }])],
  ["rerun of a task run", "RERUN", (tx) => tx.now.rerun(TASK_RUN, { reason: "again" })],
  ["rerun of a workflow run", "RERUN", (tx) => tx.now.rerun(WORKFLOW_RUN, { reason: "again" })],
  ["signal", "SIGNAL", (tx) => tx.afterCommit.signal(WORKFLOW_RUN, nudge, "a")],
  ["signalOrStart", "SIGNAL_OR_START", (tx) => tx.afterCommit.signalOrStart(flow, "a", nudge, "a", { key })],
];

/** A core that answers each call with bytes that are no answer, and the metadata of each call that it got. */
function coreWithUnreadableAnswers(): { readonly runCallerWire: NativeCoreStepTx["runCallerWire"]; readonly calls: string[] } {
  const calls: string[] = [];

  return {
    calls,
    runCallerWire: (meta) => {
      calls.push(Buffer.from(meta).toString("utf8"));

      return Promise.resolve({
        kind: "value" as const,
        value: { answered: true, meta: new TextEncoder().encode("{}"), values: new Uint8Array(0) },
      });
    },
  };
}

/** A connection that answers each command with its tag, and the texts that it ran. */
function taggedConnection(): { readonly connection: CallerConnection; readonly seen: string[] } {
  const seen: string[] = [];

  const connection = {
    getTransactionStatus: () => "I",
    query: (text: string): Promise<unknown> => {
      seen.push(text);

      return Promise.resolve({ command: text, rows: [], rowCount: null });
    },
  };

  return { connection, seen };
}

function stepOver(core: Pick<NativeCoreStepTx, "runCallerWire">): NativeCoreStepTx {
  return {
    executeStatement: () => Promise.reject(new Error("the step runs no statement")),
    runCallerWire: core.runCallerWire,
  };
}

describe("an answer of the core that the client cannot read", () => {
  for (const [name, coreName, make] of CALLS) {
    const refusedByClient = JSON.stringify({ refused_by_client: coreName });

    test(`rolls the transaction back after ${name}, also when the body catches the defect`, async () => {
      const core = coreWithUnreadableAnswers();
      const { connection, seen } = taggedConnection();
      // SAFETY: `inTransaction` uses no other member of the client.
      const inTransaction = createInTransaction(core as unknown as NativeCoreClient, DEFINITIONS, {});

      const ended = await inTransaction(connection, async (tx: CallerTransaction<CallerConnection>) => {
        await assert.rejects(make(tx));
      });

      assert.equal(ended.kind, "ROLLED_BACK");
      assert.deepEqual(seen, ["BEGIN", "ROLLBACK"]);
      assert.equal(core.calls.length, 2);
      assert.equal(core.calls[1], refusedByClient);
    });

    test(`stops the commit of a database step after ${name}`, async () => {
      const core = coreWithUnreadableAnswers();

      await inDatabaseStep(stepOver(core), {}, async (tx) => {
        await assert.rejects(make(tx));
      });

      assert.equal(core.calls.length, 2);
      assert.equal(core.calls[1], refusedByClient);
    });
  }

  test("stops the commit of a database step whose body did not wait for the call", async () => {
    const core = coreWithUnreadableAnswers();
    const thrown: unknown[] = [];

    await inDatabaseStep(stepOver(core), {}, (tx) => {
      tx.now.send(work, "a").then(() => assert.fail("the call gave an outcome"), (error: unknown) => thrown.push(error));

      return Promise.resolve();
    });

    assert.equal(core.calls[1], JSON.stringify({ refused_by_client: "SEND" }));
    assert.equal(thrown.length, 1);
  });
});

describe("a boolean cell of a caller statement", () => {
  const columns = [{ name: "found", valueType: "BOOL" }];

  for (const [value, expected] of [
    [true, true],
    ["t", true],
    ["true", true],
    [false, false],
    ["f", false],
    ["false", false],
  ] as const) {
    test(`${JSON.stringify(value)} is ${String(expected)}`, () => {
      assert.deepEqual(convertDriverResultToNative([[value]], "ONE", columns), {
        ok: true,
        rows: [[{ isNull: false, boolValue: expected }]],
      });
    });
  }

  for (const value of ["", "no", 0, 1, {}]) {
    test(`${JSON.stringify(value)} is a defect`, () => {
      assert.throws(
        () => convertDriverResultToNative([[value]], "ONE", columns),
        (error: unknown) => error instanceof PerennialDefect && error.message.includes("expected a boolean value"),
      );
    });
  }
});
