// A rerun in a caller transaction by a ref that names another version of the workflow than its run has: a program that has
// version 2 makes the ref of a stored run id with version 2, and a run that moved has another version than its first ref.
// The core reruns the version of the source run and records it in the call. No database: a stand-in core gives the answer.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { Definitions, Duration, DurableRunRef, NOT_KNOWN, Once, Retention, defineDurableFunction, h, ignore, implement, ok, RunDeadline } from "../../perennial/src/index.ts";
import type { CallerConnection } from "../../perennial/src/index.ts";
import type { TxKeyedRerunOutcome, TxWorkflowRerunOutcome } from "../../perennial/src/sets.ts";
import { createPerennialApp } from "../../perennial/src/engine/app.ts";
import type { NativeCoreClient } from "../../perennial/src/engine/bridge.ts";
import { makeWorkflowRunIdFromUuid } from "../../perennial/src/engine/ids.ts";

const SOURCE = makeWorkflowRunIdFromUuid("0192f6b0-0000-7000-8000-0000000000b1");
const RERUN_UUID = "0192f6b0-0000-7000-8000-0000000000c1";
const KEY = Once("sample key", { keep: Duration.minutes(1) });

function reportOf(version: number) {
  return defineDurableFunction({
    name: "report",
    version,
    input: h.int(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(Duration.hours(1)),
    retention: Retention.days(1),
  });
}

const REPORT_V2 = reportOf(2);
const DEFINITIONS = Definitions({ workflows: [implement(REPORT_V2, async (_ctx, value) => ok(value))] });

/** The connection of a caller transaction: `BEGIN`, `COMMIT` and `ROLLBACK` work, and the stand-in runs nothing else. */
const CONNECTION: CallerConnection = { query: async (text: string) => ({ command: text, rows: [], rowCount: 0 }) };

/** What the core records that the runs of a held call are runs of. */
type Recorded = { readonly name: string; readonly version: number; readonly form: "durable_function" | "graph" };

/** The `call` member of a rerun answer: the workflow, the version and the form of the source run. */
function heldCall(keyed: boolean, recorded: Recorded): object {
  return {
    text: "sample text",
    app_database: "sample",
    storage: { kind: keyed ? "same_database_held" : "same_database_inline" },
    verb: { kind: keyed ? "workflow_rerun_keyed" : "workflow_rerun" },
    command_id: RERUN_UUID,
    runs: [{ kind: "in_class", run: RERUN_UUID, retention_class_id: 1 }],
    definition: { kind: "workflow", workflow_name: recorded.name, version: recorded.version, form: { kind: recorded.form } },
  };
}

/** The answer of the core to a rerun: written in the transaction without a key, held with one. */
function rerunAnswer(keyed: boolean, recorded: Recorded): object {
  const call = heldCall(keyed, recorded);

  return keyed
    ? { kind: "held", caller_transaction_xid: "1", call, runs: [RERUN_UUID] }
    : { kind: "written", run: RERUN_UUID, rerun_root: RERUN_UUID, due_at: 1, limit: { kind: "unlimited" }, call, notice_routes: [] };
}

/** A client whose core answers a rerun in a transaction with `inTransaction` and every other call with `answer`. */
function appOf(inTransaction: object, answer: object = {}) {
  const reply = (value: object): NativeCoreClient["runWire"] => {
    const meta = new TextEncoder().encode(JSON.stringify({ answer: value }));

    return () => Promise.resolve({ kind: "value", value: { answered: true, meta, values: new Uint8Array() } });
  };

  const core: NativeCoreClient = {
    runWire: reply(answer),
    runCallerWire: reply(inTransaction),
    registerNoticeHandler: () => ({ kind: "value", value: undefined }),
    lostWorkerLine: () => ({ kind: "value", value: null }),
    oldestTransactionLine: () => Promise.reject(new Error("the stand-in core has no database")),
    configFindings: () => ({ kind: "value", value: [] }),
    serve: () => Promise.reject(new Error("the stand-in core serves no worker")),
    close: () => Promise.resolve({ kind: "value", value: { kind: "NEVER_CONNECTED" } }),
    withGiveUpAfter: () => ({ kind: "value", value: core }),
  };

  return createPerennialApp(core, DEFINITIONS, {});
}

/** The outcome of the rerun of `source` in a caller transaction of `app`. */
async function rerunIn<I, O, E>(app: ReturnType<typeof appOf>, source: DurableRunRef<I, O, E>, keyed: boolean) {
  type Ref = DurableRunRef<I, O, E>;

  const outcomes: (TxWorkflowRerunOutcome<Ref> | TxKeyedRerunOutcome<Ref>)[] = [];

  const transaction = await app.inTransaction(CONNECTION, async (tx) => {
    outcomes.push(keyed ? await tx.afterCommit.rerunKeyed(source, { reason: "again", key: KEY }) : await tx.now.rerun(source, { reason: "again" }));
  });

  ignore(transaction);

  const [outcome] = outcomes;

  assert.ok(outcome !== undefined, `the transaction ended with ${transaction.kind}`);
  assert.ok(outcome.kind !== "NOT_RERUN", outcome.kind);

  return outcome;
}

const VERSION_1: Recorded = { name: "report", version: 1, form: "durable_function" };

for (const keyed of [false, true]) {
  const word = keyed ? "a keyed rerun" : "a rerun";

  describe(`${word} in a caller transaction by a ref of a newer version`, () => {
    it("is a run of the version that the core recorded", async () => {
      const outcome = await rerunIn(appOf(rerunAnswer(keyed, VERSION_1)), REPORT_V2.ref(SOURCE), keyed);

      assert.equal(outcome.kind, keyed ? "RERUN_HELD" : "RERUN_ON_COMMIT");
      assert.deepEqual([outcome.run.workflowName, outcome.run.workflowVersion, outcome.run.form], ["report", 1, "DURABLE_FUNCTION"]);
    });
  });

  describe(`${word} in a caller transaction by a ref from an id`, () => {
    it("is a run of the workflow that the core recorded", async () => {
      const source = DurableRunRef.ofId(SOURCE);

      assert.equal(source.workflowName, NOT_KNOWN);

      const { run } = await rerunIn(appOf(rerunAnswer(keyed, VERSION_1)), source, keyed);

      assert.deepEqual([run.workflowName, run.workflowVersion, run.form], ["report", 1, "DURABLE_FUNCTION"]);
    });
  });
}

describe("a held rerun by a ref of a newer version", () => {
  it("answers with a run of the version that the core recorded", async () => {
    const applied = {
      kind: "applied",
      outcome: { kind: "workflow_rerun_applied", run: RERUN_UUID, source: RERUN_UUID, rerun_root: RERUN_UUID, form: { kind: "durable_function" } },
    };

    const app = appOf(rerunAnswer(true, VERSION_1), applied);
    const held = await rerunIn(app, REPORT_V2.ref(SOURCE), true);

    assert.ok(held.kind === "RERUN_HELD", held.kind);

    const answer = await app.heldAnswer(held.call);

    assert.ok(answer.kind === "RERUN", answer.kind);

    const { run } = answer;

    assert.deepEqual([run.workflowName, run.workflowVersion], ["report", 1]);
  });

  it("is a defect when the core held a run of another workflow or of another form", async () => {
    for (const recorded of [{ ...VERSION_1, name: "another" }, { ...VERSION_1, form: "graph" } as const]) {
      await assert.rejects(async () => rerunIn(appOf(rerunAnswer(true, recorded)), REPORT_V2.ref(SOURCE), true), { name: "PerennialDefect" });
    }
  });
});
