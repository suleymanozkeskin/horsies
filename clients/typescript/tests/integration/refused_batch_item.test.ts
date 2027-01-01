// A batch with one item that fails a check writes nothing. The reason names the item, counted from 0, and its check:
// `BATCH_ITEM_REFUSED` with an `InvalidCall`. The form is one for a check of the client, which refuses the item before
// the call, and for a check of the core, by `app` and in a caller transaction.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Client } from "pg";

import {
  FirstAttempt,
  Definitions,
  Duration,
  Once,
  Queue,
  Retention,
  RunDeadline,
  RunLimit,
  TestRuntime,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
  type KeyedSendItem,
  type KeyedStartItem,
  type SendItem,
  type StartItem,
} from "../../perennial/src/index.ts";
import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const QUEUE = Queue("refused_item_q", { priority: 50 });

/** The key is the amount: an amount with a fraction is no key. */
const PER_AMOUNT = RunLimit("refused_item_per_amount", { initialMaxOpen: 5, whenFull: "WAIT" }).perKey({ field: "amount" });

const work = defineTask({
  name: "refused_item_work",
  input: h.object({ amount: h.float() }),
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: QUEUE,
  runLimit: PER_AMOUNT,
});

const flow = defineDurableFunction({
  name: "refused_item_flow",
  version: 1,
  input: h.object({ amount: h.float() }),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  queue: QUEUE,
  runLimit: PER_AMOUNT,
});

const DEFINITIONS = Definitions({
  tasks: [implement(work, async () => ok(null))],
  workflows: [implement(flow, async () => ok(null))],
});

const GOOD = { input: { amount: 1 } };
const NO_TIME = new Date(Number.NaN);
const PAST = new Date("2020-01-01T00:00:00Z");
const HALF_A_MICROSECOND = Duration.microseconds(0.5);
const WINDOW = Duration.hours(1);
const LONE = "x\ud800y";

/** Items that fail one check, each with the code and the field of the check. The core makes the check of the last two. */
const REFUSED_ITEMS = [
  [{ input: { amount: 1.5 } }, "INPUT_REFUSED", "input"],
  [{ ...GOOD, priority: 1.5 }, "COUNT_OUT_OF_RANGE", "priority"],
  [{ ...GOOD, retention: Retention.days(1.5) }, "COUNT_OUT_OF_RANGE", "retention"],
  [{ ...GOOD, delay: NO_TIME }, "DUE_TIME_OVER_MAXIMUM", "delay"],
  [{ ...GOOD, delay: HALF_A_MICROSECOND }, "DURATION_NOT_WHOLE_MICROSECONDS", "delay"],
  [{ ...GOOD, priority: 1_000 }, "COUNT_OUT_OF_RANGE", "priority"],
  [{ ...GOOD, retention: Retention.days(1_000_000) }, "COUNT_OUT_OF_RANGE", "retention"],
] as const;

/** Keys that fail one check. The core makes the check of the last one. */
const REFUSED_KEYS = [
  [Once(LONE, { keep: WINDOW }), "TEXT_NOT_UTF8", "key"],
  [Once("k", { keep: HALF_A_MICROSECOND }), "DURATION_NOT_WHOLE_MICROSECONDS", "key.keep"],
  [Once("k".repeat(2_000), { keep: WINDOW }), "TEXT_SIZE_OUT_OF_RANGE", "key"],
] as const;

/** The members of the outcome of a batch that the tests read. */
interface BatchOutcome {
  readonly kind: string;
  readonly reason?: {
    readonly kind: string;
    readonly code?: string;
    readonly item?: number;
    readonly cause?: { readonly code: string; readonly field?: string | undefined };
  };
}

type RefusedBatch = readonly [send: () => Promise<unknown>, kind: "NOT_SENT" | "NOT_STARTED", code: string, field: string];

/** The outcome of `call`, with the members that the tests read. */
async function outcomeOf(call: () => Promise<unknown>): Promise<BatchOutcome> {
  // SAFETY: each member is read as optional; a comparison refuses an outcome of another shape.
  return (await call()) as BatchOutcome;
}

/** Runs each batch, whose second item (index 1) is refused, and compares its outcome with the refusal that is due. */
async function assertItemRefused(batches: Readonly<Record<string, RefusedBatch>>): Promise<void> {
  const found: Record<string, unknown> = {};
  const due: Record<string, unknown> = {};

  for (const [name, [send, kind, code, field]] of Object.entries(batches)) {
    due[name] = [kind, "BATCH_ITEM_REFUSED", 1, code, field];

    try {
      const { kind: outcome, reason } = await outcomeOf(send);

      found[name] = [outcome, reason?.kind, reason?.item, reason?.cause?.code, reason?.cause?.field];
    } catch (error) {
      found[name] = `throws ${String(error)}`;
    }
  }

  assert.deepEqual(found, due);
}

async function withRuntime(body: (rt: TestRuntime, url: string) => Promise<void>): Promise<void> {
  await withTempDatabase("refused_item", async (url) => {
    const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

    try {
      await body(rt, url);
    } finally {
      await rt.close();
    }
  });
}

interface Amount {
  readonly amount: number;
}

/** The batch calls that `app` and a caller transaction share. */
interface BatchCalls {
  sendBatch(task: typeof work, items: readonly SendItem<Amount>[]): Promise<unknown>;
  sendBatchKeyed(task: typeof work, items: readonly KeyedSendItem<Amount>[]): Promise<unknown>;
  startBatch(workflow: typeof flow, items: readonly StartItem<Amount>[]): Promise<unknown>;
  startBatchKeyed(workflow: typeof flow, items: readonly KeyedStartItem<Amount>[]): Promise<unknown>;
}

/** Each refused item and each refused key as the second item of a batch, for a send and for a start. */
function refusedBatches(calls: BatchCalls): Readonly<Record<string, RefusedBatch>> {
  const batches: Record<string, RefusedBatch> = {
    "send, startBy": [
      () => calls.sendBatch(work, [GOOD, { ...GOOD, startBy: FirstAttempt(NO_TIME) }]),
      "NOT_SENT",
      "DUE_TIME_OVER_MAXIMUM",
      "startBy",
    ],
    "start, deadline": [
      () => calls.startBatch(flow, [GOOD, { ...GOOD, deadline: HALF_A_MICROSECOND }]),
      "NOT_STARTED",
      "DURATION_NOT_WHOLE_MICROSECONDS",
      "deadline",
    ],
    "send, startBy in the past": [
      () => calls.sendBatch(work, [GOOD, { ...GOOD, startBy: FirstAttempt(PAST) }]),
      "NOT_SENT",
      "DEADLINE_NOT_AFTER_DUE_TIME",
      "startBy",
    ],
    "start, deadline at the due time": [
      () => calls.startBatch(flow, [GOOD, { ...GOOD, deadline: Duration.microseconds(0) }]),
      "NOT_STARTED",
      "DEADLINE_NOT_AFTER_DUE_TIME",
      "deadline",
    ],
  };

  for (const [index, [item, code, field]] of REFUSED_ITEMS.entries()) {
    batches[`send, item form ${index}`] = [() => calls.sendBatch(work, [GOOD, item]), "NOT_SENT", code, field];
    batches[`start, item form ${index}`] = [() => calls.startBatch(flow, [GOOD, item]), "NOT_STARTED", code, field];
  }

  const good = { ...GOOD, key: Once("good", { keep: WINDOW }) };

  for (const [index, [key, code, field]] of REFUSED_KEYS.entries()) {
    const item = { ...GOOD, key };

    batches[`send, key form ${index}`] = [() => calls.sendBatchKeyed(work, [good, item]), "NOT_SENT", code, field];
    batches[`start, key form ${index}`] = [() => calls.startBatchKeyed(flow, [good, item]), "NOT_STARTED", code, field];
  }

  return batches;
}

/** Three places with no item at index 1. */
function withHole<T>(first: T, last: T): readonly T[] {
  const items: T[] = [first];

  items[2] = last;

  return items;
}

const keyedItem = (key: string) => ({ ...GOOD, key: Once(key, { keep: WINDOW }) });

/** Each batch call with a hole at index 1, and the kind of its outcome. */
const BATCHES_WITH_A_HOLE: Readonly<Record<string, readonly ["NOT_SENT" | "NOT_STARTED", (calls: BatchCalls) => Promise<unknown>]>> = {
  sendBatch: ["NOT_SENT", (calls) => calls.sendBatch(work, withHole(GOOD, GOOD))],
  sendBatchKeyed: ["NOT_SENT", (calls) => calls.sendBatchKeyed(work, withHole(keyedItem("a"), keyedItem("b")))],
  startBatch: ["NOT_STARTED", (calls) => calls.startBatch(flow, withHole(GOOD, GOOD))],
  startBatchKeyed: ["NOT_STARTED", (calls) => calls.startBatchKeyed(flow, withHole(keyedItem("a"), keyedItem("b")))],
};

/** How many runs the database holds, of tasks and of workflows. */
async function runCount(pg: Client): Promise<number> {
  const counted = await pg.query(
    "SELECT (SELECT count(*) FROM perennial.perennial_task_runs) + (SELECT count(*) FROM perennial.perennial_workflow_runs) AS n",
  );

  return Number(counted.rows[0]?.n);
}

async function withConnection(url: string, body: (pg: Client) => Promise<void>): Promise<void> {
  const pg = new Client({ connectionString: url });

  await pg.connect();

  try {
    await body(pg);
  } finally {
    await pg.end();
  }
}

describe("a batch with an item that fails a check", () => {
  test("names the item and its check, and writes no run", async () => {
    await withRuntime(async ({ app }, url) => {
      await assertItemRefused(refusedBatches(app));
      await withConnection(url, async (pg) => assert.equal(await runCount(pg), 0));
    });
  });

  test("keeps the refusals of the whole batch apart: an empty one and a repeated key", async () => {
    await withRuntime(async ({ app }) => {
      const twice = { ...GOOD, key: Once("twice", { keep: WINDOW }) };

      const facts = async (call: () => Promise<unknown>): Promise<readonly unknown[]> => {
        const { kind, reason } = await outcomeOf(call);

        return [kind, reason?.kind, reason?.code];
      };

      assert.deepEqual(await facts(() => app.sendBatch(work, [])), ["NOT_SENT", "INVALID_CALL", "BATCH_EMPTY"]);
      assert.deepEqual(await facts(() => app.startBatch(flow, [])), ["NOT_STARTED", "INVALID_CALL", "BATCH_EMPTY"]);

      assert.deepEqual(await facts(() => app.sendBatchKeyed(work, [twice, twice])), [
        "NOT_SENT",
        "INVALID_CALL",
        "KEY_REPEATED_IN_BATCH",
      ]);

      assert.deepEqual(await facts(() => app.startBatchKeyed(flow, [twice, twice])), [
        "NOT_STARTED",
        "INVALID_CALL",
        "KEY_REPEATED_IN_BATCH",
      ]);
    });
  });

  test("names the item and its check in a caller transaction, which then rolls back", async () => {
    await withRuntime(async ({ app }, url) => {
      await withConnection(url, async (pg) => {
        // A refused call ends its transaction, so each batch gets a transaction of its own.
        for (const name of Object.keys(refusedBatches(app))) {
          const ended = await app.inTransaction(pg, async (tx) => {
            const batch = refusedBatches({ ...tx.now, ...tx.afterCommit })[name];

            assert.ok(batch !== undefined, name);
            await assertItemRefused({ [name]: batch });
          });

          assert.equal(ended.kind, "ROLLED_BACK", name);
        }

        assert.equal(await runCount(pg), 0);
      });
    });
  });

  for (const [name, [kind, send]] of Object.entries(BATCHES_WITH_A_HOLE)) {
    test(`names the index of a hole in app.${name}, and writes no run`, async () => {
      await withRuntime(async ({ app }, url) => {
        await assertItemRefused({ [name]: [() => send(app), kind, "INPUT_REFUSED", "input"] });
        await withConnection(url, async (pg) => assert.equal(await runCount(pg), 0));
      });
    });
  }

  test("names the index of a hole in a caller transaction, which then rolls back", async () => {
    await withRuntime(async ({ app }, url) => {
      await withConnection(url, async (pg) => {
        for (const [name, [kind, send]] of Object.entries(BATCHES_WITH_A_HOLE)) {
          const ended = await app.inTransaction(pg, async (tx) => {
            await assertItemRefused({ [name]: [() => send({ ...tx.now, ...tx.afterCommit }), kind, "INPUT_REFUSED", "input"] });
          });

          assert.equal(ended.kind, "ROLLED_BACK", name);
        }

        assert.equal(await runCount(pg), 0);
      });
    });
  });
});
