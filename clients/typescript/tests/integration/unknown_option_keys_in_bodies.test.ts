// An unknown option key in a caller transaction, in a durable body, and in the ops calls.

import assert from "node:assert/strict";
import { test } from "node:test";

import { Client } from "pg";

import { Definitions, defineDurableFunction, defineTask, Duration, h, ignore, implement, ok, RunDeadline, TestRuntime } from "../../perennial/src/index.ts";
import { withTempDatabase } from "../support/pg.ts";

const work = defineTask({ name: "keys_work", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10) });

/** An options object that the type of the call refuses, as a program with no type check gives it. */
function untyped(options: object): never {
  // SAFETY: the test gives the call a key that its type does not have.
  return options as never;
}

/** The kind of a failed outcome, with the code and the field of its reason. */
function refusalOf(outcome: { readonly kind: string }): string {
  // SAFETY: a failed outcome holds its reason.
  const reason = (outcome as { readonly reason?: { readonly code?: string; readonly field?: string } }).reason;

  return `${outcome.kind}/${String(reason?.code)}/${String(reason?.field)}`;
}

const sender = defineDurableFunction({
  name: "keys_body_send",
  version: 1,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  input: h.int(),
  output: h.string(),
  otherTargets: [work],
});

const stepper = defineDurableFunction({
  name: "keys_body_step",
  version: 1,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  input: h.int(),
  output: h.int(),
  otherTargets: [work],
});

const DEFINITIONS = Definitions({
  tasks: [implement(work, async (_attempt, n) => ok(n))],
  workflows: [
    implement(sender, async (ctx, n) => ok(refusalOf(await ctx.send(work, n, untyped({ prio: 1 }))))),
    implement(stepper, async (ctx, n) => {
      ignore(await ctx.runStep(work, n, untyped({ prio: 1 })));

      return ok(n);
    }),
  ],
});

test("a caller transaction, a body and the ops calls refuse an unknown key", async () => {
  await withTempDatabase("unknown_keys_bodies", async (url) => {
    const created = await TestRuntime.create(DEFINITIONS, { url });

    assert.equal(created.kind, "OK", JSON.stringify(created));
    assert.ok(created.kind === "OK");

    const runtime = created.value;
    const pg = new Client({ connectionString: url });

    await pg.connect();

    try {
      let seen = "";

      const transaction = await runtime.app.inTransaction(pg, async (tx) => {
        seen = refusalOf(await tx.now.send(work, 1, untyped({ prio: 1 })));
      });

      // The refusal leaves the transaction able only to roll back.
      assert.equal(seen, "NOT_SENT/OPTION_KEY_UNKNOWN/prio");
      assert.equal(transaction.kind, "ROLLED_BACK", JSON.stringify(transaction));

      const schedule = await runtime.app.schedules.pause("absent", untyped({ reason: "r", now: true }));
      const limit = await runtime.app.limits.setMaxOpen("absent", untyped({ reason: "r", maxOpen: 1, max: 2 }));
      const runs = await runtime.app.ops.replayTest(untyped({ maxRuns: 1, runs: 2 }));

      assert.equal(refusalOf(schedule), "NOT_APPLIED/OPTION_KEY_UNKNOWN/now");
      assert.equal(refusalOf(limit), "NOT_APPLIED/OPTION_KEY_UNKNOWN/max");
      assert.match(refusalOf(runs), /OPTION_KEY_UNKNOWN\/runs/);

      const sent = await runtime.app.start(sender, 1);
      const stepped = await runtime.app.start(stepper, 1);

      assert.ok(sent.kind === "STARTED" && stepped.kind === "STARTED");
      ignore(await runtime.runUntilIdle({ maxItems: 200 }));

      const answer = await runtime.app.wait(sent.run, { maxWait: Duration.seconds(5) });
      const state = await runtime.app.state(stepped.run);

      assert.equal(answer.kind === "COMPLETED" ? answer.value : answer.kind, "NOT_SENT/OPTION_KEY_UNKNOWN/prio");
      // A step call has no refusal outcome: the body raises, and the run is quarantined with the call and the key.
      assert.match(JSON.stringify(state, (_key, value: unknown) => (typeof value === "bigint" ? String(value) : value)), /ctx\.runStep.*prio/);
    } finally {
      await pg.end();
      await runtime.close();
    }
  });
});
