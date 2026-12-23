// The declaration of a signal says whether its sends and waits give a match key. The types refuse a call of the other
// form (`spec/tests/typescript/negative_cases`); these tests make it as plain JavaScript does. A send gives `INVALID_CALL`
// with the code of its cause and writes nothing, a wait quarantines the run, and `check` refuses a graph wait.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Client } from "pg";

import {
  AllOf,
  check,
  defineDurableFunction,
  defineGraph,
  defineSignal,
  defineTask,
  Definitions,
  Duration,
  h,
  implement,
  ok,
  Once,
  TestRuntime,
  WorkflowRunId,
} from "horsies";
import type { SignalDefinition, WaitMember } from "horsies";

import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const PAYLOAD = h.object({ n: h.int() });
const Plain = defineSignal({ name: "rule_plain", payload: PAYLOAD, bufferLimit: 8 });
const Keyed = defineSignal({ name: "rule_keyed", payload: PAYLOAD, bufferLimit: 8, matchKey: "REQUIRED" });
const HALF_HOUR = Duration.minutes(30);

const target = defineDurableFunction({
  name: "rule_target",
  version: 1,
  input: h.string(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: Duration.hours(1),
  signals: [Plain, Keyed],
});

const CALLS = ["signal keyed", "signal plain", "signalOrStart keyed", "signalOrStart plain"] as const;
const SENDER_INPUT = h.object({ call: h.enumOf(CALLS), run: h.string() });

const sender = defineDurableFunction({
  name: "rule_sender",
  version: 1,
  input: SENDER_INPUT,
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: Duration.hours(1),
  waitsOn: [target],
});

const WAITS = ["waitFirst keyed", "waitFirst plain", "waitAll keyed", "waitAll plain"] as const;

const waiter = defineDurableFunction({
  name: "rule_waiter",
  version: 1,
  input: h.enumOf(WAITS),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: Duration.hours(1),
  signals: [Plain, Keyed],
});

const work = defineTask({
  name: "rule_work",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
});

const workBody = implement(work, async (_attempt, value) => ok(value));

/** The code and the field of a call that was refused as invalid. */
function refusalOf(outcome: { readonly kind: string; readonly reason?: unknown }): string {
  // SAFETY: the test reads the members of a refusal that the assertions compare.
  const reason = outcome.reason as { readonly kind?: string; readonly code?: string; readonly field?: string } | undefined;

  return `${outcome.kind}/${reason?.kind}/${reason?.code}/${reason?.field}`;
}

/** The wait member of an `arrival` call that the type of the signal refuses. */
function arrivalOf(signal: SignalDefinition<string, { n: number }, never>, options?: { readonly matchKey: string }) {
  // SAFETY: the call has the wrong form on purpose, as a program without types can write it.
  const arrival = signal.arrival as (options?: { readonly matchKey: string }) => WaitMember<unknown, "SignalArrival">;

  return arrival(options);
}

const DEFINITIONS = Definitions({
  tasks: [workBody],
  workflows: [
    implement(target, async (ctx, key) => {
      const keyed = await ctx.waitFirst([Keyed.arrival({ matchKey: key })], { until: HALF_HOUR });
      const plain = await ctx.waitFirst([Plain.arrival()], { until: HALF_HOUR });

      return ok(keyed.kind === "FIRST" && plain.kind === "FIRST" ? `${keyed.value.payload.n} ${plain.value.payload.n}` : "no signal");
    }),
    implement(sender, async (ctx, input) => {
      const parsed = WorkflowRunId.parse(input.run);

      if (parsed.kind !== "OK") {
        return ok("bad run id");
      }

      const run = target.ref(parsed.value);
      const key = Once("rule", { keep: Duration.hours(1) });

      switch (input.call) {
        // SAFETY: each call has the wrong form on purpose.
        case "signal keyed":
          return ok(refusalOf(await ctx.signal(run, Keyed, { n: 1 }, {} as never)));
        case "signal plain":
          return ok(refusalOf(await ctx.signal(run, Plain, { n: 1 }, { matchKey: "o-1" } as never)));
        case "signalOrStart keyed":
          return ok(refusalOf(await ctx.signalOrStart(target, "o-2", Keyed, { n: 1 }, { key } as never)));
        case "signalOrStart plain":
          return ok(refusalOf(await ctx.signalOrStart(target, "o-2", Plain, { n: 1 }, { key, matchKey: "o-2" } as never)));
      }
    }),
    implement(waiter, async (ctx, call) => {
      const arrival = call.endsWith("keyed") ? arrivalOf(Keyed) : arrivalOf(Plain, { matchKey: "o-1" });

      if (call.startsWith("waitFirst")) {
        return ok((await ctx.waitFirst([arrival], { until: HALF_HOUR })).kind);
      }

      const step = await ctx.startStep(work, 1);
      const all = await ctx.waitAll([step], { until: HALF_HOUR, onSignal: [arrival] });

      return ok(typeof all);
    }),
  ],
});

async function withRuntime(label: string, body: (rt: TestRuntime, dbUrl: string) => Promise<void>): Promise<void> {
  await withTempDatabase(label, async (dbUrl) => {
    const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url: dbUrl }));

    try {
      await body(rt, dbUrl);
    } finally {
      await rt.close();
    }
  });
}

const MISSING = "INVALID_CALL/SIGNAL_MATCH_KEY_MISSING/match_key";
const NOT_TAKEN = "INVALID_CALL/SIGNAL_MATCH_KEY_NOT_TAKEN/match_key";

describe("a signal whose match key does not have the declared form", () => {
  test("the app refuses the send, and the run takes only the signals of the declared form", async () => {
    await withRuntime("rule_app", async (rt) => {
      const app = rt.app;
      const { run } = assertOk(await app.start(target, "o-1"));

      assertOk(await rt.runUntilIdle({ maxSteps: 200 }));
      const key = Once("rule", { keep: Duration.hours(1) });

      // SAFETY: each call has the wrong form on purpose.
      assert.equal(refusalOf(await app.signal(run, Keyed, { n: 1 }, { dedupKey: "d" } as never)), `NOT_SIGNALED/${MISSING}`);
      assert.equal(refusalOf(await app.signal(run, Plain, { n: 1 }, { matchKey: "o-1" } as never)), `NOT_SIGNALED/${NOT_TAKEN}`);
      assert.equal(
        refusalOf(await app.signalOrStart(target, "o-2", Keyed, { n: 1 }, { key, dedupKey: "a" } as never)),
        `NOT_SIGNALED_OR_STARTED/${MISSING}`,
      );
      assert.equal(
        refusalOf(await app.signalOrStart(target, "o-2", Plain, { n: 1 }, { key, dedupKey: "b", matchKey: "o-2" } as never)),
        `NOT_SIGNALED_OR_STARTED/${NOT_TAKEN}`,
      );

      assert.equal((await app.signal(run, Plain, { n: 2 })).kind, "SIGNALED");
      assert.equal((await app.signal(run, Keyed, { n: 1 }, { matchKey: "o-1" })).kind, "SIGNALED");
      assertOk(await rt.runUntilIdle({ maxSteps: 200 }));
      assert.equal(assertOk(await app.wait(run, { maxWait: Duration.seconds(5) })), "1 2");
    });
  });

  test("a caller transaction refuses the send", async () => {
    await withRuntime("rule_tx", async (rt, dbUrl) => {
      const { run } = assertOk(await rt.app.start(target, "o-1"));
      const key = Once("rule", { keep: Duration.hours(1) });

      // SAFETY: each call has the wrong form on purpose.
      const calls = [
        [(tx: ReturnType<typeof rt.app.transaction>) => tx.signal(run, Keyed, { n: 1 }, {} as never), `NOT_SIGNALED/${MISSING}`],
        [(tx: ReturnType<typeof rt.app.transaction>) => tx.signal(run, Plain, { n: 1 }, { matchKey: "o-1" } as never), `NOT_SIGNALED/${NOT_TAKEN}`],
        [
          (tx: ReturnType<typeof rt.app.transaction>) => tx.signalOrStart(target, "o-2", Keyed, { n: 1 }, { key } as never),
          `NOT_SIGNALED_OR_STARTED/${MISSING}`,
        ],
      ] as const;

      for (const [call, expected] of calls) {
        const pg = new Client({ connectionString: dbUrl });

        await pg.connect();

        try {
          await pg.query("BEGIN");
          assert.equal(refusalOf(await call(rt.app.transaction(pg))), expected);
          await pg.query("ROLLBACK");
        } finally {
          await pg.end();
        }
      }
    });
  });

  for (const [call, expected] of [
    ["signal keyed", `NOT_SIGNALED/${MISSING}`],
    ["signal plain", `NOT_SIGNALED/${NOT_TAKEN}`],
    ["signalOrStart keyed", `NOT_SIGNALED_OR_STARTED/${MISSING}`],
    ["signalOrStart plain", `NOT_SIGNALED_OR_STARTED/${NOT_TAKEN}`],
  ] as const) {
    test(`a durable body gets the refusal of ${call}`, async () => {
      await withRuntime("rule_ctx", async (rt) => {
        const { run } = assertOk(await rt.app.start(target, "o-1"));
        const started = assertOk(await rt.app.start(sender, { call, run: run.id.toText() }));

        assertOk(await rt.runUntilIdle({ maxSteps: 200 }));
        assert.equal(assertOk(await rt.app.wait(started.run, { maxWait: Duration.seconds(5) })), expected);
      });
    });
  }

  for (const [call, code] of [
    ["waitFirst keyed", "SIGNAL_MATCH_KEY_MISSING"],
    ["waitFirst plain", "SIGNAL_MATCH_KEY_NOT_TAKEN"],
    ["waitAll keyed", "SIGNAL_MATCH_KEY_MISSING"],
    ["waitAll plain", "SIGNAL_MATCH_KEY_NOT_TAKEN"],
  ] as const) {
    test(`a ${call} wait quarantines the run`, async () => {
      await withRuntime("rule_wait", async (rt) => {
        const { run } = assertOk(await rt.app.start(waiter, call));

        assertOk(await rt.runUntilIdle({ maxSteps: 200 }));
        const { state } = assertOk(await rt.app.state(run));

        assert.equal(state.kind, "QUARANTINED", JSON.stringify(state));
        assert.ok(JSON.stringify(state).includes(code), JSON.stringify(state));
      });
    });
  }

  for (const [signal, options, codes] of [
    [Keyed, {}, ["SIGNAL_MATCH_KEY_MISSING"]],
    [Plain, { matchKey: "o-1" }, ["SIGNAL_MATCH_KEY_NOT_TAKEN"]],
    [Keyed, { matchKey: "o-1" }, []],
    [Plain, {}, []],
  ] as const) {
    test(`check of a graph wait for ${signal.name} with ${JSON.stringify(options)} gives [${codes.join()}]`, () => {
      const graph = defineGraph({
        name: "rule_graph",
        version: 1,
        input: h.int(),
        output: h.int(),
        execution: "SHARED_ASYNC",
        deadline: Duration.hours(1),
        signals: [Plain, Keyed],
      });

      const body = implement(graph, {
        checkInputs: [1],
        build(g, value) {
          // SAFETY: two of the four forms are wrong on purpose.
          const wait = g.signalWait("wait", signal, { until: HALF_HOUR, ...options } as never);
          const done = g.task("work", work, value, { waitsFor: AllOf([wait]) });

          return g.end({ output: done, completesWhen: AllOf([done]) });
        },
      });

      const result = check(Definitions({ tasks: [workBody], workflows: [body] }));

      assert.deepEqual(result.kind === "ERR" ? result.error.problems.map((problem) => problem.code) : [], codes);
    });
  }
});
