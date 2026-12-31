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
  RunDeadline,
  TestRuntime,
  WorkflowRunId,
} from "perennial-engine";
import type { SignalDefinition, SignalWaitNode, WaitMember } from "perennial-engine";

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
  deadline: RunDeadline.after(Duration.hours(1)),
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
  deadline: RunDeadline.after(Duration.hours(1)),
  otherTargets: [target],
});

const WAITS = ["wait keyed", "wait plain", "waitAll keyed", "waitAll plain"] as const;

const waiter = defineDurableFunction({
  name: "rule_waiter",
  version: 1,
  input: h.enumOf(WAITS),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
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

/** What the tests read of the outcome of a signal call. */
interface SignalAnswer {
  readonly kind: string;
  readonly reason?: { readonly kind: string; readonly code: string; readonly field?: string | null };
}

/** The signal calls of the app, a caller transaction or a durable body, as a program without types makes them. */
interface UntypedSignals {
  signal(run: unknown, signal: unknown, payload: unknown, options?: object): Promise<SignalAnswer>;
  signalOrStart(workflow: unknown, input: unknown, signal: unknown, payload: unknown, options: object): Promise<SignalAnswer>;
}

function untyped(caller: object): UntypedSignals {
  // SAFETY: each caller has the two calls; their types refuse the calls of the wrong form that the tests make.
  return caller as UntypedSignals;
}

/** The outcome kind of a call that was refused as invalid, and the code and the field of its reason. */
function refusalOf(outcome: SignalAnswer): string {
  return `${outcome.kind}/${outcome.reason?.kind}/${outcome.reason?.code}/${outcome.reason?.field}`;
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
      const keyed = await ctx.wait(Keyed.arrival({ matchKey: key }), { until: HALF_HOUR });
      const plain = await ctx.wait(Plain.arrival(), { until: HALF_HOUR });

      return ok(
        keyed.kind === "SIGNAL_RECEIVED" && plain.kind === "SIGNAL_RECEIVED" ? `${keyed.payload.n} ${plain.payload.n}` : "no signal",
      );
    }),
    implement(sender, async (ctx, input) => {
      const parsed = WorkflowRunId.parse(input.run);

      if (parsed.kind !== "OK") {
        return ok("bad run id");
      }

      const run = target.ref(parsed.value);
      const key = Once("rule", { keep: Duration.hours(1) });

      const calls = untyped(ctx);

      switch (input.call) {
        case "signal keyed":
          return ok(refusalOf(await calls.signal(run, Keyed, { n: 1 }, {})));
        case "signal plain":
          return ok(refusalOf(await calls.signal(run, Plain, { n: 1 }, { matchKey: "o-1" })));
        case "signalOrStart keyed":
          return ok(refusalOf(await calls.signalOrStart(target, "o-2", Keyed, { n: 1 }, { key })));
        case "signalOrStart plain":
          return ok(refusalOf(await calls.signalOrStart(target, "o-2", Plain, { n: 1 }, { key, matchKey: "o-2" })));
      }
    }),
    implement(waiter, async (ctx, call) => {
      const arrival = call.endsWith("keyed") ? arrivalOf(Keyed) : arrivalOf(Plain, { matchKey: "o-1" });

      if (call.startsWith("wait ")) {
        // The member is typed as unknown, so the answer is read as an object with a kind.
        const answer = (await ctx.wait(arrival, { until: HALF_HOUR })) as { readonly kind: string };

        return ok(answer.kind);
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

const MISSING = "INVALID_CALL/SIGNAL_MATCH_KEY_MISSING/matchKey";
const NOT_TAKEN = "INVALID_CALL/SIGNAL_MATCH_KEY_NOT_TAKEN/matchKey";

describe("a signal whose match key does not have the declared form", () => {
  test("the app refuses the send, and the run takes only the signals of the declared form", async () => {
    await withRuntime("rule_app", async (rt) => {
      const app = rt.app;
      const { run } = assertOk(await app.start(target, "o-1"));

      assertOk(await rt.runUntilIdle({ maxItems: 200 }));
      const key = Once("rule", { keep: Duration.hours(1) });

      const calls = untyped(app);

      assert.equal(refusalOf(await calls.signal(run, Keyed, { n: 1 }, { dedupKey: "d" })), `NOT_SIGNALED/${MISSING}`);
      assert.equal(refusalOf(await calls.signal(run, Plain, { n: 1 }, { matchKey: "o-1" })), `NOT_SIGNALED/${NOT_TAKEN}`);
      assert.equal(
        refusalOf(await calls.signalOrStart(target, "o-2", Keyed, { n: 1 }, { key, dedupKey: "a" })),
        `NOT_SIGNALED_OR_STARTED/${MISSING}`,
      );
      assert.equal(
        refusalOf(await calls.signalOrStart(target, "o-2", Plain, { n: 1 }, { key, dedupKey: "b", matchKey: "o-2" })),
        `NOT_SIGNALED_OR_STARTED/${NOT_TAKEN}`,
      );

      assert.equal((await app.signal(run, Plain, { n: 2 })).kind, "SIGNALED");
      assert.equal((await app.signal(run, Keyed, { n: 1 }, { matchKey: "o-1" })).kind, "SIGNALED");
      assertOk(await rt.runUntilIdle({ maxItems: 200 }));
      assert.equal(assertOk(await app.wait(run, { maxWait: Duration.seconds(5) })), "1 2");
    });
  });

  test("a caller transaction refuses the send", async () => {
    await withRuntime("rule_tx", async (rt, dbUrl) => {
      const { run } = assertOk(await rt.app.start(target, "o-1"));
      const key = Once("rule", { keep: Duration.hours(1) });

      const calls = [
        [(held: UntypedSignals) => held.signal(run, Keyed, { n: 1 }, {}), `NOT_SIGNALED/${MISSING}`],
        [(held: UntypedSignals) => held.signal(run, Plain, { n: 1 }, { matchKey: "o-1" }), `NOT_SIGNALED/${NOT_TAKEN}`],
        [
          (held: UntypedSignals) => held.signalOrStart(target, "o-2", Keyed, { n: 1 }, { key }),
          `NOT_SIGNALED_OR_STARTED/${MISSING}`,
        ],
      ] as const;

      for (const [call, expected] of calls) {
        const pg = new Client({ connectionString: dbUrl });

        await pg.connect();

        try {
          let refusal = "";

          const ended = await rt.app.inTransaction(pg, async (tx) => {
            refusal = refusalOf(await call(untyped(tx.afterCommit)));
          });

          assert.equal(refusal, expected);
          assert.equal(ended.kind, "ROLLED_BACK", "a refused call leaves only the rollback");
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

        assertOk(await rt.runUntilIdle({ maxItems: 200 }));
        assert.equal(assertOk(await rt.app.wait(started.run, { maxWait: Duration.seconds(5) })), expected);
      });
    });
  }

  for (const [call, code] of [
    ["wait keyed", "SIGNAL_MATCH_KEY_MISSING"],
    ["wait plain", "SIGNAL_MATCH_KEY_NOT_TAKEN"],
    ["waitAll keyed", "SIGNAL_MATCH_KEY_MISSING"],
    ["waitAll plain", "SIGNAL_MATCH_KEY_NOT_TAKEN"],
  ] as const) {
    test(`a ${call} wait quarantines the run`, async () => {
      await withRuntime("rule_wait", async (rt) => {
        const { run } = assertOk(await rt.app.start(waiter, call));

        assertOk(await rt.runUntilIdle({ maxItems: 200 }));
        const { state } = assertOk(await rt.app.state(run));

        assert.equal(state.kind, "QUARANTINED", JSON.stringify(state));
        assert.ok(JSON.stringify(state).includes(code), JSON.stringify(state));
      });
    });
  }

  for (const [signal, options, codes] of [
    [Keyed, {}, ["SIGNAL_MATCH_KEY_MISSING"]],
    [Plain, { matchKey: "o-1" }, ["SIGNAL_MATCH_KEY_NOT_TAKEN"]],
    [Keyed, { matchKey: "" }, ["SIGNAL_MATCH_KEY_SIZE_OUT_OF_RANGE"]],
    [Keyed, { matchKey: "k".repeat(256) }, ["SIGNAL_MATCH_KEY_SIZE_OUT_OF_RANGE"]],
    [Keyed, { matchKey: "k".repeat(255) }, []],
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
        deadline: RunDeadline.after(Duration.hours(1)),
        signals: [Plain, Keyed],
      });

      const body = implement(graph, {
        checkInputs: [1],
        build(g, value) {
          // SAFETY: two of the four forms are wrong on purpose, and the type of the call refuses them.
          const waitOf = g.signalWait as (id: string, signal: unknown, options: object) => SignalWaitNode<unknown>;
          const wait = waitOf("wait", signal, { until: HALF_HOUR, ...options });
          const done = g.task("work", work, value, { waitsFor: AllOf([wait]) });

          return g.end({ output: done, completesWhen: AllOf([done]) });
        },
      });

      const result = check(Definitions({ tasks: [workBody], workflows: [body] }));

      assert.deepEqual(result.kind === "ERR" ? result.error.problems.map((problem) => problem.code) : [], codes);
    });
  }
});
