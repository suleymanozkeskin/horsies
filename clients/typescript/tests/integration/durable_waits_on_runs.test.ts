// The waits of a durable function on another run (`ChangeOf`), on the test runtime: the end of a run that failed, and the
// change tokens that cross between the app and a body. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database
// (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  AllOf,
  ChangeOf,
  ChangeToken,
  Definitions,
  DurableRunRef,
  Duration,
  GraphRunRef,
  Retention,
  RunDeadline,
  TaskRunRef,
  TestRuntime,
  WorkflowRunId,
  defineDurableFunction,
  defineError,
  defineGraph,
  definePublishedValue,
  defineSignal,
  defineTask,
  err,
  h,
  implement,
  ok,
} from "../../perennial/src/index.ts";
import type { NotRead, Reason, Seen, WaitMember } from "../../perennial/src/index.ts";
import { assertCame, assertDone, assertKind, assertOk, quarantineOf, stateCodeText } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

/** The bound of a test that creates a test runtime on a fresh database (the default of bun is 5 s). */
const TEST_TIMEOUT_MS = 120_000;
const RETENTION = Retention.days(1);
const BOUND = { until: Duration.hours(1) } as const;

const REJECTED = defineError("REJECTED", h.object({ note: h.string() }));
const STAGE = definePublishedValue({ name: "waits_stage", value: h.int() });
const ADVANCE = defineSignal({ name: "waits_advance", payload: h.object({ stage: h.int() }), bufferLimit: 8 });

const ENDING = h.enumOf(["RETURNS_FAILED_OUTCOME", "DECLARES", "THROWS"]);

const ending = defineTask({
  name: "waits_ending_task",
  input: h.object({ how: ENDING }),
  output: h.int(),
  errors: [REJECTED],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: RETENTION,
});

/** A send to it with a number that is no integer is refused: a body returns that failed outcome as its own end. */
const counted = defineTask({
  name: "waits_counted_task",
  input: h.int(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: RETENTION,
});

const endingFlow = defineDurableFunction({
  name: "waits_ending_flow",
  version: 1,
  input: h.object({ how: ENDING }),
  output: h.int(),
  errors: [REJECTED],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(5)),
  retention: RETENTION,
});

/** A graph whose one node ends with a declared error: its end join does not hold. */
const endingGraph = defineGraph({
  name: "waits_ending_graph",
  version: 1,
  input: h.none(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(5)),
  retention: RETENTION,
});

/** What a wait on an end answered, as the fields that the test compares. */
const END_FACTS = h.object({
  kind: h.string(),
  reasonKind: h.optional(h.string()),
  reasonCode: h.optional(h.string()),
  causeCode: h.optional(h.string()),
  errorCode: h.optional(h.string()),
  errorData: h.optional(h.string()),
  notCompleted: h.optional(h.array(h.string())),
});

type EndFacts = h.infer<typeof END_FACTS>;

const WATCH_END_INPUT = h.object({ of: h.enumOf(["TASK", "FLOW", "GRAPH"]), by: h.enumOf(["TYPED_REF", "ID"]), how: ENDING });

const watchEnd = defineDurableFunction({
  name: "waits_watch_end",
  version: 1,
  input: WATCH_END_INPUT,
  output: END_FACTS,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(5)),
  retention: RETENTION,
  otherTargets: [ending, endingFlow, endingGraph],
});

/** The compared fields of an answer of a wait on an end. */
function endFactsOf(answer: unknown): EndFacts {
  // SAFETY: an answer is an object of named fields; each is read as a text or left out.
  const fields = answer as {
    readonly kind: string;
    readonly code?: string;
    readonly data?: { readonly text: string };
    readonly reason?: {
      readonly kind: string;
      readonly code: string;
      readonly cause?: { readonly code: string };
      readonly notCompleted?: readonly string[];
    };
  };

  return {
    kind: fields.kind,
    reasonKind: fields.reason?.kind,
    reasonCode: fields.reason?.code,
    causeCode: fields.reason?.cause?.code,
    errorCode: fields.code,
    errorData: fields.data?.text,
    notCompleted: fields.reason?.notCompleted,
  };
}

const watched = defineDurableFunction({
  name: "waits_watched",
  version: 1,
  input: h.object({ label: h.string() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(5)),
  retention: RETENTION,
  signals: [ADVANCE],
  published: [STAGE],
});

const CHANGE_FACTS = h.object({
  kind: h.string(),
  reason: h.optional(h.string()),
  skipped: h.optional(h.int()),
  token: h.optional(h.string()),
  segments: h.int(),
});

const NO_CHANGE_FACTS = { reason: undefined, skipped: undefined, token: undefined } as const;

const watchChange = defineDurableFunction({
  name: "waits_watch_change",
  version: 1,
  input: h.object({
    of: h.enumOf(["STATE", "PUBLISHED"]),
    run: h.string(),
    token: h.optional(h.string()),
    segments: h.int(),
    thenNewSegment: h.bool(),
  }),
  output: CHANGE_FACTS,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(5)),
  retention: RETENTION,
  otherTargets: [watched],
});

const DEFINITIONS = Definitions({
  tasks: [
    implement(counted, async () => ok(null)),
    implement(ending, async (attempt, input) => {
      switch (input.how) {
        case "RETURNS_FAILED_OUTCOME": {
          const refused = await attempt.app.send(counted, 1.5);

          return refused.kind === "NOT_SENT" ? refused : ok(0);
        }

        case "DECLARES":
          return err(REJECTED({ note: "from the task" }));
        case "THROWS":
          throw new Error("the body threw");
      }
    }),
  ],
  workflows: [
    implement(endingFlow, async (ctx, input) => {
      switch (input.how) {
        case "RETURNS_FAILED_OUTCOME": {
          const refused = await ctx.send(counted, 1.5);

          return refused.kind === "NOT_SENT" ? refused : ok(0);
        }

        case "DECLARES":
          return err(REJECTED({ note: "from the flow" }));
        case "THROWS":
          return ok(0);
      }
    }),
    implement(endingGraph, {
      checkInputs: [null],
      build(g) {
        const only = g.task("only", ending, { how: "DECLARES" });

        return g.end({ output: only, completesWhen: AllOf([only]) });
      },
    }),
    implement(watchEnd, async (ctx, input) => {
      const byTypedRef = input.by === "TYPED_REF";
      let member: WaitMember<object, "ChangeOf">;

      switch (input.of) {
        case "TASK": {
          const { run } = assertKind(await ctx.send(ending, { how: input.how }), "SENT");

          member = byTypedRef ? ChangeOf.end(run) : ChangeOf.end(TaskRunRef.ofId(run.id));
          break;
        }

        case "FLOW": {
          const { run } = assertKind(await ctx.start(endingFlow, { how: input.how }), "STARTED");

          member = byTypedRef ? ChangeOf.end(run) : ChangeOf.end(DurableRunRef.ofId(run.id));
          break;
        }

        case "GRAPH": {
          const { run } = assertKind(await ctx.start(endingGraph, null), "STARTED");

          member = byTypedRef ? ChangeOf.end(run) : ChangeOf.end(GraphRunRef.ofId(run.id));
          break;
        }
      }

      return ok(endFactsOf(assertCame(await ctx.wait(member, BOUND))));
    }),
    implement(watched, async (ctx) => {
      let stage = 1;

      for (;;) {
        await ctx.publish(STAGE, stage);
        const next = await ctx.wait(ADVANCE.arrival(), { until: Duration.hours(4) });

        if (next.kind === "TIME_REACHED") {
          return ok(stage);
        }

        stage = next.payload.stage;
      }
    }),
    implement(watchChange, async (ctx, input) => {
      const run = watched.ref(assertOk(WorkflowRunId.parse(input.run)));
      const token = input.token === undefined ? undefined : assertOk(ChangeToken.parse(input.token));


      const member: WaitMember<Seen<unknown> | NotRead<Reason>, "ChangeOf"> =
        input.of === "STATE" ? ChangeOf.state(run, token) : ChangeOf.published(run, STAGE, token);

      const answer = assertCame(await ctx.wait(member, BOUND));

      if (answer.kind === "NOT_READ") {
        return ok({ ...NO_CHANGE_FACTS, kind: answer.kind, reason: answer.reason.kind, segments: input.segments });
      }

      if (input.thenNewSegment) {
        const next = assertKind(
          ctx.newSegment(watchChange, {
            of: input.of,
            run: input.run,
            token: answer.token.toText(),
            segments: input.segments + 1,
            thenNewSegment: false,
          }),
          "OK",
        );

        return next.value;
      }

      return ok({
        ...NO_CHANGE_FACTS,
        kind: answer.kind,
        skipped: answer.skipped,
        token: answer.token.toText(),
        segments: input.segments,
      });
    }),
  ],
});

async function onRuntime<T>(label: string, run: (rt: TestRuntime) => Promise<T>): Promise<T> {
  return withTempDatabase(label, async (url) => {
    const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

    try {
      return await run(rt);
    } finally {
      await rt.close();
    }
  });
}

async function idle(rt: TestRuntime): Promise<void> {
  assertDone(await rt.runUntilIdle({ maxItems: 300 }));
}

/** Runs until nothing is due. A body that raised fails the test with the detail of its quarantine. */
async function idleWith<I, O, E>(rt: TestRuntime, run: DurableRunRef<I, O, E>): Promise<void> {
  await idle(rt);
  assert.equal(quarantineOf(assertOk(await rt.app.state(run)))?.detail, undefined);
}

type WatchEndInput = h.infer<typeof WATCH_END_INPUT>;

/** The facts that an end has; a fact that it has not is absent. */
type PresentFacts = Partial<EndFacts>;

const RETURNED: PresentFacts = {
  kind: "NOT_COMPLETED",
  reasonKind: "FAILED_OUTCOME_RETURNED",
  reasonCode: "FAILED_OUTCOME_RETURNED",
  causeCode: "INPUT_REFUSED",
};

const THREW: PresentFacts = { kind: "NOT_COMPLETED", reasonKind: "BUILT_IN_FAILURE", reasonCode: "UNHANDLED_EXCEPTION" };

const JOIN_NOT_MET: PresentFacts = {
  kind: "NOT_COMPLETED",
  reasonKind: "END_JOIN_NOT_MET",
  reasonCode: "END_JOIN_NOT_MET",
  notCompleted: ["only"],
};

/** Each end of a watched run with the answer of the wait. Only a declared error depends on the ref: a ref made from an id
 * alone knows no declaration, so it gives the error encoded. */
const ENDS: readonly (readonly [WatchEndInput, PresentFacts])[] = [
  [{ of: "TASK", by: "TYPED_REF", how: "RETURNS_FAILED_OUTCOME" }, RETURNED],
  [{ of: "TASK", by: "ID", how: "RETURNS_FAILED_OUTCOME" }, RETURNED],
  [{ of: "TASK", by: "TYPED_REF", how: "THROWS" }, THREW],
  [{ of: "TASK", by: "ID", how: "THROWS" }, THREW],
  [{ of: "TASK", by: "TYPED_REF", how: "DECLARES" }, { kind: "REJECTED" }],
  [{ of: "TASK", by: "ID", how: "DECLARES" }, { kind: "ENCODED_ERROR", errorCode: "REJECTED", errorData: '{"note":"from the task"}' }],
  [{ of: "FLOW", by: "TYPED_REF", how: "RETURNS_FAILED_OUTCOME" }, RETURNED],
  [{ of: "FLOW", by: "ID", how: "RETURNS_FAILED_OUTCOME" }, RETURNED],
  [{ of: "FLOW", by: "TYPED_REF", how: "DECLARES" }, { kind: "REJECTED" }],
  [{ of: "FLOW", by: "ID", how: "DECLARES" }, { kind: "ENCODED_ERROR", errorCode: "REJECTED", errorData: '{"note":"from the flow"}' }],
  [{ of: "GRAPH", by: "TYPED_REF", how: "DECLARES" }, JOIN_NOT_MET],
  [{ of: "GRAPH", by: "ID", how: "DECLARES" }, JOIN_NOT_MET],
];

describe("a wait of a durable function on the end of a run that failed", () => {
  test("gives how the run ended, for every kind of run, by a typed ref and by an id alone", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime("waits_ends", async (rt) => {
      const answers: (readonly [WatchEndInput, EndFacts])[] = [];

      for (const [input] of ENDS) {
        const started = assertOk(await rt.app.start(watchEnd, input));

        await idleWith(rt, started.run);
        answers.push([input, assertOk(await rt.app.wait(started.run, { maxWait: Duration.seconds(5) }))]);
      }

      assert.deepEqual(answers, ENDS);
    });
  });
});

describe("the change token of a wait in a durable function", () => {
  test("a state token of the app is the position after which the body waits, and skipped counts the changes between", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime("waits_state_token", async (rt) => {
      const target = assertOk(await rt.app.start(watched, { label: "a" })).run;

      await idle(rt);

      const seen = assertKind(await rt.app.waitChange(target, { maxWait: Duration.seconds(2) }), "SEEN");
      const input = { of: "STATE", run: target.id.toText(), token: seen.token.toText(), segments: 1, thenNewSegment: false } as const;
      const waiting = assertOk(await rt.app.start(watchChange, input)).run;

      await idleWith(rt, waiting);
      assert.equal(stateCodeText(assertOk(await rt.app.state(waiting)).state), "ACTIVE", "no change came after the token");

      assertDone(await rt.app.pause(target, { reason: "a change" }));
      await idle(rt);

      const next = assertOk(await rt.app.wait(waiting, { maxWait: Duration.seconds(5) }));

      assert.deepEqual([next.kind, next.skipped], ["SEEN", 0]);

      assertDone(await rt.app.resume(target, { reason: "a second change" }));

      const late = assertOk(await rt.app.start(watchChange, input)).run;

      await idleWith(rt, late);

      const skipped = assertOk(await rt.app.wait(late, { maxWait: Duration.seconds(5) }));

      assert.deepEqual([skipped.kind, skipped.skipped], ["SEEN", 1]);

      // The token of the body names the position that the app reads too: nothing changed after it.
      const token = assertOk(ChangeToken.parse(skipped.token ?? ""));
      const after = await rt.app.waitChange(target, { after: token, maxWait: Duration.milliseconds(200) });

      assert.equal(after.kind, "NO_CHANGE_YET", JSON.stringify(after));
    });
  });

  test("a token of another run answers TOKEN_OF_ANOTHER_RUN", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime("waits_other_token", async (rt) => {
      const target = assertOk(await rt.app.start(watched, { label: "a" })).run;
      const other = assertOk(await rt.app.start(watched, { label: "b" })).run;

      await idle(rt);

      const otherState = assertKind(await rt.app.waitChange(other, { maxWait: Duration.seconds(2) }), "SEEN");
      const otherValue = assertKind(await rt.app.waitPublished(other, STAGE, { maxWait: Duration.seconds(2) }), "SEEN");

      for (const [of, token] of [["STATE", otherState.token], ["PUBLISHED", otherValue.token]] as const) {
        const input = { of, run: target.id.toText(), token: token.toText(), segments: 1, thenNewSegment: false };
        const started = assertOk(await rt.app.start(watchChange, input)).run;

        await idleWith(rt, started);

        const answer = assertOk(await rt.app.wait(started, { maxWait: Duration.seconds(5) }));

        assert.deepEqual([answer.kind, answer.reason], ["NOT_READ", "TOKEN_OF_ANOTHER_RUN"], of);
      }
    });
  });

  test("a published token that a body saw crosses into the next segment, which waits for the next value", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime("waits_segment_token", async (rt) => {
      const target = assertOk(await rt.app.start(watched, { label: "a" })).run;

      await idle(rt);

      const input = { of: "PUBLISHED", run: target.id.toText(), token: undefined, segments: 1, thenNewSegment: true } as const;
      const started = assertOk(await rt.app.start(watchChange, input)).run;

      await idleWith(rt, started);
      assert.equal(stateCodeText(assertOk(await rt.app.state(started)).state), "ACTIVE", "the next segment waits for a new value");

      assertDone(await rt.app.signal(target, ADVANCE, { stage: 2 }));
      assertDone(await rt.app.signal(target, ADVANCE, { stage: 3 }));
      await idle(rt);

      const answer = assertOk(await rt.app.wait(started, { maxWait: Duration.seconds(5) }));

      assert.deepEqual([answer.kind, answer.segments], ["SEEN", 2]);
    });
  });
});
