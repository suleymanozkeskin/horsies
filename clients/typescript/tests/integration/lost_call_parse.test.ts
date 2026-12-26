// A lost call read back from its text carries the definition of its runs: the name of a task, or the name, version
// and form of a workflow. The texts come from real lost replies of the test runtime (`loseReplyUntilGiveUp`).

import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { describe, test } from "node:test";

import {
  Definitions,
  Duration,
  Once,
  Queue,
  TestRuntime,
  defineDurableFunction,
  defineError,
  defineSignal,
  defineTask,
  err,
  h,
  implement,
  ok,
  parseLostCall,
} from "../../horsies/src/index.ts";
import type { Horsies as HorsiesApp, Repeatable } from "../../horsies/src/index.ts";
import { DEFAULT_GIVE_UP_SETTINGS, LOST_REPLY_GIVE_UP } from "../support/give_up_bounds.ts";
import type { GiveUpSettings } from "../support/give_up_bounds.ts";
import { withTempDatabase } from "../support/pg.ts";
import { assertDone } from "../support/outcomes.ts";

const QUEUE = Queue("lost_parse_q", { priority: 50 });
const Boom = defineError("LOST_PARSE_BOOM");

const echo = defineTask({
  name: "lost_parse_echo",
  input: h.object({ text: h.string() }),
  output: h.object({ text: h.string() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: QUEUE,
});

const echoBody = implement(echo, async (_attempt, input) => ok({ text: input.text }));

const refuses = defineTask({
  name: "lost_parse_refuses",
  input: h.object({ text: h.string() }),
  output: h.object({ text: h.string() }),
  errors: [Boom],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: QUEUE,
});

const refusesBody = implement(refuses, async () => err(Boom()));

const nudge = defineSignal({ name: "lost_parse_nudge", payload: h.object({ note: h.string() }), bufferLimit: 8 });

const flow = defineDurableFunction({
  name: "lost_parse_flow",
  version: 3,
  input: h.object({ id: h.string() }),
  output: h.object({ id: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: null,
  queue: QUEUE,
  signals: [nudge],
});

const flowBody = implement(flow, async (_ctx, input) => ok({ id: input.id }));

/** The next version of `flow`, as a program with new code declares it. */
const newerFlow = defineDurableFunction({
  name: "lost_parse_flow",
  version: 4,
  input: h.object({ id: h.string() }),
  output: h.object({ id: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: null,
  queue: QUEUE,
  signals: [nudge],
});

const otherFlow = defineDurableFunction({
  name: "lost_parse_other_flow",
  version: 1,
  input: h.object({ id: h.string() }),
  output: h.object({ id: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: null,
  queue: QUEUE,
});

const otherFlowBody = implement(otherFlow, async (_ctx, input) => ok({ id: input.id }));

const DEFINITIONS = Definitions({
  tasks: [echoBody, refusesBody],
  workflows: [flowBody, otherFlowBody],
});

async function withApp(
  label: string,
  body: (app: HorsiesApp, rt: TestRuntime) => Promise<void>,
  settings: GiveUpSettings = { giveUpAfter: LOST_REPLY_GIVE_UP },
): Promise<void> {
  await withTempDatabase(label, async (url) => {
    const created = await TestRuntime.create(DEFINITIONS, { url, ...settings });

    assert.equal(created.kind, "OK");

    if (created.kind !== "OK") {
      return;
    }

    try {
      await body(created.value.app, created.value);
    } finally {
      await created.value.close();
    }
  });
}

const CHECKSUM_DOMAIN = Buffer.from("horsies.text_form.v1\0", "utf8");

/** The same text with another format version in its header and a checksum that matches the new header. */
function withFormatVersion(text: string, version: number): string {
  const underscore = text.indexOf("_");
  const raw = Buffer.from(text.slice(underscore + 1), "base64url");
  const content = Buffer.from(raw.subarray(0, raw.length - 4));

  content[0] = version;

  const digest = createHash("sha256").update(CHECKSUM_DOMAIN).update(content).digest();

  return `${text.slice(0, underscore + 1)}${Buffer.concat([content, digest.subarray(0, 4)]).toString("base64url")}`;
}

/** The format version in the header of a lost-call text: the first byte behind its prefix. */
function formatVersionOf(text: string): number {
  return Buffer.from(text.slice(text.indexOf("_") + 1), "base64url").readUInt8(0);
}

function parsed(text: string): { readonly kind: string; readonly run?: any; readonly runs?: any; toText(): string } {
  const read = parseLostCall(text);

  assert.equal(read.kind, "OK");

  if (read.kind !== "OK") {
    throw new Error("the text was refused");
  }

  // SAFETY: the test reads the run fields of the outcome kind that it expects.
  return read.value as never;
}

/** The `already...` facts of a repaired write. */
function alreadyFacts(outcome: unknown): readonly boolean[] {
  // SAFETY: the outcome of a repeat; the switch below reads the fields of each kind that it names and refuses every other.
  const repaired = outcome as { readonly kind: string; readonly alreadySent: boolean; readonly alreadyStarted: boolean; readonly alreadyRerun: boolean; readonly answers: readonly unknown[] };

  switch (repaired.kind) {
    case "SENT":
      return [repaired.alreadySent];
    case "STARTED":
      return [repaired.alreadyStarted];
    case "RERUN":
      return [repaired.alreadyRerun];
    case "BATCH_SENT":
    case "BATCH_STARTED":
      return repaired.answers.flatMap((answer) => alreadyFacts(answer));
    default:
      throw new Error(`the repeat did not repair the call: ${JSON.stringify(outcome)}`);
  }
}

describe("a lost call read back from its text", () => {
  test("a lost send has the name of its task, typed and untyped", async () => {
    await withApp("send", async (app, rt) => {
      rt.loseReplyUntilGiveUp("SEND");

      const lost = await app.send(echo, { text: "a" });

      assert.equal(lost.kind, "MAYBE_SENT");

      if (lost.kind !== "MAYBE_SENT") {
        return;
      }

      const text = lost.toText();
      const untyped = parsed(text);

      assert.equal(untyped.kind, "MAYBE_SENT");
      assert.equal(untyped.run.id.toText(), lost.run.id.toText());
      assert.equal(untyped.run.taskName, "lost_parse_echo");
      assert.equal(untyped.toText(), text);

      const typed = echo.parseLostSend(text);

      assert.equal(typed.kind, "OK");

      if (typed.kind === "OK") {
        assert.equal(typed.value.run.id.toText(), lost.run.id.toText());
        assert.equal(typed.value.run.taskName, "lost_parse_echo");
      }

      const another = refuses.parseLostSend(text);

      assert.equal(another.kind, "ERR");

      if (another.kind === "ERR") {
        assert.equal(another.error.code, "TEXT_OF_ANOTHER_DEFINITION");
      }
    });
  });

  test("a lost send batch has every run with the name of its task", async () => {
    await withApp("batch", async (app, rt) => {
      rt.loseReplyUntilGiveUp("SEND_BATCH");

      const lost = await app.sendBatch(echo, [{ input: { text: "a" } }, { input: { text: "b" } }]);

      assert.equal(lost.kind, "MAYBE_BATCH_SENT");

      if (lost.kind !== "MAYBE_BATCH_SENT") {
        return;
      }

      const read = parsed(lost.toText());

      assert.deepEqual(
        read.runs.map((run: { id: { toText(): string } }) => run.id.toText()),
        lost.runs.map((run) => run.id.toText()),
      );
      assert.deepEqual(new Set(read.runs.map((run: { taskName: string }) => run.taskName)), new Set(["lost_parse_echo"]));
    });
  });

  test("a lost start has the name, version and form of its workflow", async () => {
    await withApp("start", async (app, rt) => {
      rt.loseReplyUntilGiveUp("START");

      const lost = await app.start(flow, { id: "1" });

      assert.equal(lost.kind, "MAYBE_STARTED");

      if (lost.kind !== "MAYBE_STARTED") {
        return;
      }

      const read = parsed(lost.toText());

      assert.equal(read.run.id.toText(), lost.run.id.toText());
      assert.equal(read.run.workflowName, "lost_parse_flow");
      assert.equal(read.run.workflowVersion, 3);
      assert.equal(read.run.form, "DURABLE_FUNCTION");

      const typed = flow.parseLostStart(lost.toText());

      assert.equal(typed.kind, "OK");

      for (const another of [otherFlow.parseLostStart(lost.toText()), newerFlow.parseLostStart(lost.toText())]) {
        assert.equal(another.kind, "ERR");

        if (another.kind === "ERR") {
          assert.equal(another.error.code, "TEXT_OF_ANOTHER_DEFINITION");
        }
      }
    });
  });

  test("a lost signal reads back as a lost signal", async () => {
    await withApp("signal", async (app, rt) => {
      const started = await app.start(flow, { id: "1" });

      assert.equal(started.kind, "STARTED");

      if (started.kind !== "STARTED") {
        return;
      }

      rt.loseReplyUntilGiveUp("SIGNAL");

      const lost = await app.signal(started.run, nudge, { note: "x" });

      assert.equal(lost.kind, "MAYBE_SIGNALED");

      if (lost.kind !== "MAYBE_SIGNALED") {
        return;
      }

      const read = parsed(lost.toText());

      assert.equal(read.kind, "MAYBE_SIGNALED");
      assert.equal(read.toText(), lost.toText());
    });
  });

  test("a lost signal-or-start has the name, version and form of its workflow", async () => {
    await withApp("signal_or_start", async (app, rt) => {
      rt.loseReplyUntilGiveUp("SIGNAL_OR_START");

      const lost = await app.signalOrStart(flow, { id: "1" }, nudge, { note: "x" }, { key: Once.forever("lost-parse") });

      assert.equal(lost.kind, "MAYBE_SIGNALED_OR_STARTED");

      if (lost.kind !== "MAYBE_SIGNALED_OR_STARTED") {
        return;
      }

      const read = parsed(lost.toText());

      assert.equal(read.kind, "MAYBE_SIGNALED_OR_STARTED");

      if (read.kind !== "MAYBE_SIGNALED_OR_STARTED") {
        return;
      }

      assert.equal(read.run.id.toText(), lost.run.id.toText());
      assert.deepEqual([read.run.workflowName, read.run.workflowVersion, read.run.form], ["lost_parse_flow", 3, "DURABLE_FUNCTION"]);
    });
  });

  test("a lost rerun has the name of its task", async () => {
    await withApp("rerun", async (app, rt) => {
      const sent = await app.send(refuses, { text: "a" });

      assert.equal(sent.kind, "SENT");

      if (sent.kind !== "SENT") {
        return;
      }

      assertDone(await rt.runUntilIdle({ maxItems: 200 }));
      rt.loseReplyUntilGiveUp("RERUN");

      const lost = await app.rerun(sent.run, { reason: "again" });

      assert.equal(lost.kind, "MAYBE_RERUN");

      if (lost.kind !== "MAYBE_RERUN") {
        return;
      }

      const read = parsed(lost.toText());

      assert.equal(read.run.id.toText(), lost.run.id.toText());
      assert.equal(read.run.taskName, "lost_parse_refuses");
    });
  });

  test("a repeat of a committed call answers what the first call answered, for the lost outcome and for its text", async () => {
    // The first call committed and its reply was lost. No key named an earlier run, so no `already...` fact is true.
    await withApp("repeat", async (app, rt) => {
      const failed = await app.send(refuses, { text: "a" });
      const stopped = await app.start(flow, { id: "1" });

      assert.ok(failed.kind === "SENT" && stopped.kind === "STARTED");
      assert.equal((await app.cancel(stopped.run, { runningSteps: "STOP_RUNNING_STEPS", reason: "a source to rerun" })).kind, "APPLIED");
      assertDone(await rt.runUntilIdle({ maxItems: 200 }));

      const calls = [
        ["SEND", () => app.send(echo, { text: "a" })],
        ["SEND_BATCH", () => app.sendBatch(echo, [{ input: { text: "a" } }, { input: { text: "b" } }])],
        ["START", () => app.start(flow, { id: "2" })],
        ["START_BATCH", () => app.startBatch(flow, [{ input: { id: "3" } }, { input: { id: "4" } }])],
        ["RERUN", () => app.rerun(failed.run, { reason: "again" })],
        ["RERUN", () => app.rerun(stopped.run, { reason: "again" })],
      ] as const;

      for (const [call, write] of calls) {
        rt.loseReplyUntilGiveUp(call);

        const lost = await write();

        assert.ok("toText" in lost, `${call}: ${lost.kind}`);

        for (const maybe of [lost, parsed(lost.toText())]) {
          // SAFETY: a lost reply of an unkeyed write gives the `MAYBE_...` outcome of its verb, which `repeat` takes.
          const repaired = await app.repeat(maybe as Repeatable<object>);

          assert.deepEqual(alreadyFacts(repaired), alreadyFacts(repaired).map(() => false), `${call}: ${JSON.stringify(repaired)}`);
        }
      }
    });
  });

  test("a fault that never happened is a defect at the end of the runtime, and a fault that happened is none", async () => {
    await assert.rejects(
      withApp("fault_not_met", async (app, rt) => {
        rt.crashAt("AFTER_QUARANTINE_COMMIT");
        rt.loseNextReply("SIGNAL");
        assert.equal((await app.send(echo, { text: "a" })).kind, "SENT");
      }),
      /HorsiesDefect.*crash point AFTER_QUARANTINE_COMMIT; no SIGNAL call lost its reply/u,
    );
    // The repair of a reply that is lost once needs time inside the bound, so this runtime has the default bound.
    await withApp("fault_met", async (app, rt) => {
      rt.loseNextReply("SEND");
      assert.equal((await app.send(echo, { text: "a" })).kind, "SENT");
    }, DEFAULT_GIVE_UP_SETTINGS);
  });

  test("a text of an older format version is malformed, of a newer one is from a newer format", async () => {
    await withApp("version", async (app, rt) => {
      rt.loseReplyUntilGiveUp("SEND");

      const lost = await app.send(echo, { text: "a" });

      assert.equal(lost.kind, "MAYBE_SENT");

      if (lost.kind !== "MAYBE_SENT") {
        return;
      }

      // The versions on both sides of the one that this core writes: the test names no version number, so a
      // raise of the format version does not change it.
      const current = formatVersionOf(lost.toText());
      const older = parseLostCall(withFormatVersion(lost.toText(), current - 1));

      assert.equal(older.kind, "ERR");

      if (older.kind === "ERR") {
        assert.equal(older.error.code, "TEXT_FORM_MALFORMED");
      }

      const newer = parseLostCall(withFormatVersion(lost.toText(), current + 1));

      assert.equal(newer.kind, "ERR");

      if (newer.kind === "ERR") {
        assert.equal(newer.error.code, "TEXT_FROM_NEWER_FORMAT");
      }
    });
  });
});
