// `app.repeat` of a signal-or-start with no dedup key whose reply was lost, for the lost outcome and for its stored text.
// The test runtime commits the first call and loses each of its replies (`loseReplyUntilGiveUp`).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  Definitions,
  Duration,
  Once,
  RunDeadline,
  TestRuntime,
  defineDurableFunction,
  defineSignal,
  h,
  implement,
  ok,
  parseLostCall,
} from "../../perennial/src/index.ts";
import { LOST_REPLY_GIVE_UP } from "../support/give_up_bounds.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const nudge = defineSignal({ name: "rsos_nudge", payload: h.object({ value: h.int() }), bufferLimit: 4 });

const waiting = defineDurableFunction({
  name: "rsos_waiting",
  version: 1,
  input: h.object({ n: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  signals: [nudge],
});

const DEFINITIONS = Definitions({ workflows: [implement(waiting, async (_ctx, input) => ok(input.n))] });

async function onRuntime(body: (rt: TestRuntime) => Promise<void>): Promise<void> {
  await withTempDatabase("rsos", async (url) => {
    const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url, giveUpAfter: LOST_REPLY_GIVE_UP }));

    try {
      await body(rt);
    } finally {
      await rt.close();
    }
  });
}

/** Calls with the key `key` and loses the reply of the committed call. */
async function lostCall(rt: TestRuntime, key: Once, value: number) {
  rt.loseReplyUntilGiveUp("SIGNAL_OR_START");

  const lost = assertKind(await rt.app.signalOrStart(waiting, { n: 1 }, nudge, { value }, { key }), "MAYBE_SIGNALED_OR_STARTED");

  assert.equal(lost.reason.retry, "ONLY_AS_REPEAT");

  return lost;
}

describe("the repeat of a signal-or-start with no dedup key", () => {
  test("answers STARTED_WITH_SIGNAL when the first call started its run, for the lost outcome and for its text", async () => {
    await onRuntime(async (rt) => {
      const lost = await lostCall(rt, Once.forever("rsos-started"), 7);
      const parsed = assertKind(assertOk(parseLostCall(lost.toText())), "MAYBE_SIGNALED_OR_STARTED");
      const repaired = assertKind(await rt.app.repeat(lost), "STARTED_WITH_SIGNAL");
      const fromText = assertKind(await rt.app.repeat(parsed), "STARTED_WITH_SIGNAL");

      assert.deepEqual([repaired.run.id.toText(), fromText.run.id.toText()], [lost.run.id.toText(), lost.run.id.toText()]);
      // The run holds the signal once.
      assert.deepEqual([repaired.sent.delivery, repaired.sent.buffered], ["BUFFERED", 1]);
    });
  });

  test("answers SIGNALED_OPEN_RUN with the run of the key when the first call signaled it", async () => {
    await onRuntime(async (rt) => {
      const key = Once.forever("rsos-open");
      const first = assertKind(await rt.app.signalOrStart(waiting, { n: 1 }, nudge, { value: 1 }, { key }), "STARTED_WITH_SIGNAL");
      const lost = await lostCall(rt, key, 2);
      const parsed = assertKind(assertOk(parseLostCall(lost.toText())), "MAYBE_SIGNALED_OR_STARTED");
      const repaired = assertKind(await rt.app.repeat(lost), "SIGNALED_OPEN_RUN");
      const fromText = assertKind(await rt.app.repeat(parsed), "SIGNALED_OPEN_RUN");

      // `lost.run` is the run that a start would have made. The signal went to the run of the key.
      assert.notEqual(lost.run.id.toText(), first.run.id.toText());
      assert.deepEqual([repaired.run.id.toText(), fromText.run.id.toText()], [first.run.id.toText(), first.run.id.toText()]);
      // The run holds the two signals of the two calls.
      assert.deepEqual([repaired.sent.delivery, repaired.sent.buffered], ["BUFFERED", 2]);
    });
  });

  test("answers MAYBE_SIGNALED_OR_STARTED with the text of the first call when its own reply is lost too", async () => {
    await onRuntime(async (rt) => {
      const lost = await lostCall(rt, Once.forever("rsos-again"), 7);

      rt.loseReplyUntilGiveUp("REPEAT");

      const lostAgain = assertKind(await rt.app.repeat(lost), "MAYBE_SIGNALED_OR_STARTED");

      assert.equal(lostAgain.reason.kind, "LOST_REPLY");
      assert.equal(lostAgain.run.id.toText(), lost.run.id.toText());
    });
  });
});
