// `app.history` of a run whose end request lost its reason: the value codec of the app no longer has the key of the run.
// The event says that its reason is erased, and every other fact of the history stays readable.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  Definitions,
  Duration,
  EndRequest,
  Perennial,
  Queue,
  RunDeadline,
  TestRuntime,
  defineDurableFunction,
  h,
  implement,
  ok,
  type ValueCodec,
  ignore,
} from "../../perennial/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const waits = defineDurableFunction({
  name: "erased_reason_flow",
  version: 1,
  input: h.none(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.NO_DEADLINE,
  queue: Queue("erased_reason_q", { priority: 50 }),
});

const DEFINITIONS = Definitions({
  tasks: [],
  workflows: [
    implement(waits, async (ctx) => {
      ignore(await ctx.wait(EndRequest.arrival(),{ until: Duration.days(1) }));

      return ok(null);
    }),
  ],
});

/** A codec that turns each byte over. `keyIsGone`: the key of every value is destroyed. */
class ForgetfulCodec implements ValueCodec {
  keyIsGone = false;

  encode(data: Uint8Array): Uint8Array {
    return data.map((byte) => byte ^ 0xff);
  }

  decode(data: Uint8Array): Uint8Array | undefined {
    return this.keyIsGone ? undefined : data.map((byte) => byte ^ 0xff);
  }
}

describe("the history of a run whose value codec lost the key", () => {
  test("says that the reason of the end request is erased, and keeps every other fact", async () => {
    await withTempDatabase("erased_reason", async (url) => {
      const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));
      const codec = new ForgetfulCodec();
      const app = assertOk(Perennial.create(DEFINITIONS, { database: { url }, valueCodec: codec }));

      try {
        const { run } = assertKind(await app.start(waits, null), "STARTED");
        const requested = assertKind(await app.requestEnd(run, { reason: "wind down", window: Duration.hours(1) }), "END_REQUEST_RECORDED");

        /** The kind of each event of the history, and the window and the reason of its end requests. */
        const read = async () => {
          const { items } = assertKind(await app.history(run, { pageSize: 100 }), "FOUND").value;
          const requests = items.flatMap(({ event }) => (event.kind === "END_REQUESTED_EVENT" ? [[event.windowEndsAt, event.reason]] : []));

          return { kinds: items.map(({ event }) => event.kind), requests };
        };

        const readable = await read();

        assert.deepEqual(readable.requests, [[requested.windowEndsAt, "wind down"]]);

        codec.keyIsGone = true;

        assert.deepEqual(await read(), {
          kinds: readable.kinds,
          requests: [[requested.windowEndsAt, { kind: "END_REQUEST_REASON_ERASED" }]],
        });
      } finally {
        await app.close();
        await rt.close();
      }
    });
  });
});
