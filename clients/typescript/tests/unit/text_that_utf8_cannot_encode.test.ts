// A text with a lone surrogate (half of a UTF-16 pair) has no UTF-8 bytes. JSON can write it as an escape, and no reader takes
// that escape. So the client refuses such a text in every value, before anything is stored: a stored one would end a run as
// completed with a value that nobody can read. No database. The ids need the addon: set PERENNIAL_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { OutcomeLedger } from "../../perennial/src/api/outcomes.ts";
import { encodeDurableResultToNativeAnswer, encodeTaskResultToNativeAnswer } from "../../perennial/src/engine/app.ts";
import { defineDurableFunction, defineError, definePublishedValue, defineSignal, defineTask, Retention, RunDeadline } from "../../perennial/src/engine/definitions.ts";
import { makeWorkflowRunIdFromUuid } from "../../perennial/src/engine/ids.ts";
import { err, ok } from "../../perennial/src/engine/results.ts";
import { decodeSchemaBytes, encodeSchemaBytes, h } from "../../perennial/src/engine/schema.ts";
import type { Schema, WorkflowContext } from "../../perennial/src/engine/types.ts";
import { Duration } from "../../perennial/src/engine/units.ts";
import { scriptedContext } from "../support/fake_durable_core.ts";

const LONE = "a\ud800b";
const PAIR = "a\u{1F600}b";

/** A refused case: its name, the encode of its value, and the place that the refusal names. */
type Case = readonly [name: string, encode: () => ReturnType<typeof encodeSchemaBytes>, place: string];

/** The case of a value that fits the type of its schema: only its text is refused. */
function refusedCase<T>(name: string, schema: Schema<T>, value: NoInfer<T>, place: string): Case {
  return [name, () => encodeSchemaBytes(schema, value), place];
}

const VALUES: readonly Case[] = [
  refusedCase("a text", h.string(), LONE, "$: "),
  refusedCase("a low half alone", h.string(), "\udc00", "$: "),
  refusedCase("a member of an object", h.object({ note: h.string() }), { note: LONE }, "$.note: "),
  refusedCase("an item of an array", h.array(h.string()), ["fits", LONE], "$[1]: "),
  refusedCase("a text in a JSON value", h.json(), { a: [1, LONE] }, "$[entry 0][1]: "),
  refusedCase("a key in a JSON value", h.json(), { a: { [LONE]: 1 } }, "$[entry 0]: "),
  refusedCase("a value of a map", h.map(h.string()), new Map([["k", LONE]]), "$[entry 0]: "),
  refusedCase("a key of a map", h.map(h.int()), new Map([[LONE, 1]]), "$: "),
];

describe("a value with a text that UTF-8 cannot encode", () => {
  for (const [name, encode, place] of VALUES) {
    test(`${name}: the refusal names the place`, () => {
      const encoded = encode();

      assert.equal(encoded.ok, false);
      assert.equal(!encoded.ok && encoded.error.kind, "VALUE_NOT_STORABLE");
      assert.ok(!encoded.ok && encoded.error.message.startsWith(place), encoded.ok ? "accepted" : encoded.error.message);
      assert.match(encoded.ok ? "" : encoded.error.message, /UTF-8 can encode/u);
    });
  }

  test("a full pair is one character, in a text and in a key", () => {
    const schema = h.json();
    const value = { [PAIR]: [PAIR] };
    const encoded = encodeSchemaBytes(schema, value);

    assert.ok(encoded.ok);
    assert.deepEqual(decodeSchemaBytes(schema, encoded.value), { ok: true, value });
  });
});

const Refused = defineError("NOTE_REFUSED", h.object({ note: h.string() }));

describe("a body that returns a text that UTF-8 cannot encode", () => {
  test("a task ends with RETURN_VALUE_NOT_STORABLE and stores no value", () => {
    const ends = {
      "the return value": encodeTaskResultToNativeAnswer(ok(LONE), h.string(), [], new OutcomeLedger()),
      "the data of a declared error": encodeTaskResultToNativeAnswer(err(Refused({ note: LONE })), h.string(), [Refused], new OutcomeLedger()),
    };

    for (const [what, end] of Object.entries(ends)) {
      assert.deepEqual([what, end.kind, end.errorCode, end.output, end.errorData ?? null], [what, "DECLARED_ERROR", "RETURN_VALUE_NOT_STORABLE", undefined, null]);
    }
  });

  test("a durable function ends with a refused return, so its run is held with that reason and does not complete", () => {
    const ledger = scriptedContext("flow").ctx.ledger;

    for (const returned of [ok(LONE), err(Refused({ note: LONE }))]) {
      const end = encodeDurableResultToNativeAnswer(returned, h.string(), [Refused], ledger);

      assert.deepEqual([end.kind, end.errorCode], ["RETURN_REFUSED", "RETURN_VALUE_NOT_STORABLE"]);
      assert.match(end.message ?? "", /UTF-8 can encode/u);
    }
  });
});

const NOTE = definePublishedValue({ name: "note", value: h.string() });
const SAY = defineSignal({ name: "say", payload: h.string(), bufferLimit: 4 });

const letter = defineTask({
  name: "letter",
  input: h.string(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(5),
});

const listener = defineDurableFunction({
  name: "listener",
  version: 1,
  input: h.none(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(1)),
  retention: Retention.days(7),
  signals: [SAY],
  published: [NOTE],
});

const listenerRun = listener.ref(makeWorkflowRunIdFromUuid("01990000-0000-7000-8000-000000000001"));

type Call = (ctx: WorkflowContext) => Promise<unknown>;

describe("a call of a durable function with a text that UTF-8 cannot encode", () => {
  const answered: Readonly<Record<string, readonly [call: Call, kind: string, code: string]>> = {
    send: [(ctx) => ctx.send(letter, LONE), "NOT_SENT", "INPUT_REFUSED"],
    signal: [(ctx) => ctx.signal(listenerRun, SAY, LONE), "NOT_SIGNALED", "PAYLOAD_REFUSED"],
  };

  for (const [name, [call, kind, code]] of Object.entries(answered)) {
    test(`${name} answers ${kind} with ${code}, and the core gets no call`, async () => {
      const { ctx, calls } = scriptedContext("caller");
      // SAFETY: both calls answer a failed outcome with an `InvalidCall` reason here; a comparison refuses another shape.
      const outcome = (await call(ctx)) as { readonly kind: string; readonly reason?: { readonly code?: string } };

      assert.deepEqual([outcome.kind, outcome.reason?.code, calls.length], [kind, code, 0]);
    });
  }

  for (const [name, call] of [
    ["publish", (ctx) => ctx.publish(NOTE, LONE)],
    ["runStep", (ctx) => ctx.runStep(letter, LONE)],
  ] as const satisfies readonly (readonly [string, Call])[]) {
    test(`${name} is a defect of the body, and the core gets no call`, async () => {
      const { ctx, calls } = scriptedContext("caller");

      await assert.rejects(call(ctx), /UTF-8 can encode/u);
      assert.equal(calls.length, 0);
    });
  }
});
