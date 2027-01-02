// A value codec may write its answers into one buffer that it keeps, and it may give the memory of an answer away after its
// call. The core copies each answer before JavaScript goes on, so each stored value is the one that its call produced. Needs
// the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Definitions, defineTask, Duration, h, implement, ok, Perennial, Retention, Retry, TestRuntime, type ValueCodec } from "../../perennial/src/index.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

requireDevAddon();

const TASK = defineTask({ name: "reused_buffer", input: h.string(), output: h.none(), timeout: Duration.seconds(30), retry: Retry.none(), execution: "SHARED_ASYNC", retention: Retention.days(1) });
const DEFINITIONS = Definitions({ tasks: [implement(TASK, async () => ok(null))] });
const AT_ONCE = 64;
const ROUNDS = 4;

// A long value makes the copy take longer than the start of the next call.
const REPEATS = 16_384;

/** A codec that writes each encoded value into one buffer, which the next call writes again. */
function codecOfOneBuffer(): ValueCodec {
  const output = new Uint8Array(1 << 20);

  return {
    encode(data) {
      output.set(data);

      return output.subarray(0, data.length);
    },
    decode(data) {
      return data;
    },
  };
}

/** A codec that detaches the buffer of each encoded value as soon as its call returned. */
function codecThatGivesItsBufferAway(): ValueCodec {
  return {
    encode(data) {
      const output = new Uint8Array(data);

      queueMicrotask(() => {
        structuredClone(output.buffer, { transfer: [output.buffer] });
      });

      return output;
    },
    decode(data) {
      return data;
    },
  };
}

describe("the memory of an answer of a value codec", () => {
  for (const { name, codec } of [
    { name: "one buffer for each call", codec: codecOfOneBuffer },
    { name: "a buffer that is detached after its call", codec: codecThatGivesItsBufferAway },
  ]) {
    test(`with ${name}, each stored value is the one that its call produced`, async () => {
      await withTempDatabase("codec_buffer", async (databaseUrl) => {
        // The test runtime installs the schema that the client with the codec works on.
        const runtime = assertOk(await TestRuntime.create(DEFINITIONS, { url: databaseUrl }));
        const app = assertOk(Perennial.create(DEFINITIONS, { database: { url: databaseUrl }, valueCodec: codec() }));

        try {
          let wrong = 0;

          for (let round = 0; round < ROUNDS; round += 1) {
            const inputs = Array.from({ length: AT_ONCE }, (_, at) => String.fromCodePoint(65 + (at % 26)).repeat(REPEATS) + String(round * AT_ONCE + at));
            const sent = await Promise.all(inputs.map((input) => app.send(TASK, input)));

            for (const [at, outcome] of sent.entries()) {
              // A stored value of mixed bytes can also be one that does not read.
              const stored = await app.input(assertKind(outcome, "SENT").run);

              if (stored.kind !== "FOUND" || stored.value !== inputs[at]) {
                wrong += 1;
              }
            }
          }

          assert.equal(wrong, 0, `${wrong} of ${AT_ONCE * ROUNDS} stored inputs are not those of their calls`);
        } finally {
          await app.close();
          await runtime.close();
        }
      });
    });
  }
});
