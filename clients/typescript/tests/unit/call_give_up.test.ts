// The bound that one app call names for itself (`AppSendOptions.giveUpAfter`): its whole microseconds, its refusals,
// and its member in the wire metadata of the call (`give_up_after`, which the core reads beside `op` and `args`).

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { HorsiesDefect } from "../../horsies/src/defect.ts";
import { callGiveUpMicros, withCallGiveUp } from "../../horsies/src/v9/call_give_up.ts";
import { Duration } from "../../horsies/src/v9/units.ts";

const DECODER = new TextDecoder();
const ENCODER = new TextEncoder();

describe("callGiveUpMicros", () => {
  it("a call that names no bound keeps the bound of the app", () => {
    assert.equal(callGiveUpMicros(undefined), undefined);
  });

  it("gives the whole microseconds of the bound; zero is one try", () => {
    assert.equal(callGiveUpMicros(Duration.seconds(2)), 2_000_000);
    assert.equal(callGiveUpMicros(Duration.microseconds(0)), 0);
  });

  it("refuses a bound with a part below one microsecond", () => {
    const refused = callGiveUpMicros(Duration.microseconds(1.5));

    assert.ok(typeof refused === "object" && refused.kind === "NOT_WHOLE_MICROSECONDS", JSON.stringify(refused));
  });

  it("refuses a bound below zero", () => {
    assert.deepEqual(callGiveUpMicros(Duration.seconds(-1)), { kind: "NEGATIVE", micros: -1_000_000 });
  });
});

describe("withCallGiveUp", () => {
  it("adds the member give_up_after to the metadata object and keeps the values", () => {
    const values = new Uint8Array([1, 2, 3]);
    const call = { meta: ENCODER.encode(JSON.stringify({ op: "send_task", args: { a: 1 } })), values };
    const bounded = withCallGiveUp(call, 2_000_000);

    assert.deepEqual(JSON.parse(DECODER.decode(bounded.meta)), { op: "send_task", args: { a: 1 }, give_up_after: 2_000_000 });
    assert.equal(bounded.values, values);
  });

  it("a metadata that is not one JSON object with members is a defect of the encoder", () => {
    assert.throws(() => withCallGiveUp({ meta: ENCODER.encode("{}"), values: new Uint8Array() }, 1), HorsiesDefect);
    assert.throws(() => withCallGiveUp({ meta: ENCODER.encode("[1]"), values: new Uint8Array() }, 1), HorsiesDefect);
  });
});
