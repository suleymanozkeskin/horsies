// A send in the caller's transaction from a seat isolate: each core operation goes through the seat relay as plain
// data, and the main thread serves it on its own core; the caller's transaction stays in the isolate. The lane of each
// operation, the relay's bound, and a worker thread with no core.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import type { RelayAnswer, SeatOperationMap, SeatRelay } from "../../../horsies/src/app/core-access.ts";
import { sendInCoreOf, serveSendInSeatOperation, type SendInSeatOperation } from "../../../horsies/src/send-in/core.ts";
import { sendTaskIn } from "../../../horsies/src/send-in/send-in.ts";
import { operationLane } from "../../../horsies/src/seats/lanes.ts";
import { AddonOutsideMainThread } from "../../../horsies/src/thrown-errors.ts";
import { TASK_ID } from "../app/support.ts";
import {
  fakeSendInCore,
  fakeTransaction,
  PREPARED_SEND_IN,
  QUEUED,
  RELAY_FULL,
  receipt,
  REQUEST,
  SEND_IN_ROW,
  sendInHarness,
} from "./support.ts";

/** A relay that serves each send-in operation on `served` (the main thread's core) and records it. */
function servingRelay(): { readonly relay: SeatRelay; readonly sent: SendInSeatOperation[] } {
  const served = fakeSendInCore().core;
  const sent: SendInSeatOperation[] = [];

  const relay: SeatRelay = {
    request: async <A extends keyof SeatOperationMap>(area: A, operation: SeatOperationMap[A]["operation"]) => {
      assert.equal(area, "sendIn");

      // SAFETY: the assertion above checked that the area is `sendIn`, whose operation type this is.
      const sendIn = operation as SendInSeatOperation;

      sent.push(sendIn);

      // SAFETY: the reply of the `sendIn` area is the reply type of `A`, checked to be `sendIn` above.
      return { kind: "reply", reply: await serveSendInSeatOperation(served, sendIn) } as RelayAnswer<SeatOperationMap[A]["reply"]>;
    },
  };

  return { relay, sent };
}

describe("a send in the caller's transaction from a seat isolate", () => {
  test("the prepare, the row and the answer cross the relay; the statement runs in the isolate's transaction", async () => {
    const { relay, sent } = servingRelay();
    const { context } = sendInHarness();
    const { transaction, ran } = fakeTransaction();
    const outcome = await sendTaskIn({ ...context, core: sendInCoreOf({ kind: "seatRelay", relay }) }, { transaction, database: "core" }, receipt, { orderId: 1 }, {});

    assert.ok(outcome.ok);
    assert.equal(outcome.value.commandId.text, TASK_ID);
    assert.deepEqual(
      sent.map((operation) => operation.kind),
      ["prepare", "answer"],
    );
    assert.equal(ran.length, 1);
  });

  test("the relay at its bound is SEAT_RELAY_FULL, and nothing ran", async () => {
    const relay: SeatRelay = { request: async () => RELAY_FULL };
    const { context } = sendInHarness();
    const { transaction, ran } = fakeTransaction();
    const outcome = await sendTaskIn({ ...context, core: sendInCoreOf({ kind: "seatRelay", relay }) }, { transaction, database: "core" }, receipt, { orderId: 1 }, {});

    assert.ok(!outcome.ok);
    assert.equal(outcome.error.code, "SEAT_RELAY_FULL");
    assert.equal(ran.length, 0);
  });

  test("the answer of the row is answered at once; the other operations wait for I/O", () => {
    const request = { kind: "prepare", request: REQUEST, trace: { kind: "noCarrier" }, database: "core" } as const;
    const answer = { kind: "answer", row: SEND_IN_ROW } as const;

    assert.equal(operationLane({ area: "sendIn", operation: answer }), "answeredAtOnce");
    assert.equal(operationLane({ area: "sendIn", operation: request }), "waitsForIo");
    assert.equal(operationLane({ area: "sendIn", operation: { kind: "commandResult", commandId: TASK_ID } }), "waitsForIo");
    assert.equal(operationLane({ area: "sendIn", operation: { kind: "failure", database: "core", sqlState: { kind: "notADatabaseError" } } }), "waitsForIo");
  });

  test("the main thread serves each operation with a reply of its kind", async () => {
    const { core } = fakeSendInCore();

    assert.deepEqual(await serveSendInSeatOperation(core, { kind: "prepare", request: REQUEST, trace: { kind: "noCarrier" }, database: "core" }), {
      kind: "prepare",
      prepared: PREPARED_SEND_IN,
    });
    assert.deepEqual(await serveSendInSeatOperation(core, { kind: "answer", row: SEND_IN_ROW }), { kind: "answer", answer: QUEUED });
    assert.deepEqual(await serveSendInSeatOperation(core, { kind: "commandResult", commandId: TASK_ID }), {
      kind: "commandResult",
      read: { kind: "read", result: { kind: "commandNotRecorded" } },
    });
  });
});

test("a worker thread with no core throws AddonOutsideMainThread at each operation", async () => {
  const core = sendInCoreOf({ kind: "noCore" });

  await assert.rejects(core.prepare(REQUEST, { kind: "noCarrier" }, "core"), AddonOutsideMainThread);
  await assert.rejects(core.commandResult(TASK_ID), AddonOutsideMainThread);
});
