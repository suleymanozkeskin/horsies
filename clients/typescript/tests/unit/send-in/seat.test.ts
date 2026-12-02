// A send in the caller's transaction from a seat isolate: each core operation goes through the seat relay as plain
// data, and the main thread serves it on its own core; the caller's transaction stays in the isolate. The lane of each
// operation; the admission of a send, which holds a place of the relay until the send ends, so the answer of the row
// and the failure of the statement go past a full relay; the relay's bounds before the statement; a worker thread with
// no core.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import type { CallerTransaction } from "../../../horsies/src/caller/caller.ts";
import { type SendInAddonCalls, type SendInRecheckArgs, sendInCoreOf, serveSendInSeatOperation } from "../../../horsies/src/send-in/core.ts";
import { sendTaskIn } from "../../../horsies/src/send-in/send-in.ts";
import { operationLane } from "../../../horsies/src/seats/lanes.ts";
import type { SeatToMain } from "../../../horsies/src/seats/protocol.ts";
import { IsolateRelay } from "../../../horsies/src/seats/relay.ts";
import { SeatRelayCode } from "../../../horsies/src/_catalog/task_send.ts";
import { AddonOutsideMainThread, ClientDefect } from "../../../horsies/src/thrown-errors.ts";
import { TASK_ID } from "../app/support.ts";
import { TEST_RELAY_BOUNDS } from "../seats/support.ts";
import {
  fakeAddonCalls,
  fakeTransaction,
  OTHER_INSTALLATION_ANSWER,
  PREPARED_SEND_IN,
  QUEUED,
  receipt,
  REQUEST,
  ROW,
  SEND_IN_ROW,
  sendInHarness,
  TRACE,
} from "./support.ts";

/** The recheck after a statement that found another installation id. */
const SEND_IN_RECHECK: SendInRecheckArgs = {
  request: REQUEST,
  trace: TRACE,
  found: { kind: "notRecorded" },
  database: "core",
};

const { opsInFlight: IN_FLIGHT, opsWaiting: WAITING } = TEST_RELAY_BOUNDS;

/** A task read that the main thread of the tests never answers: it holds a place of the I/O bounds. */
const TASK_INFO = { kind: "taskInfo", taskId: TASK_ID } as const;

/** A prepare of a plain send that the main thread of the tests never answers: it holds a place of the prepares. */
const PREPARE_SEND = {
  kind: "prepareSend",
  taskName: "send_receipt",
  facts: { retention: { kind: "queueOrDefault" }, deadline: { kind: "noDeadline" }, inputBytes: 7 },
} as const;

/**
 * A relay of a seat isolate whose main thread serves each send-in operation on fake addon calls, one microtask after
 * its post, and never answers an operation of another area. `posts` holds the kind of each posted send-in operation.
 */
function servingRelay(served: SendInAddonCalls = fakeAddonCalls()): { readonly relay: IsolateRelay; readonly posts: string[] } {
  const posts: string[] = [];

  const relay: IsolateRelay = new IsolateRelay((message: SeatToMain) => {
    if (message.kind !== "op") {
      return;
    }

    if (message.request.area === "sendIn") {
      const operation = message.request.operation;

      posts.push(`sendIn ${operation.kind}`);

      void serveSendInSeatOperation(served, operation).then((reply) => {
        relay.settle(message.requestId, { kind: "reply", reply: { area: "sendIn", reply } });
      });
    }
  }, TEST_RELAY_BOUNDS);

  return { relay, posts };
}

/** Fill every bound of `relay` but the admitted sends: in-flight and waiting operations, and prepares. */
function fillRelay(relay: IsolateRelay): void {
  for (let index = 0; index < IN_FLIGHT + WAITING; index += 1) {
    void relay.request("sends", TASK_INFO);
  }

  for (let index = 0; index < WAITING; index += 1) {
    void relay.request("sends", PREPARE_SEND);
  }

  assert.deepEqual(relay.size(), { inFlight: IN_FLIGHT, waiting: WAITING, sent: IN_FLIGHT + WAITING });
}

/** A transaction whose statement fills `relay` while it runs, then answers `answer`. */
function fillingTransaction(relay: IsolateRelay, answer: Awaited<ReturnType<CallerTransaction["queryOne"]>>): CallerTransaction {
  return {
    queryOne: async () => {
      fillRelay(relay);

      return answer;
    },
  };
}

describe("a send in the caller's transaction from a seat isolate", () => {
  test("the prepare, the row and the answer cross the relay; the statement runs in the isolate's transaction", async () => {
    const { relay, posts } = servingRelay();
    const { context } = sendInHarness();
    const { transaction, ran } = fakeTransaction();
    const outcome = await sendTaskIn({ ...context, core: sendInCoreOf({ kind: "seatRelay", relay }) }, { transaction, database: "core" }, receipt, { orderId: 1 }, {});

    assert.ok(outcome.ok);
    assert.equal(outcome.value.commandId.text, TASK_ID);
    assert.deepEqual(posts, ["sendIn prepare", "sendIn answer"]);
    assert.equal(ran.length, 1);
    assert.equal(relay.admitted(), 0);
  });

  test("the answer of the row goes past a relay that filled during the statement: Queued", async () => {
    const { relay, posts } = servingRelay();
    const { context } = sendInHarness();
    const transaction = fillingTransaction(relay, { ok: true, value: ROW });
    const outcome = await sendTaskIn({ ...context, core: sendInCoreOf({ kind: "seatRelay", relay }) }, { transaction, database: "core" }, receipt, { orderId: 1 }, {});

    assert.ok(outcome.ok, JSON.stringify(outcome));
    assert.equal(posts.at(-1), "sendIn answer");
    assert.equal(relay.admitted(), 0);
  });

  test("the failure of the statement goes past a relay that filled during the statement: the core's ABORTED", async () => {
    const { relay, posts } = servingRelay();
    const { context } = sendInHarness();

    const transaction = fillingTransaction(relay, {
      ok: false,
      error: { kind: "driverFailed", driverError: new Error("gone"), sqlState: { kind: "notADatabaseError" } },
    });

    const outcome = await sendTaskIn({ ...context, core: sendInCoreOf({ kind: "seatRelay", relay }) }, { transaction, database: "core" }, receipt, { orderId: 1 }, {});

    assert.ok(!outcome.ok && outcome.error.kind === "statementFailed", JSON.stringify(outcome));
    assert.equal(outcome.error.transactionAfter, "ABORTED");
    assert.equal(posts.at(-1), "sendIn failure");
    assert.equal(relay.admitted(), 0);
  });

  test("the recheck after a row goes past a relay that filled during the statement: the refusal stands", async () => {
    const answered = OTHER_INSTALLATION_ANSWER.kind === "record" ? OTHER_INSTALLATION_ANSWER.record : QUEUED;
    const { relay, posts } = servingRelay({ ...fakeAddonCalls(), answer: async () => answered });
    const { context } = sendInHarness();
    const transaction = fillingTransaction(relay, { ok: true, value: ROW });
    const outcome = await sendTaskIn({ ...context, core: sendInCoreOf({ kind: "seatRelay", relay }) }, { transaction, database: "core" }, receipt, { orderId: 1 }, {});

    assert.ok(!outcome.ok && outcome.error.kind === "transactionOnOtherDatabase", JSON.stringify(outcome));
    assert.deepEqual(posts.slice(-2), ["sendIn answer", "sendIn recheck"]);
    assert.equal(relay.admitted(), 0);
  });

  test("the relay at its bound of waiting operations is SEAT_RELAY_FULL at the prepare, and nothing ran", async () => {
    const { relay } = servingRelay();

    for (let index = 0; index < IN_FLIGHT + WAITING; index += 1) {
      void relay.request("sends", TASK_INFO);
    }

    const { context } = sendInHarness();
    const { transaction, ran } = fakeTransaction();
    const outcome = await sendTaskIn({ ...context, core: sendInCoreOf({ kind: "seatRelay", relay }) }, { transaction, database: "core" }, receipt, { orderId: 1 }, {});

    assert.ok(!outcome.ok && outcome.error.kind === "seatRelayFull", JSON.stringify(outcome));
    assert.equal(ran.length, 0);
    assert.equal(relay.admitted(), 0);
  });
});

describe("the admission of a send", () => {
  test("past the bound of admitted sends the start is SEAT_RELAY_FULL, nothing is sent, and nothing ran", async () => {
    const { relay, posts } = servingRelay();
    const held = Array.from({ length: WAITING }, () => relay.admit());

    assert.ok(held.every((answer) => answer.kind === "admitted"));

    const { context } = sendInHarness();
    const { transaction, ran } = fakeTransaction();
    const outcome = await sendTaskIn({ ...context, core: sendInCoreOf({ kind: "seatRelay", relay }) }, { transaction, database: "core" }, receipt, { orderId: 1 }, {});
    const error = outcome.ok ? assert.fail("the send past the bound started") : outcome.error;

    assert.ok(error.kind === "seatRelayFull", error.kind);
    assert.equal(error.code, SeatRelayCode.SEAT_RELAY_FULL);
    assert.ok(error.message.includes(`${String(WAITING)} sends in a caller's transaction that have not ended`), error.message);
    assert.deepEqual(posts, []);
    assert.equal(ran.length, 0);
  });

  test("an end frees the place of its send", () => {
    const { relay } = servingRelay();
    const first = relay.admit();

    assert.ok(first.kind === "admitted");
    assert.equal(relay.admitted(), 1);
    first.admission.end();
    assert.equal(relay.admitted(), 0);
  });

  test("a second end of one send is a defect", () => {
    const { relay } = servingRelay();
    const admitted = relay.admit();

    assert.ok(admitted.kind === "admitted");
    admitted.admission.end();
    assert.throws(() => {
      admitted.admission.end();
    }, ClientDefect);
  });

  test("an operation that is not after a statement is a defect on an admission", async () => {
    const { relay } = servingRelay();
    const admitted = relay.admit();

    assert.ok(admitted.kind === "admitted");
    await assert.rejects(admitted.admission.followUp("sendIn", { kind: "commandResult", commandId: TASK_ID }), ClientDefect);
  });

  test("an operation after a statement is a defect outside an admission", async () => {
    const { relay } = servingRelay();

    await assert.rejects(relay.request("sendIn", { kind: "answer", row: SEND_IN_ROW }), ClientDefect);
  });

  test("an ended send sends no operation", async () => {
    const { relay } = servingRelay();
    const admitted = relay.admit();

    assert.ok(admitted.kind === "admitted");
    admitted.admission.end();
    await assert.rejects(admitted.admission.followUp("sendIn", { kind: "answer", row: SEND_IN_ROW }), ClientDefect);
  });
});

describe("the lanes and the main thread", () => {
  test("the answer of the row and the failure follow the admission; the prepare and the read wait for I/O", () => {
    const request = { kind: "prepare", request: REQUEST, trace: { kind: "noCarrier" }, database: "core" } as const;
    const answer = { kind: "answer", row: SEND_IN_ROW } as const;
    const recheck = { kind: "recheck", row: SEND_IN_RECHECK } as const;

    assert.equal(operationLane({ area: "sendIn", operation: answer }), "followsAdmission");
    assert.equal(operationLane({ area: "sendIn", operation: recheck }), "followsAdmission");
    assert.equal(operationLane({ area: "sendIn", operation: { kind: "failure", database: "core", sqlState: { kind: "notADatabaseError" } } }), "followsAdmission");
    assert.equal(operationLane({ area: "sendIn", operation: request }), "waitsForIo");
    assert.equal(operationLane({ area: "sendIn", operation: { kind: "commandResult", commandId: TASK_ID } }), "waitsForIo");
  });

  test("the main thread serves each operation with a reply of its kind", async () => {
    const calls = fakeAddonCalls();

    assert.deepEqual(await serveSendInSeatOperation(calls, { kind: "prepare", request: REQUEST, trace: { kind: "noCarrier" }, database: "core" }), {
      kind: "prepare",
      prepared: PREPARED_SEND_IN,
    });
    assert.deepEqual(await serveSendInSeatOperation(calls, { kind: "answer", row: SEND_IN_ROW }), { kind: "answer", answer: QUEUED });
    assert.deepEqual(await serveSendInSeatOperation(calls, { kind: "recheck", row: SEND_IN_RECHECK }), {
      kind: "recheck",
      rechecked: { kind: "refusalStands" },
    });
    assert.deepEqual(await serveSendInSeatOperation(calls, { kind: "commandResult", commandId: TASK_ID }), {
      kind: "commandResult",
      read: { kind: "read", result: { kind: "commandNotRecorded" } },
    });
  });
});

test("a worker thread with no core throws AddonOutsideMainThread at each operation", async () => {
  const core = sendInCoreOf({ kind: "noCore" });

  assert.throws(() => core.start(), AddonOutsideMainThread);
  await assert.rejects(core.commandResult(TASK_ID), AddonOutsideMainThread);
});
