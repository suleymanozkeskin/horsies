// A rerun in the caller's transaction from a seat isolate: each core operation goes through the seat relay as plain
// data, and the main thread serves it on its own core; the caller's transaction stays in the isolate. The lane of each
// rerun operation; the admission of a rerun, which holds a place of the relay until the rerun ends, so the decision on
// the first row, the answer of the second row and the failure of a statement go past a full relay; the relay's bounds
// before the first statement; a worker thread with no core.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import type { CallerRow, CallerTransaction } from "../../../horsies/src/caller/caller.ts";
import type { CallerRowArg } from "../../../horsies/src/native/facades/rerun.ts";
import type { RerunInValues } from "../../../horsies/src/native/sends/rerun-in.ts";
import { type RerunInContext, rerunTaskIn } from "../../../horsies/src/rerun/rerun-in.ts";
import type { RerunCommand, RerunEnqueuePolicy } from "../../../horsies/src/rerun/types.ts";
import { sendInCoreOf, serveSendInSeatOperation } from "../../../horsies/src/send-in/core.ts";
import { operationLane } from "../../../horsies/src/seats/lanes.ts";
import type { SeatToMain } from "../../../horsies/src/seats/protocol.ts";
import { IsolateRelay } from "../../../horsies/src/seats/relay.ts";
import { SeatRelayCode } from "../../../horsies/src/_catalog/task_send.ts";
import { AddonOutsideMainThread } from "../../../horsies/src/thrown-errors.ts";
import { TASK_ID } from "../app/support.ts";
import { TEST_RELAY_BOUNDS } from "../seats/support.ts";
import {
  coreDatabases,
  fakeAddonCalls,
  PREPARED_RERUN,
  RERUN_FACTS,
  RERUN_QUEUED,
  RERUN_WRITE,
  ROW,
  TRACE,
} from "./support.ts";

const { opsInFlight: IN_FLIGHT, opsWaiting: WAITING } = TEST_RELAY_BOUNDS;

/** A task read that the main thread of the tests never answers: it holds a place of the I/O bounds. */
const TASK_INFO = { kind: "taskInfo", taskId: TASK_ID } as const;

// SAFETY: the canonical text of a UUIDv7, which `TaskId` brands.
const COMMAND: RerunCommand = { sourceTaskId: TASK_ID as RerunCommand["sourceTaskId"], goodUntil: { kind: "none" } };

const POLICY: RerunEnqueuePolicy = {
  retention: { kind: "forever" },
  retainRerunInput: "keep",
  reservationWindow: Temporal.Duration.from({ days: 1 }),
};

/** The values of a rerun of the tests. */
const VALUES: RerunInValues = {
  command: { sourceTaskId: TASK_ID, goodUntil: { kind: "noDeadline" }, idempotencyKey: { kind: "unkeyed" } },
  policy: { retention: { kind: "forever" }, rerunInput: "keep", reservationWindowMicros: 86_400_000_000n },
  trace: TRACE,
  codes: { tasks: [] },
  facts: RERUN_FACTS,
  database: "core",
};

/** A row of the first statement, as the relay carries it. */
const READ_ROW: CallerRowArg = { cells: [{ kind: "text", text: "SOURCE_READ" }] };

/**
 * A relay of a seat isolate whose main thread serves each send-in operation on fake addon calls, one microtask after
 * its post, and never answers an operation of another area. `posts` holds the kind of each posted send-in operation.
 */
function servingRelay(): { readonly relay: IsolateRelay; readonly posts: string[] } {
  const posts: string[] = [];
  const served = fakeAddonCalls();

  const relay: IsolateRelay = new IsolateRelay((message: SeatToMain) => {
    if (message.kind !== "op" || message.request.area !== "sendIn") {
      return;
    }

    const operation = message.request.operation;

    posts.push(operation.kind);

    void serveSendInSeatOperation(served, operation).then((reply) => {
      relay.settle(message.requestId, { kind: "reply", reply: { area: "sendIn", reply } });
    });
  }, TEST_RELAY_BOUNDS);

  return { relay, posts };
}

/** Fill the I/O bounds of `relay`: in-flight and waiting operations. */
function fillRelay(relay: IsolateRelay): void {
  for (let index = 0; index < IN_FLIGHT + WAITING; index += 1) {
    void relay.request("sends", TASK_INFO);
  }
}

/** A rerun context whose core is the relay `relay`. */
function relayedContext(relay: IsolateRelay): RerunInContext {
  return {
    appDatabases: coreDatabases(),
    core: sendInCoreOf({ kind: "seatRelay", relay }),
    activeCarrier: () => TRACE,
    registeredCodes: () => ({ tasks: [] }),
  };
}

/** A transaction whose first statement fills `relay` while it runs; every statement answers `answer`. */
function fillingTransaction(relay: IsolateRelay, answer: Awaited<ReturnType<CallerTransaction["queryOne"]>>): {
  readonly transaction: CallerTransaction;
  readonly ran: string[];
} {
  const ran: string[] = [];

  const transaction: CallerTransaction = {
    queryOne: async (statement) => {
      if (ran.length === 0) {
        fillRelay(relay);
      }

      ran.push(statement.name);

      return answer;
    },
  };

  return { transaction, ran };
}

const ROW_ANSWER: { readonly ok: true; readonly value: CallerRow } = { ok: true, value: ROW };

describe("a rerun in the caller's transaction from a seat isolate", () => {
  test("the prepare, the decision and the answer cross the relay; both statements run in the isolate's transaction", async () => {
    const { relay, posts } = servingRelay();
    const ran: string[] = [];

    const transaction: CallerTransaction = {
      queryOne: async (statement) => {
        ran.push(statement.name);

        return ROW_ANSWER;
      },
    };

    const outcome = await rerunTaskIn(relayedContext(relay), { transaction, database: "core" }, COMMAND, POLICY);

    assert.ok(outcome.ok, JSON.stringify(outcome));
    assert.equal(outcome.value.commandId.text, TASK_ID);
    assert.deepEqual(posts, ["rerunPrepare", "rerunDecide", "rerunAnswer"]);
    assert.deepEqual(ran, ["rerun_in_read", "rerun_in"]);
    assert.equal(relay.admitted(), 0);
  });

  test("the decision and the answer go past a relay that filled during the first statement: Queued", async () => {
    const { relay, posts } = servingRelay();
    const { transaction, ran } = fillingTransaction(relay, ROW_ANSWER);
    const outcome = await rerunTaskIn(relayedContext(relay), { transaction, database: "core" }, COMMAND, POLICY);

    assert.ok(outcome.ok, JSON.stringify(outcome));
    assert.deepEqual(posts.slice(-2), ["rerunDecide", "rerunAnswer"]);
    assert.equal(ran.length, 2);
    assert.equal(relay.admitted(), 0);
  });

  test("the failure of a statement goes past a relay that filled during it: the core's ABORTED", async () => {
    const { relay, posts } = servingRelay();

    const { transaction } = fillingTransaction(relay, {
      ok: false,
      error: { kind: "driverFailed", driverError: new Error("gone"), sqlState: { kind: "notADatabaseError" } },
    });

    const outcome = await rerunTaskIn(relayedContext(relay), { transaction, database: "core" }, COMMAND, POLICY);

    assert.ok(!outcome.ok && outcome.error.kind === "statementFailed", JSON.stringify(outcome));
    assert.equal(outcome.error.transactionAfter, "ABORTED");
    assert.equal(posts.at(-1), "rerunFailure");
    assert.equal(relay.admitted(), 0);
  });

  test("the relay at its bound of waiting operations is SEAT_RELAY_FULL at the prepare, and nothing ran", async () => {
    const { relay } = servingRelay();

    fillRelay(relay);

    const ran: string[] = [];

    const transaction: CallerTransaction = {
      queryOne: async (statement) => {
        ran.push(statement.name);

        return ROW_ANSWER;
      },
    };

    const outcome = await rerunTaskIn(relayedContext(relay), { transaction, database: "core" }, COMMAND, POLICY);

    assert.ok(!outcome.ok && outcome.error.kind === "seatRelayFull", JSON.stringify(outcome));
    assert.deepEqual([ran.length, relay.admitted()], [0, 0]);
  });

  test("past the bound of admitted commands the start is SEAT_RELAY_FULL, nothing is sent, and nothing ran", async () => {
    const { relay, posts } = servingRelay();
    const held = Array.from({ length: WAITING }, () => relay.admit());

    assert.ok(held.every((answer) => answer.kind === "admitted"));

    const outcome = await rerunTaskIn(relayedContext(relay), { transaction: { queryOne: async () => ROW_ANSWER }, database: "core" }, COMMAND, POLICY);
    const error = outcome.ok ? assert.fail("the rerun past the bound started") : outcome.error;

    assert.ok(error.kind === "seatRelayFull", error.kind);
    assert.equal(error.code, SeatRelayCode.SEAT_RELAY_FULL);
    assert.deepEqual(posts, []);
  });

  test("the answer of a rerun command goes through the relay", async () => {
    const { relay, posts } = servingRelay();
    const read = await sendInCoreOf({ kind: "seatRelay", relay }).rerunCommandResult(TASK_ID);

    assert.deepEqual(read, { kind: "read", result: { kind: "commandNotRecorded" } });
    assert.deepEqual(posts, ["rerunCommandResult"]);
  });
});

describe("the lanes and the main thread of a rerun", () => {
  const decide = { kind: "rerunDecide", row: { values: VALUES, readRow: READ_ROW } } as const;
  const answer = { kind: "rerunAnswer", row: { values: VALUES, readRow: READ_ROW, writeRow: READ_ROW } } as const;
  const failure = { kind: "rerunFailure", database: "core", sqlState: { kind: "notADatabaseError" } } as const;
  const prepare = { kind: "rerunPrepare", request: { command: VALUES.command, policy: VALUES.policy, database: "core" } } as const;
  const read = { kind: "rerunCommandResult", commandId: TASK_ID } as const;

  test("the decision, the answer and the failure follow the admission; the prepare and the read wait for I/O", () => {
    assert.deepEqual(
      [decide, answer, failure, prepare, read].map((operation) => operationLane({ area: "sendIn", operation })),
      ["followsAdmission", "followsAdmission", "followsAdmission", "waitsForIo", "waitsForIo"],
    );
  });

  test("the main thread serves each rerun operation with a reply of its kind", async () => {
    const calls = fakeAddonCalls();

    assert.deepEqual(await serveSendInSeatOperation(calls, prepare), { kind: "rerunPrepare", prepared: PREPARED_RERUN });
    assert.deepEqual(await serveSendInSeatOperation(calls, decide), { kind: "rerunDecide", decision: RERUN_WRITE });
    assert.deepEqual(await serveSendInSeatOperation(calls, answer), { kind: "rerunAnswer", answer: RERUN_QUEUED });
    assert.equal((await serveSendInSeatOperation(calls, failure)).kind, "rerunFailure");
    assert.deepEqual(await serveSendInSeatOperation(calls, read), {
      kind: "rerunCommandResult",
      read: { kind: "read", result: { kind: "commandNotRecorded" } },
    });
  });
});

test("a worker thread with no core throws AddonOutsideMainThread at each rerun operation", async () => {
  const core = sendInCoreOf({ kind: "noCore" });

  assert.throws(() => core.startRerun(), AddonOutsideMainThread);
  await assert.rejects(core.rerunCommandResult(TASK_ID), AddonOutsideMainThread);
});
