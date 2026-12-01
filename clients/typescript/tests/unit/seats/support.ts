// Fakes of the seat tests: the tasks of a thread child, an app built with the fakes of the app hub, the port of a seat
// isolate, and the messages of the protocol.

import assert from "node:assert/strict";

import { createHorsies, type Horsies } from "../../../horsies/src/app.ts";
import type { AppContext } from "../../../horsies/src/app/context.ts";
import { appInternals } from "../../../horsies/src/app/internals.ts";
import { defineTask } from "../../../horsies/src/contract/public.ts";
import type { BodyFactsRecord, CancelCauseName } from "../../../horsies/src/native/child/addon.ts";
import { newCancelCells } from "../../../horsies/src/seats/cancel-cells.ts";
import { type IsolatePort, SeatChannel } from "../../../horsies/src/seats/channel.ts";
import type { BodyEnd } from "../../../horsies/src/child/body-observer.ts";
import type { SeatBounds } from "../../../horsies/src/native/seats/addon.ts";
import type { SeatIsolateDeps } from "../../../horsies/src/seats/isolate.ts";
import type { ChildMemory } from "../../../horsies/src/seats/memory-watch.ts";
import type { SeatHost, SeatPoolSize } from "../../../horsies/src/seats/pool.ts";
import {
  type MainToSeat,
  type RelayBounds,
  SEAT_PROTOCOL_VERSION,
  type SeatAnswer,
  type SeatToMain,
} from "../../../horsies/src/seats/protocol.ts";
import { h } from "../../../horsies/src/wire/public.ts";
import { DATABASE_URL, fakeEnvironment, TASK_ID } from "../app/support.ts";
import { OutageTolerance } from "../../../horsies/src/config/outage-tolerance.ts";

/** A `SHARED_THREAD` task with a sync body in the tests. */
export const crunch = defineTask({
  name: "crunch",
  input: { n: h.int() },
  output: h.int(),
  execution: "SHARED_THREAD",
  timeoutMs: 5_000,
});

/** A `SHARED_THREAD` task with an async body in the tests. */
export const fetchPage = defineTask({
  name: "fetch_page",
  input: { url: h.string() },
  output: h.string(),
  execution: "SHARED_THREAD",
  timeoutMs: 5_000,
});

/** The app of `crunch` and `fetchPage`, built with the fakes; a failed create fails the test. */
export function seatApp(): Horsies {
  const created = createHorsies({ database: { databaseUrl: DATABASE_URL }, databaseOutageTolerance: OutageTolerance.none(), idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }), tasks: [crunch, fetchPage] }, fakeEnvironment());

  if (!created.ok) {
    assert.fail(`the seat app was refused: ${created.error.refusals.map((refused) => refused.message).join("; ")}`);
  }

  return created.value;
}

/** The context of `app`. */
export function contextOf(app: Horsies): AppContext {
  return appInternals(app);
}

/** A port of a seat isolate that records each post and delivers the messages that a test gives. */
export class FakeIsolatePort implements IsolatePort {
  readonly posts: SeatToMain[] = [];
  #listener: (message: object) => void = () => undefined;

  post(message: SeatToMain): void {
    this.posts.push(message);
  }

  onMessage(listener: (message: object) => void): void {
    this.#listener = listener;
  }

  /** Deliver `message` of the main thread to the isolate. */
  deliver(message: MainToSeat): void {
    this.#listener(message);
  }

  /** Deliver an object that may be outside the protocol. */
  deliverRaw(message: object): void {
    this.#listener(message);
  }

  /** The posts of `kind`. */
  postsOf<K extends SeatToMain["kind"]>(kind: K): Extract<SeatToMain, { readonly kind: K }>[] {
    return this.posts.filter((post): post is Extract<SeatToMain, { readonly kind: K }> => post.kind === kind);
  }
}

/** The channel of seat `seatIndex` of a child of `seats` seats on a fake port. */
export function fakeChannel(seatIndex = 0, seats = 2): { readonly channel: SeatChannel; readonly port: FakeIsolatePort } {
  const port = new FakeIsolatePort();

  const channel = new SeatChannel(
    { seatIndex, protocol: SEAT_PROTOCOL_VERSION, cancelCells: newCancelCells(seats), relayBounds: TEST_RELAY_BOUNDS },
    port,
  );

  return { channel, port };
}

const NOT_RECORDED: BodyFactsRecord = { kind: "notRecorded" };

/** A `run` message of `taskName` with the input text `inputJson`. */
export function runMessage(runKey: bigint, taskName: string, inputJson: string, facts: BodyFactsRecord = NOT_RECORDED): MainToSeat {
  return { kind: "run", protocol: SEAT_PROTOCOL_VERSION, runKey, taskName, inputJson, taskId: TASK_ID, attempt: 1, maxRetries: 0, facts };
}

/** A `cancel` message of the run `runKey`. */
export function cancelMessage(runKey: bigint, cause: CancelCauseName): MainToSeat {
  return { kind: "cancel", protocol: SEAT_PROTOCOL_VERSION, runKey, cause };
}

/** An `opReply` message of the request `requestId`. */
export function replyMessage(requestId: number, answer: SeatAnswer): MainToSeat {
  return { kind: "opReply", protocol: SEAT_PROTOCOL_VERSION, requestId, answer };
}

/** Wait until the queued Promise jobs and the timers of 0 ms ran. */
export async function settled(): Promise<void> {
  for (let turn = 0; turn < 5; turn += 1) {
    await new Promise<void>((resolve) => {
      setTimeout(resolve, 0);
    });
  }
}

/** The memory of a child whose memory is not read: a read or an end is a test failure. */
export const UNREAD_MEMORY: ChildMemory = Object.freeze({
  residentBytes: () => assert.fail("the child read its resident memory"),
  endAtLimit: () => assert.fail("the child ended at its memory bound"),
});

/** The seat host of a child that starts no seat isolate: its start is a test failure. */
export function unusedSeatHost(): SeatHost {
  return {
    start: () => assert.fail("the child started a seat isolate"),
    memory: UNREAD_MEMORY,
    bounds: () => TEST_SEAT_BOUNDS,
    clock: () => 0,
    now: () => ENDED_AT,
    timer: () => () => undefined,
  };
}

/** The relay bounds of the tests: small, so a test reaches them. */
export const TEST_RELAY_BOUNDS: RelayBounds = Object.freeze({ opsInFlight: 2, opsWaiting: 3 });

/** The seat bounds of the tests. */
export const TEST_SEAT_BOUNDS: SeatBounds = Object.freeze({ opsWaiting: TEST_RELAY_BOUNDS.opsWaiting, replacementBootBoundMs: 10_000 });

/** The size of a test pool of `seats` seats: its task-send pool is the in-flight bound of `TEST_RELAY_BOUNDS`. */
export function testPoolSize(seats: number): SeatPoolSize {
  return { seats, taskSendPool: TEST_RELAY_BOUNDS.opsInFlight };
}

/** The main thread's time of each settle in the tests. */
export const ENDED_AT: Temporal.Instant = Temporal.Instant.from("2026-11-26T10:00:00Z");

/** A `bodyEnded` message of the run `runKey` with the verdict `end`, at `ENDED_AT`. */
export function bodyEndedMessage(runKey: bigint, end: BodyEnd): MainToSeat {
  return { kind: "bodyEnded", protocol: SEAT_PROTOCOL_VERSION, runKey, end, endedAtEpochNanoseconds: ENDED_AT.epochNanoseconds };
}

/** The process events of a seat isolate in a test: each listener that the isolate installs, and its ends. */
export class FakeSeatEvents {
  readonly uncaught: ((cause: unknown) => void)[] = [];
  readonly rejections: ((cause: unknown) => void)[] = [];
  readonly ends: number[] = [];

  deps(): SeatIsolateDeps {
    return {
      events: {
        onSignal: () => undefined,
        onUncaught: (listener) => this.uncaught.push(listener),
        onRejection: (listener) => this.rejections.push(listener),
      },
      endIsolate: (code) => this.ends.push(code),
    };
  }
}
