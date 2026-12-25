import {
  Definitions,
  Duration,
  EndHook,
  Horsies,
  Once,
  PROCESS_LOSS_CODES,
  Queue,
  Retention,
  Retry,
  check,
  defineDurableFunction,
  defineError,
  definePublishedValue,
  defineTask,
  err,
  h,
  implement,
  ok,
} from "horsies";
import type {
  Attempt,
  KeyedStartOutcome,
  Once as OnceKey,
  Pending,
  Reason,
  StepEndReason,
  StepOutcome,
  TaskResult,
  WorkflowResult,
  WorkflowRunEndReason,
  RunRefOf,
} from "horsies";
import type { AirlineClient, HotelClient } from "./clients.js";
import {
  AIRLINES,
  assertNever,
  validateBookingFields,
  type AirlineCode,
  type AirlineFailureRecord,
  type BookTravelOutcome,
  type ConfirmedSeat,
  type TravelBookingConfirmation,
  type TravelBookingRequest,
} from "./domain.js";

// A keyed start whose reply was lost is called again with the same key; the key makes that safe.
const SAME_CALL_ATTEMPTS = 3;

export const bookingQueue = Queue("travel_booking", { priority: 10 });

const airlineSchema = h.enumOf(AIRLINES);

export const InvalidBookingRequest = defineError(
  "INVALID_BOOKING_REQUEST",
  h.object({ reason: h.string() }),
);

export const SeatUnavailable = defineError(
  "SEAT_UNAVAILABLE",
  h.object({ airline: airlineSchema, detail: h.string() }),
);

export const AirlineRejected = defineError(
  "AIRLINE_REJECTED",
  h.object({ airline: airlineSchema, detail: h.string() }),
);

export const HotelSoldOut = defineError(
  "HOTEL_SOLD_OUT",
  h.object({ detail: h.string() }),
);

const airlineFailureSchema = h.object({
  airline: airlineSchema,
  reason: h.string(),
});

export const AllAirlinesFailed = defineError(
  "ALL_AIRLINES_FAILED",
  h.object({ failures: h.array(airlineFailureSchema) }),
);

export const HotelBookingFailed = defineError(
  "HOTEL_BOOKING_FAILED",
  h.object({
    airline: airlineSchema,
    confirmationCode: h.string(),
    hotelReason: h.string(),
  }),
);

type InvalidBookingError = h.infer<typeof InvalidBookingRequest>;
type SeatError = h.infer<typeof SeatUnavailable> | h.infer<typeof AirlineRejected>;
type HotelError = h.infer<typeof HotelSoldOut>;
type BookTravelError =
  | h.infer<typeof InvalidBookingRequest>
  | h.infer<typeof AllAirlinesFailed>
  | h.infer<typeof HotelBookingFailed>;

const travelRequestSchema = h.object({
  bookingId: h.string(),
  passengerName: h.string(),
  route: h.string(),
  travelDate: h.string(),
  hotelCity: h.string(),
  nights: h.int(),
});

const seatSchema = h.object({
  airline: airlineSchema,
  confirmationCode: h.string(),
  seatNumber: h.string(),
  priceCents: h.int(),
});

const travelConfirmationSchema = h.object({
  bookingId: h.string(),
  airline: airlineSchema,
  confirmationCode: h.string(),
  seatNumber: h.string(),
  hotelReservationId: h.string(),
});

export const bookedSeatPublished = definePublishedValue({
  name: "booked_seat",
  value: seatSchema,
});

export const validateBookingTask = defineTask({
  name: "validate_travel_booking",
  input: travelRequestSchema,
  output: h.none(),
  errors: [InvalidBookingRequest],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(10),
  timeout: Duration.seconds(5),
  queue: bookingQueue,
  retry: Retry.none(),
  retention: Retention.days(30),
});

const airlineRequestSchema = h.object({
  bookingId: h.string(),
  airline: airlineSchema,
  passengerName: h.string(),
  route: h.string(),
  travelDate: h.string(),
});

const airlineRetry = Retry.exponential({
  maxAttempts: 3,
  base: Duration.seconds(1),
  maxDelay: Duration.seconds(10),
  jitterPct: 15,
  on: ["TASK_TIMEOUT", ...PROCESS_LOSS_CODES],
});

export const requestAirlineSeat = defineTask({
  name: "request_airline_seat",
  input: airlineRequestSchema,
  output: seatSchema,
  errors: [SeatUnavailable, AirlineRejected],
  execution: "ISOLATED",
  cancelGrace: Duration.seconds(10),
  onStopRequest: "LEAVE_TO_BODY",
  timeout: Duration.seconds(20),
  queue: bookingQueue,
  retry: airlineRetry,
  retention: Retention.days(30),
});

const cancelSeatInputSchema = h.object({
  airline: airlineSchema,
  confirmationCode: h.string(),
});

const cleanupRetry = Retry.exponential({
  maxAttempts: 6,
  base: Duration.seconds(2),
  maxDelay: Duration.minutes(2),
  jitterPct: 20,
  // FAILED_OUTCOME_RETURNED: the clean-up could not read which seat to cancel.
  on: ["TASK_TIMEOUT", "FAILED_OUTCOME_RETURNED", ...PROCESS_LOSS_CODES],
});

export const cancelExtraSeatTask = defineTask({
  name: "cancel_extra_seat",
  input: cancelSeatInputSchema,
  output: h.none(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(10),
  timeout: Duration.seconds(20),
  queue: bookingQueue,
  retry: cleanupRetry,
  retention: Retention.days(30),
});

const hotelRequestSchema = h.object({
  bookingId: h.string(),
  hotelCity: h.string(),
  travelDate: h.string(),
  nights: h.int(),
});

const hotelOutputSchema = h.object({
  reservationId: h.string(),
});

export const reserveHotelTask = defineTask({
  name: "reserve_hotel",
  input: hotelRequestSchema,
  output: hotelOutputSchema,
  errors: [HotelSoldOut],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(10),
  timeout: Duration.seconds(20),
  queue: bookingQueue,
  retry: airlineRetry,
  retention: Retention.days(30),
});

// The types of the workflow, written once: the workflow and its run end hook both take them.
const bookTravelTypes = {
  input: travelRequestSchema,
  output: travelConfirmationSchema,
  errors: [InvalidBookingRequest, AllAirlinesFailed, HotelBookingFailed],
} as const;

export const cleanupTravelEndHook = defineTask({
  name: "cleanup_travel_booking",
  input: h.runEndHookInput(bookTravelTypes),
  output: h.none(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(10),
  timeout: Duration.seconds(30),
  queue: bookingQueue,
  retry: cleanupRetry,
  retention: Retention.days(30),
});

export const bookTravel = defineDurableFunction({
  ...bookTravelTypes,
  name: "book_travel",
  version: 1,
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(5),
  queue: bookingQueue,
  retention: Retention.days(30),
  published: [bookedSeatPublished],
  endHooks: [EndHook.task(cleanupTravelEndHook, { deadline: Duration.minutes(5) })],
  otherTargets: [validateBookingTask, requestAirlineSeat, cancelExtraSeatTask, reserveHotelTask],
});

type BookingRun = RunRefOf<typeof bookTravel>;

type AirlineStepOutcome = StepOutcome<ConfirmedSeat, SeatError>;

interface ActiveAirlineRequest {
  readonly airline: AirlineCode;
  readonly pending: Pending<AirlineStepOutcome>;
}

/** The text of a step or run end that gave no value and no declared error: `<code>: <detail>`, or the cause. */
function describeEnd(reason: StepEndReason | WorkflowRunEndReason): string {
  switch (reason.kind) {
    case "BUILT_IN_FAILURE":
      return `${reason.code}: ${reason.detail}`;
    case "CANCELLED":
      return `CANCELLED:${reason.code}`;
    case "DEADLINE_PASSED":
      return `DEADLINE_PASSED:${reason.code}`;
    case "FAILED_OUTCOME_RETURNED":
      return `FAILED_OUTCOME_RETURNED:${reason.code}`;
    default:
      return reason satisfies never;
  }
}

function summarizeAirlineStepFailure(outcome: AirlineStepOutcome): string {
  switch (outcome.kind) {
    case "COMPLETED":
      return "confirmed";
    case "SEAT_UNAVAILABLE":
      return `SEAT_UNAVAILABLE: ${outcome.detail}`;
    case "AIRLINE_REJECTED":
      return `AIRLINE_REJECTED: ${outcome.detail}`;
    case "NOT_COMPLETED":
      switch (outcome.reason.kind) {
        case "BUILT_IN_FAILURE":
          return `BUILT_IN_FAILURE:${outcome.reason.code} (${outcome.reason.detail})`;
        case "CANCELLED":
        case "DEADLINE_PASSED":
        case "FAILED_OUTCOME_RETURNED":
          return describeEnd(outcome.reason);
        default:
          return outcome.reason satisfies never;
      }
    default:
      return assertNever(outcome);
  }
}

function stopWasRequested(attempt: Attempt): boolean {
  const stop = attempt.stopRequest();
  switch (stop.kind) {
    case "STOP_REQUESTED":
      return true;
    case "NO_STOP_REQUEST":
      return false;
    default:
      return assertNever(stop);
  }
}

export function buildTravelDefinitions(
  airlines: AirlineClient,
  hotels: HotelClient,
): Definitions {
  const validateImpl = implement(
    validateBookingTask,
    async (_attempt, input): Promise<TaskResult<null, InvalidBookingError>> => {
      const checkRes = validateBookingFields(input);
      switch (checkRes.kind) {
        case "VALID":
          return ok(null);
        case "INVALID":
          return err(InvalidBookingRequest({ reason: checkRes.reason }));
        default:
          return assertNever(checkRes);
      }
    },
  );

  const airlineImpl = implement(
    requestAirlineSeat,
    async (attempt, input): Promise<TaskResult<ConfirmedSeat, SeatError>> => {
      if (stopWasRequested(attempt)) {
        return err(AirlineRejected({ airline: input.airline, detail: "Stopped before calling airline" }));
      }
      const res = await airlines.reserveSeat(
        input.airline,
        input.bookingId,
        input.passengerName,
        input.route,
        input.travelDate,
        attempt.operationKey,
      );
      switch (res.kind) {
        case "CONFIRMED":
          // If a stop arrived while awaiting the airline, immediately cancel the late confirmation.
          if (stopWasRequested(attempt)) {
            await airlines.cancelSeat(input.airline, res.confirmationCode, attempt.operationKey);
            return err(AirlineRejected({ airline: input.airline, detail: "Cancelled late confirmation after stop" }));
          }
          return ok({
            airline: input.airline,
            confirmationCode: res.confirmationCode,
            seatNumber: res.seatNumber,
            priceCents: res.priceCents,
          });
        case "SOLD_OUT":
          return err(SeatUnavailable({ airline: input.airline, detail: res.detail }));
        case "REJECTED":
          return err(AirlineRejected({ airline: input.airline, detail: res.detail }));
        default:
          return assertNever(res);
      }
    },
  );

  const cancelExtraImpl = implement(cancelExtraSeatTask, async (attempt, input): Promise<TaskResult<null>> => {
    await airlines.cancelSeat(input.airline, input.confirmationCode, attempt.operationKey);
    return ok(null);
  });

  const hotelImpl = implement(
    reserveHotelTask,
    async (attempt, input): Promise<TaskResult<{ readonly reservationId: string }, HotelError>> => {
      const res = await hotels.reserveRoom(
        input.bookingId,
        input.hotelCity,
        input.travelDate,
        input.nights,
        attempt.operationKey,
      );
      switch (res.kind) {
        case "CONFIRMED":
          return ok({ reservationId: res.reservationId });
        case "SOLD_OUT":
          return err(HotelSoldOut({ detail: res.detail }));
        default:
          return assertNever(res);
      }
    },
  );

  const cleanupHookImpl = implement(cleanupTravelEndHook, async (attempt, hookInput): Promise<TaskResult<null>> => {
    const end = hookInput.end;
    switch (end.kind) {
      case "COMPLETED": {
        // Ensure no losing airline left a late hold behind on the winning booking.
        for (const airline of AIRLINES) {
          if (airline !== end.value.airline) {
            await airlines.cancelAnyHoldForBooking(airline, hookInput.input.bookingId, attempt.operationKey);
          }
        }
        return ok(null);
      }
      case "HOTEL_BOOKING_FAILED":
        await airlines.cancelSeat(end.airline, end.confirmationCode, attempt.operationKey);
        return ok(null);
      case "ALL_AIRLINES_FAILED":
      case "INVALID_BOOKING_REQUEST":
        return ok(null);
      case "NOT_COMPLETED": {
        const pub = await attempt.app.published(hookInput.run, bookedSeatPublished);
        switch (pub.kind) {
          case "PUBLISHED":
            await airlines.cancelSeat(pub.value.airline, pub.value.confirmationCode, attempt.operationKey);
            break;
          case "NOT_PUBLISHED_YET":
            break; // no seat won, so there is none to cancel
          case "NOT_READ":
            return pub; // a seat can be booked: the attempt fails, and `cleanupRetry` runs it again
          default:
            return assertNever(pub);
        }
        return ok(null);
      }
      default:
        return assertNever(end);
    }
  });

  const workflowImpl = implement(
    bookTravel,
    async (ctx, input): Promise<WorkflowResult<TravelBookingConfirmation, BookTravelError>> => {
      const validation = await ctx.runInlineStep(validateBookingTask, input);
      switch (validation.kind) {
        case "COMPLETED":
          break;
        case "INVALID_BOOKING_REQUEST":
          return err(InvalidBookingRequest({ reason: validation.reason }));
        case "NOT_COMPLETED":
          return err(InvalidBookingRequest({ reason: describeEnd(validation.reason) }));
        default:
          return assertNever(validation);
      }

      const active: ActiveAirlineRequest[] = [];
      for (const airline of AIRLINES) {
        const pending = await ctx.startStep(requestAirlineSeat, {
          bookingId: input.bookingId,
          airline,
          passengerName: input.passengerName,
          route: input.route,
          travelDate: input.travelDate,
        });
        active.push({ airline, pending });
      }

      const failures: AirlineFailureRecord[] = [];
      let winner: ConfirmedSeat | undefined = undefined;
      const raceDeadline = Duration.seconds(25);

      while (winner === undefined && active.length > 0) {
        const a0 = active[0];
        const a1 = active[1];
        const a2 = active[2];
        // Each answer names the member that came first (`FIRST`, `SECOND`, `THIRD`), so the airline of every end is
        // known, also of a step that ended with no output.
        let first;
        if (a0 !== undefined && a1 !== undefined && a2 !== undefined) {
          first = await ctx.waitFirst([a0.pending, a1.pending, a2.pending], { until: raceDeadline });
        } else if (a0 !== undefined && a1 !== undefined) {
          first = await ctx.waitFirst([a0.pending, a1.pending], { until: raceDeadline });
        } else if (a0 !== undefined) {
          first = await ctx.waitFirst([a0.pending], { until: raceDeadline });
        } else {
          break;
        }

        let index: number;
        let outcome: AirlineStepOutcome;
        switch (first.kind) {
          case "TIME_REACHED": {
            await ctx.stopSteps(active.map((entry) => entry.pending));
            for (const entry of active) {
              failures.push({ airline: entry.airline, reason: "TIMED_OUT" });
            }
            active.length = 0;
            continue;
          }
          case "FIRST":
            index = 0;
            outcome = first.value;
            break;
          case "SECOND":
            index = 1;
            outcome = first.value;
            break;
          case "THIRD":
            index = 2;
            outcome = first.value;
            break;
          default:
            return assertNever(first);
        }
        const entry = active[index];
        if (entry === undefined) {
          break;
        }
        switch (outcome.kind) {
          case "COMPLETED": {
            const seat = outcome.value;
            winner = seat;
            const losers = active.filter((other) => other.airline !== seat.airline).map((other) => other.pending);
            if (losers.length > 0) {
              await ctx.stopSteps(losers);
            }
            break;
          }
          case "SEAT_UNAVAILABLE":
          case "AIRLINE_REJECTED":
            failures.push({ airline: entry.airline, reason: `${outcome.kind}: ${outcome.detail}` });
            active.splice(index, 1);
            break;
          case "NOT_COMPLETED":
            failures.push({ airline: entry.airline, reason: summarizeAirlineStepFailure(outcome) });
            active.splice(index, 1);
            break;
          default:
            return assertNever(outcome);
        }
      }

      if (winner === undefined) {
        return err(AllAirlinesFailed({ failures }));
      }

      await ctx.publish(bookedSeatPublished, winner);

      const hotelRes = await ctx.runStep(reserveHotelTask, {
        bookingId: input.bookingId,
        hotelCity: input.hotelCity,
        travelDate: input.travelDate,
        nights: input.nights,
      });

      switch (hotelRes.kind) {
        case "COMPLETED":
          return ok({
            bookingId: input.bookingId,
            airline: winner.airline,
            confirmationCode: winner.confirmationCode,
            seatNumber: winner.seatNumber,
            hotelReservationId: hotelRes.value.reservationId,
          });
        case "HOTEL_SOLD_OUT":
          return err(
            HotelBookingFailed({
              airline: winner.airline,
              confirmationCode: winner.confirmationCode,
              hotelReason: hotelRes.detail,
            }),
          );
        case "NOT_COMPLETED":
          return err(
            HotelBookingFailed({
              airline: winner.airline,
              confirmationCode: winner.confirmationCode,
              hotelReason: describeEnd(hotelRes.reason),
            }),
          );
        default:
          return assertNever(hotelRes);
      }
    },
  );

  return Definitions({
    tasks: [validateImpl, airlineImpl, cancelExtraImpl, hotelImpl, cleanupHookImpl],
    workflows: [workflowImpl],
  });
}

export function createTravelApp(
  databaseUrl: string,
  airlines: AirlineClient,
  hotels: HotelClient,
): Horsies {
  const defs = buildTravelDefinitions(airlines, hotels);
  const checked = check(defs);
  if (checked.kind !== "OK") {
    throw new Error(`Invalid travel config: ${checked.error.problems[0].code}`);
  }

  const created = Horsies.create(defs, {
    database: { url: databaseUrl },
    worker: {
      name: "travel-booking-worker",
      sharedAsync: { count: 2, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
      isolated: { count: 4 },
      workflows: { wakeUpCrashLimit: 3 },
    },
  });
  if (created.kind !== "OK") {
    throw new Error(`Invalid worker config: ${created.error.problems[0].code}`);
  }
  return created.value;
}

function formatReason(reason: Reason): string {
  return `${reason.kind}:${reason.code} (${reason.retry}) - ${reason.detail}`;
}

/** Starts the booking; a lost reply is answered by the same keyed call again, at most `SAME_CALL_ATTEMPTS` times. */
async function startBookingUntilKnown(
  app: Horsies,
  request: TravelBookingRequest,
  key: OnceKey,
): Promise<KeyedStartOutcome<BookingRun>> {
  let outcome = await app.startKeyed(bookTravel, request, { key });
  for (let attempt = 1; attempt < SAME_CALL_ATTEMPTS && outcome.kind === "MAYBE_STARTED"; attempt += 1) {
    outcome = await app.startKeyed(bookTravel, request, { key });
  }
  return outcome;
}

export async function bookTravelAndWait(
  app: Horsies,
  request: TravelBookingRequest,
): Promise<BookTravelOutcome> {
  const key = Once(`travel-booking:${request.bookingId}`, { keep: Duration.days(7) });
  const started = await startBookingUntilKnown(app, request, key);

  let runRef: BookingRun;
  switch (started.kind) {
    case "STARTED":
      runRef = started.run;
      break;
    case "KEY_CONFLICT":
      return {
        kind: "FAILED",
        runId: "",
        reason: `KEY_CONFLICT: the key names run ${started.run.id.toText()}, made from another request`,
      };
    case "NOT_STARTED":
    case "MAYBE_STARTED":
      return { kind: "FAILED", runId: "", reason: formatReason(started.reason) };
    default:
      return assertNever(started);
  }

  const runId = runRef.id.toText();
  const waited = await app.wait(runRef, { maxWait: Duration.seconds(45) });
  switch (waited.kind) {
    case "COMPLETED":
      return { kind: "CONFIRMED", runId, confirmation: waited.value };
    case "ALL_AIRLINES_FAILED":
      return { kind: "ALL_AIRLINES_FAILED", runId, failures: waited.failures };
    case "HOTEL_BOOKING_FAILED":
      return { kind: "HOTEL_FAILED_SEAT_CLEANUP_SCHEDULED", runId, reason: waited.hotelReason };
    case "INVALID_BOOKING_REQUEST":
      return { kind: "INVALID", runId, reason: waited.reason };
    case "STILL_OPEN":
      return { kind: "TIMED_OUT", runId, state: waited.state };
    case "NOT_COMPLETED":
      return { kind: "FAILED", runId, reason: describeEnd(waited.reason) };
    case "NOT_READ":
      return { kind: "FAILED", runId, reason: formatReason(waited.reason) };
    default:
      return assertNever(waited);
  }
}
