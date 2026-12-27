import {
  EveryAttempt,
  Definitions,
  Duration,
  Perennial,
  Once,
  PROCESS_LOSS_CODES,
  Queue,
  Retention,
  Retry,
  TaskRunId,
  check,
  defineError,
  defineTask,
  err,
  h,
  implement,
  Instant,
  ok,
} from "perennial-engine";
import type { Reason, TaskResult } from "perennial-engine";
import type { SmsClient } from "./clients.js";
import {
  assertNever,
  computeReminderDueAt,
  validateVisitBooking,
  type ReminderStatus,
  type ScheduleReminderResult,
  type VisitBookingRequest,
} from "./domain.js";

export const smsQueue = Queue("clinic_sms", { priority: 15 });

export const SmsInvalidPhone = defineError(
  "SMS_INVALID_PHONE",
  h.object({ reason: h.string() }),
);

export const SmsProviderUnavailable = defineError(
  "SMS_PROVIDER_UNAVAILABLE",
  h.object({ detail: h.string() }),
);

type ReminderError = h.infer<typeof SmsInvalidPhone> | h.infer<typeof SmsProviderUnavailable>;

const reminderInputSchema = h.object({
  visitId: h.string(),
  patientPhone: h.string(),
  clinicName: h.string(),
  visitAt: h.instant(),
});

const reminderOutputSchema = h.object({
  providerMessageId: h.string(),
  sentAt: h.instant(),
});

type ReminderOutput = h.infer<typeof reminderOutputSchema>;

const reminderRetry = Retry.exponential({
  maxAttempts: 5,
  base: Duration.seconds(10),
  maxDelay: Duration.minutes(5),
  jitterPct: 20,
  on: [SmsProviderUnavailable, "TASK_TIMEOUT", ...PROCESS_LOSS_CODES],
});

export const sendAppointmentReminder = defineTask({
  name: "send_appointment_reminder",
  input: reminderInputSchema,
  output: reminderOutputSchema,
  errors: [SmsInvalidPhone, SmsProviderUnavailable],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(10),
  timeout: Duration.seconds(20),
  queue: smsQueue,
  retry: reminderRetry,
  retention: Retention.days(14),
});

export function buildReminderDefinitions(smsClient: SmsClient): Definitions {
  const impl = implement(
    sendAppointmentReminder,
    async (attempt, input): Promise<TaskResult<ReminderOutput, ReminderError>> => {
      const message = `Reminder: appointment at ${input.clinicName} on ${input.visitAt.toDate().toISOString()}.`;
      const res = await smsClient.sendSms(input.patientPhone, message, attempt.operationKey);
      switch (res.kind) {
        case "SENT":
          return ok({ providerMessageId: res.providerMessageId, sentAt: Instant.fromDate(res.sentAt) });
        case "INVALID_PHONE":
          return err(SmsInvalidPhone({ reason: res.reason }));
        case "PROVIDER_UNAVAILABLE":
          return err(SmsProviderUnavailable({ detail: res.detail }));
        default:
          return assertNever(res);
      }
    },
  );
  return Definitions({ tasks: [impl] });
}

export function createReminderApp(databaseUrl: string, smsClient: SmsClient): Perennial {
  const defs = buildReminderDefinitions(smsClient);
  const checked = check(defs);
  switch (checked.kind) {
    case "OK":
      break;
    case "ERR":
      throw new Error(`Invalid clinic reminder config: ${checked.error.problems[0].code}`);
    default:
      return assertNever(checked);
  }

  const created = Perennial.create(defs, {
    database: { url: databaseUrl },
    worker: {
      name: "clinic-sms-worker",
      sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(20) },
    },
  });
  switch (created.kind) {
    case "OK":
      return created.value;
    case "ERR":
      throw new Error(`Invalid worker config: ${created.error.problems[0].code}`);
    default:
      return assertNever(created);
  }
}

function formatReason(reason: Reason): string {
  return `${reason.kind}:${reason.code} (${reason.retry}) - ${reason.detail}`;
}

function keyConflictReason(otherRunId: string): string {
  return `KEY_CONFLICT: the key names another request (run ${otherRunId})`;
}

export async function scheduleVisitReminder(
  app: Perennial,
  request: VisitBookingRequest,
  now: Date,
): Promise<ScheduleReminderResult> {
  // TypeScript Date has no naive/aware distinction, so enforce explicit timezone at the booking boundary.
  const validated = validateVisitBooking(request, now);
  switch (validated.kind) {
    case "MISSING_TIMEZONE":
      return { kind: "REJECTED_TIMEZONE", detail: `Visit time must include timezone: ${validated.raw}` };
    case "INVALID_TIMESTAMP":
      return { kind: "REJECTED", reason: `Invalid visit timestamp: ${validated.raw}` };
    case "VISIT_IN_THE_PAST":
      return { kind: "REJECTED", reason: `Visit time already passed: ${validated.visitAt.toISOString()}` };
    case "VALID":
      break;
    default:
      return assertNever(validated);
  }

  const booking = validated.booking;
  const dueAt = computeReminderDueAt(booking.visitAt, now);
  const deadline = EveryAttempt(booking.visitAt);
  const key = Once(`visit-reminder:${booking.visitId}`, { keep: Duration.days(30) });
  const retention = Retention.days(90);
  const options =
    dueAt !== undefined
      ? { key, delay: dueAt, deadline, retention }
      : { key, deadline, retention };

  const reminder = { ...booking, visitAt: Instant.fromDate(booking.visitAt) };
  const sent = await app.sendKeyed(sendAppointmentReminder, reminder, options);

  switch (sent.kind) {
    case "SENT":
      return { kind: "SCHEDULED", runId: sent.run.id.toText(), replayed: false, dueAt };
    case "ALREADY_SENT":
      return { kind: "SCHEDULED", runId: sent.run.id.toText(), replayed: true, dueAt };
    case "MAYBE_KEYED_SENT": {
      // A keyed send is repaired by the same call again.
      const again = await app.sendKeyed(sendAppointmentReminder, reminder, options);
      switch (again.kind) {
        case "SENT":
          return { kind: "SCHEDULED", runId: again.run.id.toText(), replayed: false, dueAt };
        case "ALREADY_SENT":
          return { kind: "SCHEDULED", runId: again.run.id.toText(), replayed: true, dueAt };
        case "KEY_CONFLICT":
          return { kind: "REJECTED", reason: keyConflictReason(again.run.id.toText()) };
        case "NOT_SENT":
        case "MAYBE_KEYED_SENT":
          return { kind: "REJECTED", reason: formatReason(again.reason) };
        default:
          return assertNever(again);
      }
    }
    case "NOT_SENT":
      if (sent.reason.kind === "INVALID_CALL" && sent.reason.code === "TIME_ZONE_MISSING") {
        return { kind: "REJECTED_TIMEZONE", detail: sent.reason.detail };
      }
      return { kind: "REJECTED", reason: formatReason(sent.reason) };
    case "KEY_CONFLICT":
      return { kind: "REJECTED", reason: keyConflictReason(sent.run.id.toText()) };
    default:
      return assertNever(sent);
  }
}

export async function readReminderResult(
  app: Perennial,
  rawRunId: string,
): Promise<ReminderStatus> {
  const parsed = TaskRunId.parse(rawRunId);
  switch (parsed.kind) {
    case "OK":
      break;
    case "ERR":
      return { kind: "UNAVAILABLE", reason: formatReason(parsed.error) };
    default:
      return assertNever(parsed);
  }

  const ref = sendAppointmentReminder.ref(parsed.value);
  // Bounded short wait reads the typed final outcome (including DeadlineCause) immediately if ended.
  const waited = await app.wait(ref, { maxWait: Duration.milliseconds(200) });
  switch (waited.kind) {
    case "COMPLETED":
      return {
        kind: "SENT",
        providerMessageId: waited.value.providerMessageId,
        sentAt: waited.value.sentAt.toDate(),
      };
    case "SMS_INVALID_PHONE":
      return { kind: "FAILED", reason: `SMS_INVALID_PHONE: ${waited.reason}` };
    case "SMS_PROVIDER_UNAVAILABLE":
      return { kind: "FAILED", reason: `SMS_PROVIDER_UNAVAILABLE: ${waited.detail}` };
    case "NOT_COMPLETED":
      switch (waited.reason.kind) {
        case "DEADLINE_PASSED":
          return { kind: "EXPIRED", cause: waited.reason.code, expiredAt: waited.reason.endedAt };
        case "BUILT_IN_FAILURE":
          return { kind: "FAILED", reason: `${waited.reason.code}: ${waited.reason.detail}` };
        case "CANCELLED":
          return { kind: "CANCELLED", cause: waited.reason.code };
        case "FAILED_OUTCOME_RETURNED":
          return { kind: "FAILED", reason: `${waited.reason.code}: the body returned a failed outcome` };
        default:
          return waited.reason satisfies never;
      }
    case "STILL_OPEN":
      return { kind: "PENDING", state: waited.state };
    case "NOT_READ":
      switch (waited.reason.kind) {
        case "RUN_DROPPED_BY_RETENTION":
        case "RUN_DROPPED_OUTSIDE_RETENTION":
          return { kind: "DROPPED_AFTER_RETENTION" };
        case "VALUE_ERASED":
        case "RUN_NOT_FOUND":
        case "RUN_NOT_FOUND_MAY_STILL_COMMIT":
        case "RUN_OF_ANOTHER_DEFINITION":
        case "INVALID_CALL":
        case "DEPLOY_ERROR":
        case "TRANSIENT_ERROR":
          return { kind: "UNAVAILABLE", reason: formatReason(waited.reason) };
        default:
          return assertNever(waited.reason);
      }
    default:
      return assertNever(waited);
  }
}
