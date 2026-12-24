import {
  Deadline,
  Definitions,
  Duration,
  Horsies,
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
} from "horsies";
import type { AttemptFacts, EncodedError, Reason, TaskResult, TaskRunStatus, WorkflowRunStatus } from "horsies";
import type { WebhookHttpClient } from "./clients.js";

/** The state of a run as text: its state code (the kind of a paused or ended run), and the end of an ended run. */
function stateText(status: TaskRunStatus | WorkflowRunStatus): string {
  switch (status.kind) {
    case "OPEN":
    case "QUARANTINED":
      return status.code;
    case "PAUSED":
    case "QUARANTINED_WHILE_PAUSED":
      return status.kind;
    case "ENDED":
      return `ENDED (${status.end})`;
    default:
      return status satisfies never;
  }
}
import {
  assertNever,
  classifyHttpStatus,
  type AttemptAuditRow,
  type DispatchOutcome,
  type SupportLookupResult,
  type WebhookDeliveryRequest,
} from "./domain.js";

export const webhookQueue = Queue("webhooks", { priority: 20 });

export const WebhookTimeout = defineError(
  "WEBHOOK_TIMEOUT",
  h.object({ elapsedMs: h.int() }),
);

export const WebhookServerError = defineError(
  "WEBHOOK_SERVER_ERROR",
  h.object({ status: h.int(), bodySnippet: h.string() }),
);

export const WebhookClientError = defineError(
  "WEBHOOK_CLIENT_ERROR",
  h.object({ status: h.int(), bodySnippet: h.string() }),
);

type WebhookError =
  | h.infer<typeof WebhookTimeout>
  | h.infer<typeof WebhookServerError>
  | h.infer<typeof WebhookClientError>;

const webhookInputSchema = h.object({
  eventId: h.string(),
  customerId: h.string(),
  url: h.string(),
  bodyJson: h.string(),
});

const webhookReceiptSchema = h.object({
  eventId: h.string(),
  status: h.int(),
  deliveredAt: h.instant(),
});

type WebhookReceiptValue = h.infer<typeof webhookReceiptSchema>;

const webhookRetry = Retry.exponential({
  maxAttempts: 6,
  base: Duration.seconds(2),
  maxDelay: Duration.minutes(2),
  jitterPct: 20,
  on: [WebhookTimeout, WebhookServerError, "TASK_TIMEOUT", ...PROCESS_LOSS_CODES],
});

export const deliverWebhook = defineTask({
  name: "deliver_webhook",
  input: webhookInputSchema,
  output: webhookReceiptSchema,
  errors: [WebhookTimeout, WebhookServerError, WebhookClientError],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(10),
  timeout: Duration.seconds(15),
  queue: webhookQueue,
  retry: webhookRetry,
  retention: Retention.days(30),
});

export function buildWebhookDefinitions(httpClient: WebhookHttpClient): Definitions {
  const impl = implement(
    deliverWebhook,
    async (attempt, input): Promise<TaskResult<WebhookReceiptValue, WebhookError>> => {
      const response = await httpClient.post(input.url, input.bodyJson, attempt.operationKey, 10_000);
      switch (response.kind) {
        case "TIMED_OUT":
          return err(WebhookTimeout({ elapsedMs: response.elapsedMs }));
        case "RESPONSE": {
          const statusClass = classifyHttpStatus(response.status);
          switch (statusClass) {
            case "SUCCESS":
              return ok({
                eventId: input.eventId,
                status: response.status,
                deliveredAt: Instant.fromDate(response.receivedAt),
              });
            case "CLIENT_ERROR":
              return err(WebhookClientError({ status: response.status, bodySnippet: response.bodySnippet }));
            case "SERVER_ERROR":
              return err(WebhookServerError({ status: response.status, bodySnippet: response.bodySnippet }));
            default:
              return assertNever(statusClass);
          }
        }
        default:
          return assertNever(response);
      }
    },
  );
  return Definitions({ tasks: [impl] });
}

export function createWebhookApp(databaseUrl: string, httpClient: WebhookHttpClient): Horsies {
  const defs = buildWebhookDefinitions(httpClient);
  const checked = check(defs);
  switch (checked.kind) {
    case "OK":
      break;
    case "ERR":
      throw new Error(
        `Invalid webhook config: ${checked.error.problems[0].code} (${checked.error.problems[0].detail})`,
      );
    default:
      return assertNever(checked);
  }

  const created = Horsies.create(defs, {
    database: { url: databaseUrl },
    worker: {
      name: "webhook-worker",
      sharedAsync: {
        count: 2,
        seatsPerProcess: 16,
        maxDrainTime: Duration.seconds(30),
      },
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

export async function dispatchAndWaitWebhook(
  app: Horsies,
  request: WebhookDeliveryRequest,
): Promise<DispatchOutcome> {
  const sendDeadline = Deadline.everyAttempt({ startBy: Duration.minutes(15) });
  const sent = await app.send(deliverWebhook, request, { deadline: sendDeadline });

  let runRef;
  switch (sent.kind) {
    case "SENT":
      runRef = sent.run;
      break;
    case "MAYBE_SENT": {
      const repaired = await app.repeat(sent);
      switch (repaired.kind) {
        case "SENT":
          runRef = repaired.run;
          break;
        case "NOT_SENT":
        case "MAYBE_SENT":
          return { kind: "SEND_REFUSED", reason: formatReason(repaired.reason) };
        default:
          return assertNever(repaired);
      }
      break;
    }
    case "NOT_SENT":
      return { kind: "SEND_REFUSED", reason: formatReason(sent.reason) };
    default:
      return assertNever(sent);
  }

  const runId = runRef.id.toText();
  const waited = await app.wait(runRef, { maxWait: Duration.seconds(30) });
  switch (waited.kind) {
    case "COMPLETED":
      return {
        kind: "DELIVERED",
        runId,
        receipt: { eventId: waited.value.eventId, status: waited.value.status, deliveredAt: waited.value.deliveredAt.toDate() },
      };
    case "WEBHOOK_CLIENT_ERROR":
      return {
        kind: "FINAL_CLIENT_ERROR",
        runId,
        status: waited.status,
        bodySnippet: waited.bodySnippet,
      };
    case "WEBHOOK_SERVER_ERROR":
      return {
        kind: "RETRY_EXHAUSTED_SERVER",
        runId,
        status: waited.status,
        bodySnippet: waited.bodySnippet,
      };
    case "WEBHOOK_TIMEOUT":
      return { kind: "RETRY_EXHAUSTED_TIMEOUT", runId, elapsedMs: waited.elapsedMs };
    case "STILL_OPEN":
      return { kind: "IN_PROGRESS", runId, state: waited.state };
    case "NOT_COMPLETED":
      switch (waited.reason.kind) {
        case "BUILT_IN_FAILURE":
          return { kind: "SYSTEM_OR_CANCEL", runId, reason: `${waited.reason.code}: ${waited.reason.detail}` };
        case "CANCELLED":
          return { kind: "SYSTEM_OR_CANCEL", runId, reason: `CANCELLED:${waited.reason.code}` };
        case "DEADLINE_PASSED":
          return { kind: "SYSTEM_OR_CANCEL", runId, reason: `DEADLINE_PASSED:${waited.reason.code}` };
        case "FAILED_OUTCOME_RETURNED":
          return { kind: "SYSTEM_OR_CANCEL", runId, reason: `FAILED_OUTCOME_RETURNED:${waited.reason.code}` };
        default:
          return waited.reason satisfies never;
      }
    case "NOT_READ":
      return { kind: "SYSTEM_OR_CANCEL", runId, reason: formatReason(waited.reason) };
    default:
      return assertNever(waited);
  }
}

/** The text of the data of a declared error: its encoded text, or why there is none. */
function errorDataText(data: EncodedError["data"]): string {
  if (data === undefined) {
    return "no data";
  }

  return "text" in data ? data.text : "data erased by retention";
}

function toAuditRow(facts: AttemptFacts): AttemptAuditRow {
  if (facts.kind === "OPEN") {
    return {
      attemptNumber: facts.number,
      workerId: facts.worker.toText(),
      claimedAt: facts.claimedAt,
      beganAt: facts.beganAt,
      status: "RUNNING",
      detail: "in progress",
      endedAt: undefined,
    };
  }
  if (facts.kind === "RELEASED_AT_DRAIN") {
    // The worker drained and gave the delivery back. The attempt is not over: a worker claims the same number
    // again, so the audit row has no end time and the same number can appear on two rows.
    return {
      attemptNumber: facts.number,
      workerId: facts.worker.toText(),
      claimedAt: facts.claimedAt,
      beganAt: facts.beganAt,
      status: "RELEASED_AT_DRAIN",
      detail: `released at drain ${facts.releasedAt.toISOString()}`,
      endedAt: undefined,
    };
  }
  const end = facts.end;
  switch (end.kind) {
    case "ATTEMPT_COMPLETED":
      return {
        attemptNumber: facts.number,
        workerId: facts.worker.toText(),
        claimedAt: facts.claimedAt,
        beganAt: facts.beganAt,
        status: "COMPLETED",
        detail: "delivered",
        endedAt: end.endedAt,
      };
    case "ATTEMPT_FAILED":
      return {
        attemptNumber: facts.number,
        workerId: facts.worker.toText(),
        claimedAt: facts.claimedAt,
        beganAt: facts.beganAt,
        status: "FAILED_DECLARED",
        detail: `${end.error.code}: ${errorDataText(end.error.data)}`,
        endedAt: end.endedAt,
      };
    case "ATTEMPT_ENDED_BY_HORSIES":
      return {
        attemptNumber: facts.number,
        workerId: facts.worker.toText(),
        claimedAt: facts.claimedAt,
        beganAt: facts.beganAt,
        status: "FAILED_HORSIES",
        detail: `${end.code} (by ${end.endedBy})`,
        endedAt: end.endedAt,
      };
    case "ATTEMPT_CANCELLED":
      return {
        attemptNumber: facts.number,
        workerId: facts.worker.toText(),
        claimedAt: facts.claimedAt,
        beganAt: facts.beganAt,
        status: "FAILED_HORSIES",
        detail: `CANCELLED:${end.cause}`,
        endedAt: end.endedAt,
      };
    default:
      return assertNever(end);
  }
}

export async function inspectWebhookAttempts(
  app: Horsies,
  rawRunId: string,
): Promise<SupportLookupResult> {
  const parsed = TaskRunId.parse(rawRunId);
  switch (parsed.kind) {
    case "OK":
      break;
    case "ERR":
      return { kind: "ERROR", reason: formatReason(parsed.error) };
    default:
      return assertNever(parsed);
  }

  const ref = deliverWebhook.ref(parsed.value);
  const stateRes = await app.state(ref);
  let runState: string;
  switch (stateRes.kind) {
    case "FOUND":
      runState = stateText(stateRes.value.state);
      break;
    case "NOT_READ":
      return { kind: "ERROR", reason: formatReason(stateRes.reason) };
    default:
      return assertNever(stateRes);
  }

  const attemptsRes = await app.attempts(ref);
  switch (attemptsRes.kind) {
    case "FOUND":
      return {
        kind: "FOUND",
        runId: ref.id.toText(),
        state: runState,
        attempts: attemptsRes.value.map(toAuditRow),
      };
    case "NOT_READ":
      return { kind: "ERROR", reason: formatReason(attemptsRes.reason) };
    default:
      return assertNever(attemptsRes);
  }
}
