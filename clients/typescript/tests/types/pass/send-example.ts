// Compile-pass cases of a send and a read through the app: the send error switch with a full match (`resend` of
// `ENQUEUE_FAILED`; `IDEMPOTENCY_KEY_CONFLICT` has `retryable: false`), the send
// options, and the read switch over the tag and the code of the task error.

import { defineTask, type Horsies, type IdempotencyKey, TaskId } from "../../../horsies/src/index.ts";
import { h } from "../../../horsies/src/wire/public.ts";

declare const app: Horsies;

function assertNever(value: never): never {
  throw new Error(`no case for ${String(value)}`);
}

const ValidatedOrder = h.object({ orderId: h.uuid(), total: h.decimal(), validatedAt: h.instant() });

const validateOrder = defineTask({
  name: "validate_order",
  input: { orderId: h.uuid(), lines: h.array(h.object({ sku: h.string(), quantity: h.int() })) },
  output: ValidatedOrder,
  errorCodes: ["EMPTY_ORDER", "INVALID_EMAIL"],
});

export async function sendAndRead(): Promise<void> {
  const sent = await app.send(validateOrder, { orderId: crypto.randomUUID(), lines: [{ sku: "a", quantity: 1 }] });

  if (!sent.ok) {
    switch (sent.error.code) {
      case "IDEMPOTENCY_KEY_CONFLICT":
        // Not retryable: `resend` does not take it. Send the owner's command, or use another key.
        console.warn(sent.error.ownerTaskId);
        break;
      case "ENQUEUE_FAILED":
        if (sent.error.retryable) {
          void (await app.resend(sent.error));
        }

        break;
      case "RELEASE_LINE_NOT_YET_ADVANCED":
        // Nothing was written; `resend` takes it, and the resend succeeds after the advance of the line settles.
        void (await app.resend(sent.error));
        break;
      case "RELEASE_LINE_NEWER":
        // Not retryable for this build: `resend` does not take it. A build of the database's line sends.
        console.warn(sent.error.stored, sent.error.ownLine);
        break;
      case "RELEASE_LINE_SUPERSEDED":
        // Not retryable for this build: `resend` does not take it. A build of the target line sends.
        console.warn(sent.error.toLine, sent.error.ownLine);
        break;
      case "RELEASE_LINE_MIGRATION_FAILED":
        // Not retryable: `resend` does not take it. Fix the cause, then run `upgrade` with a build of `toLine`.
        console.warn(sent.error.version, sent.error.sqlstate, sent.error.failure, sent.error.toLine);
        break;
      case "SEAT_RELAY_FULL":
        // Only a send from a SHARED_THREAD body gives it; nothing was sent, so a new send is the retry.
        void (await app.send(validateOrder, { orderId: crypto.randomUUID(), lines: [{ sku: "a", quantity: 1 }] }));
        break;
      case "VALIDATION_FAILED":
      case "PAYLOAD_TOO_LARGE":
      case "PAYLOAD_MISMATCH":
      case "SEND_SUPPRESSED":
        console.warn(sent.error.message);
        break;
      default:
        assertNever(sent.error);
    }

    return;
  }

  const handle = sent.value;
  const read = await handle.get({ waitMs: 5_000 });

  if (!read.ok) {
    console.warn(read.error.kind);

    return;
  }

  const outcome = read.value;

  switch (outcome.kind) {
    case "succeeded":
      console.log(outcome.value.total.toString(), outcome.value.validatedAt.epochNanoseconds);
      break;
    case "failed":
      switch (outcome.error.kind) {
        case "custom": {
          const code = outcome.error.code;

          switch (code) {
            case "EMPTY_ORDER":
            case "INVALID_EMAIL":
              break;
            default:
              assertNever(code);
          }

          break;
        }

        case "builtIn":
          console.warn(outcome.error.code);
          break;
        default:
          assertNever(outcome.error);
      }

      break;
    default:
      assertNever(outcome);
  }

  const info = await handle.info();

  if (info.ok) {
    console.log(info.value.status, info.value.attempts.length);
  }

  const stored = TaskId.parse(handle.taskId);

  if (stored.ok) {
    void (await app.taskHandle(validateOrder, stored.value).get());
  }
}

export async function sendWithOptions(): Promise<void> {
  void (await app.send(
    validateOrder,
    { orderId: crypto.randomUUID(), lines: [] },
    {
      idempotencyKey: "validate:1",
      goodUntil: Temporal.Now.instant().add({ minutes: 10 }),
      delaySeconds: 30,
      retention: { kind: "period", days: 30 },
    },
  ));
  void (await app.send(validateOrder, { orderId: crypto.randomUUID(), lines: [] }, { retention: { kind: "forever" } }));
}

/** A key with its own horizon, and a task that declares the horizon of its keyed sends. */
export async function sendWithKeyHorizon(): Promise<void> {
  const sendReceipt = defineTask({
    name: "send_receipt",
    input: { orderId: h.uuid() },
    output: h.null(),
    idempotencyKeyHorizon: Temporal.Duration.from({ days: 7 }),
  });

  const key: IdempotencyKey = { key: "receipt:42", horizon: Temporal.Duration.from({ days: 3 }) };

  void (await app.send(sendReceipt, { orderId: crypto.randomUUID() }, { idempotencyKey: key }));
  void (await app.send(sendReceipt, { orderId: crypto.randomUUID() }, { idempotencyKey: "receipt:43" }));
}

/** A key conflict is not retryable (`retryable: false`). */
export async function keyConflictIsNotRetryable(): Promise<void> {
  const sent = await app.send(validateOrder, { orderId: crypto.randomUUID(), lines: [] }, { idempotencyKey: "validate:2" });

  if (!sent.ok && sent.error.code === "IDEMPOTENCY_KEY_CONFLICT") {
    const retryable: false = sent.error.retryable;

    console.warn(retryable, sent.error.ownerTaskId);
  }
}
