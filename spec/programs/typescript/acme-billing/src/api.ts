// HTTP handlers of acme-billing, as plain functions. The web framework calls them; each returns a `Reply`.

import type { PoolClient } from "pg";

import {
  EveryAttempt,
  Duration,
  ok,
  Once,
  WorkflowRunId,
  type CallerTransaction,
  type DurableRunRef,
  type Err,
  type InvalidCall,
  type MaybeSent,
  type NotSent,
  type Ok,
  type Reason,
  type Sent,
  type SignalAwaitingReply,
  type TaskRunRef,
  type WorkflowRunState,
} from "perennial-engine";

import { createApiApp } from "./app";
import { enableTenantReconcile } from "./schedules";
import {
  FinanceApproval,
  INVOICE_STAGE,
  type ApprovalAck,
  type ChargeError,
  type ChargeInput,
  type ChargeReceipt,
  type FinanceApprovalPayload,
  type InvoiceEmailInput,
  type InvoiceError,
  type InvoiceInput,
  type InvoiceReceipt,
} from "./shared";
import { chargeCard, sendInvoiceEmail } from "./tasks/payments";
import { invoiceLifecycle } from "./workflows/invoice-lifecycle";
import { nightlyReconcile } from "./workflows/nightly-reconcile";

const CHARGE_WAIT = Duration.seconds(30);
const REPLY_WAIT = Duration.seconds(10);
// An invoice run that is still open this long after an end request ends cancelled.
const END_WINDOW = Duration.hours(1);

type ChargeRun = TaskRunRef<ChargeInput, ChargeReceipt, ChargeError>;
// a durable-function run and a graph run have their own ref types, DurableRunRef and GraphRunRef.
// requestEnd takes only a DurableRunRef, so a graph run there fails the type check, and its list of reasons has no
// graph refusal.
type InvoiceRun = DurableRunRef<InvoiceInput, InvoiceReceipt, InvoiceError>;

/** The response of an HTTP handler: a status code and text fields. The field names are the wire names. */
export interface Reply {
  readonly status: number;
  readonly body: Readonly<Record<string, string>>;
}

// language rule: a missing setting reads as undefined in TypeScript, not as an error, so the module checks it.
const DATABASE_URL = process.env["DATABASE_URL"];
if (DATABASE_URL === undefined) {
  console.error("DATABASE_URL is not set");
  process.exit(1);
}
const createdApp = createApiApp(DATABASE_URL);
if (createdApp.kind !== "OK") {
  console.error(`invalid Perennial config of the HTTP app: ${JSON.stringify(createdApp.error.problems)}`);
  process.exit(1);
}
const app = createdApp.value;

/** The answer of the service to a reason. It follows what must change before a second try can work, so a new
 * reason gets its answer without a change here. */
export function replyFor(reason: Reason): Reply {
  if (reason.kind === "RUN_NOT_FOUND") {
    return { status: 404, body: { error: reason.code } }; // this service tells "not found" apart from "gone for good"
  }
  switch (reason.retry) {
    case "AFTER_CALL_CHANGE": // the call is wrong
      return { status: 400, body: { error: reason.code, detail: reason.detail } };
    case "NEVER": // the target is gone for good
      return { status: 410, body: { error: reason.code } };
    case "AFTER_TARGET_STATE_CHANGE": // not now: the target must change first
      return { status: 409, body: { error: reason.code } };
    case "ONLY_AS_REPEAT":
    case "RECONCILE_BY_IDS": // it may have happened
      return { status: 202, body: { status: "not confirmed yet", error: reason.code } };
    case "LATER":
    case "SAME_CALL_AGAIN":
    case "SAME_CALL_READS_THE_STATE":
    case "AFTER_DEPLOYMENT_CHANGE":
    case "AFTER_CALLER_TRANSACTION_RESTART": // the same call later can work
      return { status: 503, body: { error: reason.code } };
    default:
      // language rule: TypeScript checks a switch for every case only through a never check: this line fails the
      // type check when a value has no answer.
      // The switch on reason.retry narrows `reason` itself, so the never check names `reason`.
      return reason satisfies never;
  }
}

// each type parameter of an outcome type has a default, so Sent | NotSent | MaybeSent takes the
// outcome of a send of any task.
/** The answer of a handler whose only call is a send. */
function replyForSend(outcome: Sent | NotSent | MaybeSent): Reply {
  switch (outcome.kind) {
    case "SENT":
      return { status: 202, body: { run_id: outcome.run.id.toText() } };
    case "NOT_SENT":
      return replyFor(outcome.reason);
    case "MAYBE_SENT":
      return { status: 202, body: { run_id: outcome.run.id.toText(), status: "not confirmed yet" } };
    default:
      return outcome satisfies never;
  }
}

/** The invoice run that a run id text names. */
function invoiceRun(runId: string): Ok<InvoiceRun> | Err<InvalidCall> {
  const parsed = WorkflowRunId.parse(runId);
  if (parsed.kind !== "OK") return parsed;
  return ok(invoiceLifecycle.ref(parsed.value));
}

/** The invoice row, its first email and its run commit together, or not at all. */
export async function createInvoice(client: PoolClient, invoice: InvoiceInput): Promise<Reply> {
  // Perennial sends BEGIN and COMMIT. After a failed Perennial call, PostgreSQL turns the COMMIT into a rollback.
  const done = await app.inTransaction(client, (tx) => insertInvoiceAndStart(tx, invoice));
  switch (done.kind) {
    case "COMMITTED":
    case "ROLLED_BACK":
      return done.value;
    case "NOT_COMMITTED":
      return replyFor(done.reason);
    case "MAYBE_COMMITTED":
      return { status: 202, body: { status: "not confirmed yet", error: done.reason.code } };
    default:
      return done satisfies never;
  }
}

async function insertInvoiceAndStart(tx: CallerTransaction<PoolClient>, invoice: InvoiceInput): Promise<Reply> {
  const inserted = await tx.connection.query(
    "INSERT INTO invoices (id, tenant_id, amount_cents) VALUES ($1, $2, $3) ON CONFLICT (id) DO NOTHING",
    [invoice.invoiceId, invoice.tenantId, invoice.amountCents],
  );
  // The primary key stops a second request here, so the start needs no key.
  if (inserted.rowCount === 0) {
    return { status: 409, body: { error: `invoice ${invoice.invoiceId} exists` } };
  }
  const email = await tx.now.send(sendInvoiceEmail, createdEmail(invoice));
  if (email.kind !== "SENT_ON_COMMIT") {
    return replyFor(email.reason); // this transaction can only roll back now
  }
  // A start with no key is written in the transaction too. Its run exists if and only if the transaction commits.
  const started = await tx.now.start(invoiceLifecycle, invoice);
  if (started.kind !== "STARTED_ON_COMMIT") {
    return replyFor(started.reason); // this transaction can only roll back now
  }
  return { status: 201, body: { run_id: started.run.id.toText() } };
}

/** Sends an invoice email again, when the customer asks for it. */
export async function resendInvoiceEmail(email: InvoiceEmailInput): Promise<Reply> {
  return replyForSend(await app.send(sendInvoiceEmail, email));
}

/** A keyed charge, then a bounded wait for its result. */
export async function chargeOneOff(charge: ChargeInput): Promise<Reply> {
  const key = Once(`charge-${charge.invoiceId}`, { keep: Duration.days(1) });
  const startBy = EveryAttempt(Duration.hours(1));
  const sent = await app.sendKeyed(chargeCard, charge, { key, startBy });
  switch (sent.kind) {
    case "SENT":
    case "ALREADY_SENT":
      return chargeResult(sent.run);
    case "KEY_CONFLICT":
      return {
        status: 409,
        body: { error: "this invoice has a charge with another input", run_id: sent.run.id.toText() },
      };
    case "NOT_SENT":
      return replyFor(sent.reason);
    case "MAYBE_KEYED_SENT": {
      const answer = replyFor(sent.reason);
      return { status: answer.status, body: { ...answer.body, run_id: sent.run.id.toText() } };
    }
    default:
      return sent satisfies never;
  }
}

/** Waits a bounded time for the result of a charge run. */
async function chargeResult(run: ChargeRun): Promise<Reply> {
  const outcome = await app.wait(run, { maxWait: CHARGE_WAIT });
  switch (outcome.kind) {
    case "COMPLETED":
      return { status: 200, body: { charge_id: outcome.value.chargeId } };
    case "CARD_DECLINED":
      return { status: 402, body: { error: `card declined: ${outcome.declineCode}` } };
    case "GATEWAY_TIMEOUT":
      return { status: 504, body: { error: "the payment gateway timed out" } };
    case "NOT_COMPLETED":
      return { status: 500, body: { error: outcome.reason.code } };
    case "STILL_OPEN":
      return { status: 202, body: { run_id: run.id.toText(), status: "charging" } };
    case "NOT_READ":
      return replyFor(outcome.reason);
    default:
      return outcome satisfies never;
  }
}

/** Sends the finance decision to the invoice run, then waits for its reply. */
export async function approveInvoice(
  runId: string,
  invoiceId: string,
  approval: FinanceApprovalPayload,
): Promise<Reply> {
  const parsed = invoiceRun(runId);
  if (parsed.kind !== "OK") return replyFor(parsed.error);
  const dedupKey = `approval-${invoiceId}-${approval.reviewer}`;
  // language rule: a signal payload is a plain object, so the call names the signal and the payload apart.
  const signaled = await app.signal(parsed.value, FinanceApproval, approval, { matchKey: invoiceId, dedupKey });
  switch (signaled.kind) {
    case "SIGNALED":
      return decisionReply(signaled.sent);
    case "NOT_SIGNALED":
    case "MAYBE_KEYED_SIGNALED":
      return replyFor(signaled.reason);
    default:
      return signaled satisfies never;
  }
}

/** Waits a bounded time for the reply of the invoice run to a finance decision. */
async function decisionReply(sent: SignalAwaitingReply<ApprovalAck>): Promise<Reply> {
  const reply = await app.waitReply(sent, { maxWait: REPLY_WAIT });
  switch (reply.kind) {
    case "REPLIED":
      return { status: 200, body: { accepted: String(reply.value.accepted), recorded_by: reply.value.recordedBy } };
    case "REPLY_NOT_COMING":
      return { status: 409, body: { error: `no reply will come: ${reply.cause}` } };
    case "STILL_OPEN":
      return { status: 202, body: { status: "the decision is delivered; no reply yet" } };
    case "NOT_READ":
      return replyFor(reply.reason);
    default:
      return reply satisfies never;
  }
}

/** Asks the invoice run to end. At its approval wait the run ends itself; a run still open at the end of the window
 * ends cancelled. */
export async function cancelInvoice(runId: string, note: string): Promise<Reply> {
  const parsed = invoiceRun(runId);
  if (parsed.kind !== "OK") return replyFor(parsed.error);
  const ended = await app.requestEnd(parsed.value, { window: END_WINDOW, reason: note });
  switch (ended.kind) {
    case "END_REQUEST_RECORDED":
    case "EARLIER_END_REQUEST_KEPT":
      return { status: 202, body: { status: "end requested", window_ends_at: ended.windowEndsAt.toJSON() } };
    case "NOT_APPLIED":
    case "MAYBE_APPLIED":
      return replyFor(ended.reason);
    default:
      return ended satisfies never;
  }
}

/** The state of a workflow run as reply text: its state code, or how it ended. */
function stateText(status: WorkflowRunState): string {
  switch (status.kind) {
    case "OPEN":
    case "QUARANTINED":
      return status.code;
    case "PAUSED":
    case "QUARANTINED_WHILE_PAUSED":
      return status.kind;
    case "ENDED":
      return status.end;
    default:
      return status satisfies never;
  }
}

/** The run state and the latest published stage. "Not published yet" is a fact, not a failure. */
export async function invoiceStatus(runId: string): Promise<Reply> {
  const parsed = invoiceRun(runId);
  if (parsed.kind !== "OK") return replyFor(parsed.error);
  const run = parsed.value;
  // A read gives FOUND (its value) or NOT_READ (reason).
  const read = await app.state(run);
  if (read.kind !== "FOUND") return replyFor(read.reason);
  const state = stateText(read.value.state);
  const stage = await app.published(run, INVOICE_STAGE);
  switch (stage.kind) {
    case "PUBLISHED":
      return { status: 200, body: { state, stage: stage.value } };
    case "NOT_PUBLISHED_YET":
      return { status: 200, body: { state, stage: "STARTING" } };
    case "NOT_READ":
      return replyFor(stage.reason);
    default:
      return stage satisfies never;
  }
}

/** Starts a reconciliation of one tenant now, outside the nightly schedule. */
export async function reconcileNow(tenantId: string, accountIds: readonly string[]): Promise<Reply> {
  const started = await app.start(nightlyReconcile, { tenantId, accountIds });
  switch (started.kind) {
    case "STARTED":
      return { status: 202, body: { run_id: started.run.id.toText() } };
    case "NOT_STARTED":
      if (started.reason.kind === "RUN_LIMIT_FULL") {
        return { status: 429, body: { error: `a reconciliation of tenant ${tenantId} is open; try later` } };
      }
      return replyFor(started.reason);
    case "MAYBE_STARTED":
      return { status: 202, body: { run_id: started.run.id.toText(), status: "not confirmed yet" } };
    default:
      return started satisfies never;
  }
}

/** Gives one tenant its own nightly reconciliation schedule. */
export async function enableNightlyReconcile(tenantId: string, accountIds: readonly string[]): Promise<Reply> {
  const scheduled = await enableTenantReconcile(app, tenantId, accountIds);
  switch (scheduled.kind) {
    case "SCHEDULE_CREATED":
      return { status: 201, body: { schedule: scheduled.name } };
    case "SCHEDULE_ALREADY_CREATED":
      return { status: 200, body: { schedule: scheduled.name } };
    case "SCHEDULE_NAME_TAKEN":
      return { status: 409, body: { error: `tenant ${tenantId} has another nightly reconciliation` } };
    case "SCHEDULE_NOT_CREATED":
    case "MAYBE_SCHEDULE_CREATED":
      return replyFor(scheduled.reason);
    default:
      return scheduled satisfies never;
  }
}

function createdEmail(invoice: InvoiceInput): InvoiceEmailInput {
  return {
    invoiceId: invoice.invoiceId,
    toEmail: invoice.customerEmail,
    subject: `Invoice ${invoice.invoiceId} created`,
    body: "Your invoice is now being processed.",
  };
}
