// horsies declarations and the plain records of acme-billing. Pure values; no app.

import { defineError, definePublishedValue, defineSignal, h, Queue, RunLimit } from "horsies";

// Queues (priority 1 is the highest). A definition that names no queue uses the default queue.
export const PAYMENTS = Queue("payments", { priority: 1 });
export const WORKFLOWS = Queue("workflows", { priority: 2 });
export const NOTIFICATIONS = Queue("notifications", { priority: 3 });

// h.infer<typeof X> is the type of the schema X (or of the error X). A schema and its type have one name, so each
// type is written once.
// language rule: field names are camelCase, as TypeScript names them. The names of tasks, queues, signals and errors
// keep their stored text.

/** Where an invoice is, for dashboards. */
export const InvoiceStage = h.enumOf([
  "AWAITING_FINANCE_APPROVAL",
  "DENIED",
  "CANCELLED",
  "APPROVAL_EXPIRED",
  "CHARGE_NOTICE_SENT",
  "CHARGING",
  "DECLINED",
  "PAYMENT_UNAVAILABLE",
  "PAID",
  "REFUNDED",
  "REFUND_REJECTED",
]);
export type InvoiceStage = h.infer<typeof InvoiceStage>;

export const ApprovalAck = h.object({
  accepted: h.bool(),
  recordedBy: h.string(),
});
export type ApprovalAck = h.infer<typeof ApprovalAck>;

export const InvoiceInput = h.object({
  invoiceId: h.string(),
  tenantId: h.string(),
  customerId: h.string(),
  customerEmail: h.string(),
  amountCents: h.int(),
});
export type InvoiceInput = h.infer<typeof InvoiceInput>;

export const InvoiceReceipt = h.object({
  invoiceId: h.string(),
  chargeId: h.string(),
});
export type InvoiceReceipt = h.infer<typeof InvoiceReceipt>;

export const InvoiceEmailInput = h.object({
  invoiceId: h.string(),
  toEmail: h.string(),
  subject: h.string(),
  body: h.string(),
});
export type InvoiceEmailInput = h.infer<typeof InvoiceEmailInput>;

export const ChargeInput = h.object({
  invoiceId: h.string(),
  customerId: h.string(),
  amountCents: h.int(),
});
export type ChargeInput = h.infer<typeof ChargeInput>;

export const ChargeReceipt = h.object({
  chargeId: h.string(),
  amountCents: h.int(),
});
export type ChargeReceipt = h.infer<typeof ChargeReceipt>;

export const PaymentPosting = h.object({
  tenantId: h.string(),
  invoiceId: h.string(),
  chargeId: h.string(),
  amountCents: h.int(),
});
export type PaymentPosting = h.infer<typeof PaymentPosting>;

export const LedgerEntry = h.object({
  entryId: h.string(),
});
export type LedgerEntry = h.infer<typeof LedgerEntry>;

export const RefundInput = h.object({
  chargeId: h.string(),
  reason: h.string(),
});
export type RefundInput = h.infer<typeof RefundInput>;

export const RefundReceipt = h.object({
  refundId: h.string(),
});
export type RefundReceipt = h.infer<typeof RefundReceipt>;

export const DunningSweepInput = h.object({
  lookbackHours: h.int(),
});
export type DunningSweepInput = h.infer<typeof DunningSweepInput>;

export const DunningSummary = h.object({
  remindersSent: h.int(),
  /** Refused, or the reply was lost; the next sweep tries again. */
  remindersNotConfirmed: h.int(),
});
export type DunningSummary = h.infer<typeof DunningSummary>;

export const ReconcileInput = h.object({
  tenantId: h.string(),
  accountIds: h.array(h.string()),
});
export type ReconcileInput = h.infer<typeof ReconcileInput>;

export const LedgerRowInput = h.object({
  tenantId: h.string(),
  accountId: h.string(),
});
export type LedgerRowInput = h.infer<typeof LedgerRowInput>;

export const LedgerRowResult = h.object({
  accountId: h.string(),
  discrepancyCents: h.int(),
});
export type LedgerRowResult = h.infer<typeof LedgerRowResult>;

export const ReconcileSummary = h.object({
  tenantId: h.string(),
  checked: h.int(),
  failed: h.int(),
  totalDiscrepancyCents: h.int(),
});
export type ReconcileSummary = h.infer<typeof ReconcileSummary>;

// At most one open reconciliation per tenant. A second start is refused while one is open.
export const PER_TENANT_RECONCILE = RunLimit("per_tenant_reconcile", { initialMaxOpen: 1, whenFull: "REFUSE" });

export function tenantOf(input: ReconcileInput): string {
  return input.tenantId;
}

// Published values (read with `app.published`).
export const CHARGE_PROGRESS = definePublishedValue({ name: "charge_progress_pct", value: h.int() });
export const INVOICE_STAGE = definePublishedValue({ name: "invoice_stage", value: InvoiceStage });

// language rule: a signal payload is a plain object, so its schema and the signal are two values, and a signal call
// passes the signal and the payload apart.
export const FinanceApprovalPayload = h.object({
  approved: h.bool(),
  reviewer: h.string(),
  note: h.string(),
});
export type FinanceApprovalPayload = h.infer<typeof FinanceApprovalPayload>;

export const FinanceApproval = defineSignal({
  name: "finance_approval",
  payload: FinanceApprovalPayload,
  reply: ApprovalAck,
  bufferLimit: 10,
  matchKey: "REQUIRED",
});

// Declared errors: a code and its data are one fact. `horsies check` refuses a code that is the name of a built-in
// code. h.infer<typeof X> is the type of the error X.

export const CardDeclined = defineError("CARD_DECLINED", h.object({ declineCode: h.string() }));
export type CardDeclined = h.infer<typeof CardDeclined>;

export const GatewayTimeout = defineError("GATEWAY_TIMEOUT", h.object({ provider: h.string() }));
export type GatewayTimeout = h.infer<typeof GatewayTimeout>;

export const CHARGE_ERRORS = [CardDeclined, GatewayTimeout] as const;
export type ChargeError = h.infer<(typeof CHARGE_ERRORS)[number]>;

export const RefundRejected = defineError("REFUND_REJECTED", h.object({ reason: h.string() }));
export type RefundRejected = h.infer<typeof RefundRejected>;

export const LedgerRejected = defineError("LEDGER_REJECTED", h.object({ reason: h.string() }));
export type LedgerRejected = h.infer<typeof LedgerRejected>;

export const LedgerApiUnavailable = defineError("LEDGER_API_UNAVAILABLE", h.object({ accountId: h.string() }));
export type LedgerApiUnavailable = h.infer<typeof LedgerApiUnavailable>;

// The errors of an invoice run. Each one says what happened to the invoice, not to a step.

export const ApprovalDenied = defineError("APPROVAL_DENIED", h.object({ by: h.string() }));
export type ApprovalDenied = h.infer<typeof ApprovalDenied>;

export const ApprovalExpired = defineError("APPROVAL_EXPIRED");
export type ApprovalExpired = h.infer<typeof ApprovalExpired>;

export const PaymentDeclined = defineError("PAYMENT_DECLINED", h.object({ declineCode: h.string() }));
export type PaymentDeclined = h.infer<typeof PaymentDeclined>;

export const PaymentUnavailable = defineError("PAYMENT_UNAVAILABLE", h.object({ provider: h.string() }));
export type PaymentUnavailable = h.infer<typeof PaymentUnavailable>;

/** The ledger refused the payment, and the charge went back to the customer. */
export const PaymentReversed = defineError("PAYMENT_REVERSED", h.object({ reason: h.string() }));
export type PaymentReversed = h.infer<typeof PaymentReversed>;

/** The ledger refused the payment, and the payment provider refused the refund. A person must act. */
export const ReversalRejected = defineError(
  "REVERSAL_REJECTED",
  h.object({ chargeId: h.string(), reason: h.string() }),
);
export type ReversalRejected = h.infer<typeof ReversalRejected>;

export const INVOICE_ERRORS = [
  ApprovalDenied,
  ApprovalExpired,
  PaymentDeclined,
  PaymentUnavailable,
  PaymentReversed,
  ReversalRejected,
] as const;
export type InvoiceError = h.infer<(typeof INVOICE_ERRORS)[number]>;
