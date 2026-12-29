// Outside services of acme-billing. Declared, not built here. No Perennial name.

// language rule: TypeScript has no keyword arguments, so the named arguments of a call are one object.

export interface StripeChargeOutcome {
  readonly id: string;
  readonly declined: boolean;
  readonly declineCode: string;
  readonly timedOut: boolean;
}

export interface StripeRefundOutcome {
  readonly id: string;
  readonly rejected: boolean;
  readonly reason: string;
}

export interface OverdueInvoice {
  readonly id: string;
  readonly customerEmail: string;
  readonly amountCents: number;
}

export interface LedgerPostOutcome {
  readonly entryId: string;
  readonly rejected: boolean;
  readonly reason: string;
}

export interface LedgerCompareOutcome {
  readonly diffCents: number;
  readonly apiDown: boolean;
}

/** How an invoice run ended, as the metrics system records it. */
export type InvoiceEnd = "COMPLETED" | "FAILED" | "CANCELLED" | "DEADLINE_PASSED";

export interface StripeClient {
  charge(request: {
    readonly customerId: string;
    readonly amountCents: number;
    readonly idempotencyKey: string;
  }): Promise<StripeChargeOutcome>;
  refund(request: {
    readonly chargeId: string;
    readonly reason: string;
    readonly idempotencyKey: string;
  }): Promise<StripeRefundOutcome>;
  listOverdue(request: { readonly lookbackHours: number }): Promise<readonly OverdueInvoice[]>;
}

export interface MailerClient {
  send(request: { readonly to: string; readonly subject: string; readonly body: string }): Promise<void>;
}

export interface MetricsClient {
  recordInvoiceEnd(request: {
    readonly invoiceId: string;
    readonly tenantId: string;
    readonly end: InvoiceEnd;
  }): Promise<void>;
}

export interface LedgerClient {
  postPayment(request: {
    readonly tenantId: string;
    readonly invoiceId: string;
    readonly chargeId: string;
    readonly amountCents: number;
    readonly idempotencyKey: string;
  }): Promise<LedgerPostOutcome>;

  compareAccount(tenantId: string, accountId: string): Promise<LedgerCompareOutcome>;

  /** Saves the summary only when `fencingToken` is above the token stored for the tenant (the store compares
   * tokens: `WHERE last_fencing_token < $token`), so an older attempt never overwrites a newer summary. */
  saveSummary(request: {
    readonly tenantId: string;
    readonly checked: number;
    readonly failed: number;
    readonly totalDiscrepancyCents: number;
    readonly fencingToken: number;
  }): Promise<void>;
}

export declare const stripeClient: StripeClient;
export declare const mailer: MailerClient;
export declare const metrics: MetricsClient;
export declare const ledgerClient: LedgerClient;
