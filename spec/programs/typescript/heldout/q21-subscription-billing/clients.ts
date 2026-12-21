export type ChargeResult =
  | { readonly kind: "CHARGED"; readonly invoiceId: string; readonly chargedAt: Date }
  | { readonly kind: "CARD_DECLINED"; readonly reason: string }
  | { readonly kind: "GATEWAY_UNAVAILABLE"; readonly detail: string };

export type TaxRuleCheckResult =
  | { readonly kind: "CHECKED"; readonly ruleChanged: boolean; readonly ruleVersion: string; readonly rateBps: number }
  | { readonly kind: "TAX_SERVICE_UNAVAILABLE"; readonly detail: string };

export interface BillingGatewayClient {
  chargeMonthly(
    customerId: string,
    planId: string,
    billingMonth: string,
    amountCents: number,
    idempotencyKey: string,
  ): Promise<ChargeResult>;
}

export interface TaxServiceClient {
  checkTaxRule(taxRegion: string, currentRuleVersion: string): Promise<TaxRuleCheckResult>;
}
