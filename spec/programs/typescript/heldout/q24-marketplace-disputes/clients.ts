export type ImageScanResult =
  | { readonly kind: "CLEAN"; readonly authenticityScore: number }
  | { readonly kind: "TAMPERED"; readonly reason: string };

export interface EscrowClient {
  holdFunds(orderId: string, amountCents: number, idempotencyKey: string): Promise<string>;
  refundBuyer(orderId: string, buyerId: string, amountCents: number, idempotencyKey: string): Promise<void>;
  releaseToSeller(orderId: string, sellerId: string, amountCents: number, idempotencyKey: string): Promise<void>;
  closeDisputeLedger(disputeId: string, resolution: string, idempotencyKey: string): Promise<void>;
}

export interface EvidenceImageScanner {
  scanEvidenceImage(imageKey: string, idempotencyKey: string): Promise<ImageScanResult>;
}

export interface SurveyClient {
  sendDisputeSurvey(disputeId: string, buyerId: string, sellerId: string, idempotencyKey: string): Promise<void>;
}

export interface DisputeAuditClient {
  recordDisputeEnd(disputeId: string, endKind: string, detail: string, idempotencyKey: string): Promise<void>;
}
