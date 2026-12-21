export type SmsSendResult =
  | { readonly kind: "SENT"; readonly providerMessageId: string; readonly sentAt: Date }
  | { readonly kind: "INVALID_PHONE"; readonly reason: string }
  | { readonly kind: "PROVIDER_UNAVAILABLE"; readonly detail: string };

export interface SmsClient {
  sendSms(phone: string, text: string, idempotencyKey: string): Promise<SmsSendResult>;
}
