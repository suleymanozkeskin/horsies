export type HttpPostResult =
  | { readonly kind: "RESPONSE"; readonly status: number; readonly bodySnippet: string; readonly receivedAt: Date }
  | { readonly kind: "TIMED_OUT"; readonly elapsedMs: number };

export interface WebhookHttpClient {
  post(url: string, bodyJson: string, idempotencyKey: string, timeoutMs: number): Promise<HttpPostResult>;
}
