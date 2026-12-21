import type { CampaignReportResult } from "./domain.js";

export type AnalyticsFetchResult =
  | { readonly kind: "READY"; readonly report: CampaignReportResult }
  | { readonly kind: "CAMPAIGN_NOT_FOUND"; readonly campaignId: string }
  | { readonly kind: "ANALYTICS_UNAVAILABLE"; readonly detail: string };

export interface AdAnalyticsClient {
  generateCampaignReport(
    campaignId: string,
    advertiserId: string,
    windowDays: number,
    idempotencyKey: string,
  ): Promise<AnalyticsFetchResult>;
}
