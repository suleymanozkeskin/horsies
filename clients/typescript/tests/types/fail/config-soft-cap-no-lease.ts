// expect: TS2322 at 10
// A soft cap claim mode with no lease: the core refuses a prefetch buffer above 0 without a claim lease.

import { type AppConfigInput, OutageTolerance } from "../../../horsies/src/index.ts";

export const config: AppConfigInput = {
  database: { databaseUrl: { kind: "fromEnv", name: "DATABASE_URL" } },
  databaseOutageTolerance: OutageTolerance.none(),
  idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
  claim: { kind: "softCap", prefetchBuffer: 4 },
};
