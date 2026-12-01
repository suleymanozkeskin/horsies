// expect: TS2561 at 10
// The resend after a transient database error is `resendOnTransientError`; `resendOnTransientErr` is no config field.

import { type AppConfigInput, OutageTolerance } from "../../../horsies/src/index.ts";

export const config: AppConfigInput = {
  database: { databaseUrl: { kind: "fromEnv", name: "DATABASE_URL" } },
  databaseOutageTolerance: OutageTolerance.none(),
  idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
  resendOnTransientErr: true,
};
