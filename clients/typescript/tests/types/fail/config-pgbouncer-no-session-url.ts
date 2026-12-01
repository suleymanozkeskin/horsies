// expect: TS2322 at 11
// A PgBouncer transaction-pool connection with no session database URL: the core refuses the mode without one.

import { type AppConfigInput, OutageTolerance } from "../../../horsies/src/index.ts";

export const config: AppConfigInput = {
  databaseOutageTolerance: OutageTolerance.none(),
  idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
  database: {
    databaseUrl: { kind: "fromEnv", name: "DATABASE_URL" },
    connection: { kind: "pgbouncerTransaction" },
  },
};
