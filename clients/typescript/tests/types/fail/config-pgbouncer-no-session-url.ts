// expect: TS2322 at 10
// A PgBouncer transaction-pool connection with no session database URL: the core refuses the mode without one.

import { type AppConfigInput, OutageTolerance } from "../../../horsies/src/index.ts";

export const config: AppConfigInput = {
  databaseOutageTolerance: OutageTolerance.none(),
  database: {
    databaseUrl: { kind: "fromEnv", name: "DATABASE_URL" },
    connection: { kind: "pgbouncerTransaction" },
  },
};
