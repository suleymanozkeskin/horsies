// expect: TS2322 at 9, TS2741 at 13; floor: TS2322 at 9, TS2345 at 13
// The outage tolerance has no default: a config without `databaseOutageTolerance` is no config. `tolerate` takes the
// duration and the held results budget together.

import { type AppConfigInput, type DatabaseConfigInput, OutageTolerance } from "../../../horsies/src/index.ts";

const database: DatabaseConfigInput = { databaseUrl: { kind: "fromEnv", name: "DATABASE_URL" } };

export const undeclared: AppConfigInput = { database, idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }) };

export const durationOnly: AppConfigInput = {
  database,
  databaseOutageTolerance: OutageTolerance.tolerate({ durationMs: 60_000 }),
  idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
};
