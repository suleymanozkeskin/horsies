// expect: TS2322 at 11, TS2322 at 16, TS2322 at 20, TS2322 at 29
// The key horizon has no default: a config without `idempotencyKeyHorizon` is no config. A horizon is a
// `Temporal.Duration`, not a number; a key of the form `{ key, horizon }` names its horizon, and a task option takes a
// `Temporal.Duration` too.

import { type AppConfigInput, type DatabaseConfigInput, defineTask, OutageTolerance, type TaskSendOptions } from "../../../horsies/src/index.ts";
import { h } from "../../../horsies/src/wire/public.ts";

const database: DatabaseConfigInput = { databaseUrl: { kind: "fromEnv", name: "DATABASE_URL" } };

export const undeclared: AppConfigInput = { database, databaseOutageTolerance: OutageTolerance.none() };

export const inMilliseconds: AppConfigInput = {
  database,
  databaseOutageTolerance: OutageTolerance.none(),
  idempotencyKeyHorizon: 86_400_000,
};

export const keyWithoutHorizon: TaskSendOptions = {
  idempotencyKey: {
    key: "receipt:42",
  },
};

export const taskInMilliseconds = defineTask({
  name: "send_receipt",
  input: {},
  output: h.null(),
  idempotencyKeyHorizon: 86_400_000,
});
