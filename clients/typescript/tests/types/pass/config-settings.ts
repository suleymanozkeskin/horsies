// Compile-pass cases of the tagged settings: each worker profile setting kind, the pool recycle by age, each log sink
// kind, a switch over each kind of a codec refusal, and each outage tolerance kind with the profile budget override.

import {
  type AppConfigInput,
  ByteSize,
  type DatabaseConfigInput,
  type CodecRefused,
  configureLogging,
  type LogSinkSetting,
  OutageTolerance,
  type WorkerProfileInput,
} from "../../../horsies/src/index.ts";

export const withChildren: WorkerProfileInput = {
  isolated: { kind: "isolatedChildren", count: 2, recycle: { after: { kind: "taskLimit", tasks: 100 } } },
  sharedAsync: { kind: "sharedAsyncChildren", count: 1, seats: 50 },
  sharedThread: { kind: "sharedThreadChildren", count: 1, seats: 4 },
};

export const withoutChildren: WorkerProfileInput = {
  isolated: { kind: "noIsolatedChildren" },
  sharedAsync: { kind: "noSharedAsyncChildren" },
  sharedThread: { kind: "noSharedThreadChildren" },
};

export const broker: DatabaseConfigInput = {
  databaseUrl: { kind: "fromEnv", name: "DATABASE_URL" },
  poolRecycle: { kind: "after", seconds: 3_600 },
};

export const tolerated: AppConfigInput = {
  database: broker,
  databaseOutageTolerance: OutageTolerance.tolerate({ durationMs: 60_000, heldResultsBudget: ByteSize.mebibytes(256) }),
  idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
  workerProfiles: { io: { heldResultsBudget: ByteSize.mebibytes(64) } },
};

export const notTolerated: AppConfigInput = { database: broker, databaseOutageTolerance: OutageTolerance.none(), idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }) };

export function heldBytes(tolerance: OutageTolerance): number {
  switch (tolerance.kind) {
    case "none":
      return 0;
    case "tolerate":
      return tolerance.heldResultsBudget.sizeBytes;
  }
}

const toStderr: LogSinkSetting = { kind: "stderr" };

configureLogging({ sink: toStderr });

configureLogging({ sink: { kind: "function", sink: (records) => void records.length } });

export function refusalPlace(refused: CodecRefused): string {
  switch (refused.kind) {
    case "encodeRefused":
    case "decodeRefused":
      return `${refused.path}: ${refused.refusal}`;
    case "envelopeRefused":
      return `${refused.path}: ${refused.rule}`;
    case "readBackRefused":
      return `${refused.path}: ${refused.cause.kind}`;
    case "readBackChanged":
      return refused.path;
    default: {
      const unexpected: never = refused;

      return String(unexpected);
    }
  }
}
