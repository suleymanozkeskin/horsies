// The bounds that the stub of the configuration names, checked through `Perennial.create`: a value on a bound is
// accepted, and a value outside it is a config problem. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH); no database is opened.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { check, Definitions, defineTask, Perennial, implement, Retention, type Cluster, StoredValueLimit } from "../../perennial/src/index.ts";
import { ok } from "../../perennial/src/engine/results.ts";
import { h } from "../../perennial/src/engine/schema.ts";
import { Duration } from "../../perennial/src/engine/units.ts";

requireDevAddon();

const Work = defineTask({
  name: "old_bounds_work",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retention: Retention.days(1),
});

const WORK_BODY = implement(Work, async (_attempt, input) => ok(input));
const DEFINITIONS = Definitions({ tasks: [WORK_BODY] });
const URL = "postgresql://postgres@127.0.0.1:55433/perennial_bounds_never_opened";
const SHARED_ASYNC = { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) };

type Config = Parameters<typeof Perennial.create>[1];

function create(config: Config): "OK" | "ERR" {
  return Perennial.create(DEFINITIONS, config).kind;
}

function worker(extra: Record<string, unknown>): Config {
  return { database: { url: URL }, worker: { name: "bounds", sharedAsync: SHARED_ASYNC, ...extra } } as Config;
}

function withShared(shared: Record<string, unknown>): Config {
  return { database: { url: URL }, worker: { name: "bounds", sharedAsync: { ...SHARED_ASYNC, ...shared } } } as Config;
}

const seconds = Duration.seconds;
const milliseconds = Duration.milliseconds;

interface Bound {
  readonly field: string;
  readonly make: (value: number) => Config;
  readonly accepted: readonly number[];
  readonly refused: readonly number[];
}

/** A setting of the whole database: a part of the definitions. */
interface ClusterBound {
  readonly field: string;
  readonly make: (value: number) => Cluster;
  readonly accepted: readonly number[];
  readonly refused: readonly number[];
}

const CLUSTER_BOUNDS: readonly ClusterBound[] = [
  { field: "cluster.storedValueLimit", make: (v) => ({ storedValueLimit: StoredValueLimit.atMostBytes(v) }), accepted: [1024, 267_386_880], refused: [1023, 268_435_457] },
  { field: "cluster.repeatRecords days", make: (v) => ({ repeatRecords: Duration.days(v) }), accepted: [1, 1825], refused: [0, 1826] },
  { field: "cluster.workerSnapshots days", make: (v) => ({ workerSnapshots: Duration.days(v) }), accepted: [1, 1825], refused: [0, 1826] },
  { field: "cluster.incidentRecords days", make: (v) => ({ incidentRecords: Duration.days(v) }), accepted: [1, 1825], refused: [0, 1826] },
  { field: "cluster.batchesAtOnce", make: (v) => ({ batchesAtOnce: v }), accepted: [0, 10_000], refused: [-1, 10_001] },
];

for (const bound of CLUSTER_BOUNDS) {
  describe(`the bound of ${bound.field}`, () => {
    const checked = (value: number) => check(Definitions({ tasks: [WORK_BODY], cluster: bound.make(value) })).kind;

    for (const value of bound.accepted) {
      test(`${value} is accepted`, () => {
        assert.equal(checked(value), "OK");
      });
    }

    for (const value of bound.refused) {
      test(`${value} is refused`, () => {
        assert.equal(checked(value), "ERR");
      });
    }
  });
}

const BOUNDS: readonly Bound[] = [
  { field: "sharedAsync.count", make: (v) => withShared({ count: v }), accepted: [1, 1024], refused: [0, 1025] },
  { field: "sharedAsync.seatsPerProcess", make: (v) => withShared({ seatsPerProcess: v }), accepted: [1, 1000], refused: [0, 1001] },
  { field: "isolated.count", make: (v) => ({ database: { url: URL }, worker: { name: "bounds", sharedAsync: SHARED_ASYNC, isolated: { count: v } } }) as Config, accepted: [1, 1024], refused: [0, 1025] },
  { field: "worker.claimLease seconds", make: (v) => worker({ claimLease: seconds(v) }), accepted: [1, 3600], refused: [0, 3601] },
  { field: "worker.beatInterval seconds", make: (v) => worker({ beatInterval: seconds(v), selfStopAfter: seconds(3600) }), accepted: [1, 120], refused: [0, 121] },
  { field: "worker.selfStopAfter seconds", make: (v) => worker({ beatInterval: seconds(1), selfStopAfter: seconds(v) }), accepted: [2, 3600], refused: [1, 3601] },
  { field: "worker.livenessMargin seconds", make: (v) => worker({ livenessMargin: seconds(v) }), accepted: [1, 600], refused: [0, 601] },
  { field: "workflows.wakeUpCrashLimit", make: (v) => worker({ workflows: { wakeUpCrashLimit: v } }), accepted: [1, 1000], refused: [0, 1001] },
  { field: "workflows.wakeUpTimeLimit seconds", make: (v) => worker({ workflows: { wakeUpCrashLimit: 3, wakeUpTimeLimit: seconds(v) } }), accepted: [30, 3600], refused: [0, 3601] },
  { field: "workflows.wakeUpTimeSlice seconds", make: (v) => worker({ workflows: { wakeUpCrashLimit: 3, wakeUpTimeSlice: seconds(v), wakeUpTimeLimit: seconds(3600) } }), accepted: [1, 600], refused: [0, 601] },
  { field: "workflows.linger seconds", make: (v) => worker({ workflows: { wakeUpCrashLimit: 3, linger: seconds(v) } }), accepted: [0, 20], refused: [61] },
  { field: "scheduler.checkInterval seconds", make: (v) => ({ database: { url: URL }, scheduler: { checkInterval: seconds(v) } }) as Config, accepted: [1, 60], refused: [0, 61] },
  { field: "telemetry.metrics.port", make: (v) => ({ database: { url: URL }, telemetry: { metrics: { port: v } } }) as Config, accepted: [1, 65_535], refused: [0, 65_536] },
  { field: "telemetry.metrics.host bytes", make: (v) => ({ database: { url: URL }, telemetry: { metrics: { port: 9100, host: "h".repeat(v) } } }) as Config, accepted: [1, 253], refused: [0, 254] },
  { field: "relay POLL every milliseconds", make: (v) => ({ database: { url: URL }, appDatabases: [{ name: "app", url: URL, relayWake: { kind: "POLL", every: milliseconds(v) } }] }) as Config, accepted: [100, 5000], refused: [99, 0] },
];

for (const bound of BOUNDS) {
  describe(`the bound of ${bound.field}`, () => {
    for (const value of bound.accepted) {
      test(`${value} is accepted`, () => {
        assert.equal(create(bound.make(value)), "OK");
      });
    }

    for (const value of bound.refused) {
      test(`${value} is refused`, () => {
        assert.equal(create(bound.make(value)), "ERR");
      });
    }
  });
}

