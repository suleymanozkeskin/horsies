// The bounds that the stub of the configuration names, checked through `Horsies.create`: a value on a bound is
// accepted, and a value outside it is a config problem. A bound that `create` does not hold is a `test.failing`:
// bun fails it when it starts to pass. Needs the addon (HORSIES_NATIVE_ADDON_PATH); no database is opened.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { requireDevAddon } from "../../horsies/src/native/dev-addon.ts";
import { Definitions, defineTask, Horsies, implement, Retention } from "../../horsies/src/index.ts";
import { ok } from "../../horsies/src/v9/results.ts";
import { h } from "../../horsies/src/v9/schema.ts";
import { Duration } from "../../horsies/src/v9/units.ts";

requireDevAddon();

const Work = defineTask({
  name: "old_bounds_work",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retention: Retention.days(1),
});

const DEFINITIONS = Definitions({ tasks: [implement(Work, async (_attempt, input) => ok(input))] });
const URL = "postgresql://postgres@127.0.0.1:55433/horsies_bounds_never_opened";
const SHARED_ASYNC = { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) };

type Config = Parameters<typeof Horsies.create>[1];

function create(config: Config): "OK" | "ERR" {
  return Horsies.create(DEFINITIONS, config).kind;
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
  { field: "cluster.storedValueLimitBytes", make: (v) => worker({ cluster: { storedValueLimitBytes: v } }), accepted: [1024, 268_435_456], refused: [1023, 268_435_457] },
  { field: "cluster.repeatRecords days", make: (v) => worker({ cluster: { repeatRecords: Duration.days(v) } }), accepted: [1, 1825], refused: [0, 1826] },
  { field: "cluster.workerSnapshots days", make: (v) => worker({ cluster: { workerSnapshots: Duration.days(v) } }), accepted: [1, 1825], refused: [0, 1826] },
  { field: "cluster.incidentRecords days", make: (v) => worker({ cluster: { incidentRecords: Duration.days(v) } }), accepted: [1, 1825], refused: [0, 1826] },
  { field: "cluster.batchesAtOnce", make: (v) => worker({ cluster: { batchesAtOnce: v } }), accepted: [0, 10_000], refused: [-1, 10_001] },
  { field: "scheduler.checkInterval seconds", make: (v) => ({ database: { url: URL }, scheduler: { checkInterval: seconds(v) } }) as Config, accepted: [1, 60], refused: [0, 61] },
  { field: "telemetry.metricsPort", make: (v) => ({ database: { url: URL }, telemetry: { metricsPort: v } }) as Config, accepted: [1, 65_535], refused: [0, 65_536] },
  { field: "relay POLL every milliseconds", make: (v) => ({ database: { url: URL }, appDatabases: [{ name: "app", url: URL, relayWake: { kind: "POLL", every: milliseconds(v) } }] }) as Config, accepted: [100, 5000], refused: [99, 0] },
];

/** The cases that the stub bounds and that `create` accepts, or refuses with a raise (`telemetry.metricsPort`): found by runs of this file, each a possible bug. */
const KEPT_OUTSIDE_THE_STUB = new Set<string>([
  "cluster.repeatRecords days=0",
  "cluster.workerSnapshots days=0",
  "cluster.incidentRecords days=0",
  "scheduler.checkInterval seconds=0",
  "scheduler.checkInterval seconds=61",
  "telemetry.metricsPort=0",
  "telemetry.metricsPort=65536",
  "relay POLL every milliseconds=99",
  "relay POLL every milliseconds=0",
]);

for (const bound of BOUNDS) {
  describe(`the bound of ${bound.field}`, () => {
    for (const value of bound.accepted) {
      test(`${value} is accepted`, () => {
        assert.equal(create(bound.make(value)), "OK");
      });
    }

    for (const value of bound.refused) {
      const label = `${bound.field}=${value}`;
      const define = KEPT_OUTSIDE_THE_STUB.has(label) ? test.failing : test;

      define(`${value} is refused`, () => {
        assert.equal(create(bound.make(value)), "ERR");
      });
    }
  });
}

