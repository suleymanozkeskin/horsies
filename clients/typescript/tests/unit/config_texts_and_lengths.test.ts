// A text of the configuration that UTF-8 cannot encode, a length with a part below one microsecond, and a choice outside
// its closed set: `Perennial.create` answers `INVALID_CONFIG` with the place of each one and throws nothing. One answer holds every
// problem of the configuration and of the definitions. A definition problem that the core finds needs the addon
// (PERENNIAL_NATIVE_ADDON_PATH). No database is opened.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { serializeAppConfigForBridge } from "../../perennial/src/engine/app.ts";
import { type AppDatabase, Definitions, defineTask, Duration, h, Perennial, implement, ok, Queue, Retention, type Telemetry } from "../../perennial/src/index.ts";

const LONE_SURROGATE = "a\ud800b";
const URL_TEXT = "postgresql://user@127.0.0.1:55433/perennial_never_opened";
const DATABASE = { url: URL_TEXT };
const LEDGER: AppDatabase = { name: "ledger", url: URL_TEXT, relayWake: { kind: "LISTEN_ON_DATABASE_URL" } };
const POOL = { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) };

type Config = Parameters<typeof Perennial.create>[1];

/** The code and the subject of each problem of a refused configuration. */
function problemsOf(definitions: Definitions, config: Config): readonly (readonly [string, string])[] {
  const created = Perennial.create(definitions, config);

  assert.ok(created.kind === "ERR", "the configuration was accepted");

  return created.error.problems.map((problem) => [problem.code, problem.subject.text]);
}

function definitionsWithTask(name: string, queue?: Queue): Definitions {
  const task = defineTask({ name, input: h.none(), output: h.none(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10), retention: Retention.days(1), ...(queue === undefined ? {} : { queue }) });

  return Definitions({ tasks: [implement(task, async () => ok(null))] });
}

const TEXTS: Readonly<Record<string, readonly [string, Config]>> = {
  "database.url": ["DATABASE_URL_MALFORMED", { database: { url: LONE_SURROGATE } }],
  "database.poolerSessionUrl": ["DATABASE_URL_MALFORMED", { database: { url: URL_TEXT, poolerSessionUrl: LONE_SURROGATE } }],
  "appDatabases[0].name": ["TEXT_NOT_UTF8", { database: DATABASE, appDatabases: [{ ...LEDGER, name: LONE_SURROGATE }] }],
  "appDatabases[0].url": ["DATABASE_URL_MALFORMED", { database: DATABASE, appDatabases: [{ ...LEDGER, url: LONE_SURROGATE }] }],
  "appDatabases[0].schema": ["TEXT_NOT_UTF8", { database: DATABASE, appDatabases: [{ ...LEDGER, schema: LONE_SURROGATE }] }],
  "appDatabases[0].relayWake.url": [
    "DATABASE_URL_MALFORMED",
    { database: DATABASE, appDatabases: [{ ...LEDGER, relayWake: { kind: "LISTEN_ON_SESSION_URL", url: LONE_SURROGATE } }] },
  ],
  "worker.name": ["TEXT_NOT_UTF8", { database: DATABASE, worker: { name: LONE_SURROGATE, sharedAsync: POOL } }],
  "telemetry.otlpTraceEndpoint": ["TEXT_NOT_UTF8", { database: DATABASE, telemetry: { otlpTraceEndpoint: LONE_SURROGATE } }],
};

describe("a text of the configuration that UTF-8 cannot encode", () => {
  for (const [place, [code, config]] of Object.entries(TEXTS)) {
    test(`is refused with its place, and nothing is thrown: ${place}`, () => {
      assert.deepEqual(problemsOf(Definitions({}), config), [[code, `config ${place}`]]);
    });
  }
});

/** `config` with `value` at `place` (members and indexes), set at run time as a JavaScript program can set it: the types
 * refuse the value. */
function withWrongChoice(config: Config, place: readonly string[], value: unknown): Config {
  const member = place.at(-1);
  let holder: unknown = config;

  for (const step of place.slice(0, -1)) {
    assert.ok(holder instanceof Object, `no object before ${step}`);
    holder = Reflect.get(holder, step);
  }

  assert.ok(holder instanceof Object && member !== undefined && Reflect.set(holder, member, value));

  return config;
}

const wrongLogs = (): Config => withWrongChoice({ database: DATABASE, telemetry: { logs: "TEXT" } }, ["telemetry", "logs"], "YAML");

const CHOICES: Readonly<Record<string, Config>> = {
  "telemetry.logs": wrongLogs(),
  "worker.parentCpu": withWrongChoice({ database: DATABASE, worker: { name: "w", sharedAsync: POOL } }, ["worker", "parentCpu"], 2),
  "appDatabases[0].relayWake.kind": withWrongChoice(
    { database: DATABASE, appDatabases: [{ ...LEDGER, relayWake: { kind: "LISTEN_ON_DATABASE_URL" } }] },
    ["appDatabases", "0", "relayWake", "kind"],
    "LISTEN",
  ),
};

describe("a choice of the configuration outside its closed set", () => {
  for (const [place, config] of Object.entries(CHOICES)) {
    test(`is refused with its place, and nothing is thrown: ${place}`, () => {
      assert.deepEqual(problemsOf(Definitions({}), config), [["VALUE_OUT_OF_BOUND", `config ${place}`]]);
    });
  }

  test("names the value and the set", () => {
    const created = Perennial.create(Definitions({}), wrongLogs());

    assert.ok(created.kind === "ERR");
    assert.equal(created.error.problems[0].detail, 'config telemetry.logs is "YAML"; it is one of TEXT, JSON');
  });
});

describe("a length of the configuration", () => {
  test("with a part below one microsecond is refused with its place, each one in the same answer", () => {
    const fraction = Duration.microseconds(1_500_000.5);

    const problems = problemsOf(Definitions({}), {
      database: { ...DATABASE, acquireTimeout: fraction },
      giveUpAfter: fraction,
      worker: { name: "w", sharedAsync: { ...POOL, maxDrainTime: fraction }, beatInterval: fraction },
    });

    assert.deepEqual(
      problems.toSorted(),
      ["database.acquireTimeout", "giveUpAfter", "worker.beatInterval", "worker.sharedAsync.maxDrainTime"].map((place) => [
        "DURATION_NOT_WHOLE_MICROSECONDS",
        `config ${place}`,
      ]),
    );
  });

  test("below zero is one problem, also for the poll interval of a relay", () => {
    const appDatabases: readonly AppDatabase[] = [{ ...LEDGER, relayWake: { kind: "POLL", every: Duration.seconds(-1) } }];

    assert.deepEqual(problemsOf(Definitions({}), { database: DATABASE, appDatabases }), [["DURATION_NOT_ABOVE_ZERO", "config appDatabases[0].relayWake.every"]]);
  });
});

describe("the problems of the definitions and of the configuration", () => {
  const config: Config = { database: { ...DATABASE, poolSize: 1.5 } };

  test("are in one answer when the core cannot read a text of the definitions", () => {
    assert.deepEqual(problemsOf(definitionsWithTask(LONE_SURROGATE), config), [
      ["TEXT_NOT_UTF8", "task name"],
      ["VALUE_OUT_OF_BOUND", "config database.poolSize"],
    ]);
  });

  test("are in one answer when the core finds the problem of the definitions", () => {
    assert.deepEqual(problemsOf(definitionsWithTask("wide_priority", Queue("wide", { priority: 32_768 })), config), [
      ["VALUE_OUT_OF_BOUND", "queue wide"],
      ["VALUE_OUT_OF_BOUND", "config database.poolSize"],
    ]);
  });
});

describe("an app database with the name of a member that each object has", () => {
  test("reaches the core, which judges the name", () => {
    const text = serializeAppConfigForBridge({ database: DATABASE, appDatabases: [{ ...LEDGER, name: "__proto__" }] }, null);

    assert.match(text, /"app_databases":\{"__proto__":\{"kind":"SEPARATE"/u);
  });
});

describe("the metrics endpoint in the client configuration", () => {
  const sentMetricsOf = (telemetry: Telemetry | undefined): unknown => {
    const json: unknown = JSON.parse(serializeAppConfigForBridge({ database: DATABASE, telemetry }, null));

    // SAFETY: the serializer writes a JSON object with the section `telemetry`.
    return (json as { readonly telemetry: { readonly metrics: unknown } }).telemetry.metrics;
  };

  test("an endpoint with no host listens on localhost", () => {
    assert.deepEqual(sentMetricsOf({ metrics: { port: 9100 } }), { port: 9100, host: "localhost" });
  });

  test("an endpoint with a host keeps it", () => {
    assert.deepEqual(sentMetricsOf({ metrics: { port: 9100, host: "0.0.0.0" } }), { port: 9100, host: "0.0.0.0" });
  });

  test("no endpoint is sent as null", () => {
    assert.equal(sentMetricsOf(undefined), null);
  });
});
