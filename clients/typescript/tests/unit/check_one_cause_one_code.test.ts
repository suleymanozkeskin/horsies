// One cause of a refused declaration is one problem with the code of its cause (the spec: `model/catalog.toml`), at
// `check` and at `Perennial.create`, never a defect and never a code that the client makes up:
// - a schedule pattern that the core cannot parse has the core's code (`CRON_EXPRESSION_MALFORMED`,
//   `DURATION_NOT_WHOLE_SECONDS`, `VALUE_OUT_OF_BOUND`), and every time zone that is no IANA name is `TIME_ZONE_UNKNOWN`
//   (the client answered `VALUE_OUT_OF_BOUND` for both, and the core added `NAME_INVALID` for an empty zone);
// - a shared thread task sends the cancel grace that it declares (the client dropped it), so the check refuses it;
// - each distinct queue, run limit and signal declaration is listed once, so the check reports a name declared with two
//   settings (the client kept the first queue and run limit and the last signal limit);
// - a name or a version that the code registry cannot hold registers no body (create threw a `ClientDefect`);
// - a text with a lone surrogate is one problem (create and check threw a `ClientDefect`);
// - a declared length at or below zero, or with a part below one microsecond, reaches the check as given;
// - a refused check that lists no problem is a defect, not a made-up `VALUE_OUT_OF_BOUND`.
// Needs the addon; no database is opened.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import {
  check,
  Definitions,
  defineDatabaseStepTask,
  defineDurableFunction,
  defineError,
  defineGraph,
  definePublishedValue,
  defineSignal,
  defineTask,
  Duration,
  EndHook,
  h,
  Perennial,
  implement,
  ok,
  Queue,
  Retention,
  Retry,
  PlaceReuseDelay,
  RunDeadline,
  RunLimit,
  Schedule,
  ScheduleSet,
  SchedulePattern,
  AllOf,
} from "../../perennial/src/index.ts";
import type { KeyedRunLimit, SchedulePattern as SchedulePatternType } from "../../perennial/src/index.ts";
import { PerennialDefect } from "../../perennial/src/defect.ts";
import { configProblemOf, nativeProblemOf, problemsOfRefusedCheck } from "../../perennial/src/engine/native_problems.ts";
import { serializeDefinitions } from "../../perennial/src/engine/serialize.ts";

const UNREACHABLE_URL = "postgresql://postgres@127.0.0.1:1/perennial_never_opened?connect_timeout=1";
const QUEUE = Queue("occ_queue", { priority: 10 });
const LONG_NAME = "n".repeat(256);

type Program = ReturnType<typeof Definitions>;

type Problems = readonly (readonly [string, string])[];

function taskNamed(name: string, options: Record<string, unknown> = {}): ReturnType<typeof defineTask> {
  return defineTask({
    name,
    input: h.int(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    queue: QUEUE,
    timeout: Duration.seconds(30),
    retention: Retention.days(7),
    ...options,
  } as Parameters<typeof defineTask>[0]);
}

function tasks(...defs: ReturnType<typeof defineTask>[]): Program {
  return Definitions({ tasks: defs.map((def) => implement(def, async (_attempt, input) => ok(input))) });
}

/** The options may be wrong on purpose; the deadline has its type, so that a form that a definition refuses does not pass. */
function durableNamed(name: string, options: Record<string, unknown> & { readonly deadline?: RunDeadline } = {}): ReturnType<typeof defineDurableFunction> {
  return defineDurableFunction({
    name,
    version: 1,
    input: h.int(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    queue: QUEUE,
    deadline: RunDeadline.after(Duration.minutes(5)),
    retention: Retention.days(7),
    ...options,
  } as Parameters<typeof defineDurableFunction>[0]);
}

function durables(...defs: ReturnType<typeof defineDurableFunction>[]): Program {
  return Definitions({ workflows: defs.map((def) => implement(def, async (_ctx, input) => ok(input))) });
}

function scheduled(options: { readonly pattern?: SchedulePatternType; readonly timezone?: string; readonly name?: string; readonly target?: ReturnType<typeof defineTask>; readonly startWithin?: Duration }): Program {
  const target = options.target ?? taskNamed("occ_scheduled");

  return Definitions({
    tasks: [implement(target, async (_attempt, input) => ok(input))],
    schedules: ScheduleSet({ name: "test", schedules: [
      Schedule({
        name: options.name ?? "occ_schedule",
        target,
        input: 1,
        pattern: options.pattern ?? SchedulePattern.hourly({ minute: 0 }),
        timezone: options.timezone ?? "UTC",
        catchUp: 1,
        ...(options.startWithin === undefined ? {} : { startWithin: options.startWithin }),
      }),
    ] }),
  });
}

/** The code and the subject of each problem of `check`, or `[]` when it passes. */
function checked(definitions: Program): Problems {
  const outcome = check(definitions);

  return outcome.kind === "OK" ? [] : outcome.error.problems.map((p) => [p.code, p.subject.text] as const);
}

/** The code and the subject of each problem of `Perennial.create` with a worker, or `[]` when it creates the app. */
function created(definitions: Program): Problems {
  const outcome = Perennial.create(definitions, {
    database: { url: UNREACHABLE_URL },
    worker: {
      name: "occ",
      sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) },
      workflows: { wakeUpCrashLimit: 3 },
    },
  });

  if (outcome.kind === "OK") {
    void outcome.value.close();

    return [];
  }

  assert.equal(outcome.error.kind, "INVALID_CONFIG");

  return outcome.error.problems.map((p) => [p.code, p.subject.text] as const);
}

/** `check` and `Perennial.create` give exactly `expected`. */
function assertBoth(definitions: Program, expected: Problems): void {
  assert.deepEqual(checked(definitions), expected, "check");
  assert.deepEqual(created(definitions), expected, "Perennial.create");
}

describe("a schedule pattern that the core cannot parse has the core's code", () => {
  for (const [label, pattern, code] of [
    ["a cron text of three words", SchedulePattern.cron("invalid cron expr"), "CRON_EXPRESSION_MALFORMED"],
    ["a cron text of four fields", SchedulePattern.cron("0 0 * *"), "CRON_EXPRESSION_MALFORMED"],
    ["an interval of 1.5 s", SchedulePattern.interval(Duration.milliseconds(1500)), "DURATION_NOT_WHOLE_SECONDS"],
    ["a cron text of 256 bytes", SchedulePattern.cron(`0 0 * * *${" ".repeat(247)}`), "VALUE_OUT_OF_BOUND"],
    ["a cron minute of 61", SchedulePattern.cron("61 * * * *"), "VALUE_OUT_OF_BOUND"],
  ] as const) {
    it(`${label} is ${code}`, () => {
      assertBoth(scheduled({ pattern }), [[code, "schedule occ_schedule"]]);
    });
  }
});

describe("a time zone that is no IANA name is TIME_ZONE_UNKNOWN only", () => {
  for (const timezone of ["", "+05:00", "utc", "Nope/Zone", "x".repeat(65)]) {
    it(`the time zone ${JSON.stringify(timezone.slice(0, 12))}`, () => {
      assertBoth(scheduled({ timezone }), [["TIME_ZONE_UNKNOWN", "schedule occ_schedule"]]);
    });
  }
});

describe("a shared thread task sends the cancel grace that it declares", () => {
  // SAFETY: the public type of a shared thread task takes no grace; a JavaScript caller can still pass one.
  const withGrace = taskNamed("occ_thread_grace", { execution: "SHARED_THREAD", cancelGrace: Duration.seconds(1) });
  const withoutGrace = taskNamed("occ_thread", { execution: "SHARED_THREAD" });

  it("the bundle holds the declared grace, and none when the task declares none", () => {
    const bundle = JSON.parse(serializeDefinitions(tasks(withGrace, withoutGrace)).bundleJson) as {
      readonly definitions: { readonly tasks: readonly { readonly placement: { readonly cancel_grace_micros: unknown } }[] };
    };

    assert.deepEqual(
      bundle.definitions.tasks.map((task) => task.placement.cancel_grace_micros),
      [1_000_000, null],
    );
  });

  it("the check refuses the grace once; a shared thread task without a grace has no grace problem", () => {
    // A TypeScript task cannot run on a thread seat (`SUPPORTED_EXECUTION_KINDS`), so the core also refuses the mode
    // of both tasks; this test pins only the grace.
    const grace = (definitions: Program): Problems => checked(definitions).filter(([code]) => code === "CANCEL_GRACE_ON_BLOCKING_SHARED_TASK");

    assert.deepEqual(grace(tasks(withGrace)), [["CANCEL_GRACE_ON_BLOCKING_SHARED_TASK", "task occ_thread_grace"]]);
    assert.deepEqual(grace(tasks(withoutGrace)), []);
  });
});

describe("the reuse delay of a run limit", () => {
  it("declares a reuse delay with the point from which it counts", () => {
    const declaredReuse = (delay: PlaceReuseDelay): unknown => {
      const runLimit = RunLimit("occ_gap_limit", { initialMaxOpen: 1, whenFull: "WAIT", placeReuseDelay: delay });

      const bundle = JSON.parse(serializeDefinitions(tasks(taskNamed("occ_gap", { runLimit }))).bundleJson) as {
        readonly definitions: { readonly run_limits: readonly { readonly place_reuse: { readonly counts_from: string } }[] };
      };

      return bundle.definitions.run_limits[0]?.place_reuse.counts_from;
    };

    assert.equal(declaredReuse(PlaceReuseDelay.fromTake(Duration.seconds(3))), "TAKE");
    assert.equal(declaredReuse(PlaceReuseDelay.fromEnd(Duration.seconds(3))), "HOLDER_END");
  });
});

describe("each distinct queue, run limit and signal declaration is listed once", () => {
  it("two queues of one name with different priorities are QUEUE_NAME_REPEATED", () => {
    const first = taskNamed("occ_q_first", { queue: Queue("occ_shared_queue", { priority: 1 }) });
    const second = taskNamed("occ_q_second", { queue: Queue("occ_shared_queue", { priority: 2 }) });

    assertBoth(tasks(first, second), [["QUEUE_NAME_REPEATED", "queues"]]);
  });

  it("two equal queue declarations of one name are one queue", () => {
    const first = taskNamed("occ_q_same_first", { queue: Queue("occ_same_queue", { priority: 3 }) });
    const second = taskNamed("occ_q_same_second", { queue: Queue("occ_same_queue", { priority: 3 }) });

    assertBoth(tasks(first, second), []);
  });

  it("two run limits of one name with different settings are RUN_LIMIT_NAME_REPEATED; equal ones are one", () => {
    const first = taskNamed("occ_l_first", { runLimit: RunLimit("occ_limit", { initialMaxOpen: 2, whenFull: "REFUSE" }) });
    const second = taskNamed("occ_l_second", { runLimit: RunLimit("occ_limit", { initialMaxOpen: 3, whenFull: "REFUSE" }) });
    const third = taskNamed("occ_l_third", { runLimit: RunLimit("occ_limit", { initialMaxOpen: 2, whenFull: "REFUSE" }) });

    assertBoth(tasks(first, second), [["RUN_LIMIT_NAME_REPEATED", "run limits"]]);
    assertBoth(tasks(first, third), []);
  });

  it("a signal with two buffer limits on two versions is SIGNAL_BUFFER_LIMIT_CONFLICT; one limit on both is one signal", () => {
    const two = defineSignal({ name: "go", payload: h.int(), bufferLimit: 2 });
    const three = defineSignal({ name: "go", payload: h.int(), bufferLimit: 3 });
    const twoAgain = defineSignal({ name: "go", payload: h.int(), bufferLimit: 2 });

    assertBoth(
      durables(durableNamed("occ_signals", { signals: [two] }), durableNamed("occ_signals", { version: 2, signals: [three] })),
      [["SIGNAL_BUFFER_LIMIT_CONFLICT", "workflow occ_signals"]],
    );
    assertBoth(
      durables(durableNamed("occ_signals", { signals: [two] }), durableNamed("occ_signals", { version: 2, signals: [twoAgain] })),
      [],
    );
  });

  it("a signal with two match key rules on two versions is SIGNAL_MATCH_KEY_RULE_CONFLICT", () => {
    const plain = defineSignal({ name: "go", payload: h.int(), bufferLimit: 2 });
    const keyed = defineSignal({ name: "go", payload: h.int(), bufferLimit: 2, matchKey: "REQUIRED" });

    assertBoth(
      durables(durableNamed("occ_rules", { signals: [plain] }), durableNamed("occ_rules", { version: 2, signals: [keyed] })),
      [["SIGNAL_MATCH_KEY_RULE_CONFLICT", "workflow occ_rules"]],
    );
  });

  it("a published value on two versions is one name; a version that lists it twice is PUBLISHED_VALUE_NAME_REPEATED", () => {
    const progress = definePublishedValue({ name: "progress", value: h.int() });

    const once = durables(
      durableNamed("occ_published", { published: [progress] }),
      durableNamed("occ_published", { version: 2, published: [progress] }),
    );

    const twice = durables(
      durableNamed("occ_published", { published: [progress] }),
      durableNamed("occ_published", { version: 2, published: [progress, progress] }),
    );

    const workflowsOf = (definitions: Program): unknown =>
      (JSON.parse(serializeDefinitions(definitions).bundleJson) as { readonly definitions: { readonly workflows: unknown } }).definitions
        .workflows;

    assert.deepEqual(workflowsOf(once), [{ name: "occ_published", form: "DURABLE_FUNCTION", signals: [], published_value_names: ["progress"] }]);
    assert.deepEqual(workflowsOf(twice), [
      { name: "occ_published", form: "DURABLE_FUNCTION", signals: [], published_value_names: ["progress", "progress"] },
    ]);
    assertBoth(once, []);
    assertBoth(twice, [["PUBLISHED_VALUE_NAME_REPEATED", "workflow occ_published"]]);
  });
});

describe("the waits of a fixed retry policy", () => {
  it("a policy object with 2 waits for 4 attempts meets the guard of the core", () => {
    // `Retry.fixed` takes one delay, so a TypeScript policy always has one wait; this policy object holds two, as the
    // bundle form allows, to show that the waits reach the check as given.
    const oneWait = Retry.fixed({ maxAttempts: 4, delay: Duration.seconds(1), on: ["TASK_TIMEOUT"] });
    const twoWaits = { ...oneWait, _intervals: [Duration.seconds(1), Duration.seconds(2)] } as typeof oneWait;

    assertBoth(tasks(taskNamed("occ_waits", { retry: oneWait })), []);
    assertBoth(tasks(taskNamed("occ_waits", { retry: twoWaits })), [["RETRY_WAIT_COUNT_MISMATCH", "task occ_waits"]]);
  });
});

describe("a name or a version that the code registry cannot hold registers no body", () => {
  it("an empty task name is NAME_INVALID", () => {
    assertBoth(tasks(taskNamed("")), [["NAME_INVALID", "task "]]);
  });

  it("a task name declared twice is TASK_NAME_REPEATED", () => {
    assertBoth(tasks(taskNamed("occ_twice"), taskNamed("occ_twice")), [["TASK_NAME_REPEATED", "tasks"]]);
  });

  it("a database step task name of 256 bytes is NAME_INVALID", () => {
    const step = defineDatabaseStepTask({ name: LONG_NAME, input: h.int(), output: h.int(), timeout: Duration.seconds(5) });
    // A queued task gives the worker of `create` a queue to serve.
    const queued = taskNamed("occ_step_neighbour");

    assertBoth(
      Definitions({ tasks: [implement(step, async () => ok(1)), implement(queued, async (_attempt, input) => ok(input))] }),
      [["NAME_INVALID", `task ${LONG_NAME}`]],
    );
  });

  it("a durable function and a graph name of 256 bytes are NAME_INVALID", () => {
    assertBoth(durables(durableNamed(LONG_NAME)), [["NAME_INVALID", `workflow ${LONG_NAME}`]]);

    const step = defineTask({
      name: "occ_graph_step",
      input: h.int(),
      output: h.int(),
      execution: "SHARED_ASYNC",
      queue: QUEUE,
      timeout: Duration.seconds(30),
      retention: Retention.days(7),
    });

    const graph = defineGraph({
      name: LONG_NAME,
      version: 1,
      input: h.int(),
      output: h.int(),
      execution: "SHARED_ASYNC",
      queue: QUEUE,
      deadline: RunDeadline.after(Duration.minutes(5)),
      retention: Retention.days(7),
    });

    const definitions = Definitions({
      tasks: [implement(step, async (_attempt, input) => ok(input))],
      workflows: [
        implement(graph, {
          checkInputs: [1],
          build(g, input) {
            const node = g.task("n", step, input);

            return g.end({ output: node, completesWhen: AllOf([node]) });
          },
        }),
      ],
    });

    assertBoth(definitions, [["NAME_INVALID", `workflow ${LONG_NAME}`]]);
  });

  it("a workflow version listed twice is WORKFLOW_VERSION_LISTED_TWICE", () => {
    assertBoth(durables(durableNamed("occ_version"), durableNamed("occ_version")), [
      ["WORKFLOW_VERSION_LISTED_TWICE", "workflow versions"],
    ]);
  });
});

describe("a text with a lone surrogate is one TEXT_NOT_UTF8 whose subject names the text", () => {
  const lone = "\uD800x";

  it("a task, a queue, a run limit and a published value name", () => {
    assertBoth(tasks(taskNamed(lone)), [["TEXT_NOT_UTF8", "task name"]]);
    assertBoth(tasks(taskNamed("occ_lone_queue", { queue: Queue(lone, { priority: 1 }) })), [["TEXT_NOT_UTF8", "queue name"]]);
    assertBoth(tasks(taskNamed("occ_lone_limit", { runLimit: RunLimit(lone, { initialMaxOpen: 1, whenFull: "REFUSE" }) })), [
      ["TEXT_NOT_UTF8", "run limit name"],
    ]);
    assertBoth(tasks(taskNamed("occ_lone_published", { published: [definePublishedValue({ name: lone, value: h.int() })] })), [
      ["TEXT_NOT_UTF8", "task occ_lone_published published value name"],
    ]);
  });

  it("the key field of a run limit", () => {
    // SAFETY: the type refuses this key field; the test gives it to the check at run time.
    const limit = RunLimit("occ_keyed", { initialMaxOpen: 1, whenFull: "REFUSE" }).perKey({ field: lone }) as unknown as KeyedRunLimit<unknown>;

    assertBoth(tasks(taskNamed("occ_lone_key", { runLimit: limit })), [["TEXT_NOT_UTF8", "run limit occ_keyed key field"]]);
  });

  it("a workflow, a signal, a wait target and an end hook target name", () => {
    const unlisted = taskNamed(lone);

    assertBoth(durables(durableNamed(lone)), [["TEXT_NOT_UTF8", "workflow name"]]);
    assertBoth(durables(durableNamed("occ_lone_signal", { signals: [defineSignal({ name: lone, payload: h.int(), bufferLimit: 1 })] })), [
      ["TEXT_NOT_UTF8", "workflow occ_lone_signal signal name"],
    ]);
    assertBoth(durables(durableNamed("occ_lone_wait", { otherTargets: [unlisted] })), [["TEXT_NOT_UTF8", "workflow occ_lone_wait version 1 wait target name"]]);
    assertBoth(durables(durableNamed("occ_lone_hook", { endHooks: [EndHook.task(unlisted)] })), [
      ["TEXT_NOT_UTF8", "workflow occ_lone_hook version 1 end hook target name"],
    ]);
  });

  it("a schedule name and a schedule target name", () => {
    assertBoth(scheduled({ name: lone }), [["TEXT_NOT_UTF8", "schedule name"]]);
    assertBoth(scheduled({ target: taskNamed(lone) }), [
      ["TEXT_NOT_UTF8", "task name"],
      ["TEXT_NOT_UTF8", "schedule occ_schedule schedule target name"],
    ]);
  });

  it("an error code, a time zone and a cron text", () => {
    const code = `E${lone}`;

    assertBoth(tasks(taskNamed("occ_lone_error", { errors: [defineError(code)] })), [["TEXT_NOT_UTF8", "task occ_lone_error error code text"]]);
    assertBoth(scheduled({ timezone: lone }), [["TEXT_NOT_UTF8", "schedule occ_schedule time zone"]]);
    assertBoth(scheduled({ pattern: SchedulePattern.cron(`0 0 * * ${lone}`) }), [["TEXT_NOT_UTF8", "schedule occ_schedule pattern text"]]);
  });
});

describe("a declared length reaches the check as given", () => {
  const NEGATIVE = Duration.seconds(-1);

  it("a negative run limit reuse delay, run deadline, end hook deadline and schedule deadline are DURATION_NOT_ABOVE_ZERO", () => {
    const hookTarget = taskNamed("occ_hook_target");

    assertBoth(tasks(taskNamed("occ_reuse", { runLimit: RunLimit("occ_reuse_limit", { initialMaxOpen: 1, whenFull: "REFUSE", placeReuseDelay: PlaceReuseDelay.fromEnd(NEGATIVE) }) })), [
      ["DURATION_NOT_ABOVE_ZERO", "run limit occ_reuse_limit"],
    ]);
    assertBoth(durables(durableNamed("occ_deadline", { deadline: RunDeadline.after(NEGATIVE) })), [["DURATION_NOT_ABOVE_ZERO", "workflow occ_deadline version 1"]]);
    const hooked = durableNamed("occ_hook", { endHooks: [EndHook.task(hookTarget, { startWithin: NEGATIVE })] });

    assertBoth(
      Definitions({
        tasks: [implement(hookTarget, async (_attempt, input) => ok(input))],
        workflows: [implement(hooked, async (_ctx, input) => ok(input))],
      }),
      [["DURATION_NOT_ABOVE_ZERO", "workflow occ_hook version 1"]],
    );
    assertBoth(scheduled({ startWithin: NEGATIVE }), [["DURATION_NOT_ABOVE_ZERO", "schedule occ_schedule"]]);
  });

  it("a timeout with a part below one microsecond is DURATION_NOT_WHOLE_MICROSECONDS of its task", () => {
    assertBoth(tasks(taskNamed("occ_fraction", { timeout: Duration.microseconds(30_000_000.5) })), [
      ["DURATION_NOT_WHOLE_MICROSECONDS", "task occ_fraction"],
    ]);
  });
});

describe("a graph node id with a lone surrogate is TEXT_NOT_UTF8 in the client", () => {
  function graphWithNodeId(nodeId: string): Program {
    const task = defineTask({
      name: "occ_node_id_task",
      input: h.int(),
      output: h.int(),
      execution: "SHARED_ASYNC",
      queue: QUEUE,
      timeout: Duration.seconds(30),
      retry: Retry.none(),
      retention: Retention.days(7),
    });

    const graph = defineGraph({
      name: "occ_node_id_graph",
      version: 1,
      input: h.int(),
      output: h.int(),
      execution: "SHARED_ASYNC",
      queue: QUEUE,
      deadline: RunDeadline.after(Duration.minutes(5)),
      retention: Retention.days(7),
    });

    return Definitions({
      tasks: [implement(task, async (_attempt, input) => ok(input))],
      workflows: [
        implement(graph, {
          checkInputs: [1],
          build(g, input) {
            const node = g.task(nodeId, task, input);

            return g.end({ output: node, completesWhen: AllOf([node]) });
          },
        }),
      ],
    });
  }

  it("check names the text and does not reach the bridge", () => {
    assert.deepEqual(checked(graphWithNodeId("a\uD800")), [["TEXT_NOT_UTF8", "workflow occ_node_id_graph version 1 check input 0"]]);
  });

  it("a lone low surrogate is TEXT_NOT_UTF8 and is not a defect", () => {
    assert.deepEqual(checked(graphWithNodeId("a\uDC00")), [["TEXT_NOT_UTF8", "workflow occ_node_id_graph version 1 check input 0"]]);
  });

  it("an escaped backslash before u is valid text", () => {
    assert.deepEqual(checked(graphWithNodeId("\\ud800")), []);
  });
});

describe("a schedule pattern goes to the core check with the rest", () => {
  it("a malformed pattern and a bad time zone are both reported", () => {
    assertBoth(scheduled({ pattern: SchedulePattern.cron("bad"), timezone: "Nope/Zone" }), [
      ["TIME_ZONE_UNKNOWN", "schedule occ_schedule"],
      ["CRON_EXPRESSION_MALFORMED", "schedule occ_schedule"],
    ]);
  });
});

describe("config causes have their own codes", () => {
  it("a negative length is DURATION_NOT_ABOVE_ZERO and a duplicate app database is APP_DATABASE_NAME_REPEATED", () => {
    const definitions = tasks(taskNamed("occ_cfg_task"));

    const negative = Perennial.create(definitions, {
      database: { url: UNREACHABLE_URL },
      worker: {
        name: "occ",
        sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) },
        beatInterval: Duration.seconds(-1),
      },
    });

    assert.equal(negative.kind, "ERR");
    assert.ok(negative.kind === "ERR" ? negative.error.problems.some((p) => p.code === "DURATION_NOT_ABOVE_ZERO") : false);

    const database = { name: "ledger", url: UNREACHABLE_URL, relayWake: { kind: "LISTEN_ON_DATABASE_URL" as const } };

    const duplicate = Perennial.create(definitions, {
      database: { url: UNREACHABLE_URL },
      appDatabases: [database, database],
    });

    assert.equal(duplicate.kind, "ERR");
    assert.ok(duplicate.kind === "ERR" ? duplicate.error.problems.some((p) => p.code === "APP_DATABASE_NAME_REPEATED") : false);
  });

  it("an isolated task with LEAVE_TO_BODY sends its grace as Python does", () => {
    const def = taskNamed("occ_leave", { execution: "ISOLATED", onStopRequest: "LEAVE_TO_BODY", cancelGrace: Duration.seconds(3) });
    const serialized = serializeDefinitions(tasks(def));

    // SAFETY: the test reads the placement of the one task of the serialized bundle by its contract shape.
    const bundle = JSON.parse(serialized.bundleJson) as {
      readonly definitions: { readonly tasks: readonly { readonly placement: { readonly cancel_grace_micros: unknown } }[] };
    };

    assert.deepEqual(bundle.definitions.tasks.map((t) => t.placement.cancel_grace_micros), [3_000_000]);
  });
});

describe("a problem that goes back to the core for the report of the command", () => {
  it("keeps its place: a source location, and the cause of a problem with no source", () => {
    const atSource = { code: "NAME_INVALID", severity: "PROBLEM", subject: "task t", detail: "d", locationKind: "AT_SOURCE", locationFile: "app/tasks.ts", locationLine: 12, locationColumn: 14 };
    const noSource = { code: "SYNCHRONOUS_REPLICATION_OFF", severity: "FINDING", subject: "server", detail: "d", locationKind: "NO_SOURCE", locationCause: "SERVER_SETTING" };

    for (const native of [atSource, noSource]) {
      assert.deepEqual(nativeProblemOf(configProblemOf(native, "check")), native);
    }
  });
});

describe("a refused check that lists no problem is a defect", () => {
  it("an empty or absent problem list and an unknown severity throw PerennialDefect", () => {
    assert.throws(() => problemsOfRefusedCheck([], "check"), PerennialDefect);
    assert.throws(() => problemsOfRefusedCheck(null, "check"), PerennialDefect);
    assert.throws(() => problemsOfRefusedCheck(undefined, "check"), PerennialDefect);
    assert.throws(
      () => problemsOfRefusedCheck([{ code: "NAME_INVALID", severity: "WARNING", subject: "task t", detail: "d" }], "check"),
      PerennialDefect,
    );
    assert.deepEqual(problemsOfRefusedCheck([{ code: "NAME_INVALID", severity: "PROBLEM", subject: "task t", detail: "d" }], "check"), [
      { severity: "PROBLEM", code: "NAME_INVALID", subject: { text: "task t" }, detail: "d", location: { cause: "NOT_CAPTURED" } },
    ]);
  });
});
