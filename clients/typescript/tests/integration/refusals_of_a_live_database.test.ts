/** Refusals that only some calls give, each met on a live database.
 *
 * Each test compares the reason and the code of the outcome. The type of an outcome names every code that its call can
 * give, so the type check refuses a comparison with a code that the type does not have. */

import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { describe, test } from "node:test";

import { Client } from "pg";

import {
  AllOf,
  FirstAttempt,
  Definitions,
  Duration,
  DurableRunRef,
  FeedPosition,
  Perennial,
  Once,
  PageCursor,
  Queue,
  Retention,
  Retry,
  RunDeadline,
  RunFilter,
  RunLimit,
  SchedulePattern,
  TestRuntime,
  defineDurableFunction,
  defineGraph,
  definePublishedValue,
  defineSignal,
  defineTask,
  h,
  ignore,
  implement,
  ok,
} from "perennial-engine";
import type { AnyReasonCode, AppDatabase, KeyedRunLimit, StartBy, ValueCodec } from "perennial-engine";
import type { MaybeReason } from "perennial-engine/sets";

import { LOST_REPLY_GIVE_UP } from "../support/give_up_bounds.ts";
import { assertDone, assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 60_000;
const TWO_MINUTES = Duration.minutes(2);

/** With `TWO_MINUTES` above the five minutes in which a send can still arrive. */
const FOUR_MINUTES = Duration.minutes(4);

/** The repeat was refused with `refusal`, and the first call can still arrive for a while. */
function assertMayArrive(reason: MaybeReason, refusal: AnyReasonCode): void {
  assert.ok(reason.kind === "LOST_REPLY", JSON.stringify(reason));
  assert.ok(reason.why.kind === "REPEAT_REFUSED_FIRST_MAY_ARRIVE", JSON.stringify(reason));
  assert.equal(reason.why.refusal, refusal);
}

const AT_ONCE = Duration.seconds(0);
const TENANTS_NAME = "refusals_tenants";

const GO = defineSignal({ name: "go", payload: h.object({ tag: h.string() }), bufferLimit: 4 });
const FIRST = definePublishedValue({ name: "first", value: h.string() });
const SECOND = definePublishedValue({ name: "second", value: h.string() });
const TENANTS = RunLimit(TENANTS_NAME, { initialMaxOpen: 10, whenFull: "REFUSE" });

const ECHO = defineTask({
  name: "refusals_echo",
  input: h.object({ label: h.string() }),
  output: h.object({ label: h.string() }),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(1),
  timeout: Duration.seconds(10),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const PER_TENANT = defineTask({
  name: "refusals_per_tenant",
  input: h.object({ tenant: h.optional(h.string()) }),
  output: h.object({ tenant: h.string() }),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(1),
  timeout: Duration.seconds(10),
  retry: Retry.none(),
  retention: Retention.days(7),
  // SAFETY: the type refuses this key field; the test gives it to the check at run time.
  runLimit: TENANTS.perKey({ field: "tenant" }) as unknown as KeyedRunLimit<unknown>,
});

/** A task that no worker of these tests registers. */
const NEXT_BUILD_TASK = defineTask({
  name: "refusals_next_build",
  input: h.object({ label: h.string() }),
  output: h.object({ label: h.string() }),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(1),
  timeout: Duration.seconds(10),
  retry: Retry.none(),
});

/** Publishes two values and waits for a signal that no test sends. */
const STAGES = defineDurableFunction({
  name: "refusals_stages",
  version: 1,
  input: h.object({ label: h.string() }),
  output: h.object({ label: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(1)),
  retention: Retention.days(7),
  signals: [GO],
  published: [FIRST, SECOND],
});

const ONE_NODE = defineGraph({
  name: "refusals_one_node",
  version: 1,
  input: h.object({ label: h.string() }),
  output: h.object({ label: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(1)),
  retention: Retention.days(7),
});

const echoes = implement(ECHO, async (_attempt, input) => ok(input));

const DEFINITIONS = Definitions({
  tasks: [echoes, implement(PER_TENANT, async (_attempt, input) => ok({ tenant: input.tenant ?? "none" }))],
  workflows: [
    implement(STAGES, async (ctx, input) => {
      await ctx.publish(FIRST, input.label);
      await ctx.publish(SECOND, input.label);
      ignore(await ctx.wait(GO.arrival(),{ until: Duration.hours(12) }));

      return ok(input);
    }),
    implement(ONE_NODE, {
      checkInputs: [{ label: "check" }],
      build(g, input) {
        const node = g.task("node", ECHO, input);

        return g.end({ output: node, completesWhen: AllOf([node]) });
      },
    }),
  ],
});

/** A task and no workflow: no worker registers a workflow retention class for it. */
const ONLY_A_TASK = Definitions({ tasks: [echoes], workflows: [] });

const NEXT_BUILD = Definitions({
  tasks: [echoes, implement(NEXT_BUILD_TASK, async (_attempt, input) => ok(input))],
  workflows: [],
});

/** A codec that turns each byte over. `keyIsGone()` true: the key of every value is destroyed. */
function forgetfulCodec(keyIsGone: () => boolean): ValueCodec {
  return {
    encode: (data) => data.map((byte) => byte ^ 0xff),
    decode: (data) => (keyIsGone() ? undefined : data.map((byte) => byte ^ 0xff)),
  };
}

type Body = (rt: TestRuntime, databaseUrl: string) => Promise<void>;

async function withRuntimeOn(databaseUrl: string, definitions: typeof DEFINITIONS, body: Body): Promise<void> {
  const rt = assertOk(await TestRuntime.create(definitions, { url: databaseUrl, giveUpAfter: LOST_REPLY_GIVE_UP }));

  try {
    await body(rt, databaseUrl);
  } finally {
    await rt.close();
  }
}

async function withRuntime(label: string, body: Body): Promise<void> {
  await withTempDatabase(label, async (databaseUrl) => withRuntimeOn(databaseUrl, DEFINITIONS, body));
}

/** Runs `body` with a connection of the caller to the database at `url`. */
async function withConnection<T>(url: string, body: (connection: Client) => Promise<T>): Promise<T> {
  const connection = new Client({ connectionString: url });

  await connection.connect();

  try {
    return await body(connection);
  } finally {
    await connection.end();
  }
}

/** Runs one statement of a deployment or of the sweep, which changes one row. */
async function changeOneRow(databaseUrl: string, statement: string): Promise<void> {
  const { rowCount } = await withConnection(databaseUrl, async (connection) => connection.query(statement));

  assert.equal(rowCount, 1, statement);
}

async function idle(rt: TestRuntime): Promise<void> {
  assertDone(await rt.runUntilIdle({ maxItems: 500 }));
}

/** A start bound one minute after now: it passes when the clock moves by `TWO_MINUTES`. */
async function inOneMinute(rt: TestRuntime): Promise<StartBy> {
  const now = assertOk(await rt.clock.now());

  return FirstAttempt(new Date(now.toDate().getTime() + 60_000));
}

/** A run of `STAGES` that published its two values and waits. */
async function waitingStages(rt: TestRuntime): Promise<ReturnType<typeof STAGES.ref>> {
  const started = assertKind(await rt.app.start(STAGES, { label: "x" }), "STARTED");

  await idle(rt);

  return started.run;
}

/** The text form `text` with the body that `change` gives. A text form has a prefix of three characters and the base64 of
 * two bytes of an envelope, the body and four bytes of a checksum. */
function withAnotherBody(text: string, change: (body: Buffer) => void): string {
  const raw = Buffer.from(text.slice(3), "base64url");
  const checked = Buffer.from(raw.subarray(0, raw.length - 4));

  change(checked.subarray(2));

  const checksum = createHash("sha256").update("perennial.text_form.v1\0").update(checked).digest().subarray(0, 4);

  return text.slice(0, 3) + Buffer.concat([checked, checksum]).toString("base64url");
}

/** `cursor` with the next version in the first byte of its body. */
function asANewerPerennialWritesIt(cursor: PageCursor): PageCursor {
  const text = withAnotherBody(cursor.toText(), (body) => {
    body.writeUInt8(body.readUInt8(0) + 1, 0);
  });

  return assertOk(PageCursor.parse(text));
}

describe("a deadline that passes before the call is applied", () => {
  test("a held send that is applied after its deadline is not sent", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("late_apply", async (rt, databaseUrl) => {
      const options = { key: Once("late", { keep: Duration.days(1) }), startBy: await inOneMinute(rt) };

      const committed = await withConnection(databaseUrl, async (connection) =>
        rt.app.inTransaction(connection, async (tx) => tx.afterCommit.sendKeyed(ECHO, { label: "late" }, options)),
      );

      const held = assertKind(assertKind(committed, "COMMITTED").value, "SEND_HELD");

      assertDone(await rt.clock.advance(TWO_MINUTES));
      await idle(rt);

      const { reason } = assertKind(await rt.app.heldAnswer(held.call), "NOT_SENT");

      assert.ok(reason.kind === "APPLY_REFUSED" && reason.cause.kind === "INVALID_CALL", JSON.stringify(reason));
      assert.ok(reason.cause.code === "DEADLINE_NOT_AFTER_DUE_TIME", JSON.stringify(reason));
    });
  });

  test("a refused repeat of a send is final once the first call can no longer arrive", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("late_repeat", async (rt) => {
      rt.loseReplyUntilGiveUp("SEND");

      const lost = assertKind(await rt.app.send(ECHO, { label: "late" }, { startBy: await inOneMinute(rt) }), "MAYBE_SENT");

      // The other database never saw a commit of the first call.
      await withRuntime("late_repeat_other", async (other) => {
        assertDone(await other.clock.advance(TWO_MINUTES));
        assertMayArrive(assertKind(await other.app.repeat(lost), "MAYBE_SENT").reason, "DEADLINE_NOT_AFTER_DUE_TIME");
        assertDone(await other.clock.advance(FOUR_MINUTES));

        const { reason } = assertKind(await other.app.repeat(lost), "NOT_SENT");

        assert.ok(reason.kind === "INVALID_CALL", JSON.stringify(reason));
        assert.ok(reason.code === "DEADLINE_NOT_AFTER_DUE_TIME", JSON.stringify(reason));
      });
    });
  });

  test("a refused repeat of a batch names the item, and is final once the first call can no longer arrive", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("late_batch", async (rt) => {
      const items = [{ input: { label: "no bound" } }, { input: { label: "late" }, startBy: await inOneMinute(rt) }];

      rt.loseReplyUntilGiveUp("SEND_BATCH");

      const lost = assertKind(await rt.app.sendBatch(ECHO, items), "MAYBE_BATCH_SENT");

      await withRuntime("late_batch_other", async (other) => {
        assertDone(await other.clock.advance(TWO_MINUTES));
        assertMayArrive(assertKind(await other.app.repeat(lost), "MAYBE_BATCH_SENT").reason, "BATCH_ITEM_REFUSED");
        assertDone(await other.clock.advance(FOUR_MINUTES));

        const { reason } = assertKind(await other.app.repeat(lost), "NOT_SENT");

        assert.ok(reason.kind === "BATCH_ITEM_REFUSED", JSON.stringify(reason));
        assert.deepEqual([reason.item, reason.cause.code], [1, "DEADLINE_NOT_AFTER_DUE_TIME"]);
      });
    });
  });
});

describe("a database that is not ready for the call", () => {
  test("a send in a transaction of an app that is older than the schema names the schema", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("newer_schema", async (_rt, databaseUrl) => {
      await changeOneRow(
        databaseUrl,
        `INSERT INTO perennial.perennial_migrations
           (version, description, installed_on, checksum, execution_time, min_compatible_version)
         SELECT max(version) + 1, 'later', now(), '\\x01'::bytea, 1, max(version) + 1
         FROM perennial.perennial_migrations`,
      );

      const app = assertOk(Perennial.create(DEFINITIONS, { database: { url: databaseUrl } }));

      try {
        const ended = await withConnection(databaseUrl, async (connection) =>
          app.inTransaction(connection, async (tx) => tx.now.send(ECHO, { label: "x" })),
        );

        const { reason } = assertKind(assertKind(ended, "ROLLED_BACK").value, "NOT_SENT");

        assert.ok(reason.kind === "CALLER_TRANSACTION_FAILED", JSON.stringify(reason));
        assert.ok(reason.cause === "DATABASE_SCHEMA_NEWER_THAN_CLIENT", JSON.stringify(reason));
      } finally {
        await app.close();
        await changeOneRow(databaseUrl, "DELETE FROM perennial.perennial_migrations WHERE description = 'later'");
      }
    });
  });

  test("a schedule created before the cluster settings are registered names them", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("no_settings", async (rt, databaseUrl) => {
      await changeOneRow(databaseUrl, "DELETE FROM perennial.perennial_cluster_settings");

      const created = await rt.app.schedules.create({
        name: "early",
        target: ECHO,
        input: { label: "x" },
        pattern: SchedulePattern.interval(Duration.days(1)),
        timezone: "UTC",
        catchUp: 1,
        reason: "the first schedule",
      });

      const { reason } = assertKind(created, "SCHEDULE_NOT_CREATED");

      assert.ok(reason.kind === "DEPLOY_ERROR", JSON.stringify(reason));
      assert.ok(reason.code === "CLUSTER_SETTINGS_NOT_REGISTERED", JSON.stringify(reason));
    });
  });

  test("a command of an app whose clock is far behind names the clock", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("clock_behind", async (rt, databaseUrl) => {
      const run = await waitingStages(rt);

      // The records of the commands before this time are swept.
      await changeOneRow(
        databaseUrl,
        `INSERT INTO perennial.perennial_sweep_marks (record_kind, deleted_below)
         VALUES (2, now() + interval '1 day')
         ON CONFLICT (record_kind) DO UPDATE SET deleted_below = EXCLUDED.deleted_below`,
      );

      const ofRun = assertKind(await rt.app.pause(run, { reason: "stop" }), "NOT_APPLIED").reason;
      const ofQueue = assertKind(await rt.app.queues.pause("default", { reason: "stop" }), "NOT_APPLIED").reason;

      assert.ok(ofRun.kind === "DEPLOY_ERROR" && ofRun.code === "CLIENT_CLOCK_SKEW_TOO_LARGE", JSON.stringify(ofRun));
      assert.ok(ofQueue.kind === "DEPLOY_ERROR" && ofQueue.code === "CLIENT_CLOCK_SKEW_TOO_LARGE", JSON.stringify(ofQueue));
    });
  });

  test("a signal in a transaction to a run that is not found names the missing retention class", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("no_class_other", async (other) => {
      const { id } = await waitingStages(other);

      await withTempDatabase("no_class", async (databaseUrl) =>
        withRuntimeOn(databaseUrl, ONLY_A_TASK, async (rt) => {
          const ended = await withConnection(databaseUrl, async (connection) =>
            rt.app.inTransaction(connection, async (tx) => tx.afterCommit.signal(DurableRunRef.ofId(id), GO, { tag: "x" })),
          );

          const { reason } = assertKind(assertKind(ended, "ROLLED_BACK").value, "NOT_SIGNALED");

          assert.ok(reason.kind === "DEPLOY_ERROR", JSON.stringify(reason));
          assert.ok(reason.code === "RETENTION_CLASS_NOT_REGISTERED", JSON.stringify(reason));
        }),
      );
    });
  });

  test("the answer of a held call of an app database that the app does not declare names the config", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("no_app_database", async (rt, databaseUrl) => {
      await withTempDatabase("orders", async (ordersUrl) => {
        const orders: AppDatabase = { name: "orders", url: ordersUrl, relayWake: { kind: "POLL", every: Duration.seconds(1) } };
        const app = assertOk(Perennial.create(DEFINITIONS, { database: { url: databaseUrl }, appDatabases: [orders] }));

        try {
          ignore(assertKind(await app.ops.installOutbox("orders"), "OUTBOX_INSTALLED"));

          const committed = await withConnection(ordersUrl, async (connection) =>
            app.inTransaction(connection, { database: "orders" }, async (tx) => tx.afterCommit.send(ECHO, { label: "x" })),
          );

          const held = assertKind(assertKind(committed, "COMMITTED").value, "SEND_HELD");
          const { reason } = assertKind(await rt.app.heldAnswer(held.call), "NOT_READ");

          assert.ok(reason.kind === "INVALID_CALL", JSON.stringify(reason));
          assert.ok(reason.code === "APP_DATABASE_NOT_IN_CONFIG", JSON.stringify(reason));
        } finally {
          await app.close();
        }
      });
    });
  });

  test("a schedule of a task that no worker registered names the target", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("next_build", async (_rt, databaseUrl) => {
      const app = assertOk(Perennial.create(NEXT_BUILD, { database: { url: databaseUrl } }));

      try {
        const created = await app.schedules.create({
          name: "next",
          target: NEXT_BUILD_TASK,
          input: { label: "x" },
          pattern: SchedulePattern.interval(Duration.days(1)),
          timezone: "UTC",
          catchUp: 1,
          reason: "a schedule of the next build",
        });

        const { reason } = assertKind(created, "SCHEDULE_NOT_CREATED");

        assert.ok(reason.kind === "DEPLOY_ERROR", JSON.stringify(reason));
        assert.ok(reason.code === "SCHEDULE_TARGET_NOT_REGISTERED", JSON.stringify(reason));
      } finally {
        await app.close();
      }
    });
  });

  test("a send to a queue name above its bound names the unregistered queue", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("long_queue", async (rt) => {
      const queue = Queue("q".repeat(256), { priority: 1 });
      const ofSend = assertKind(await rt.app.send(ECHO, { label: "x" }, { queue }), "NOT_SENT").reason;
      const ofBatch = assertKind(await rt.app.sendBatch(ECHO, [{ input: { label: "x" }, queue }]), "NOT_SENT").reason;

      assert.ok(ofSend.kind === "DEPLOY_ERROR" && ofSend.code === "QUEUE_NOT_REGISTERED", JSON.stringify(ofSend));
      assert.ok(ofBatch.kind === "DEPLOY_ERROR" && ofBatch.code === "QUEUE_NOT_REGISTERED", JSON.stringify(ofBatch));
    });
  });
});

describe("a stored value that the call cannot use", () => {
  test("a fire whose stored input has no key of the run limit is refused for the input", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("no_tenant", async (rt) => {
      ignore(assertKind(
        await rt.app.schedules.create({
          name: "tenants",
          target: PER_TENANT,
          input: { tenant: undefined },
          pattern: SchedulePattern.hourly({ minute: 0 }),
          timezone: "UTC",
          catchUp: 1,
          reason: "one run for each tenant",
        }),
        "SCHEDULE_CREATED",
      ));

      const fireTime = assertOk(await rt.clock.now()).toDate();

      fireTime.setUTCMinutes(0, 0, 0);

      const { reason } = assertKind(await rt.app.schedules.fire("tenants", { fireTime, reason: "by hand" }), "NOT_FIRED");

      assert.ok(reason.kind === "INVALID_CALL", JSON.stringify(reason));
      assert.ok(reason.code === "INPUT_REFUSED", JSON.stringify(reason));
    });
  });

  test("a rerun of a run whose input was erased names the unreadable value", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("erased_input", async (_rt, databaseUrl) => {
      let keyIsGone = false;
      const codec = forgetfulCodec(() => keyIsGone);
      const app = assertOk(Perennial.create(DEFINITIONS, { database: { url: databaseUrl }, valueCodec: codec }));

      try {
        const { run } = assertKind(await app.send(ECHO, { label: "secret" }), "SENT");

        ignore(assertKind(await app.cancel(run, { scope: "STOP_IF_RUNNING", reason: "not needed" }), "APPLIED"));
        keyIsGone = true;

        const { reason } = assertKind(await app.rerun(run, { reason: "again" }), "NOT_RERUN");

        assert.ok(reason.kind === "DEPLOY_ERROR", JSON.stringify(reason));
        assert.ok(reason.code === "RUN_VALUE_UNREADABLE", JSON.stringify(reason));
      } finally {
        await app.close();
      }
    });
  });

  test("a client with no codec reads which workflow a run is a run of", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("no_codec", async (rt, databaseUrl) => {
      const codec = forgetfulCodec(() => false);
      const app = assertOk(Perennial.create(DEFINITIONS, { database: { url: databaseUrl }, valueCodec: codec }));

      try {
        // The codec encodes the text of the key, which the state of the run holds.
        const keyed = await app.startKeyed(STAGES, { label: "x" }, { key: Once.forever("secret") });
        const { value: run } = assertKind(await rt.app.workflowRun(assertKind(keyed, "STARTED").run.id), "FOUND");

        assert.equal(run.workflowName, "refusals_stages");
        assert.equal(run.workflowVersion, 1);
      } finally {
        await app.close();
      }
    });
  });
});

describe("the arguments of a read or a wait", () => {
  test("a change token of another wait is refused", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("other_token", async (rt) => {
      const run = await waitingStages(rt);
      const { token } = assertKind(await rt.app.waitPublished(run, FIRST, { maxWait: AT_ONCE }), "SEEN");
      const options = { after: token, maxWait: AT_ONCE };
      const ofValue = assertKind(await rt.app.waitPublished(run, SECOND, options), "NOT_READ").reason;
      const ofState = assertKind(await rt.app.waitChange(run, options), "NOT_READ").reason;

      assert.ok(ofValue.kind === "INVALID_CALL" && ofValue.code === "TEXT_OF_ANOTHER_DEFINITION", JSON.stringify(ofValue));
      assert.ok(ofState.kind === "INVALID_CALL" && ofState.code === "TEXT_OF_ANOTHER_KIND", JSON.stringify(ofState));
    });
  });

  test("a page cursor of a newer Perennial is refused for its format", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("newer_cursor", async (rt) => {
      const run = await waitingStages(rt);
      const { nextPage } = assertOk(await rt.app.history(run, { pageSize: 1 }));

      assert.ok(nextPage !== undefined, "the history has a second page");

      const after = asANewerPerennialWritesIt(nextPage);
      const { reason } = assertKind(await rt.app.history(run, { pageSize: 1, after }), "NOT_READ");

      assert.ok(reason.kind === "INVALID_CALL", JSON.stringify(reason));
      assert.ok(reason.code === "TEXT_FROM_NEWER_FORMAT", JSON.stringify(reason));
    });
  });

  test("a step number and a node id outside their bounds are refused", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("step_bounds", async (rt) => {
      const run = await waitingStages(rt);
      const started = assertKind(await rt.app.start(ONE_NODE, { label: "x" }), "STARTED");
      const ofNode = assertKind(await rt.app.step(started.run, "n".repeat(256), ECHO), "NOT_READ").reason;

      assert.ok(ofNode.kind === "INVALID_CALL" && ofNode.code === "TEXT_SIZE_OUT_OF_RANGE", JSON.stringify(ofNode));

      for (const step of [0, 2 ** 31]) {
        const ofStep = assertKind(await rt.app.step(run, step, ECHO), "NOT_READ").reason;
        const ofHooks = assertKind(await rt.app.endHooks(run, { step }), "NOT_READ").reason;

        assert.ok(ofStep.kind === "INVALID_CALL" && ofStep.code === "COUNT_OUT_OF_RANGE", JSON.stringify(ofStep));
        assert.ok(ofHooks.kind === "INVALID_CALL" && ofHooks.code === "COUNT_OUT_OF_RANGE", JSON.stringify(ofHooks));
      }
    });
  });

  test("an output position of an attempt that does not exist is refused", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("no_attempt", async (rt) => {
      const { run } = assertKind(await rt.app.send(ECHO, { label: "x" }), "SENT");
      const after = { attempt: 0, number: 0 };
      const { reason } = assertKind(await rt.app.waitOutput(run, { after, maxWait: AT_ONCE }), "NOT_READ");

      assert.ok(reason.kind === "INVALID_CALL", JSON.stringify(reason));
      assert.ok(reason.code === "COUNT_OUT_OF_RANGE", JSON.stringify(reason));
    });
  });

  test("a key of a run limit that is no text and no integer is refused", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("no_key", async (rt) => {
      const listed = await rt.app.limits.listRuns(TENANTS_NAME, { key: Number.NaN, pageSize: 10 });
      const { reason } = assertKind(listed, "NOT_READ");

      assert.ok(reason.kind === "INVALID_CALL", JSON.stringify(reason));
      assert.ok(reason.code === "INPUT_REFUSED", JSON.stringify(reason));
    });
  });

  test("a feed position past the last event of its group is ahead of the feed", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("past_group", async (rt) => {
      const { feed } = rt.app;

      ignore(assertKind(await feed.register("reader", { start: "OLDEST", maxLag: Duration.days(1) }), "READER_REGISTERED"));
      await waitingStages(rt);

      const current = assertOk(await feed.currentPosition());

      // The body of a position: the group (8 bytes), 1 for an event of the group, and the number of the event.
      const past = withAnotherBody(current.toText(), (body) => {
        body.writeUInt8(1, 8);
        body.writeUInt16BE(900, 9);
      });

      const after = assertOk(FeedPosition.parse(past));
      const { reason } = assertKind(await feed.acknowledgeAndRead("reader", { acknowledgeTo: after, maxWait: AT_ONCE }), "NOT_READ");

      assert.equal(reason.kind, "FEED_POSITION_AHEAD_OF_READER", JSON.stringify(reason));
    });
  });

  test("a feed reader name that is no name is refused as a name", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("reader_name", async (rt) => {
      const { feed } = rt.app;

      for (const name of ["", "n".repeat(256)]) {
        const registered = await feed.register(name, { start: "NOW", maxLag: Duration.days(1) });
        const ofRegister = assertKind(registered, "READER_NOT_REGISTERED").reason;
        const ofUnregister = assertKind(await feed.unregister(name), "READER_NOT_REMOVED").reason;

        assert.ok(ofRegister.kind === "INVALID_CALL" && ofRegister.code === "NAME_INVALID", JSON.stringify(ofRegister));
        assert.ok(ofUnregister.kind === "INVALID_CALL" && ofUnregister.code === "NAME_INVALID", JSON.stringify(ofUnregister));
      }
    });
  });

  test("a page cursor of a newer Perennial is refused for its format by the list of runs", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("newer_run_cursor", async (rt) => {
      await waitingStages(rt);
      await waitingStages(rt);

      const openRuns = RunFilter.openWorkflowRuns();
      const { nextPage } = assertOk(await rt.app.ops.listRuns(openRuns, { pageSize: 1 }));

      assert.ok(nextPage !== undefined, "the list has a second page");

      const after = asANewerPerennialWritesIt(nextPage);
      const { reason } = assertKind(await rt.app.ops.listRuns(openRuns, { pageSize: 1, after }), "NOT_READ");

      assert.ok(reason.kind === "INVALID_CALL", JSON.stringify(reason));
      assert.ok(reason.code === "TEXT_FROM_NEWER_FORMAT", JSON.stringify(reason));
    });
  });
});
