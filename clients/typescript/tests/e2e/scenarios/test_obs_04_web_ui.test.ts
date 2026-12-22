// Scenario OBS-04: the web UI routes read against live workers, and published values with no worker running.

import assert from "node:assert/strict";
import { test } from "bun:test";
import { Client } from "pg";

import * as H from "../../../horsies/src/index.ts";
import {
  taskRunIdToUuid,
  workflowRunIdToUuid,
} from "../../../horsies/src/engine/ids.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import {
  PERSIST_GATE,
  QUOTE,
  QUOTE_COUNT,
  WATCH,
  program as priceWatchProgram,
  quoteGate,
  type QuotesDone,
} from "./programs/price_watch.ts";
import { WORKFLOW_DEADLINE } from "./programs/common.ts";
import * as obs from "./programs/web_ui.ts";

const SKU = "obs04watch";
const PRICE_WATCH_LOCATOR = "price_watch:shared_async";
const WEB_UI_LOCATOR = "web_ui:shared_async";

type JsonObject = Record<string, unknown>;

type WebUi = ReturnType<H.Horsies["ops"]["webUi"]>;

function jsonObject(value: unknown, subject: string): JsonObject {
  assert.ok(
    typeof value === "object" && value !== null && !Array.isArray(value),
    `${subject}: expected a JSON object, got ${JSON.stringify(value)}`,
  );

  return value as JsonObject;
}

function jsonList(value: unknown, subject: string): readonly unknown[] {
  assert.ok(Array.isArray(value), `${subject}: expected a JSON array, got ${JSON.stringify(value)}`);

  return value as readonly unknown[];
}

async function getJson(web: WebUi, path: string): Promise<JsonObject> {
  const response = await web.handle({
    method: "GET",
    path,
    headers: new Map<string, string>(),
    body: new Uint8Array(),
  });

  assert.equal(
    response.status,
    200,
    `${path}: status ${String(response.status)} ${new TextDecoder().decode(response.body).slice(0, 500)}`,
  );
  const contentType = [...response.headers.entries()].find(([name]) => name.toLowerCase() === "content-type")?.[1] ?? "";

  assert.ok(contentType.startsWith("application/json"), `${path}: content-type ${contentType}`);

  return jsonObject(JSON.parse(new TextDecoder().decode(response.body)), path);
}

/** The load of the worker process `pid` over the last hour holds its snapshots: each has the seats of its facts. */
async function assertWorkerLoad(app: H.Horsies, web: WebUi, pid: number): Promise<void> {
  const health = await app.ops.health();

  assert.equal(health.kind, "FOUND", JSON.stringify(health));

  if (health.kind !== "FOUND") {
    return;
  }

  const seats = health.value.workers.flatMap((facts) => ("pid" in facts && facts.pid === pid ? [facts.seatsTotal] : []));
  const listed = jsonList((await getJson(web, "/api/workers"))["workers"], "workers").map((item) => jsonObject(item, "worker"));
  const found = listed.find((item) => jsonObject(item["snapshot"], "snapshot")["pid"] === pid);
  const load = await getJson(web, `/api/workers/${String(found?.["worker_id"])}/history?window=HOUR`);
  const loaded = new Set(jsonList(load["points"], "points").map((point) => jsonObject(point, "point")["seats"]));

  assert.equal(seats.length, 1, JSON.stringify(health.value.workers));
  // guarantee: O17
  assert.deepEqual([...loaded], seats, JSON.stringify(load));
}

/** The published values that the run detail at `path` shows, with no time. */
async function shownValues(web: WebUi, path: string): Promise<readonly JsonObject[]> {
  const detail = await getJson(web, path);

  return jsonList(detail["published_values"], `${path} published_values`)
    .map((item) => jsonObject(item, "published value"))
    .map(({ name, publish_count, value }) => ({ name, publish_count, value }));
}

function webStateName(state: H.WorkflowRunStatus): string {
  switch (state.kind) {
    case "OPEN":
      return state.code;
    case "QUARANTINED":
      return state.code;
    case "PAUSED":
      return "PAUSED";
    case "QUARANTINED_WHILE_PAUSED":
      return "QUARANTINED_WHILE_PAUSED";
    case "ENDED":
      return state.end;
  }
}

async function withClient<T>(url: string, body: (client: Client) => Promise<T>): Promise<T> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    return await body(client);
  } finally {
    await client.end();
  }
}

test("obs_04_published_values_read_with_no_worker_through_app_sql_and_the_task_route", async () => {
  await harness.withScenario("obs04_published", async ({ url, workers }) => {
    const prog = priceWatchProgram("shared_async");
    const worker = workers.start(PRICE_WATCH_LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);

      const started = await harness.whenRangeOpen(() =>
        app.start(prog.priceWatch, { sku: SKU, oversize: false })
      );

      assert.equal(started.kind, "STARTED", JSON.stringify(started));

      if (started.kind !== "STARTED") {
        return;
      }

      const run = started.run;

      const waitsEnded = async (count: number): Promise<true | undefined> => {
        const steps = await invariants.steps(app, run);
        const ended = steps.filter((step) => step.kind === "WAIT_FOR_FIRST" && step.state === "ENDED").length;

        return ended >= count ? true : undefined;
      };

      await harness.waitUntil(() => waitsEnded(1), { bound: harness.STEP_BOUND, what: "the wait for quote 1 ended" });

      for (let number = 2; number <= QUOTE_COUNT; number += 1) {
        await ledger.openGate(url, quoteGate(number));
        await harness.waitUntil(() => waitsEnded(number), {
          bound: harness.STEP_BOUND,
          what: `the wait for quote ${String(number)} ended`,
        });
      }

      await ledger.openGate(url, PERSIST_GATE);

      const end = await helpers.waitForEnd(app, run, {
        bound: H.Duration.milliseconds(harness.durationMs(harness.STEP_BOUND) + 10_000),
      });

      assert.equal(end.kind, "COMPLETED", JSON.stringify(end));
      const steps = await invariants.steps(app, run);
      const sendSteps = steps.filter((step) => step.kind === "SEND");

      assert.equal(sendSteps.length, 1, JSON.stringify(sendSteps));
      const sendStep = await app.step(run, helpersH.must(sendSteps[0], "missing send step").number, prog.quoteFeed);

      assert.equal(sendStep.kind, "FOUND", JSON.stringify(sendStep));

      if (sendStep.kind !== "FOUND") {
        return;
      }

      const feed = prog.quoteFeed.ref(invariants.taskRunIdOfStep(sendStep.value.facts));
      const feedEnd = await app.wait(feed, { maxWait: H.Duration.seconds(10) });

      assert.deepEqual(feedEnd, { kind: "COMPLETED", value: { sku: SKU } } satisfies { kind: string; value: QuotesDone }, JSON.stringify(feedEnd));

      const exitCode = await worker.terminate();

      assert.equal(exitCode, 0, `${String(exitCode)}: ${worker.logTail()}`);
      assert.deepEqual(await worker.leakedChildren(), [], `w1 left child processes: ${JSON.stringify(await worker.leakedChildren())}`);

      // guarantee: E07p
      assert.deepEqual(await app.published(run, WATCH), { kind: "PUBLISHED", value: 2 });
      // guarantee: E07p
      assert.deepEqual(await app.published(feed, QUOTE), { kind: "PUBLISHED", value: QUOTE_COUNT });

      const runUuid = workflowRunIdToUuid(run.id);
      const feedUuid = taskRunIdToUuid(feed.id);

      const sql = await withClient(url, async (client) => {
        const workflowRows = await client.query(
          "SELECT vn.name, pv.publish_count, pv.step_seq "
            + "FROM horsies.horsies_workflow_run_published_values pv "
            + "JOIN horsies.horsies_value_names vn USING (value_name_id) "
            + "WHERE pv.workflow_run_id = $1",
          [runUuid],
        );

        const taskRows = await client.query(
          "SELECT vn.name, pv.publish_count, octet_length(pv.value) AS bytes "
            + "FROM horsies.horsies_task_run_published_values pv "
            + "JOIN horsies.horsies_value_names vn USING (value_name_id) "
            + "WHERE pv.task_run_id = $1",
          [feedUuid],
        );

        return { workflowRows: workflowRows.rows, taskRows: taskRows.rows };
      });

      assert.ok(
        sql.workflowRows.length === 1
          && (sql.workflowRows[0] as { readonly name: unknown }).name === "dur04_watch"
          && Number((sql.workflowRows[0] as { readonly publish_count: unknown }).publish_count) === 2,
        JSON.stringify(sql.workflowRows),
      );
      assert.ok(Number((sql.workflowRows[0] as { readonly step_seq: unknown }).step_seq) > 0, JSON.stringify(sql.workflowRows));
      assert.ok(
        sql.taskRows.length === 1
          && (sql.taskRows[0] as { readonly name: unknown }).name === "dur04_quote"
          && Number((sql.taskRows[0] as { readonly publish_count: unknown }).publish_count) === QUOTE_COUNT,
        JSON.stringify(sql.taskRows),
      );
      // guarantee: E07p
      assert.ok(Number((sql.taskRows[0] as { readonly bytes: unknown }).bytes) > 0, JSON.stringify(sql.taskRows));

      const web = app.ops.webUi({ allowCommands: false });

      // guarantee: E07p
      assert.deepEqual(await shownValues(web, `/api/tasks/${taskUuidOf(feed.id)}`), [
        { name: "dur04_quote", publish_count: QUOTE_COUNT, value: { kind: "shown", json: String(QUOTE_COUNT) } },
      ]);
      // guarantee: E07p
      assert.deepEqual(await shownValues(web, `/api/workflows/${runUuid}`), [
        { name: "dur04_watch", publish_count: 2, value: { kind: "shown", json: "2" } },
      ]);
    });
  });
}, 240_000);

function taskUuidOf(id: H.TaskRunId): string {
  return taskRunIdToUuid(id);
}

test("obs_04_web_routes_read_live_graph_durable_task_and_quarantine_records", async () => {
  await harness.withScenario("obs04_web_routes", async ({ url, workers }) => {
    const prog = obs.program();
    const label = "obs04-order-1";
    const worker = workers.start(WEB_UI_LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      const web = app.ops.webUi({ allowCommands: false });

      await assertWorkerLoad(app, web, worker.pid);
      const started = await harness.whenRangeOpen(() => app.start(prog.graph, { label }));

      assert.equal(started.kind, "STARTED", JSON.stringify(started));

      if (started.kind !== "STARTED") {
        return;
      }

      const run = started.run;
      const runUuid = workflowRunIdToUuid(run.id);

      const graphDetail = async (): Promise<JsonObject | undefined> => {
        const detail = await getJson(web, `/api/workflows/${runUuid}`);
        const graph = detail["graph"];
        const steps = detail["steps"];

        if (!Array.isArray(graph) || !Array.isArray(steps)) {
          return undefined;
        }

        return steps.some((step) => typeof step === "object" && step !== null && (step as JsonObject)["node_id"] === "approval")
          ? detail
          : undefined;
      };

      const active = await harness.waitUntil(graphDetail, {
        bound: harness.STEP_BOUND,
        what: "the graph detail while approval waits",
      });

      const graphNodes = jsonList(active["graph"], "graph").map((node) => jsonObject(node, "node"));
      const byNode = new Map<string, JsonObject>();

      for (const node of graphNodes) {
        byNode.set(String(node["node_id"]), node);
      }

      assert.deepEqual(
        new Set(byNode.keys()),
        new Set(["approval", "nap", "child", "finish"]),
        JSON.stringify([...byNode.keys()]),
      );
      assert.deepEqual(
        ["approval", "nap", "child", "finish"].map((name) => byNode.get(name)?.["kind"]),
        ["SIGNAL_WAIT", "SLEEP", "CHILD_WORKFLOW", "TASK"],
        JSON.stringify([...byNode.values()]),
      );
      assert.deepEqual(
        byNode.get("nap")?.["depends_on"],
        [{ from_step_seq: byNode.get("approval")?.["step_seq"], allow_failure: false }],
        JSON.stringify(byNode.get("nap")),
      );
      assert.deepEqual(
        byNode.get("child")?.["depends_on"],
        [{ from_step_seq: byNode.get("nap")?.["step_seq"], allow_failure: false }],
        JSON.stringify(byNode.get("child")),
      );
      assert.deepEqual(
        byNode.get("finish")?.["depends_on"],
        [{ from_step_seq: byNode.get("child")?.["step_seq"], allow_failure: false }],
        JSON.stringify(byNode.get("finish")),
      );
      // guarantee: E03p
      assert.notEqual(active["graph"], undefined, JSON.stringify(active));

      const state = await app.state(run);

      assert.equal(state.kind, "FOUND", JSON.stringify(state));

      if (state.kind !== "FOUND") {
        return;
      }

      const activeRun = jsonObject(active["run"], "run");
      const allowed = jsonList(activeRun["allowed_commands"], "allowed_commands");

      // guarantee: O17
      assert.equal(activeRun["state"], webStateName(state.value.state), JSON.stringify(activeRun));
      assert.equal(activeRun["version"], state.value.workflowVersion, JSON.stringify(activeRun));
      assert.equal(activeRun["workflow_name"], state.value.workflowName, JSON.stringify(activeRun));
      assert.ok(activeRun["deadline"] !== null && activeRun["deadline"] !== undefined, JSON.stringify(activeRun));
      const shown = activeRun["deadline"];

      assert.ok(typeof shown === "string", JSON.stringify(activeRun));

      // The database compares the two times, so the check keeps the microseconds that a `Date` drops.
      const times = await withClient(url, async (client) =>
        (await client.query<{ readonly same: boolean; readonly span: string }>(
          "SELECT deadline = $2::timestamptz AS same, (EXTRACT(EPOCH FROM deadline - due_at) * 1000000)::bigint AS span "
            + "FROM horsies.horsies_workflow_runs WHERE id = $1",
          [runUuid, shown],
        )).rows
      );

      // guarantee: E02p
      assert.equal(times[0]?.same, true, `shown run deadline: ${shown} ${JSON.stringify(times)}`);
      // The deadline counts from the time at which the first wake-up may run.
      // guarantee: E02p
      assert.equal(Number(times[0]?.span), WORKFLOW_DEADLINE.microseconds, JSON.stringify(times));
      assert.deepEqual(
        [...allowed].map(String).sort(),
        [...state.value.allowedCommands].sort(),
        JSON.stringify(activeRun),
      );

      const sent = await app.signal(run, obs.Go, { label }, { matchKey: label });

      assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));

      const both = await harness.waitUntil(
        async () => {
          const detail = await getJson(web, `/api/workflows/${runUuid}`);
          const steps = jsonList(detail["steps"], "steps").map((item) => jsonObject(item, "step"));
          const childSteps = steps.filter((step) => step["node_id"] === "child");
          const childId = childSteps[0]?.["child_workflow_run_id"];

          if (typeof childId !== "string") {
            return undefined;
          }

          const child = await getJson(web, `/api/workflows/${childId}`);

          return { parent: detail, child, childId };
        },
        { bound: harness.STEP_BOUND, what: "the child durable run linked from its graph node" },
      );

      const childDetailJson = jsonObject(both.child, "child detail");
      const childId = String(both.childId);
      const childRunJson = jsonObject(childDetailJson["run"], "child run");

      // guarantee: E03p
      assert.equal(childRunJson["workflow_name"], "obs04_child", JSON.stringify(childRunJson));
      // guarantee: E03p
      assert.equal(childRunJson["workflow_run_id"], childId, JSON.stringify(childRunJson));
      const parsedChild = H.WorkflowRunId.parse(childId);

      assert.equal(parsedChild.kind, "OK", JSON.stringify(parsedChild));

      if (parsedChild.kind !== "OK") {
        return;
      }

      const end = await helpers.waitForEnd(app, run, {
        bound: H.Duration.milliseconds(harness.durationMs(harness.STEP_BOUND) + 10_000),
      });

      assert.deepEqual(end, { kind: "COMPLETED", value: { label } }, JSON.stringify(end));

      // The child ended before its parent: its state is the same in two reads one after the other.
      const endedChild = jsonObject((await getJson(web, `/api/workflows/${childId}`))["run"], "ended child run");
      const childState = await app.state(prog.child.ref(parsedChild.value));

      assert.equal(childState.kind, "FOUND", JSON.stringify(childState));

      if (childState.kind === "FOUND") {
        // guarantee: O17
        assert.equal(endedChild["state"], webStateName(childState.value.state), JSON.stringify(endedChild));
      }

      const final = await getJson(web, `/api/workflows/${runUuid}`);
      const finalRun = jsonObject(final["run"], "final run");
      const finalState = await app.state(run);

      assert.equal(finalState.kind, "FOUND", JSON.stringify(finalState));

      if (finalState.kind !== "FOUND") {
        return;
      }

      // guarantee: O17
      assert.equal(finalRun["state"], webStateName(finalState.value.state), JSON.stringify(finalRun));
      // guarantee: O17
      assert.equal(finalRun["end_kind"], "COMPLETED", JSON.stringify(finalRun));
      const finalSteps = jsonList(final["steps"], "final steps").map((item) => jsonObject(item, "final step"));

      assert.deepEqual(
        finalSteps.map((step) => step["node_id"]),
        ["approval", "nap", "child", "finish"],
        JSON.stringify(finalSteps),
      );
      const appSteps = await invariants.steps(app, run);

      // guarantee: O17
      assert.equal(finalSteps.length, appSteps.length, `${JSON.stringify(finalSteps)} ${JSON.stringify(appSteps)}`);
      const finalByNode = new Map<string, JsonObject>();

      for (const step of finalSteps) {
        finalByNode.set(String(step["node_id"]), step);
      }

      const waitSeqs = ["approval", "nap"].map((node) => Number(finalByNode.get(node)?.["step_seq"]));

      const dueBySeq = await withClient(url, async (client) => {
        const rows = await client.query(
          "SELECT step_seq, (EXTRACT(EPOCH FROM date_trunc('milliseconds', due_at)) * 1000)::bigint AS due_ms "
            + "FROM horsies.horsies_workflow_run_steps "
            + "WHERE workflow_run_id = $1 AND step_seq = ANY($2::int[])",
          [runUuid, waitSeqs],
        );

        const found = new Map<number, number>();

        for (const row of rows.rows) {
          found.set(
            Number((row as { readonly step_seq: unknown }).step_seq),
            Number((row as { readonly due_ms: unknown }).due_ms),
          );
        }

        return found;
      });

      assert.deepEqual(new Set(dueBySeq.keys()), new Set(waitSeqs), JSON.stringify([...dueBySeq.keys()]));

      for (const node of ["approval", "nap"] as const) {
        const entry = helpersH.must(finalByNode.get(node), `missing ${node}`);
        const dueText = entry["due_at"];

        assert.ok(typeof dueText === "string", JSON.stringify(entry));
        // guarantee: E03p
        assert.equal(
          new Date(dueText).getTime(),
          dueBySeq.get(Number(entry["step_seq"])),
          `${node}: ${dueText} ${JSON.stringify([...dueBySeq])}`,
        );
      }

      const finishStep = helpersH.must(finalSteps[finalSteps.length - 1], "missing finish step");
      const taskId = finishStep["task_run_id"];

      assert.ok(typeof taskId === "string", JSON.stringify(finishStep));
      const taskDetail = await getJson(web, `/api/tasks/${taskId}`);
      const taskRun = jsonObject(taskDetail["run"], "task run");

      // guarantee: O17
      assert.ok(taskRun["task_run_id"] === taskId && taskRun["task_name"] === "obs04_step", JSON.stringify(taskRun));
      const attempts = jsonList(taskDetail["attempts"], "attempts").map((item) => jsonObject(item, "attempt"));

      // guarantee: O17
      assert.ok(
        attempts.length === 1 && JSON.stringify(attempts[0]?.["status"]) === JSON.stringify({ kind: "final", outcome: "COMPLETED" }),
        JSON.stringify(attempts),
      );
      const listedTasks = await getJson(web, "/api/tasks?task_name=obs04_step");

      const listedTaskIds = jsonList(listedTasks["entries"], "task entries")
        .map((item) => jsonObject(item, "task entry")["task_run_id"]);

      // guarantee: O17
      assert.ok(listedTaskIds.includes(taskId), JSON.stringify(listedTaskIds));
      const listedFlows = await getJson(web, "/api/workflows?workflow_name=obs04_graph");

      const listedFlowIds = jsonList(listedFlows["entries"], "workflow entries")
        .map((item) => jsonObject(item, "workflow entry")["workflow_run_id"]);

      // guarantee: O17
      assert.ok(listedFlowIds.includes(run.id.toText()), JSON.stringify(listedFlowIds));

      const badStarted = await harness.whenRangeOpen(() => app.start(prog.bad, { label: "obs04-bad" }));

      assert.equal(badStarted.kind, "STARTED", JSON.stringify(badStarted));

      if (badStarted.kind !== "STARTED") {
        return;
      }

      const badRun = badStarted.run;
      const badId = badRun.id.toText();

      const quarantinedDetail = async (): Promise<JsonObject | undefined> => {
        const page = await getJson(web, "/api/quarantines");
        const entries = jsonList(page["entries"], "quarantine entries").map((item) => jsonObject(item, "quarantine entry"));
        const found = entries.find((entry) => entry["workflow_run_id"] === badId);

        return found;
      };

      const held = await harness.waitUntil(quarantinedDetail, {
        bound: harness.STEP_BOUND,
        what: "the quarantined run on /api/quarantines",
      });

      const badState = await app.state(badRun);

      assert.equal(badState.kind, "FOUND", JSON.stringify(badState));
      assert.ok(
        badState.kind === "FOUND" && badState.value.state.kind === "QUARANTINED",
        JSON.stringify(badState),
      );

      if (badState.kind !== "FOUND" || badState.value.state.kind !== "QUARANTINED") {
        return;
      }

      // guarantee: O17
      assert.equal(held["reason"], badState.value.state.quarantine.reason, JSON.stringify(held));
      const cancelled = await app.cancel(badRun, { runningSteps: "STOP_RUNNING_STEPS", reason: "obs04 end" });

      assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
      const badEnd = await helpers.waitForEnd(app, badRun, { bound: harness.STEP_BOUND });

      assert.equal(badEnd.kind, "NOT_COMPLETED", JSON.stringify(badEnd));
      const after = await getJson(web, "/api/quarantines");

      const afterIds = jsonList(after["entries"], "quarantine entries")
        .map((item) => jsonObject(item, "quarantine entry")["workflow_run_id"]);

      // guarantee: O17
      assert.ok(!afterIds.includes(badId), JSON.stringify(afterIds));
    });
  });
}, 240_000);
