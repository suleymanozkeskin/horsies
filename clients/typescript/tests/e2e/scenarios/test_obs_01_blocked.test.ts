// Scenario OBS-01: the metric series of a quarantined run and of a refused fire.

import assert from "node:assert/strict";
import { get as httpGet } from "node:http";
import { createServer as createNetServer } from "node:net";
import { test } from "bun:test";

import * as harness from "./harness.ts";
import { feedSince, watchFeed } from "./helpers_feed.ts";
import * as helpersG from "./helpers_g.ts";
import * as helpersH from "./helpers_h.ts";
import * as ledger from "./ledger.ts";
import { HELD_GATE, METRICS_PORT_VARIABLE, SCHEDULE, program } from "./programs/observed_blocked.ts";

async function freePort(): Promise<number> {
  const server = createNetServer();

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => resolve());
  });
  const address = server.address();

  await new Promise<void>((resolve) => server.close(() => resolve()));
  assert.ok(address !== null && typeof address !== "string", "the free port probe has no address");

  return address.port;
}

/** The value of the series of `name` that has each of the `labels`, or 0 when the endpoint serves none. */
async function served(port: number, name: string, labels: readonly string[]): Promise<number> {
  const body = await new Promise<string>((resolve) => {
    const request = httpGet(`http://localhost:${String(port)}/metrics`, (response) => {
      const chunks: Buffer[] = [];

      response.on("data", (chunk: Buffer) => chunks.push(chunk));
      response.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    });

    request.setTimeout(5_000, () => request.destroy(new Error("the request timed out")));
    request.on("error", () => resolve(""));
  });

  return body
    .split(/\r?\n/u)
    .filter((line) => line.startsWith(`${name}{`) && labels.every((label) => line.includes(label)))
    .reduce((total, line) => total + Number(line.slice(line.lastIndexOf(" ") + 1)), 0);
}

test("obs_01_a_quarantine_and_a_refused_fire_are_counted_with_their_reason", async () => {
  await harness.withScenario("obs01_blocked", async ({ url, workers }) => {
    const prog = program();
    const port = await freePort();

    const worker = workers.start("observed_blocked:shared_async", {
      name: "w1",
      env: { [METRICS_PORT_VARIABLE]: String(port) },
    });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      const feedStart = await watchFeed(app, "obs01blocked");
      const started = await harness.whenRangeOpen(() => app.start(prog.broken, { label: "obs01" }));

      assert.ok(started.kind === "STARTED", JSON.stringify(started));
      const quarantine = await helpersH.waitQuarantined(app, started.run, { what: "the raising run quarantined" });

      assert.equal(quarantine.reason, "WORKFLOW_CODE_RAISED", JSON.stringify(quarantine));

      const refusedFires = async (): Promise<number> =>
        (await helpersG.historyOf(app, SCHEDULE)).filter(
          (entry) => entry.kind === "FIRE_REFUSED" && entry.code === "RUN_LIMIT_FULL",
        ).length;

      // The first fire takes the one place and stands at its gate; the later fires are refused.
      await harness.waitUntil(async () => ((await refusedFires()) >= 2 ? true : undefined), {
        bound: harness.STEP_BOUND,
        what: "two fires refused at the full limit",
      });
      const paused = await app.schedules.pause(SCHEDULE, { reason: "obs01: stop the fires" });

      assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));
      await ledger.openGate(url, HELD_GATE);
      const refused = await refusedFires();

      const quarantines = (): Promise<number> =>
        served(port, "perennial_workflow_quarantines_total", ['reason="WORKFLOW_CODE_RAISED"']);

      const refusals = (): Promise<number> =>
        served(port, "perennial_schedule_fires_refused_total", [`schedule="${SCHEDULE}"`, 'cause="RUN_LIMIT_FULL"']);

      // The wait counts each reason, so a quarantine under another reason reaches the assertion below.
      const everyQuarantine = (): Promise<number> => served(port, "perennial_workflow_quarantines_total", []);

      await harness.waitUntil(
        async () => ((await everyQuarantine()) >= 1 && (await refusals()) >= refused ? true : undefined),
        { bound: harness.STEP_BOUND, what: "the quarantine and the refusals counted" },
      );

      // guarantee: E10p
      assert.equal(await quarantines(), 1, "counted quarantine reason");
      // guarantee: E10p
      assert.equal(await refusals(), refused, "counted refused fires");
      const fed = await feedSince(app, "obs01blocked", feedStart);

      const refusedSchedules = fed.flatMap((event) =>
        event.kind === "SCHEDULE_FIRE_REFUSED_EVENT" && event.fire.code === "RUN_LIMIT_FULL" ? [event.schedule] : []
      );

      // guarantee: E11p
      assert.deepEqual(refusedSchedules, Array.from({ length: refused }, () => SCHEDULE), `feed refused schedule fires: ${JSON.stringify([refused, refusedSchedules])}`);

      const heldBack = fed.flatMap((event) =>
        event.kind === "WORKFLOW_RUN_QUARANTINED_EVENT" ? [[event.runId.toText(), event.reason]] : []
      );

      // guarantee: E11p
      assert.deepEqual(heldBack, [[started.run.id.toText(), "WORKFLOW_CODE_RAISED"]], `feed quarantines: ${JSON.stringify(heldBack)}`);
      const cancelled = await app.cancel(started.run, { runningSteps: "STOP_RUNNING_STEPS", reason: "obs01 end" });

      assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
    });
  });
}, 180_000);
