// Scenario CMP-02: a survey whose parts are known only while it runs, and the lineage that each level of it reads.
//
// The task `open_survey` starts the graph `survey`, so the root of the tree is a run that another run started. `survey`
// asks the task `list_sites` for the sites of the north and of the south; each body stands at the gate `sites` and then
// returns the sites that the test wrote for its region, so no code can know them earlier. The child graph `visit_sites`
// takes both values: it builds one task node `visit_<site>` for each site of the north, and the child durable function
// `report_sites` for the sites of the south. The step `file_report` of that function, four levels below the start,
// answers the report. The builder, the function and the step each put the origin and the root origin that they read into
// it.

import { Client } from "pg";

import {
  AllOf,
  defineDurableFunction,
  defineGraph,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type Origin,
  RunDeadline,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  factsOf,
  membersOf,
  scenarioDefinitions,
  type Mode,
  type WorkerProfileOptions,
} from "./common.ts";
import { originText } from "./surface_ops.ts";

export const SITES_GATE = "sites";
export const ISOLATED_PROCESSES = 1;
/** The smallest count of the worker profile: no work of the program is isolated. */

export const SEATS_PER_SHARED_PROCESS = 8;
/** Room for the three `visit_site` bodies and for the wake-ups of the three runs of the tree. */

const SITES_SCHEMA =
  "CREATE TABLE IF NOT EXISTS e2e_sites (region text, position integer, site text, PRIMARY KEY (region, position))";

export interface SurveyIn {
  readonly surveyId: string;
}

export interface Opened {
  /** The text of the id of the survey run. */
  readonly surveyRun: string;
}

export interface Region {
  readonly surveyId: string;
  readonly name: string;
}

export interface Sites {
  readonly names: readonly string[];
}

export interface VisitsIn {
  readonly surveyId: string;
  readonly visit: Sites;
  readonly report: Sites;
}

export interface SiteRef {
  readonly surveyId: string;
  readonly site: string;
}

/** The text of the origin and of the root origin that a body read. */
export interface Lineage {
  readonly origin: string;
  readonly rootOrigin: string;
}

export interface ReportIn {
  readonly surveyId: string;
  readonly sites: Sites;
  readonly readBy: readonly Lineage[];
}

export interface Report {
  readonly sites: readonly string[];
  /** What the builder of the child graph, the durable function and its step read, in this order. */
  readonly readBy: readonly Lineage[];
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly openSurvey: TaskDefinition<SurveyIn, Opened, never>;
  readonly survey: GraphDefinition<SurveyIn, Report>;
  readonly visitSites: GraphDefinition<VisitsIn, Report>;
  readonly reportSites: DurableFunctionDefinition<ReportIn, Report, never>;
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

/** Create the table of the sites in the scenario database (harness side). */
export async function installSites(url: string): Promise<void> {
  await withClient(url, async (client) => {
    await client.query(SITES_SCHEMA);
  });
}

/** Write the sites that `list_sites` returns for `region` (harness side). */
export async function writeSites(url: string, region: string, names: readonly string[]): Promise<void> {
  await withClient(url, async (client) => {
    for (const [position, name] of names.entries()) {
      await client.query("INSERT INTO e2e_sites (region, position, site) VALUES ($1, $2, $3)", [region, position, name]);
    }
  });
}

async function readSites(region: string): Promise<string[]> {
  const url = process.env[ledger.DATABASE_URL_VARIABLE];

  if (url === undefined || url.length === 0) {
    throw new Error(`survey: ${ledger.DATABASE_URL_VARIABLE} is not set in this process (the harness sets it)`);
  }

  return await withClient(url, async (client) => {
    const found = await client.query("SELECT site FROM e2e_sites WHERE region = $1 ORDER BY position", [region]);

    return found.rows.map((row) => String(row.site));
  });
}

function lineageOf(origin: Origin, rootOrigin: Origin): Lineage {
  return { origin: originText(origin), rootOrigin: originText(rootOrigin) };
}

const surveyInSchema = h.object({ surveyId: h.string() });
const regionSchema = h.object({ surveyId: h.string(), name: h.string() });
const sitesSchema = h.object({ names: h.array(h.string()) });
const visitsInSchema = h.object({ surveyId: h.string(), visit: sitesSchema, report: sitesSchema });
const lineageSchema = h.object({ origin: h.string(), rootOrigin: h.string() });
const reportInSchema = h.object({ surveyId: h.string(), sites: sitesSchema, readBy: h.array(lineageSchema) });
const reportSchema = h.object({ sites: h.array(h.string()), readBy: h.array(lineageSchema) });

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const listSites = defineTask({
    name: "cmp02_list_sites",
    input: regionSchema,
    output: sitesSchema,
    execution: "SHARED_ASYNC",
    timeout: GATED_BODY_TIMEOUT,
    retention: RETENTION,
  });

  const visitSite = defineTask({
    name: "cmp02_visit_site",
    input: h.object({ surveyId: h.string(), site: h.string() }),
    output: h.object({ site: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retention: RETENTION,
  });

  const fileReport = defineTask({
    name: "cmp02_file_report",
    input: reportInSchema,
    output: reportSchema,
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retention: RETENTION,
  });

  const openSurvey = defineTask({
    name: "cmp02_open_survey",
    input: surveyInSchema,
    output: h.object({ surveyRun: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retention: RETENTION,
  });

  const reportSites = defineDurableFunction({
    name: "cmp02_report_sites",
    version: 1,
    input: reportInSchema,
    output: reportSchema,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const visitSites = defineGraph({
    name: "cmp02_visit_sites",
    version: 1,
    input: visitsInSchema,
    output: reportSchema,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const survey = defineGraph({
    name: "cmp02_survey",
    version: 1,
    input: surveyInSchema,
    output: reportSchema,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const listSitesBody = implement(listSites, async (attempt: Attempt, value) => {
    const key = `${value.surveyId}:${value.name}`;

    await ledger.recordStart("list_sites", key, factsOf(attempt));

    const closed = await ledger.waitGate(SITES_GATE);

    if (closed !== undefined) {
      throw new Error(`list_sites ${key}: the gate ${closed.gate} was never opened`);
    }

    return ok({ names: await readSites(value.name) });
  });

  const visitSiteBody = implement(visitSite, async (attempt: Attempt, value) => {
    const key = `${value.surveyId}:${value.site}`;

    await ledger.recordStart("visit_site", key, factsOf(attempt));
    await ledger.applyEffect("visit_site", key, factsOf(attempt));

    return ok({ site: value.site });
  });

  const fileReportBody = implement(fileReport, async (attempt: Attempt, value) => {
    await ledger.recordStart("file_report", value.surveyId, factsOf(attempt));
    await ledger.applyEffect("file_report", value.surveyId, factsOf(attempt));

    return ok({ sites: value.sites.names, readBy: [...value.readBy, lineageOf(attempt.origin, attempt.rootOrigin)] });
  });

  const reportSitesBody = implement(reportSites, async (ctx, value) => {
    const filed = await ctx.runStep(fileReport, {
      surveyId: value.surveyId,
      sites: value.sites,
      readBy: [...value.readBy, lineageOf(ctx.origin(), ctx.rootOrigin())],
    });

    return filed.kind === "COMPLETED" ? ok(filed.value) : filed;
  });

  const visitSitesBody = implement(visitSites, {
    checkInputs: [{ surveyId: "check", visit: { names: ["a"] }, report: { names: ["b"] } }],
    build(g, value) {
      const visits = value.visit.names.map((site) =>
        g.task(`visit_${site}`, visitSite, { surveyId: value.surveyId, site })
      );

      const report = g.child(
        "report",
        reportSites,
        { surveyId: value.surveyId, sites: value.report, readBy: [lineageOf(g.origin(), g.rootOrigin())] },
        { waitsFor: AllOf(membersOf(visits)) },
      );

      return g.end({ output: report, completesWhen: AllOf([report]) });
    },
  });

  const surveyBody = implement(survey, {
    checkInputs: [{ surveyId: "check" }],
    build(g, value) {
      const north = g.task("north", listSites, { surveyId: value.surveyId, name: "north" });
      const south = g.task("south", listSites, { surveyId: value.surveyId, name: "south" });

      const visits = g.child(
        "visits",
        visitSites,
        { surveyId: value.surveyId, visit: north.value(), report: south.value() },
        { waitsFor: AllOf([north, south]) },
      );

      return g.end({ output: visits, completesWhen: AllOf([visits]) });
    },
  });

  const openSurveyBody = implement(openSurvey, async (attempt: Attempt, value) => {
    const started = await attempt.app.start(survey, value);

    if (started.kind !== "STARTED") {
      throw new Error(`open_survey ${value.surveyId}: the survey did not start: ${JSON.stringify(started)}`);
    }

    return ok({ surveyRun: started.run.id.toText() });
  });

  cached = {
    definitions: scenarioDefinitions({
      tasks: [openSurveyBody, listSitesBody, visitSiteBody, fileReportBody],
      workflows: [surveyBody, visitSitesBody, reportSitesBody],
    }),
    openSurvey,
    survey,
    visitSites,
    reportSites,
  };

  return cached;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(): string {
  return "cmp02-survey";
}
