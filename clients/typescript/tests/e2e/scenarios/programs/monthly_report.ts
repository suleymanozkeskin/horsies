// Scenario VER-04: a monthly report graph in three builds.

import {
  AllOf,
  Duration,
  Retry,
  defineGraph,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  valuesOf,
  type Attempt,
  type Definitions as DefinitionsType,
  type GraphDefinition,
  type TaskDefinition,
} from "../../../../horsies/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  membersOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const BUILD_VARIABLE = "HORSIES_E2E_VER04_BUILD";
export const THREE_SECTIONS_BUILD = 1;
export const FOUR_SECTIONS_BUILD = 2;
export const NO_REPORT_BUILD = 3;

/** Declares the report graph with an input type that does not read a stored `Month`. */
export const BAD_INPUT_BUILD = 5;
export const BUILDS = [THREE_SECTIONS_BUILD, FOUR_SECTIONS_BUILD, NO_REPORT_BUILD, BAD_INPUT_BUILD] as const;

export const SECTIONS_OF_BUILD = new Map<number, number>([
  [THREE_SECTIONS_BUILD, 3],
  [FOUR_SECTIONS_BUILD, 4],
]);

export const APPROVAL_WINDOW = Duration.minutes(10);

/** The until bound of the approval wait: far above the scenario; only a missing approval reaches it. */
export const ISOLATED_PROCESSES = 3;
export const SEATS_PER_SHARED_PROCESS = 6;

export const Approve = defineSignal({
  name: "ver04_approve",
  payload: h.object({ by: h.string() }),
  bufferLimit: 2,
});

export interface Month {
  readonly month: string;
}

export interface SectionIn {
  readonly month: string;
  readonly number: number;
}

export interface SectionDone {
  readonly month: string;
  readonly number: number;
}

export interface AssembleIn {
  readonly month: string;
  readonly sections: readonly SectionDone[];
}

export interface Report {
  readonly month: string;
  readonly sections: number;
}

export interface Ping {
  readonly label: string;
}

export interface Pong {
  readonly label: string;
}

export interface Program {
  readonly mode: Mode;
  readonly build: number;
  readonly definitions: DefinitionsType;
  readonly monthlyReport: GraphDefinition<Month, Report> | undefined;
  readonly section: TaskDefinition<SectionIn, SectionDone, never>;
  readonly assemble: TaskDefinition<AssembleIn, Report, never>;
  readonly ping: TaskDefinition<Ping, Pong, never>;
}

const programs = new Map<string, Program>();

export function program(mode: Mode, build: number): Program {
  const cacheKey = `${mode}:${String(build)}`;
  const existing = programs.get(cacheKey);

  if (existing !== undefined) {
    return existing;
  }

  if (!(BUILDS as readonly number[]).includes(build)) {
    throw new Error(`VER-04 build must be one of ${JSON.stringify(BUILDS)}, got ${String(build)}`);
  }

  const execution = executionOf(mode);

  const section = defineTask({
    name: "ver04_section",
    input: h.object({ month: h.string(), number: h.int() }),
    output: h.object({ month: h.string(), number: h.int() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const assemble = defineTask({
    name: "ver04_assemble",
    input: h.object({
      month: h.string(),
      sections: h.array(h.object({ month: h.string(), number: h.int() })),
    }),
    output: h.object({ month: h.string(), sections: h.int() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const ping = defineTask({
    name: "ver04_ping",
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const sectionBody = implement(section, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const key = `${value.month}:${String(value.number)}`;

    await ledger.recordStart("section", key, facts);
    await ledger.applyEffect("section", key, facts);

    return ok({ month: value.month, number: value.number });
  });

  const assembleBody = implement(assemble, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("assemble", value.month, facts);
    await ledger.applyEffect("assemble", value.month, facts);

    return ok({ month: value.month, sections: value.sections.length });
  });

  const pingBody = implement(ping, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("ping", value.label, facts);
    await ledger.applyEffect("ping", value.label, facts);

    return ok({ label: value.label });
  });

  if (build === NO_REPORT_BUILD) {
    const definitions = scenarioDefinitions({ tasks: [pingBody] });

    const result: Program = {
      mode,
      build,
      definitions,
      monthlyReport: undefined,
      section,
      assemble,
      ping,
    };

    programs.set(cacheKey, result);

    return result;
  }

  if (build === BAD_INPUT_BUILD) {
    const intReport = defineGraph({
      name: "ver04_monthly_report",
      version: 1,
      input: h.object({ month: h.int() }),
      output: h.object({ month: h.string(), sections: h.int() }),
      execution,
      deadline: WORKFLOW_DEADLINE,
      retention: RETENTION,
      signals: [Approve],
    });

    const intReportBody = implement(intReport, {
      checkInputs: [{ month: 202611 }],
      build(g, value) {
        const month = String(value.month);
        const approval = g.signalWait("approval", Approve, { until: APPROVAL_WINDOW, matchKey: month });
        const part = g.task("section_1", section, { month, number: 1 }, { waitsFor: AllOf([approval]) });
        const done = g.task("assemble", assemble, { month, sections: valuesOf([part]) }, { waitsFor: AllOf([part]) });

        return g.end({ output: done, completesWhen: AllOf([done]) });
      },
    });

    const result: Program = {
      mode,
      build,
      definitions: scenarioDefinitions({ tasks: [sectionBody, assembleBody, pingBody], workflows: [intReportBody] }),
      monthlyReport: undefined,
      section,
      assemble,
      ping,
    };

    programs.set(cacheKey, result);

    return result;
  }

  const sections = SECTIONS_OF_BUILD.get(build);

  if (sections === undefined) {
    throw new Error(`VER-04 build ${String(build)} has no section count`);
  }

  const monthlyReport = defineGraph({
    name: "ver04_monthly_report",
    version: 1,
    input: h.object({ month: h.string() }),
    output: h.object({ month: h.string(), sections: h.int() }),
    execution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
    signals: [Approve],
  });

  const reportBody = implement(monthlyReport, {
    checkInputs: [{ month: "check" }],
    build(g, value) {
      const approval = g.signalWait("approval", Approve, {
        until: APPROVAL_WINDOW,
        matchKey: value.month,
      });

      const parts = Array.from({ length: sections }, (_, index) => {
        const number = index + 1;

        return g.task(
          `section_${String(number)}`,
          section,
          { month: value.month, number },
          { waitsFor: AllOf([approval]) },
        );
      });

      const done = g.task(
        "assemble",
        assemble,
        { month: value.month, sections: valuesOf(parts) },
        { waitsFor: AllOf(membersOf(parts)) },
      );

      return g.end({ output: done, completesWhen: AllOf([done]) });
    },
  });

  const definitions = scenarioDefinitions({
    tasks: [sectionBody, assembleBody, pingBody],
    workflows: [reportBody],
  });

  const result: Program = {
    mode,
    build,
    definitions,
    monthlyReport,
    section,
    assemble,
    ping,
  };

  programs.set(cacheKey, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `ver04-${mode}`;
}
