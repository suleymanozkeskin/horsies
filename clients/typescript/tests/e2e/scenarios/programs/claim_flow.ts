// Scenario VER-02: a claims flow and four deploys of it.

import {
  Duration,
  Queue,
  Retry,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type TaskDefinition,
} from "../../../../horsies/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const BUILD_VARIABLE = "HORSIES_E2E_VER02_BUILD";
export const FIRST_BUILD = 1;
export const REORDERED_BUILD = 2;
export const FIXED_BUILD = 3;
export const CHANGED_INPUT_BUILD = 4;
export const EARLY_RETURN_BUILD = 5;
export const OUTPUT_CHANGED_BUILD = 6;

/** A new optional member in the output of `assess`: a stored outcome without it still decodes. */
export const COMPATIBLE_OUTPUT_BUILD = 7;
export const DEFAULT_NOTE = "default-note";

/** Declares `claimFlow` with an input type that does not read a stored `Claim`. */
export const BAD_RUN_INPUT_BUILD = 9;

/** Registers only the task `intake`, with an input type that does not read a stored `Claim`: it runs the attempt, and
 * no wake-up of `claimFlow`. */
export const BAD_STEP_INPUT_BUILD = 8;

export const BUILDS = [
  FIRST_BUILD,
  REORDERED_BUILD,
  FIXED_BUILD,
  CHANGED_INPUT_BUILD,
  EARLY_RETURN_BUILD,
  OUTPUT_CHANGED_BUILD,
  COMPATIBLE_OUTPUT_BUILD,
  BAD_RUN_INPUT_BUILD,
  BAD_STEP_INPUT_BUILD,
] as const;

export const WORKFLOW_DEADLINE = Duration.minutes(15);
export const DECISION_WINDOW = Duration.minutes(10);

/** The until bound of the decision wait: far above the scenario; only a missing decision reaches it. */
export const ISOLATED_PROCESSES = 3;
export const SEATS_PER_SHARED_PROCESS = 6;
export const INTAKE_QUEUE_NAME = "ver02_intake";
export const INTAKE_QUEUE = Queue(INTAKE_QUEUE_NAME, { priority: 5 });
export const ASSESSMENT_RULES = "rules-1";
export const CHANGED_ASSESSMENT_RULES = "rules-2";

export const Decision = defineSignal({
  name: "ver02_decision",
  payload: h.object({ adjuster: h.string() }),
  bufferLimit: 2,
});

export interface Claim {
  readonly claimId: string;
}

export interface Assessment {
  readonly claimId: string;
  readonly rules: string;
}

export interface Done {
  readonly claimId: string;
}

export interface ChangedDone {
  readonly claimId: string;
  readonly extra: number;
}

export interface CompatibleDone {
  readonly claimId: string;
  readonly note?: string | undefined;
}

export interface Paid {
  readonly claimId: string;
  readonly adjuster: string;
}

export interface PayIn {
  readonly claimId: string;
  readonly adjuster: string;
}

export interface Program {
  readonly mode: Mode;
  readonly build: number;
  readonly definitions: DefinitionsType;
  readonly claimFlow: DurableFunctionDefinition<Claim, Paid, never>;
  readonly intake: TaskDefinition<Claim, Done, never>;
  readonly assess: TaskDefinition<Assessment, Done | ChangedDone | CompatibleDone, never>;
  readonly review: TaskDefinition<Claim, Done, never>;
  readonly pay: TaskDefinition<PayIn, Paid, never>;
}

const programs = new Map<string, Program>();

export function program(mode: Mode, build: number): Program {
  const cacheKey = `${mode}:${String(build)}`;
  const existing = programs.get(cacheKey);

  if (existing !== undefined) {
    return existing;
  }

  if (!(BUILDS as readonly number[]).includes(build)) {
    throw new Error(`VER-02 build must be one of ${JSON.stringify(BUILDS)}, got ${String(build)}`);
  }

  const execution = executionOf(mode);

  const intake = defineTask({
    name: "ver02_intake",
    input: h.object({ claimId: h.string() }),
    output: h.object({ claimId: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
    queue: INTAKE_QUEUE,
  });

  const assessChanged = build === OUTPUT_CHANGED_BUILD;
  const compatible = build === COMPATIBLE_OUTPUT_BUILD;

  const assess = defineTask({
    name: "ver02_assess",
    input: h.object({ claimId: h.string(), rules: h.string() }),
    output: assessChanged
      ? h.object({ claimId: h.string(), extra: h.int() })
      : compatible
        ? h.object({ claimId: h.string(), note: h.optional(h.string()) })
        : h.object({ claimId: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const assessNote = defineTask({
    name: "ver02_assess_note",
    input: h.object({ claimId: h.string(), rules: h.string() }),
    output: h.object({ claimId: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const review = defineTask({
    name: "ver02_review",
    input: h.object({ claimId: h.string() }),
    output: h.object({ claimId: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const pay = defineTask({
    name: "ver02_pay",
    input: h.object({ claimId: h.string(), adjuster: h.string() }),
    output: h.object({ claimId: h.string(), adjuster: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const intakeBody = implement(intake, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("intake", value.claimId, facts);
    await ledger.applyEffect("intake", value.claimId, facts);

    return ok({ claimId: value.claimId });
  });

  const assessBody = implement(assess, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("assess", value.claimId, facts);
    await ledger.applyEffect("assess", value.claimId, facts);

    return ok(assessChanged ? { claimId: value.claimId, extra: 1 } : { claimId: value.claimId });
  });

  const assessNoteBody = implement(assessNote, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("assess_note", value.claimId, facts);
    await ledger.applyEffect("assess_note", `${value.claimId}|${value.rules}`, facts);

    return ok({ claimId: value.claimId });
  });

  const reviewBody = implement(review, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("review", value.claimId, facts);
    await ledger.applyEffect("review", value.claimId, facts);

    return ok({ claimId: value.claimId });
  });

  const payBody = implement(pay, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("pay", value.claimId, facts);
    await ledger.applyEffect("pay", value.claimId, facts);

    return ok({ claimId: value.claimId, adjuster: value.adjuster });
  });

  const rules = build === CHANGED_INPUT_BUILD ? CHANGED_ASSESSMENT_RULES : ASSESSMENT_RULES;

  const claimFlow = defineDurableFunction({
    name: "ver02_claim_flow",
    version: 1,
    input: h.object({ claimId: h.string() }),
    output: h.object({ claimId: h.string(), adjuster: h.string() }),
    execution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
    signals: [Decision],
    ...(build === EARLY_RETURN_BUILD ? { waitsOn: [intake, assess, review, pay] } : {}),
  });

  const claimBody = implement(claimFlow, async (ctx, value) => {
    const assessment: Assessment = { claimId: value.claimId, rules };
    const first = await ctx.runStep(intake, value);

    if (build === EARLY_RETURN_BUILD) {
      if (first.kind === "NOT_COMPLETED") {
        return first;
      }

      if (first.kind !== "COMPLETED") {
        throw new Error(`claim ${value.claimId}: step ended ${JSON.stringify(first)}`);
      }

      return ok({ claimId: value.claimId, adjuster: "returned-early" });
    }

    let second;
    let third;

    if (build === REORDERED_BUILD) {
      second = await ctx.runStep(review, value);
      third = await ctx.runStep(assess, assessment);
    } else {
      second = await ctx.runStep(assess, assessment);
      third = await ctx.runStep(review, value);
    }

    for (const step of [first, second, third]) {
      if (step.kind === "NOT_COMPLETED") {
        return step;
      }

      if (step.kind !== "COMPLETED") {
        throw new Error(`claim ${value.claimId}: step ended ${JSON.stringify(step)}`);
      }
    }

    const decision = await ctx.waitFirst([Decision.arrival({ matchKey: value.claimId })], {
      until: DECISION_WINDOW,
    });

    if (decision.kind === "TIME_REACHED") {
      throw new Error(`claim ${value.claimId}: no decision within the window`);
    }

    if (decision.kind !== "FIRST") {
      throw new Error(`claim ${value.claimId}: unexpected decision wait ${JSON.stringify(decision)}`);
    }

    const adjuster = decision.value.payload.adjuster;

    // After the wait: a run that an older build recorded stands at the wait, so a step before it would not fit its record.
    if (compatible && second.kind === "COMPLETED") {
      const assessed: CompatibleDone = second.value;

      const noted = await ctx.runStep(assessNote, {
        claimId: value.claimId,
        rules: assessed.note ?? DEFAULT_NOTE,
      });

      if (noted.kind === "NOT_COMPLETED") {
        return noted;
      }
    }

    const paid = await ctx.runStep(pay, { claimId: value.claimId, adjuster });

    if (paid.kind === "COMPLETED") {
      return ok(paid.value);
    }

    if (paid.kind === "NOT_COMPLETED") {
      return paid;
    }

    throw new Error(`claim ${value.claimId}: pay ended ${JSON.stringify(paid)}`);
  });

  const intInput = defineDurableFunction({
    name: "ver02_claim_flow",
    version: 1,
    input: h.object({ claimId: h.int() }),
    output: h.object({ claimId: h.string(), adjuster: h.string() }),
    execution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
    signals: [Decision],
  });

  const intInputBody = implement(intInput, async (ctx, value) => {
    // The calls name the five tasks, so this build declares the same wait edges as the others.
    if (value.claimId < 0) {
      const claimId = String(value.claimId);
      const assessment: Assessment = { claimId, rules: ASSESSMENT_RULES };

      const ends = [
        await ctx.runStep(intake, { claimId }),
        await ctx.runStep(assess, assessment),
        await ctx.runStep(review, { claimId }),
        await ctx.runStep(assessNote, assessment),
        await ctx.runStep(pay, { claimId, adjuster: "" }),
      ];

      throw new Error(`claim ${claimId}: ${String(ends.length)} steps of a body that must not run`);
    }

    throw new Error(`claim ${String(value.claimId)}: this body must not run on a stored string claim id`);
  });

  const numberedIntake = defineTask({
    name: "ver02_intake",
    input: h.object({ claimId: h.int() }),
    output: h.object({ claimId: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
    queue: INTAKE_QUEUE,
  });

  const numberedIntakeBody = implement(numberedIntake, async (attempt: Attempt, value) => {
    await ledger.recordStart("intake", String(value.claimId), factsOf(attempt));

    return ok({ claimId: String(value.claimId) });
  });

  const fullDefinitions = () => scenarioDefinitions({
    tasks: [intakeBody, assessBody, reviewBody, payBody, assessNoteBody],
    workflows: [build === BAD_RUN_INPUT_BUILD ? intInputBody : claimBody],
  });

  const definitions = build === BAD_STEP_INPUT_BUILD
    ? scenarioDefinitions({ tasks: [numberedIntakeBody], workflows: [] })
    : fullDefinitions();

  const result: Program = {
    mode,
    build,
    definitions,
    claimFlow,
    intake,
    assess,
    review,
    pay,
  };

  programs.set(cacheKey, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `ver02-${mode}`;
}
