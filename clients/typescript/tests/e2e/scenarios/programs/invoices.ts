// Scenario GRF-01: invoice graphs.
//
// Three graphs of tasks, all built from their input:
// - `invoice_dag`: a chain of three nodes (fetch, validate, enrich); a fan-out of four lines from enrich; a diamond
//   (left and right from line_a into the join node merge, which reads both values); a three-level DAG (l1_x and l1_y
//   into l2, and l2 and merge into l3); a node that raises (bad_tax) whose dependents post_tax and ledger_tax are
//   skipped one after the other; a node that exhausts three attempts of its declared error (rate_lookup); and a node
//   `review` that reads the value and the outcome of merge, the outcomes of the two failed nodes through `.ended()`,
//   and the outcome of the skipped ledger_tax. The graph ends COMPLETED: its end join needs l3 and review only.
// - `solo_graph`: one node.
// - `failing_chain`: c1, then c2 that raises, then c3 and c4 that are skipped; its end join needs c4, so the run ends
//   FAILED with EndJoinNotMet.

import {
  AllOf,
  Duration,
  Retry,
  defineError,
  defineGraph,
  defineTask,
  err,
  h,
  implement,
  ok,
  outcomesOf,
  RunDeadline,
  valuesOf,
  type Attempt,
  type Definitions as DefinitionsType,
  type GraphDefinition,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";
import type { NodeOutcome } from "../../../../perennial/src/sets.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  RETENTION,
  RETRY_DELAY,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const INVOICE_GATE = "invoice";
export const WORKFLOW_DEADLINE = Duration.minutes(10);
export const RATE_ATTEMPTS = 3;

/** The attempts of rate_lookup: the retry budget that the scenario exhausts (the spec of the catalog entry). */
export const ISOLATED_PROCESSES = 4;
export const SEATS_PER_SHARED_PROCESS = 8;
export const RATE_BUSY = "RATE_BUSY";

export const RateBusy = defineError(RATE_BUSY, h.object({ invoiceId: h.string() }));

export type RateBusyError = ReturnType<typeof RateBusy>;

export interface InvoiceIn {
  readonly invoiceId: string;
}

export interface ScalarIn {
  readonly invoiceId: string;
  readonly label: string;
  readonly base: number;
  readonly parent: number;
  readonly gated: boolean;
}

export interface PairIn {
  readonly invoiceId: string;
  readonly label: string;
  readonly base: number;
  readonly left: number;
  readonly right: number;
}

export interface ManyIn {
  readonly invoiceId: string;
  readonly label: string;
  readonly base: number;
  readonly upstream: readonly number[];
}

export interface ReviewIn {
  readonly invoiceId: string;
  readonly mergeValue: number;
  readonly mergeOutcome: NodeOutcome<number, RateBusyError>;
  readonly failed: readonly NodeOutcome<number, RateBusyError>[];
  readonly taxChain: NodeOutcome<number, RateBusyError>;
}

export interface ReviewReport {
  readonly invoiceId: string;
  readonly mergeValue: number;
  readonly mergeCompleted: boolean;
  readonly failed: readonly string[];
  readonly taxChain: string;
}

export function endLabel(outcome: unknown): string {
  const value = outcome as {
    readonly kind?: string;
    readonly reason?: { readonly kind?: string; readonly code?: string };
  };

  if (value.kind === "COMPLETED") {
    return "COMPLETED";
  }

  if (value.kind === RATE_BUSY) {
    return RATE_BUSY;
  }

  if (value.kind === "NOT_COMPLETED") {
    return String(value.reason?.code ?? value.reason?.kind);
  }

  return `UNEXPECTED ${String(value.kind)}`;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly invoiceDag: GraphDefinition<InvoiceIn, ReviewReport>;
  readonly soloGraph: GraphDefinition<InvoiceIn, number>;
  readonly failingChain: GraphDefinition<InvoiceIn, number>;
  readonly chainStep: TaskDefinition<ScalarIn, number, RateBusyError>;
  readonly pairStep: TaskDefinition<PairIn, number, RateBusyError>;
  readonly manyStep: TaskDefinition<ManyIn, number, RateBusyError>;
  readonly taxRaiser: TaskDefinition<ScalarIn, number, RateBusyError>;
  readonly rateLookup: TaskDefinition<ScalarIn, number, RateBusyError>;
  readonly reviewTask: TaskDefinition<ReviewIn, ReviewReport, RateBusyError>;
}

export function keyOf(invoiceId: string, label: string): string {
  return `${invoiceId}:${label}`;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const rateRetry = Retry.fixed({ maxAttempts: RATE_ATTEMPTS, delay: RETRY_DELAY, on: [RateBusy] });

  const chainStep = defineTask({
    name: "grf01_chain_step",
    input: h.object({ invoiceId: h.string(), label: h.string(), base: h.int(), parent: h.int(), gated: h.bool() }),
    output: h.int(),
    errors: [RateBusy],
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const pairStep = defineTask({
    name: "grf01_pair_step",
    input: h.object({
      invoiceId: h.string(),
      label: h.string(),
      base: h.int(),
      left: h.int(),
      right: h.int(),
    }),
    output: h.int(),
    errors: [RateBusy],
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const manyStep = defineTask({
    name: "grf01_many_step",
    input: h.object({
      invoiceId: h.string(),
      label: h.string(),
      base: h.int(),
      upstream: h.array(h.int()),
    }),
    output: h.int(),
    errors: [RateBusy],
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const taxRaiser = defineTask({
    name: "grf01_tax_raiser",
    input: h.object({ invoiceId: h.string(), label: h.string(), base: h.int(), parent: h.int(), gated: h.bool() }),
    output: h.int(),
    errors: [RateBusy],
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const rateLookup = defineTask({
    name: "grf01_rate_lookup",
    input: h.object({ invoiceId: h.string(), label: h.string(), base: h.int(), parent: h.int(), gated: h.bool() }),
    output: h.int(),
    errors: [RateBusy],
    execution,
    timeout: BODY_TIMEOUT,
    retry: rateRetry,
    retention: RETENTION,
  });

  const chainBody = implement(chainStep, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const key = keyOf(value.invoiceId, value.label);

    await ledger.recordStart("node", key, facts);

    if (value.gated) {
      const closed = await ledger.waitGate(INVOICE_GATE);

      if (closed !== undefined) {
        throw new Error(`node ${key}: the gate ${closed.gate} was never opened`);
      }
    }

    await ledger.applyEffect("node", key, facts);

    return ok(value.base + value.parent);
  });

  const pairBody = implement(pairStep, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const key = keyOf(value.invoiceId, value.label);

    await ledger.recordStart("node", key, facts);
    await ledger.applyEffect("node", key, facts);

    return ok(value.base + value.left + value.right);
  });

  const manyBody = implement(manyStep, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const key = keyOf(value.invoiceId, value.label);

    await ledger.recordStart("node", key, facts);
    await ledger.applyEffect("node", key, facts);

    return ok(value.base + value.upstream.reduce((sum, part) => sum + part, 0));
  });

  const taxBody = implement(taxRaiser, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("node", keyOf(value.invoiceId, value.label), facts);

    throw new Error(`tax service refused ${value.invoiceId}`);
  });

  const rateBody = implement(rateLookup, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("node", keyOf(value.invoiceId, value.label), facts);

    return err(RateBusy({ invoiceId: value.invoiceId }));
  });

  const reviewTask = defineTask({
    name: "grf01_review",
    input: h.object({
      invoiceId: h.string(),
      mergeValue: h.int(),
      mergeOutcome: h.nodeOutcome(pairStep),
      failed: h.array(h.nodeOutcome(chainStep)),
      taxChain: h.nodeOutcome(chainStep),
    }),
    output: h.object({
      invoiceId: h.string(),
      mergeValue: h.int(),
      mergeCompleted: h.bool(),
      failed: h.array(h.string()),
      taxChain: h.string(),
    }),
    errors: [RateBusy],
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const reviewBody = implement(reviewTask, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const key = keyOf(value.invoiceId, "review");

    await ledger.recordStart("node", key, facts);
    await ledger.applyEffect("node", key, facts);

    return ok({
      invoiceId: value.invoiceId,
      mergeValue: value.mergeValue,
      mergeCompleted: value.mergeOutcome.kind === "COMPLETED",
      failed: value.failed.map((outcome) => endLabel(outcome)),
      taxChain: endLabel(value.taxChain),
    });
  });

  function scalar(
    value: InvoiceIn,
    label: string,
    base: number,
    parent: number,
    options: { readonly gated?: boolean } = {},
  ): ScalarIn {
    return {
      invoiceId: value.invoiceId,
      label,
      base,
      parent,
      gated: options.gated ?? false,
    };
  }

  const invoiceDag = defineGraph({
    name: "grf01_invoice_dag",
    version: 1,
    input: h.object({ invoiceId: h.string() }),
    output: h.object({
      invoiceId: h.string(),
      mergeValue: h.int(),
      mergeCompleted: h.bool(),
      failed: h.array(h.string()),
      taxChain: h.string(),
    }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const invoiceDagBody = implement(invoiceDag, {
    checkInputs: [{ invoiceId: "check" }],
    build(g, value) {
      const invoice = value.invoiceId;
      // A chain of three.
      const fetchNode = g.task("fetch", chainStep, scalar(value, "fetch", 1, 0, { gated: true }));

      const validate = g.task("validate", chainStep, scalar(value, "validate", 10, fetchNode.value()), {
        waitsFor: AllOf([fetchNode]),
      });

      const enrich = g.task("enrich", chainStep, scalar(value, "enrich", 100, validate.value()), {
        waitsFor: AllOf([validate]),
      });

      // A fan-out of four from the end of the chain.
      const lineA = g.task("line_a", chainStep, scalar(value, "line_a", 1000, enrich.value()), {
        waitsFor: AllOf([enrich]),
      });

      const lineB = g.task("line_b", chainStep, scalar(value, "line_b", 2000, enrich.value()), {
        waitsFor: AllOf([enrich]),
      });

      const lineC = g.task("line_c", chainStep, scalar(value, "line_c", 3000, enrich.value()), {
        waitsFor: AllOf([enrich]),
      });

      const lineD = g.task("line_d", chainStep, scalar(value, "line_d", 4000, enrich.value()), {
        waitsFor: AllOf([enrich]),
      });

      // A diamond: left and right from line_a, joined by merge, which reads both values.
      const left = g.task("left", chainStep, scalar(value, "left", 5, lineA.value()), {
        waitsFor: AllOf([lineA]),
      });

      const right = g.task("right", chainStep, scalar(value, "right", 6, lineA.value()), {
        waitsFor: AllOf([lineA]),
      });

      const merge = g.task(
        "merge",
        pairStep,
        pairInput(invoice, "merge", 7, left.value(), right.value()),
        { waitsFor: AllOf([left, right]) },
      );

      // A three-level DAG: l1_x and l1_y into l2; l2 and merge into l3.
      const l1x = g.task("l1_x", chainStep, scalar(value, "l1_x", 20, lineB.value()), {
        waitsFor: AllOf([lineB]),
      });

      const l1y = g.task("l1_y", chainStep, scalar(value, "l1_y", 30, lineC.value()), {
        waitsFor: AllOf([lineC]),
      });

      const l2 = g.task(
        "l2",
        manyStep,
        { invoiceId: invoice, label: "l2", base: 40, upstream: valuesOf([l1x, l1y]) },
        { waitsFor: AllOf([l1x, l1y]) },
      );

      const l3 = g.task(
        "l3",
        pairStep,
        pairInput(invoice, "l3", 50, l2.value(), merge.value()),
        { waitsFor: AllOf([l2, merge]) },
      );

      // A node that raises, and two nodes after it that are skipped one after the other.
      const badTax = g.task("bad_tax", taxRaiser, scalar(value, "bad_tax", 0, lineD.value()), {
        waitsFor: AllOf([lineD]),
      });

      const postTax = g.task("post_tax", chainStep, scalar(value, "post_tax", 0, badTax.value()), {
        waitsFor: AllOf([badTax]),
      });

      const ledgerTax = g.task("ledger_tax", chainStep, scalar(value, "ledger_tax", 0, postTax.value()), {
        waitsFor: AllOf([postTax]),
      });

      // A node that exhausts the attempts of its declared error.
      const rate = g.task("rate_lookup", rateLookup, scalar(value, "rate_lookup", 0, enrich.value()), {
        waitsFor: AllOf([enrich]),
      });

      // The review reads a value and an outcome of one parent, and the outcomes of the failed and skipped nodes.
      const review = g.task(
        "review",
        reviewTask,
        {
          invoiceId: invoice,
          mergeValue: merge.value(),
          mergeOutcome: merge.outcome(),
          failed: outcomesOf([badTax, rate]),
          taxChain: ledgerTax.outcome(),
        },
        { waitsFor: AllOf([merge, badTax.ended(), rate.ended(), ledgerTax.ended()]) },
      );

      return g.end({ output: review, completesWhen: AllOf([l3, review]) });
    },
  });

  const soloGraph = defineGraph({
    name: "grf01_solo_graph",
    version: 1,
    input: h.object({ invoiceId: h.string() }),
    output: h.int(),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const soloGraphBody = implement(soloGraph, {
    checkInputs: [{ invoiceId: "check" }],
    build(g, value) {
      const solo = g.task("solo", chainStep, scalar(value, "solo", 7, 35));

      return g.end({ output: solo, completesWhen: AllOf([solo]) });
    },
  });

  const failingChain = defineGraph({
    name: "grf01_failing_chain",
    version: 1,
    input: h.object({ invoiceId: h.string() }),
    output: h.int(),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const failingChainBody = implement(failingChain, {
    checkInputs: [{ invoiceId: "check" }],
    build(g, value) {
      const c1 = g.task("c1", chainStep, scalar(value, "c1", 1, 0));
      const c2 = g.task("c2", taxRaiser, scalar(value, "c2", 0, c1.value()), { waitsFor: AllOf([c1]) });
      const c3 = g.task("c3", chainStep, scalar(value, "c3", 0, c2.value()), { waitsFor: AllOf([c2]) });
      const c4 = g.task("c4", chainStep, scalar(value, "c4", 0, c3.value()), { waitsFor: AllOf([c3]) });

      return g.end({ output: c4, completesWhen: AllOf([c4]) });
    },
  });

  const definitions = scenarioDefinitions({
    tasks: [chainBody, pairBody, manyBody, taxBody, rateBody, reviewBody],
    workflows: [invoiceDagBody, soloGraphBody, failingChainBody],
  });

  const result: Program = {
    mode,
    definitions,
    invoiceDag,
    soloGraph,
    failingChain,
    chainStep,
    pairStep,
    manyStep,
    taxRaiser,
    rateLookup,
    reviewTask,
  };

  programs.set(mode, result);

  return result;
}

function pairInput(invoiceId: string, label: string, base: number, left: number, right: number): PairIn {
  return { invoiceId, label, base, left, right };
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `grf01-${mode}`;
}
