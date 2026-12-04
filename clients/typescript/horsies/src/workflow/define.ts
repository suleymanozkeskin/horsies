// `defineGraphWorkflowBuilder`: a graph workflow builder. It holds the builder name, the parameters and the build
// function. Like a task contract it does no I/O, so a sender can import it without the worker's code. The builder name
// identifies the graph: each start stores it, and a child graph node finds its builder by it.
//
// `defineGraphWorkflowBuilder` refuses no rule of the definition with a throw: `Horsies.create` and `check` report what
// the definition breaks. The parameters are compiled with the rules of a task input (the same parameter names, wire
// types and zod schemas). A call that leaves out a field that the type requires (untyped code with no `parameters`) is
// a defect of the call: `defineTask` throws `TypeError` for the parameters contract.
//
// `outputType` is optional. A builder with no `outputType` returns `output: noGraphOutput`: `get` gives
// `NoGraphOutput` or the stored error, and a child graph node of it gives `NoGraphOutput`. The per-node values come
// from `results()`.

import { defineTask } from "../contract/define-task.ts";
import type { BodyInput, IsUpstreamOutcome, OutputSchema, ParameterSchemas, SchemaValue } from "../contract/schema.ts";
import type { EmptyObject, Flat } from "../wire/infer.ts";
import type { ParameterSent, ParameterValue, SenderMayLeaveOut } from "../zod/infer.ts";
import type { NonEmpty } from "../wire/builders.ts";
import type { BuildReturn, BuildReturnWithoutOutput, NodeRef } from "./node.ts";
import type { GraphWorkflowSpecBuilder } from "./builder.ts";
import { NO_GRAPH_OUTPUT_WIRE } from "./no-output.ts";

/**
 * The fields of `defineGraphWorkflowBuilder`. `O` is the declared output schema, `never` for a builder with no
 * `outputType`.
 */
export interface GraphWorkflowBuilderDefinition<P extends ParameterSchemas, O extends OutputSchema> {
  /** The builder name: each start stores it, and a child graph node finds the builder by it. Not empty; unique. */
  readonly name: string;
  /** One schema per parameter of the build, with the rules of a task input. `{}` for none. */
  readonly parameters: P;
  /**
   * The schema of the graph's result, with the rules of a task output. The output node of every build has this type
   * (`HRS-025`), and every read of the graph's result decodes with it. Left out: every build returns
   * `output: noGraphOutput`.
   *
   * With `O` at `never` the member takes any output schema. A call infers `never` only when the definition misses a
   * required member and has a member of its own (the compiler infers nothing from such an object), so the diagnostic
   * names that member, not `outputType`.
   */
  readonly outputType?: [O] extends [never] ? OutputSchema : O;
}

/** What a build of a builder whose declared output value is `V` returns: an output node of that type. */
export type BuildReturnOf<V> = BuildReturn & { readonly output: NodeRef<V, string, string> };

/**
 * What a build of a builder with the declared output schema `O` returns: an output node of its value type, or
 * `output: noGraphOutput` when `O` is `never` (no `outputType`).
 */
export type BuildReturnFor<O extends OutputSchema> = [O] extends [never]
  ? BuildReturnWithoutOutput
  : BuildReturnOf<SchemaValue<O>>;

/**
 * The inputs of one check case: every parameter of the build, as in the Python and Rust clients. A plain parameter
 * takes the value that a start gives; an `h.taskOutcome` parameter takes the outcome that its upstream node would give
 * (`{ kind: "succeeded", value }` or `{ kind: "failed", error }`). An optional or defaulted parameter may be left out.
 */
export type CheckCase<P extends ParameterSchemas> = keyof P extends never
  ? EmptyObject
  : Flat<
      {
        -readonly [K in keyof P as SenderMayLeaveOut<P[K]> extends true ? never : K]:
          IsUpstreamOutcome<P[K]> extends true ? ParameterValue<P[K]> : ParameterSent<P[K]>;
      } & {
        -readonly [K in keyof P as SenderMayLeaveOut<P[K]> extends true ? K : never]?:
          IsUpstreamOutcome<P[K]> extends true ? ParameterValue<P[K]> : ParameterSent<P[K]>;
      }
    >;

/**
 * The check cases of a builder: `check` builds the graph with each one. Required when `parameters` has a key; a
 * builder with no parameters takes none.
 */
export type CheckCases<P extends ParameterSchemas> = keyof P extends never
  ? { readonly checkCases?: readonly [] }
  : { readonly checkCases: NonEmpty<CheckCase<P>> };

/** Type-only key of the types of a graph workflow builder. It does not exist at run time. */
export declare const graphWorkflowBuilderTypes: unique symbol;

/** The parameters type and the build return type of a graph workflow builder. */
export type GraphWorkflowBuilderTypes<P extends ParameterSchemas, R extends BuildReturn> = {
  readonly parameters: P;
  readonly build: R;
};

/** A graph workflow builder: the value that `defineGraphWorkflowBuilder` returns. */
export interface GraphWorkflowBuilder<P extends ParameterSchemas, R extends BuildReturn> {
  readonly kind: "graphWorkflowBuilder";
  /** The builder name. */
  readonly name: string;
  readonly [graphWorkflowBuilderTypes]: GraphWorkflowBuilderTypes<P, R>;
}

/** Any graph workflow builder: the constraint of a generic parameter. */
export type AnyGraphWorkflowBuilder = GraphWorkflowBuilder<ParameterSchemas, BuildReturn>;

/**
 * The build function of a graph workflow builder: sync, no I/O, no clock and no random source. It may run more than
 * once. It returns the output (a node, or `noGraphOutput`), and may return a success policy and the error rule.
 */
export type GraphWorkflowBuild<P extends ParameterSchemas, R extends BuildReturn> = (
  g: GraphWorkflowSpecBuilder,
  inputs: BodyInput<P>,
) => R;

/** Whether a definition declares the graph's output: `outputType` given, or left out (`noGraphOutput`). */
export type OutputDeclaration = { readonly kind: "declared" } | { readonly kind: "notDeclared" };

/** The facts of one graph workflow builder. Frozen. */
export type BuilderRecord = {
  readonly name: string;
  readonly outputDeclaration: OutputDeclaration;
  /**
   * The task contract of the parameters and the success value of a child graph node of the builder (task name
   * `PARAMETERS_CONTRACT_NAME`): its compiled form is the parameters' kind tree and the output kind. The output is the
   * declared `outputType`, or `NO_GRAPH_OUTPUT_WIRE` for a builder with no `outputType`.
   */
  readonly paramsContract: object;
  /** The parameter names, in declaration order. */
  readonly paramNames: readonly string[];
  /** The check cases as given; none is an empty list. */
  readonly checkCases: readonly object[];
  /** The build. Its parameter types are erased: the package decodes the inputs with the parameters' kind tree. */
  readonly build: (g: GraphWorkflowSpecBuilder, inputs: never) => unknown;
};

/** The fields of a definition as `defineGraphWorkflowBuilder` reads them. */
type DefinitionFields = {
  readonly name: string;
  readonly parameters: ParameterSchemas;
  readonly outputType?: OutputSchema | undefined;
  readonly checkCases?: readonly object[];
};

/**
 * The task name of the parameters contract of every builder. The contract only carries the parameters and the
 * declared output to the contract compile, so its name is a fixed label: the builder's own name rules check the
 * builder name at `Horsies.create` (`nameRefusals` of `create-checks.ts`).
 */
const PARAMETERS_CONTRACT_NAME = "graph workflow parameters";

const records = new WeakMap<object, BuilderRecord>();

const OUTPUT_DECLARED: OutputDeclaration = Object.freeze({ kind: "declared" });
const OUTPUT_NOT_DECLARED: OutputDeclaration = Object.freeze({ kind: "notDeclared" });

/**
 * A graph workflow builder. With `outputType`, each build returns an output node of that type; without it, each
 * build returns `output: noGraphOutput`. Pure apart from the kept facts: no check that can fail and no I/O.
 */
export function defineGraphWorkflowBuilder<
  const P extends ParameterSchemas,
  O extends OutputSchema = never,
  const R extends BuildReturnFor<O> = BuildReturnFor<O>,
>(
  definition: GraphWorkflowBuilderDefinition<P, O> & NoInfer<CheckCases<P>>,
  build: GraphWorkflowBuild<P, R>,
): GraphWorkflowBuilder<P, R> {
  const builder = { kind: "graphWorkflowBuilder", name: definition.name };

  // SAFETY: `graphWorkflowBuilderTypes` is a type-only key; the builder's types are the type parameters of this call.
  const frozen = Object.freeze(builder) as GraphWorkflowBuilder<P, R>;

  // SAFETY: the build's parameter type is erased in the record; the package gives it the inputs decoded with the
  // parameters' own kind tree, whose value type is `BodyInput<P>`.
  records.set(frozen, recordOf(definition, build as (g: GraphWorkflowSpecBuilder, inputs: never) => unknown));

  return frozen;
}

/**
 * The facts of a graph workflow builder. A value that `defineGraphWorkflowBuilder` did not build is a defect:
 * `TypeError`.
 */
export function builderRecord(builder: object): BuilderRecord {
  const kept = records.get(builder);

  if (kept === undefined) {
    throw new TypeError(
      "horsies: the value is not a graph workflow builder (build it with defineGraphWorkflowBuilder)",
    );
  }

  return kept;
}

/** Whether `defineGraphWorkflowBuilder` built the value. */
export function isGraphWorkflowBuilder(value: object): boolean {
  return records.has(value);
}

function recordOf(fields: DefinitionFields, build: (g: GraphWorkflowSpecBuilder, inputs: never) => unknown): BuilderRecord {
  const params: ParameterSchemas = fields.parameters;

  return Object.freeze({
    name: fields.name,
    outputDeclaration: outputDeclarationOf(fields.outputType),
    paramsContract: defineTask({
      name: PARAMETERS_CONTRACT_NAME,
      input: params,
      output: fields.outputType ?? NO_GRAPH_OUTPUT_WIRE,
    }),
    paramNames: Object.freeze(Object.keys(params)),
    checkCases: Object.freeze([...(fields.checkCases ?? [])]),
    build,
  });
}

/** `declared` for a given `outputType`; `notDeclared` when it is left out (or `undefined` from untyped code). Pure. */
function outputDeclarationOf(outputType: OutputSchema | undefined): OutputDeclaration {
  return outputType === undefined ? OUTPUT_NOT_DECLARED : OUTPUT_DECLARED;
}
