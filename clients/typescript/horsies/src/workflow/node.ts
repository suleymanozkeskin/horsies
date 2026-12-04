// The nodes of a graph workflow build: the node reference that `g.task` and `g.graphWorkflow` give, the node options,
// the input of a node (a value or an upstream node per parameter), and the object that a build returns.
//
// A node reference is a frozen `{ kind: "node", nodeId }`. Its build and its place in the build are kept out of its
// public members, so a reference of another build is a check finding, not a type error (one TypeScript type serves
// every build).

import type { ContextUse } from "../contract/define-task.ts";
import type { AllowFailed } from "./allow-failed.ts";
import type { IsUpstreamOutcome, ParameterSchemas } from "../contract/schema.ts";
import type { AnyWire, EmptyObject, Flat, ValueOf } from "../wire/infer.ts";
import type { TaskError } from "../wire/task-error.ts";
import type { ParameterSent, SenderMayLeaveOut } from "../zod/infer.ts";

/** Type-only key of the types of a node. It does not exist at run time. */
export declare const nodeTypes: unique symbol;

/** The output type and the code type of a node. */
export type NodeTypes<O, E extends string> = { readonly output: O; readonly code: E };

/** A node of a workflow build. `O` is its output type, `E` the type of its codes, `Id` its node id. */
export interface NodeRef<O, E extends string, Id extends string> {
  readonly kind: "node";
  /** The node id: the key of the node in the stored workflow and in `resultFor`. */
  readonly nodeId: Id;
  readonly [nodeTypes]: NodeTypes<O, E>;
}

/** Any node: the constraint of a generic parameter. */
export type AnyNode = NodeRef<unknown, string, string>;

/** When a node with dependencies runs: all of them ended, any one succeeded, or `minSuccess` of them succeeded. */
export type JoinType =
  | { readonly kind: "all" }
  | { readonly kind: "any" }
  | { readonly kind: "quorum"; readonly minSuccess: number };

/** The join of a node that names none. */
export type DefaultJoin = { readonly kind: "all" };

/** The text that a required parameter fed by a node under an `any` or `quorum` join gets as its type. */
export type JoinNeedsOptional<K> =
  `horsies: under an "any" or "quorum" join, parameter '${K & string}' must be declared .optional()`;

/** The success value of an upstream outcome parameter: `h.taskOutcome(contract)` gives the contract's output. */
export type UpstreamValue<S> = S extends AnyWire
  ? Extract<ValueOf<S>, { readonly kind: "succeeded" }> extends { readonly value: infer T }
    ? T
    : never
  : never;

/**
 * The custom codes of an upstream outcome parameter: `h.taskOutcome(contract)` gives the codes of a task contract, or
 * any code (`string`) for a graph workflow builder or a task with no `errorCodes`.
 */
export type UpstreamCode<S> = S extends AnyWire
  ? Extract<ValueOf<S>, { readonly kind: "failed" }> extends { readonly error: TaskError<infer E> }
    ? E
    : never
  : never;

/**
 * The value of one parameter of a node: a value of the parameter's type, or, for a parameter declared
 * `h.taskOutcome(contract)`, a node whose output and codes fit those of the contract. Under an `any` or `quorum` join,
 * such a parameter must be optional: its source may not have ended.
 */
export type NodeParameter<S, J extends JoinType, K> =
  IsUpstreamOutcome<S> extends true
    ? J extends { readonly kind: "any" } | { readonly kind: "quorum" }
      ? SenderMayLeaveOut<S> extends true
        ? NodeRef<UpstreamValue<S>, UpstreamCode<S>, string>
        : JoinNeedsOptional<K>
      : NodeRef<UpstreamValue<S>, UpstreamCode<S>, string>
    : ParameterSent<S>;

/** The input of a node: one member per parameter; an optional or defaulted one may be left out. */
export type NodeInput<P extends ParameterSchemas, J extends JoinType> = keyof P extends never
  ? EmptyObject
  : Flat<
      {
        -readonly [K in keyof P as SenderMayLeaveOut<P[K]> extends true ? never : K]: NodeParameter<P[K], J, K>;
      } & {
        -readonly [K in keyof P as SenderMayLeaveOut<P[K]> extends true ? K : never]?: NodeParameter<P[K], J, K>;
      }
    >;

/** The options of every node. */
export interface NodeOptionsBase<Id extends string, J extends JoinType> {
  /** The node id: `[A-Za-z0-9_\-:.]+`, at most 128 characters, unique in the build. */
  readonly nodeId: Id;
  /** Nodes of this build that this node waits for, besides the sources of its parameters. */
  readonly waitsFor?: readonly AnyNode[];
  /** When the node runs. Left out: `{ kind: "all" }`. */
  readonly join?: J;
  /**
   * Which failed dependencies the node runs after (its parameter gets the failure). Left out: `AllowFailed.none`, and a
   * dependency that ended `FAILED` or `SKIPPED` skips the node.
   */
  readonly allowFailedDependencies?: AllowFailed;
}

/** The options of a task node. `graphContextFrom` exists only for a task that takes the graph context. */
export type TaskNodeOptions<Id extends string, J extends JoinType, C extends ContextUse> = NodeOptionsBase<Id, J> & {
  /** A queue that the app admits. Left out: the task's queue. */
  readonly queue?: string;
  /** An integer 1 to 100. Left out: the priority of the queue. */
  readonly priority?: number;
  /** The node's task expires if no worker starts it before this instant. */
  readonly goodUntil?: Temporal.Instant;
} & ([C] extends ["takesContext"]
    ? {
        /** Nodes of `waitsFor` whose results the task's graph context holds. */
        readonly graphContextFrom?: readonly AnyNode[];
      }
    : { readonly graphContextFrom?: never });

/** The options of a child graph node. */
export type GraphWorkflowNodeOptions<Id extends string, J extends JoinType> = NodeOptionsBase<Id, J>;

/** One way for a graph to succeed: every node of `required` completed. */
export interface SuccessCase {
  readonly required: readonly AnyNode[];
}

/**
 * When a graph succeeds: when every required node of one case completed. `optional` records the nodes that may
 * fail; it has no effect at run time.
 */
export interface SuccessPolicy {
  readonly cases: readonly SuccessCase[];
  readonly optional?: readonly AnyNode[];
}

/** What the core does when a node fails: fail the run (left out), or pause it for a resume. */
export type OnError = "fail" | "pause";

/**
 * The value of a graph with no output, and the success value of a child graph node whose builder has no
 * `outputType` (and of an `h.taskOutcome` parameter of such a builder): the child completed and gives no value (the
 * core stores `null`, Python reads `None`). A build of a builder with no `outputType` returns it as its `output`.
 */
export type NoGraphOutput = { readonly kind: "noGraphOutput" };

/**
 * What a build returns: the output (the output node when the builder declares `outputType`, else `noGraphOutput`), a
 * success policy, and the error rule.
 */
export interface BuildReturn {
  /** The node whose result is the graph's result, or `noGraphOutput` for a builder with no `outputType`. */
  readonly output: AnyNode | NoGraphOutput;
  readonly successPolicy?: SuccessPolicy;
  /** What a failed node does to the run. Left out: `"fail"`. */
  readonly onError?: OnError;
}

/** What a build of a builder with no `outputType` returns: `output: noGraphOutput`. */
export interface BuildReturnWithoutOutput extends BuildReturn {
  /** No output node: the graph's result is `NoGraphOutput`. */
  readonly output: NoGraphOutput;
}

/** The output type of a node. */
export type NodeOutput<N> = N extends NodeRef<infer O, string, string> ? O : never;

/** The code type of a node. */
export type NodeCode<N> = N extends NodeRef<unknown, infer E, string> ? E : never;

/** The nodes of a success policy. */
export type PolicyNodes<S> = S extends SuccessPolicy
  ?
      | S["cases"][number]["required"][number]
      | (S extends { readonly optional: infer Q extends readonly AnyNode[] } ? Q[number] : never)
  : never;

/** The output node of a build return, or none for a build that returns `noGraphOutput`. */
export type OutputNode<R extends BuildReturn> = R["output"] extends infer N ? (N extends AnyNode ? N : never) : never;

/** The nodes in the object that a build returns: the typed set of `resultFor`. */
export type ReturnedNodes<R extends BuildReturn> =
  | OutputNode<R>
  | (R extends { readonly successPolicy: infer S } ? PolicyNodes<S> : never);

/** The node of `N` with the id `Id`. */
export type NodeById<N, Id extends string> =
  N extends NodeRef<unknown, string, infer NodeId> ? (Id extends NodeId ? N : never) : never;

/**
 * The output value of a graph: what `get` reads, the success value of a child graph node of the builder and of an
 * `h.taskOutcome` parameter of it. The output type of the output node, or `NoGraphOutput` for a build that returns
 * `noGraphOutput`; for a build return that may hold either, either one.
 */
export type GraphWorkflowOutput<R extends BuildReturn> = R["output"] extends infer N
  ? N extends AnyNode
    ? NodeOutput<N>
    : NoGraphOutput
  : never;
