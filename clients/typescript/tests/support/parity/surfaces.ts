import type {
  Horsies, NoWaitApp, WorkflowContext, CallerTransaction, OutboxTransaction, Schedules, Queues, Limits, Feed, Ops,
  Attempt, TestRuntime, TestClock, GraphBuilder,
} from "horsies";

export declare const app: Horsies;
export declare const no_wait_app: NoWaitApp;
export declare const workflow_context: WorkflowContext;
export declare const caller_transaction: CallerTransaction;
export declare const outbox_transaction: OutboxTransaction;
export declare const schedules: Schedules;
export declare const queues: Queues;
export declare const limits: Limits;
export declare const feed: Feed;
export declare const ops: Ops;
export declare const attempt: Attempt;
export declare const test_runtime: TestRuntime;
export declare const test_clock: TestClock;
export declare const graph_builder: GraphBuilder;
