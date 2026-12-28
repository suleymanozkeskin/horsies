// Plain domain types and constants for operator_repair. No Perennial name.

export const MAX_RUNS_TO_READ = 100;
export const TARGET_WORKFLOW_VERSION = 2;

export const UNBLOCK_OPERATOR_REASON = "workflow code exception fixed and deployed";
export const MOVE_VERSION_OPERATOR_REASON = "step input changed; moving run to version 2";

export interface RunActionRecord {
  readonly runId: string;
  readonly action: string;
}
