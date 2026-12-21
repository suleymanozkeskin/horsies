// Plain domain types for graph_fanout. No horsies name.

export interface BatchInput {
  readonly fileNames: readonly string[];
}

export interface ProcessFileInput {
  readonly fileName: string;
}

export interface ProcessFileOutput {
  readonly byteCount: number;
}

export interface BatchSummary {
  readonly goodFiles: number;
  readonly corruptFiles: number;
  readonly unfinishedFiles: number;
  readonly totalBytes: number;
}
