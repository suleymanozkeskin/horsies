// Outside file processor client and process helpers for graph_fanout. Declared, not implemented. No Perennial name.

export type FileProcessOutcome =
  | { readonly kind: "PROCESSED"; readonly byteCount: number }
  | { readonly kind: "CORRUPT"; readonly reason: string };

export interface FileProcessorClient {
  process(fileName: string): Promise<FileProcessOutcome>;
}

export declare const fileProcessor: FileProcessorClient;

export declare function readSetting(name: string): string;
export declare function printLine(text: string): void;
export declare function exitProcess(message: string): never;
