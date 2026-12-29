export const THUMBNAIL_SIZES = ["small", "medium", "large", "xl"] as const;
export type ThumbnailSize = (typeof THUMBNAIL_SIZES)[number];

export interface UploadRequest {
  readonly uploadId: string;
  readonly sourceKey: string;
}

export interface ThumbnailEntry {
  readonly size: ThumbnailSize;
  readonly status: "READY" | "MISSING";
  readonly objectKey: string | undefined;
  readonly failureReason: string | undefined;
}

export interface ThumbnailManifest {
  readonly uploadId: string;
  readonly entries: readonly ThumbnailEntry[];
}

export type UploadWaitOutcome =
  | { readonly kind: "COMPLETED"; readonly runId: string; readonly manifest: ThumbnailManifest }
  | { readonly kind: "TIMED_OUT"; readonly runId: string; readonly state: string }
  | { readonly kind: "FAILED"; readonly runId: string; readonly reason: string };

export interface SizeStepReport {
  readonly size: ThumbnailSize;
  readonly nodeId: string;
  readonly status: "COMPLETED" | "FAILED" | "PENDING";
  readonly detail: string;
}

export type StepDiagnosticOutcome =
  | { readonly kind: "REPORT"; readonly runId: string; readonly sizes: readonly SizeStepReport[] }
  | { readonly kind: "ERROR"; readonly reason: string };

export function thumbnailNodeId(size: ThumbnailSize): string {
  return `thumb_${size}`;
}

export function assertNever(value: never): never {
  throw new Error(`Unhandled case: ${String(value)}`);
}
