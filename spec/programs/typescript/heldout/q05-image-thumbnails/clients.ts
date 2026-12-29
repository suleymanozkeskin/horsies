import type { ThumbnailEntry, ThumbnailSize } from "./domain.js";

export type ResizeResult =
  | { readonly kind: "RESIZED"; readonly objectKey: string; readonly widthPx: number; readonly heightPx: number }
  | { readonly kind: "CORRUPT_FILE"; readonly reason: string }
  | { readonly kind: "STORAGE_UNAVAILABLE"; readonly detail: string };

export interface ImageProcessor {
  resize(sourceKey: string, size: ThumbnailSize, idempotencyKey: string): Promise<ResizeResult>;
}

export interface ManifestStore {
  saveManifest(uploadId: string, entries: readonly ThumbnailEntry[], idempotencyKey: string): Promise<void>;
}
