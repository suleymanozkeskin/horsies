// The failure tolerance of a node: which dependencies that ended `FAILED` or `SKIPPED` the node runs after. A node
// names it with `allowFailedDependencies: AllowFailed.none` (the default when left out) or `AllowFailed.all`. A value
// that is not one of these (from untyped code, as the old `true`) is a check finding, never a silent `none`.

/** Which failed dependencies a node runs after: none (left out), or all of them. */
export type AllowFailed = { readonly kind: "none" } | { readonly kind: "all" };

/** The tolerance values of a node option. Frozen. */
export const AllowFailed: {
  /** A dependency that ended `FAILED` or `SKIPPED` skips the node. The default. */
  readonly none: Extract<AllowFailed, { readonly kind: "none" }>;
  /** The node runs after every dependency ended, failed and skipped ones too; its parameter gets the failure. */
  readonly all: Extract<AllowFailed, { readonly kind: "all" }>;
} = Object.freeze({
  none: Object.freeze({ kind: "none" }),
  all: Object.freeze({ kind: "all" }),
});

/** The tolerance of a node when the build leaves `allowFailedDependencies` out. */
export const DEFAULT_ALLOW_FAILED: AllowFailed = AllowFailed.none;
