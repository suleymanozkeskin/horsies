//! The canonical JSON of a failed outcome that a body returned, as the core keeps it in `error_data`.

export const RETURNED_FAILED_OUTCOME_CAUSE_MARKER = "\n[cause] ";

/** The core message and the canonical cause JSON of a detail written by this client. */
export function splitReturnedDetail(detail: string | null | undefined): {
  readonly message: string | null;
  readonly cause: Record<string, unknown> | null;
} {
  if (typeof detail !== "string") {
    return { message: null, cause: null };
  }

  const at = detail.lastIndexOf(RETURNED_FAILED_OUTCOME_CAUSE_MARKER);

  if (at < 0) {
    return { message: detail, cause: null };
  }

  const raw = detail.slice(at + RETURNED_FAILED_OUTCOME_CAUSE_MARKER.length);

  try {
    const parsed: unknown = JSON.parse(raw);

    if (parsed !== null && typeof parsed === "object" && !Array.isArray(parsed)) {
      return { message: detail.slice(0, at), cause: parsed as Record<string, unknown> };
    }
  } catch {
    // The suffix is not JSON: the detail is a plain core message.
  }

  return { message: detail, cause: null };
}
