// The one class that library code throws: a defect of the code, or a failure with no recovery.
// A function that can fail returns a result; only a defect throws, and it names its subject and cause.

/** A defect of the code or a catastrophic failure. It is thrown at once, never returned. */
export class PerennialDefect extends Error {
  /** The API surface, definition or invariant that found the defect. */
  readonly subject: string;
  /** A short machine-readable cause, for example `"SIGNAL_ALREADY_REPLIED"`. */
  override readonly cause: string;

  constructor(subject: string, cause: string) {
    super(`${subject}: ${cause}`);
    this.name = "PerennialDefect";
    this.subject = subject;
    this.cause = cause;
  }
}
