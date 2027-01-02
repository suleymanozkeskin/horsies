// The name and the message of a thrown value, read with no throw. JavaScript can throw any value, and an `Error` can
// have a name or a message that is no text: every text of a thrown value that Perennial stores or prints is read here.

/** What a thrown value is: an `Error` with its name and its message, or another value with its text. */
export type Thrown =
  | { readonly kind: "ERROR"; readonly name: string; readonly message: string }
  | { readonly kind: "NOT_AN_ERROR"; readonly message: string };

/** The name and the message of a thrown value. */
export interface ThrownFacts {
  readonly name: string;
  readonly message: string;
}

/** The name of a thrown value that is not an `Error`. */
const NOT_AN_ERROR = "NotAnError";

/** The text of a fact that cannot be read. */
const NO_TEXT = "a thrown value with no readable text";

/**
 * What `cause` is. Each fact is read apart: a fact that cannot be read (a getter that throws, a revoked `Proxy`) has a
 * fixed text, and a fact that is not a string is its text. Never throws.
 */
export function readThrown(cause: unknown): Thrown {
  let isError: boolean;

  try {
    isError = cause instanceof Error;
  } catch {
    return { kind: "NOT_AN_ERROR", message: NO_TEXT };
  }

  if (!isError) {
    return { kind: "NOT_AN_ERROR", message: factText(() => cause) };
  }

  // SAFETY: `instanceof Error` held just above.
  const error = cause as Error;

  return { kind: "ERROR", name: factText(() => error.name), message: factText(() => error.message) };
}

/** Whether `thrown` is an instance of `type`. A value that cannot be asked (a revoked `Proxy`) is none. Never throws. */
export function isThrown<T>(thrown: unknown, type: abstract new (...args: never[]) => T): thrown is T {
  try {
    return thrown instanceof type;
  } catch {
    return false;
  }
}

/** The facts of `cause`. A value that is not an `Error` has the name `NotAnError`. Never throws. */
export function thrownFacts(cause: unknown): ThrownFacts {
  const thrown = readThrown(cause);

  return { name: thrown.kind === "ERROR" ? thrown.name : NOT_AN_ERROR, message: thrown.message };
}

/** The text of `cause`: `Name: message` of an `Error`, else the text of the value. Never throws. */
export function thrownText(cause: unknown): string {
  const thrown = readThrown(cause);

  return thrown.kind === "ERROR" ? `${thrown.name}: ${thrown.message}` : thrown.message;
}

/** The text of one fact; the fixed text when its read or its conversion throws. */
function factText(read: () => unknown): string {
  try {
    return String(read());
  } catch {
    return NO_TEXT;
  }
}
