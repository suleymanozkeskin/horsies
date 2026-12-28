// The result of a call of the tool modules: the value, or one error of a closed union. Used only inside `src/tools`.

import { PerennialDefect } from "../defect.ts";

/** The value of a call that succeeded. */
export type Ok<T> = { readonly ok: true; readonly value: T };

/** The error of a call that failed. */
export type Err<E> = { readonly ok: false; readonly error: E };

/** The outcome of a call that can fail. `E` is a closed union of named errors. */
export type Result<T, E> = Ok<T> | Err<E>;

/** A success. Pure. */
export function ok<T>(value: T): Ok<T> {
  return { ok: true, value };
}

/** A failure. Pure. */
export function err<E>(error: E): Err<E> {
  return { ok: false, error };
}

/** A defect of the tool modules themselves (a wrong flag table, an impossible exit state). Never an expected failure. */
export class ToolDefect extends PerennialDefect {
  constructor(args: { readonly subject: string; readonly rule: string }) {
    super(args.subject, args.rule);
    this.name = "ToolDefect";
  }
}

/** The exit code of a command of the tool: 0 passed, 1 failed, 64 the arguments are wrong. */
export type CommandExitCode = 0 | 1 | 64;

/** Whether `value` is a `string`. Pure. */
export function isString(value: unknown): value is string {
  return typeof value === "string";
}

/** Whether `value` is a plain object (not null, not an array). Pure. */
export function isPlainObject(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
