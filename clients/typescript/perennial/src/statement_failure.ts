// The error of a statement of a database step. Only `query` of the step connection rejects with it: SQL of the caller has
// no closed set of outcomes, so the statement answers its rows or throws, as a driver does.

import type { StatementFailureCause } from "./api/types.ts";

/** A statement of a database step that the database or Perennial refused, or that a lost connection ended. `query` of the
 * step connection rejects with it. `cause` says which of the three it is. */
export class DatabaseStatementFailed extends Error {
  override readonly cause: StatementFailureCause;

  constructor(message: string, cause: StatementFailureCause) {
    super(message);
    this.name = "DatabaseStatementFailed";
    this.cause = cause;
  }
}
