// The smallest declarations of node-postgres (`pg`) that the program uses: a pooled client and the result of a query.
// Not the real `@types/pg`; only the members that `program/src/api.ts` reads.

export interface QueryResultRow {
  readonly [column: string]: unknown;
}

export interface QueryResult<R extends QueryResultRow = QueryResultRow> {
  readonly command: string;
  /** The number of rows that the statement touched; `null` for a statement that reports no count. */
  readonly rowCount: number | null;
  readonly rows: readonly R[];
}

/** A client taken from a `Pool`, in an open session. */
export interface PoolClient {
  query<R extends QueryResultRow = QueryResultRow>(text: string, values?: readonly unknown[]): Promise<QueryResult<R>>;
  release(error?: Error | boolean): void;
}
