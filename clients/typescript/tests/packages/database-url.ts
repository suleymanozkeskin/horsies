// The database of the checks that connect: the environment variable that names it and the read of that variable.

/** The environment variable that names the PostgreSQL database that a check connects to. */
export const DATABASE_URL_VARIABLE = "PERENNIAL_TEST_DATABASE_URL";

/** The database URL of the check: the value of the variable, or `notSet` when it is absent or empty. Effects: reads the environment. */
export function databaseUrlOfCheck(): { readonly kind: "named"; readonly url: string } | { readonly kind: "notSet" } {
  const value = process.env[DATABASE_URL_VARIABLE];

  return value === undefined || value === "" ? { kind: "notSet" } : { kind: "named", url: value };
}
