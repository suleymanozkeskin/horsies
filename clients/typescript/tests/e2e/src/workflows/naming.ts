// The builder name of a graph workflow builder of the end-to-end app.

/** The builder name `e2e_<name>` of the builder `name`. Pure. */
export function named(name: string): { readonly name: string } {
  return { name: `e2e_${name}` };
}
