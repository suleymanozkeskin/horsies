// The name of a member of `ctx.waitFirst`: an identifier, and not `__proto__`. Pure.

/** A letter or `_` first, then letters, digits or `_`. A name of digits only would also move before the other keys of its
 * object, and the position of its member with it. */
const IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*$/u;

/** Whether `name` can name a member. `__proto__` cannot: in an object literal it sets the prototype, and no member is there. */
export function isMemberName(name: string): boolean {
  return IDENTIFIER.test(name) && name !== "__proto__";
}
