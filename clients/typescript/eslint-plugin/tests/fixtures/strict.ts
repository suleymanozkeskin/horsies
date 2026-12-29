// Each line that ends with an `expect` comment gets the report of that rule and message id; no other line gets a report
// (tests/typescript-7-project.test.ts). One wrong line for each rule that the config turns on, and the right form after it.

declare function fetchCount(): Promise<number>;

export async function floating(): Promise<void> {
  fetchCount(); // expect: @typescript-eslint/no-floating-promises floatingVoid
  await fetchCount();
}

export function misusedPromise(items: readonly number[]): void {
  items.forEach(async (item) => { // expect: @typescript-eslint/no-misused-promises voidReturnArgument
    await fetchCount();
    void item;
  });
}

export function throwsAText(): never {
  throw "refused"; // expect: @typescript-eslint/only-throw-error object
}

export function throwsAnError(): never {
  throw new Error("refused");
}

export function anyValue(value: any): unknown { // expect: @typescript-eslint/no-explicit-any unexpectedAny
  return value;
}

export function nonNullValue(value: string | undefined): string {
  return value!; // expect: @typescript-eslint/no-non-null-assertion noNonNull
}

export class Counter {
  private count = 0; // expect: @typescript-eslint/prefer-readonly preferReadonly

  read(): number {
    return this.count;
  }
}

export class ResetCounter {
  private count = 0;

  reset(): void {
    this.count = 0;
  }

  read(): number {
    return this.count;
  }
}
