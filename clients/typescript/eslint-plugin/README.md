# eslint-plugin-perennial

ESLint rules for the Perennial TypeScript client. The package has five rules: `perennial/no-dropped-result`, `perennial/implement-return-type`, `perennial/no-made-up-fact`, `perennial/no-default-value-on-closed-union` and `perennial/only-defects-thrown`. An app needs the first two. The config
below turns them on, and also turns on `@typescript-eslint/switch-exhaustiveness-check` of typescript-eslint: a `switch` over a union
that misses a member is an error. The version of the package is the version of `perennial`.

## Install

The rules read types. They need typescript-eslint and the compiler API of TypeScript. TypeScript 7 has
no compiler API. Install the API of TypeScript 6.0 under the name `typescript`, and TypeScript 7 under a second name
for `tsc`, as the TypeScript 7.0 release notes show:

```json
{
  "devDependencies": {
    "eslint-plugin-perennial": "<the version of perennial>",
    "@typescript/native": "npm:typescript@^7.0.2",
    "eslint": "^10.0.0",
    "typescript": "npm:@typescript/typescript6@^6.0.2",
    "typescript-eslint": "^8.72.2"
  }
}
```

`tsc` then runs TypeScript 7. ESLint and typescript-eslint import the TypeScript 6.0 API.

## Config

`eslint.config.js`:

```js
import perennial from "eslint-plugin-perennial";
import { defineConfig } from "eslint/config";
import tseslint from "typescript-eslint";

export default defineConfig({
  files: ["**/*.ts"],
  languageOptions: { parser: tseslint.parser, parserOptions: { projectService: true } },
  plugins: { perennial, "@typescript-eslint": tseslint.plugin },
  rules: {
    "perennial/no-dropped-result": "error",
    "perennial/implement-return-type": "error",
    "@typescript-eslint/switch-exhaustiveness-check": "error",
  },
});
```

The rules need type information: `parserOptions.projectService` (or `parserOptions.project`). Without it, the lint
stops with the error of typescript-eslint: "You have used a rule which requires type information".

## Rules

### `no-dropped-result`

An expression statement whose value is a Perennial outcome, or a `Promise` of an outcome, is an error. The statement
drops the value, so the code never reads whether the call worked.

```ts
import { ignore, type Duration, type Perennial, type TaskDefinition, type TaskRunRef } from "perennial-engine";

declare const app: Perennial;
declare const report: TaskDefinition<{ readonly n: number }, string, never>;
declare const run: TaskRunRef<{ readonly n: number }, string, never>;
declare const maxWait: Duration;

async function sendReports(): Promise<string> {
  await app.send(report, { n: 1 }); // error: the statement drops the outcome
  app.send(report, { n: 1 }); // error: the statement drops a Promise of an outcome
  await app.wait(run, { maxWait }); // error: the statement drops the outcome
  await Promise.all([app.send(report, { n: 1 }), app.send(report, { n: 2 })]); // error: the statement drops an array of outcomes

  ignore(await app.send(report, { n: 1 })); // passes: `ignore(...)` is the one discard
  void (await app.send(report, { n: 1 })); // error: `void` hides the outcome from this rule, never from the run-time rule

  const sent = await app.send(report, { n: 1 }); // passes: the code reads the outcome

  return sent.kind;
}
```

Passes:
- `ignore(outcome)`: the one deliberate discard.
- A call that gives no outcome (`ctx.publish`, `output.write`).
- An assignment: `outcome = await app.wait(run, { maxWait });` stores the value.
- A value that is not in an expression statement: a declaration, a `return`, an argument.

How the rule finds the type: Perennial marks every outcome type (`Ok`, `Err`, `Sent`, `NotSent`, ...) with a property that exists only in the types. Its key is a
`unique symbol` and its type is `"perennial.Result"`. The rule reads this mark from the type checker. It does not read
the name of a type, of a method or of an import, so it finds the outcome of every call and of every installed copy
of Perennial. A union that has an outcome member is an outcome for the rule (`flag ? parse(text) : undefined`). An array
or a tuple whose element type is an outcome (`SendOutcome[]`) holds an outcome for the rule, to a nesting
depth of 3. The settled array of `Promise.allSettled` over outcomes is such a collection; the rule does not read its `value`.

`@typescript-eslint/no-floating-promises` refuses a `Promise` that is not awaited, of any type. This rule refuses an
outcome that is dropped, awaited or not. The two rules can run together.

### `implement-return-type`

The body that `implement` gives to a task, a database step task or a durable function has a written return type.

<!-- ts-check: skip elided -- the bodies are left out, and the first line is a wrong form on purpose -->
```ts
implement(signup, async (ctx, input) => { ... }); // error: no return type
implement(signup, async (ctx, input): Promise<WorkflowResult<Account, SignupExpired>> => { ... }); // passes
```

Without the return type, TypeScript infers it. A declared error that a step gets later is then reported on the
`implement` line, not on the `return` that has it. A graph body is an object, and the rule does not look at it.

### `no-made-up-fact`

A literal that stands in for a value that the core did not give is an error: `x ?? ""`, `x || 0`, `x ?? []`,
`x ?? new Date(0)`, `x === undefined ? "" : x`, `x !== null ? x : 0`. A fact that the core always gives is a defect when it
is missing, and a fact that may be absent has its own variant. The rule reads the syntax and needs no type information.
`...(x !== null ? { key: x } : {})` is allowed: it leaves an optional property out.

The rule runs on the files that decode answers of the core. A site that stays is an entry of the option `allowed`, with its
source text (white space as one space) and its reason. An entry that matches no site, and an entry with a reason shorter than 20
characters, are errors.

```js
rules: { "perennial/no-made-up-fact": ["error", { allowed: [{ text: 'options.scope ?? "STOP_IF_RUNNING"', reason: "A documented default of the option." }] }] }
```

### `no-default-value-on-closed-union`

A `switch` over a union of literals has no `default` that returns a value. A `default` that returns a value gives a member that
is added later the answer of the old ones. A `default` that throws, returns nothing, or returns a value of type `never`
(`const unreachable: never = x; return unreachable;`) is allowed. The rule needs type information.

### `only-defects-thrown`

The client's own source throws one class: `PerennialDefect` (or a class that extends it). A function that can fail returns a
result; only a defect throws, and a defect names its subject and its cause. The rule reports a `throw` of any other value,
with the name of the enclosing function.

It reads the type of the thrown value and the base classes of that type, so it needs type information as `no-dropped-result`
does. A thrown value of an unknown type (a rethrow in a `catch`) is not a defect.

Options: `{ defectClass: string; boundaries: { file: string; function: string; reason: string }[] }`. A boundary is a function
that must throw something else; `file` is the end of its path, `function` its name, `reason` why no result can carry the throw
(user code that a value cannot return through, the thrown-errors contract of the native bridge, a rethrow). The client turns the
rule on for `perennial/src` in `lint-client.ts`, with its boundaries.

### `@typescript-eslint/switch-exhaustiveness-check`

A rule of typescript-eslint, with its default options. A `switch` over a union (for example the `kind` of the outcome
of a send or of a wait) that has no `case` for a member is an error, also when the `switch` has a `default`.
Write a `case` for each member, and a `never` check in `default`, so that a new member fails the type check:

```ts
import type { TaskRunRef } from "perennial-engine";
import type { SendOutcome } from "perennial-engine/sets";

function textOf(sent: SendOutcome<TaskRunRef<{ readonly n: number }, string, never>>): string {
  switch (sent.kind) {
    case "SENT":
      return sent.run.id.toText();
    case "NOT_SENT":
      return sent.reason.code;
    case "MAYBE_SENT":
      return sent.run.id.toText();
    default:
      return sent satisfies never;
  }
}
```

## Oxlint

Oxlint 1.93.0 gives JavaScript plugins no type information: `context.sourceCode.parserServices` is an empty object.
The type-aware rules of Oxlint run in a separate program and do not take custom rules. Loaded as an Oxlint
JavaScript plugin, `perennial/no-dropped-result` stops with the error above, and `oxlint` exits with status 1. A project
that lints with Oxlint runs ESLint with the config above next to Oxlint.
