// The flat config of README.md: the parser and the plugin of typescript-eslint (`typescript-eslint`, whose plugin
// type ESLint 10 accepts), `perennial/no-dropped-result` and
// `@typescript-eslint/switch-exhaustiveness-check`, every rule an error. The tests lint the fixture project with it
// (tests/typescript-7-project.test.ts), and `lint-client.ts` lints the client's own code with it.

import type { Linter } from "eslint";
import { defineConfig } from "eslint/config";
import tseslint from "typescript-eslint";

import perennial from "./src/index.ts";

/**
 * Where the parser finds the project of a file:
 * - `projectService`: the nearest tsconfig.json of the file (README.md), under `rootDir`.
 * - `projects`: the named tsconfig files, relative to `rootDir`.
 */
export type ProjectSource =
  | { readonly kind: "projectService"; readonly rootDir: string }
  | { readonly kind: "projects"; readonly rootDir: string; readonly tsconfigFiles: readonly string[] };

function parserOptionsOf(source: ProjectSource): Linter.ParserOptions {
  switch (source.kind) {
    case "projectService":
      return { projectService: true, tsconfigRootDir: source.rootDir };
    case "projects":
      return { project: [...source.tsconfigFiles], tsconfigRootDir: source.rootDir };
    default: {
      const unreachable: never = source;

      return unreachable;
    }
  }
}

/** The config of README.md for the TypeScript files under the project source. Pure. */
export function lintConfig(source: ProjectSource): Linter.Config[] {
  return defineConfig({
    files: ["**/*.ts"],
    languageOptions: { parser: tseslint.parser, parserOptions: parserOptionsOf(source) },
    plugins: { perennial, "@typescript-eslint": tseslint.plugin },
    rules: {
      "perennial/no-dropped-result": "error",
      "perennial/no-default-value-on-closed-union": "error",
      "@typescript-eslint/switch-exhaustiveness-check": "error",
      "@typescript-eslint/no-floating-promises": "error",
      "@typescript-eslint/no-misused-promises": "error",
      "@typescript-eslint/only-throw-error": "error",
      "@typescript-eslint/no-explicit-any": "error",
      "@typescript-eslint/prefer-readonly": "error",
      "@typescript-eslint/no-non-null-assertion": "error",
    },
  });
}
