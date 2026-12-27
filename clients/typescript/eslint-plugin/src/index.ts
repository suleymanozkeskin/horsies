// The ESLint plugin of the Perennial TypeScript client. In a flat config: `plugins: { perennial }` and the rule
// `"perennial/no-dropped-result": "error"` (README.md).

import manifest from "../package.json" with { type: "json" };
import { implementReturnType } from "./implement-return-type.ts";
import { noDefaultValueOnClosedUnion } from "./no-default-value-on-closed-union.ts";
import { noDroppedResult } from "./no-dropped-result.ts";
import { noMadeUpFact } from "./no-made-up-fact.ts";
import { onlyDefectsThrown } from "./only-defects-thrown.ts";

/**
 * The published type of the plugin object: its `meta` only, as typescript-eslint types its own plugin
 * (`CompatiblePlugin`). The `Plugin` type of ESLint 10 and the `FlatConfig.Plugin` type of typescript-eslint both
 * accept it. The object also holds `rules`; the rule module type of typescript-eslint is not assignable to the rule
 * type of ESLint 10, so a type with `rules` would refuse `plugins: { perennial }` in `defineConfig`.
 *
 * `meta` names the package and its version, so a cached lint run sees a new version.
 */
export interface PerennialPlugin {
  readonly meta: { readonly name: string; readonly version: string; readonly namespace: string };
}

const pluginObject = {
  meta: { name: manifest.name, version: manifest.version, namespace: "perennial" },
  rules: {
    "no-dropped-result": noDroppedResult,
    "no-made-up-fact": noMadeUpFact,
    "no-default-value-on-closed-union": noDefaultValueOnClosedUnion,
    "only-defects-thrown": onlyDefectsThrown,
    "implement-return-type": implementReturnType,
  },
};

const plugin: PerennialPlugin = pluginObject;

export default plugin;
