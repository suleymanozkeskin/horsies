import { defineConfig } from "oxlint";

// The lint rules of the client's own code. Every rule is an error.
// - Base set: the `correctness` category of Oxlint 1.93.0, with Oxlint's default plugins
//   (`eslint`, `typescript`, `unicorn`, `oxc`). It is not type-aware.
// - `lint/anti-slop/` holds the anti-slop rules that `@cloudflare/oxlint-config` does not
//   contain (vendored; provenance and the rule comparison in `lint/anti-slop/UPSTREAM.md`).
//
// `@cloudflare/oxlint-config` (type-aware through `tsrs`) replaces the base set in #2354.
// Its packages are newer than the 10-day `minimumReleaseAge` of the install. The change:
// add `import cloudflare from "@cloudflare/oxlint-config";`, replace `categories` below with
// `extends: [cloudflare]` and `env: cloudflare.env`, and put `...cloudflare.ignorePatterns`
// first in `ignorePatterns`.
export default defineConfig({
  categories: { correctness: "error" },
  // `perennial/src/api/types.ts` and the lint fixture hold the declarations of `spec/typescript/perennial.d.ts` one for one;
  // they are not reformatted, so that a diff against the d.ts stays readable.
  ignorePatterns: ["lint/anti-slop/**", "perennial/src/api/types.ts", "eslint-plugin/tests/fixtures/perennial.d.ts"],
  jsPlugins: [{ name: "anti-slop", specifier: "./lint/anti-slop/index.ts" }],
  rules: {
    "anti-slop/no-module-mocking": "error",
    "anti-slop/no-runtime-typeof": "error",
    "anti-slop/no-shape-in-symbol-names": "error",
    "anti-slop/no-unknown-parameters": "error",
    "anti-slop/require-readable-spacing": "error",
    "anti-slop/require-safety-comment-for-type-assertion": "error",
  },
  overrides: [
    {
      // A test builds fixtures and reads outcomes through casts; the assertion that follows checks each one.
      files: ["tests/**"],
      rules: {
        "anti-slop/require-safety-comment-for-type-assertion": "off",
      },
    },
    {
      // The generated decoders and wire codecs parse unvalidated wire JSON values
      // and tell members of `WireJson` apart by their runtime type.
      files: ["perennial/src/_catalog/events.ts", "perennial/src/_catalog/wire_common.ts"],
      rules: {
        "anti-slop/no-runtime-typeof": "off",
      },
    },
    {
      // Boundary codecs, schema validators, the V8 call-site adapter, SQL driver
      // adapters, graph input splitters, and N-API bridge converters validate
      // unknown user/wire/driver values at the I/O boundary and narrow them with
      // `typeof`.
      files: [
        "perennial/src/engine/schema.ts",
        "perennial/src/engine/schema_plan.ts",
        "perennial/src/engine/schema_plan_compile.ts",
        "perennial/src/engine/schema_plan_revive.ts",
        "perennial/src/engine/parse_hazards.ts",
        "perennial/src/engine/parse_ranges.ts",
        "perennial/src/engine/caller_site.ts",
        "perennial/src/engine/json_text.ts",
        "perennial/src/engine/value_kinds.ts",
        "perennial/src/engine/wire_convert.ts",
        "perennial/src/engine/results.ts",
        "perennial/src/engine/run_limit_key.ts",
        "perennial/src/engine/caller_tx.ts",
        "perennial/src/engine/graph.ts",
        "perennial/src/engine/serialize.ts",
        "perennial/src/engine/definitions.ts",
        "perennial/src/engine/bridge.ts",
        "perennial/src/engine/ids.ts",
        "perennial/src/engine/units.ts",
        "perennial/src/engine/seat_marker.ts",
        "perennial/src/engine/seat_protocol.ts",
        "perennial/src/engine/seat_pool.ts",
        "perennial/src/engine/seat_thread_entry.ts",
        "perennial/src/engine/seat_worker.ts",
        "perennial/src/engine/app.ts",
        "perennial/src/engine/left_work.ts",
        "perennial/src/engine/attempt.ts",
        "perennial/src/engine/context.ts",
        "perennial/src/engine/subsurfaces.ts",
        "perennial/src/tools/bin.ts",
        "perennial/src/tools/result.ts",
        // The end-of-body judge reads the unparsed return value of a user body; the body scan reads the nodes of an
        // injected parser; the write outcomes read the plan of a repaired call. Each narrows at its own boundary.
        "perennial/src/engine/body_end.ts",
        "perennial/src/check/body_scan.ts",
        "perennial/src/api/write_outcomes.ts",
        // The exports of a user module and the answer of its function have any type: this file is where they enter.
        "perennial/src/engine/created_app.ts",
        // An untyped web access rule can return any value inside ok(...) or err(...).
        "perennial/src/engine/web_access.ts",
        // Tests narrow the outcomes and the caught values that the code under test gives.
        "tests/**",
      ],
      rules: {
        "anti-slop/no-runtime-typeof": "off",
        "anti-slop/no-unknown-parameters": "off",
      },
    },
  ],
});
