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
  // `horsies/src/api/types.ts` and the lint fixture hold the declarations of `spec/typescript/horsies.d.ts` one for one;
  // they are not reformatted, so that a diff against the d.ts stays readable.
  ignorePatterns: ["lint/anti-slop/**", "horsies/src/api/types.ts", "eslint-plugin/tests/fixtures/horsies.d.ts"],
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
      files: ["horsies/src/_catalog/events.ts", "horsies/src/_catalog/wire_common.ts"],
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
        "horsies/src/engine/schema.ts",
        "horsies/src/engine/caller_site.ts",
        "horsies/src/engine/json_text.ts",
        "horsies/src/engine/value_kinds.ts",
        "horsies/src/engine/wire_convert.ts",
        "horsies/src/engine/results.ts",
        "horsies/src/engine/run_limit_key.ts",
        "horsies/src/engine/caller_tx.ts",
        "horsies/src/engine/graph.ts",
        "horsies/src/engine/serialize.ts",
        "horsies/src/engine/definitions.ts",
        "horsies/src/engine/bridge.ts",
        "horsies/src/engine/ids.ts",
        "horsies/src/engine/units.ts",
        "horsies/src/engine/seat_marker.ts",
        "horsies/src/engine/seat_protocol.ts",
        "horsies/src/engine/seat_pool.ts",
        "horsies/src/engine/seat_thread_entry.ts",
        "horsies/src/engine/seat_worker.ts",
        "horsies/src/engine/app.ts",
        "horsies/src/engine/left_work.ts",
        "horsies/src/engine/attempt.ts",
        "horsies/src/engine/context.ts",
        "horsies/src/engine/subsurfaces.ts",
        "horsies/src/tools/bin.ts",
        "horsies/src/tools/result.ts",
        // The end-of-body judge reads the unparsed return value of a user body; the body scan reads the nodes of an
        // injected parser; the write outcomes read the plan of a repaired call. Each narrows at its own boundary.
        "horsies/src/engine/body_end.ts",
        "horsies/src/check/body_scan.ts",
        "horsies/src/api/write_outcomes.ts",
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
