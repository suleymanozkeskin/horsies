#!/usr/bin/env bash
# The checks of the TypeScript client. The `typescript` job of tests.yml runs
# this script. A package that adds a check adds its command here.
#
# Needs on PATH: `bun` (1.4) and `node` (26). The workflows install the exact
# versions that their `env` block names. `bun test` needs `node`: tests/lint/
# runs each vendored rule test in a Node process.
#
# The first step that fails stops the script, with the exit status of that step.
set -euo pipefail

workspace_folder="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
floor_compiler_folder="$workspace_folder/ci/typescript-floor"
floor_typescript_folder="$floor_compiler_folder/node_modules/typescript"
spec_typescript_folder="$workspace_folder/../../spec/typescript"

# The V8 heap bound, in MiB, of each tsc process of the step "Type check with
# tsc of TypeScript 6.0" (`node --max-old-space-size`). The value is the
# largest peak memory footprint of one process of the step over 5 runs, plus
# the spread of that peak over the 5 runs, rounded up to the next 256 MiB.
readonly floor_compiler_heap_bound_megabytes=1280

print_step_title() {
  printf '\n==> %s\n' "$1"
}

# Prints the folder of each project that tsconfig.json references, one per
# line, as the floor compiler resolves them. Fails when tsconfig.json has an
# error or references no project.
print_workspace_projects() {
  node -e '
    const ts = require(process.argv[1]);
    const configPath = process.argv[2];
    const read = ts.readConfigFile(configPath, ts.sys.readFile);
    if (read.error !== undefined) {
      console.error(ts.formatDiagnostics([read.error], formatHost()));
      process.exit(1);
    }
    const directory = require("node:path").dirname(configPath);
    const parsed = ts.parseJsonConfigFileContent(read.config, ts.sys, directory, undefined, configPath);
    if (parsed.errors.length > 0) {
      console.error(ts.formatDiagnostics(parsed.errors, formatHost()));
      process.exit(1);
    }
    const references = parsed.projectReferences ?? [];
    if (references.length === 0) {
      console.error(`error: ${configPath} references no project`);
      process.exit(1);
    }
    for (const reference of references) console.log(reference.path);
    function formatHost() {
      return { getCanonicalFileName: (name) => name, getCurrentDirectory: ts.sys.getCurrentDirectory, getNewLine: () => "\n" };
    }
  ' "$floor_typescript_folder/lib/typescript.js" "$workspace_folder/tsconfig.json"
}

# Runs tsc of TypeScript 6.0 with the heap bound; the arguments go to tsc.
# When the process reaches the bound, prints the bound and how to raise it.
# Returns the exit status of tsc.
run_floor_compiler() {
  local error_output_file
  error_output_file="$(mktemp)"
  local status=0
  node --max-old-space-size="$floor_compiler_heap_bound_megabytes" "$floor_typescript_folder/lib/tsc.js" "$@" \
    </dev/null 2>"$error_output_file" || status=$?
  cat "$error_output_file" >&2
  if grep -q 'JavaScript heap out of memory' "$error_output_file"; then
    printf '\nerror: floor compiler heap bound reached: `tsc %s` needs more than %s MiB of V8 heap.\n' \
      "$*" "$floor_compiler_heap_bound_megabytes" >&2
    printf 'To raise the bound, set floor_compiler_heap_bound_megabytes in ci/unit.sh to the largest peak memory\n' >&2
    printf 'footprint of one process of this step over 5 runs, plus its spread, rounded up to the next 256 MiB.\n' >&2
  fi
  rm -f "$error_output_file"
  return "$status"
}

# Type checks each project that tsconfig.json references with tsc of
# TypeScript 6.0, one process per project, then removes the build info files
# of that project. Checks every project, also after a project fails, so the
# step reports the errors of all projects. Returns the exit status of the
# first project that fails, or 0.
type_check_workspace_projects() {
  local workspace_projects project_folder project_name
  local failed_projects="" first_failure_status=0 status
  workspace_projects="$(print_workspace_projects)"
  while IFS= read -r project_folder; do
    project_name="${project_folder#"$workspace_folder/"}"
    printf -- '-- %s\n' "$project_name"
    status=0
    run_floor_compiler --build "$project_name" || status=$?
    run_floor_compiler --build --clean "$project_name"
    if ((status != 0)); then
      failed_projects="$failed_projects $project_name"
      if ((first_failure_status == 0)); then first_failure_status=$status; fi
    fi
  done <<<"$workspace_projects"
  if ((first_failure_status != 0)); then
    printf '\nerror: the TypeScript 6.0 type check failed in:%s\n' "$failed_projects" >&2
  fi
  return "$first_failure_status"
}

cd "$workspace_folder"

print_step_title "Runtime versions"
printf 'bun %s\nnode %s\n' "$(bun --revision)" "$(node --version)"

# Every pin that a later step uses is installed here, before the first step
# that runs a tool: the workspace (bun.lock; it holds the tests package and
# its TypeScript 7 compiler) and the TypeScript 6.0 compiler of the floor lane
# (ci/typescript-floor/bun.lock). `bun test` runs both compilers: the docs
# check test compiles its fixture page with each of them. The parity checker of
# the spec, which a unit test runs on the client, has a compiler of its own
# (spec/typescript/bun.lock).
print_step_title "Install the workspace, the floor compiler and the compiler of the spec from their lockfiles"
bun install --frozen-lockfile
(cd "$floor_compiler_folder" && bun install --frozen-lockfile)
(cd "$spec_typescript_folder" && bun install --frozen-lockfile)

print_step_title "Type check with bun check"
bun check

print_step_title "Lint with Oxlint"
bun run lint

# Runs each Bun test file in its own process and verifies that it passed at
# least one test (`bun test` exits 0 when a file registers no test).
run_bun_test_files() {
  local test_files test_file output_file status
  test_files="$(find ./tests/unit ./tests/typing ./tests/lint ./tests/packages ./tests/docs-check -type f -name '*.test.ts' | LC_ALL=C sort)"
  if [[ -z "$test_files" ]]; then
    printf 'error: no test file found under tests/{unit,typing,lint,packages,docs-check}\n' >&2
    return 1
  fi
  output_file="$(mktemp)"
  while IFS= read -r test_file; do
    status=0
    bun test --tsconfig-override ./tests/tsconfig.json "$test_file" >"$output_file" 2>&1 || status=$?
    cat "$output_file"
    if ((status != 0)); then
      rm -f "$output_file"
      return "$status"
    fi
    # `bun test` writes ` 3 pass` when tests pass (see ci/native_tests.sh).
    if ! grep -qE '^ [1-9][0-9]* pass$' "$output_file"; then
      printf 'error: %s passed no test\n' "$test_file" >&2
      rm -f "$output_file"
      return 1
    fi
  done <<<"$test_files"
  rm -f "$output_file"
}

print_step_title "Run the unit, typing, lint, package tool, and docs check tests with bun test"
run_bun_test_files

# Every TypeScript block of the docs pages and the skill files compiles against the
# client's source with tsc of TypeScript 7 and tsc of TypeScript 6.0. A block that
# is not meant to compile carries a marker with its reason (tests/docs-check/extract.ts).
print_step_title "Compile the TypeScript blocks of the docs and the skill files"
bun tests/docs-check/run.ts

# The unit and typing suites run on Node (`node:test`) as well as Bun, exercising
# the N-API addon, codec/schema, IDs, definitions, graph builder, config validation,
# CLI binary, and TypeScript compiler checks under Node's runtime.
print_step_title "Run the unit, typing, and package tool tests on Node"
# The loader tests (tests/loader) check a fresh process that has loaded no addon: node runs them without the dev addon
# preload, and bun never runs them (its bunfig preload loads the addon first).
node --test tests/loader/*.test.ts
node --import ./tests/support/dev_addon_preload.ts --test tests/unit/*.test.ts tests/typing/*.test.ts tests/packages/*.test.ts

# The lint rule package (eslint-plugin/) runs in ESLint, on Node: its
# RuleTester cases, and ESLint and tsc of TypeScript 7 on its fixture project.
print_step_title "Run the lint rule package tests on Node"
bun run --cwd eslint-plugin test

# The ESLint config of the lint rule package (perennial/no-dropped-result and
# @typescript-eslint/switch-exhaustiveness-check) on the client's own code:
# the files of perennial/tsconfig.json, tests/tsconfig.json, examples/tsconfig.json
# and examples/showcase/tsconfig.json. A dropped Result
# or a switch that misses a member of a union fails the step.
print_step_title "Lint the client's own code with ESLint: dropped results and switch cases"
node eslint-plugin/lint-client.ts

# TypeScript 6.0 is the oldest compiler that the published types support.
# This step type checks each project that tsconfig.json references, as
# `bun check` does, with the options of that project's tsconfig.json. Each
# project runs in a tsc process of its own (`tsc --build <project>`), so no
# process holds the programs of all projects. `--clean` then removes the build
# info files that build mode writes.
print_step_title "Type check with tsc of TypeScript 6.0"
run_floor_compiler --version
type_check_workspace_projects
