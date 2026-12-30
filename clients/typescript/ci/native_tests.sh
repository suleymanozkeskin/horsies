#!/usr/bin/env bash
# Runs each native test file of tests/integration in a Bun process of its own, several at the same time. A file of tests/loader
# runs in Node: it checks a fresh process that has loaded no addon, and bunfig.toml loads the dev addon first (ci/unit.sh).
#   native_tests.sh [files at once, default 4] [test files, default every file of tests/integration]
#
# Each test makes databases of its own, so the files do not meet. The output of a file is printed in one piece when the
# file ends. The exit code is 1 when a file failed or passed no test, or when there is no file.
set -uo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 2

# The call that xargs makes for one file: `native_tests.sh --file <file> <folder of the outputs>`.
if [ "${1:-}" = "--file" ]; then
  file="$2"
  output="$3/${file//\//__}" # the whole path: two folders can hold files of one name
  code=0
  case "$file" in
    tests/loader/*) node --test-reporter=spec "./$file" >"$output.log" 2>&1 || code=$? ;;
    *) bun test --timeout 120000 "./$file" >"$output.log" 2>&1 || code=$? ;;
  esac
  # Both end with 0 when a file holds no test. Bun writes ` 3 pass`, and Node `ℹ pass 3`. `node --test` would count an empty file
  # as one passed test, so Node runs the file itself.
  if [ "$code" -eq 0 ] && ! grep -qE '^( [1-9][0-9]* pass|ℹ pass [1-9][0-9]*)$' "$output.log"; then
    echo "the file passed no test" >>"$output.log"
    code=125
  fi
  [ "$code" -eq 0 ] || printf '%s\n' "$file" >"$output.red"
  printf '== %s: exit code %s\n%s\n' "$file" "$code" "$(cat "$output.log")"
  exit 0
fi

at_once="${1:-4}"
shopt -s nullglob
files=("${@:2}")
[ "${#files[@]}" -gt 0 ] || files=(tests/integration/*.test.ts)
[ "${#files[@]}" -gt 0 ] || { echo "no test file in tests/integration" >&2; exit 1; }
outputs="$(mktemp -d)"

printf '%s\n' "${files[@]}" | xargs -P "$at_once" -I '{}' ci/native_tests.sh --file '{}' "$outputs"

ended=("$outputs"/*.log)
red=("$outputs"/*.red)
echo "${#files[@]} native test files, ${#ended[@]} ran, ${#red[@]} red"
for file in "${red[@]+"${red[@]}"}"; do cat "$file"; done
[ "${#red[@]}" -eq 0 ] && [ "${#ended[@]}" -eq "${#files[@]}" ]
