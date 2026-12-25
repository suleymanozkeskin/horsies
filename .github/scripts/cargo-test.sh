#!/usr/bin/env bash
# `cargo test` that fails when a name filter matches no test, or when no test is left to run (require-tests.sh).
#   cargo-test.sh [arguments of cargo test] [-- arguments of the test program]
# Name filters stand behind `--`.
set -euo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/require-tests.sh"

cargo_arguments=()
while [ "$#" -gt 0 ] && [ "$1" != "--" ]; do
  cargo_arguments+=("$1")
  shift
done
[ "$#" -eq 0 ] || shift

list_tests() { cargo test ${cargo_arguments[@]+"${cargo_arguments[@]}"} -- "$@"; }

require_tests list_tests "$@"
exec cargo test ${cargo_arguments[@]+"${cargo_arguments[@]}"} -- "$@"
