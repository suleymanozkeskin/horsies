#!/usr/bin/env bash
# Runs the tests of core/tests in one program: the scans of the source of the core, and the tests of its statement layer.
#
#   PERENNIAL_TEST_DATABASE_URL=postgresql://... scripts/core_integration_tests.sh [filter ...]
#
# After scripts/write_generated_files.sh in the same target folder it compiles nothing, because both take one build of the core.
# Needs: the Rust toolchain, and a PostgreSQL server where it may create databases.
# Exit status: the one of `cargo test`.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
. scripts/one_core_build.sh
cargo test "${CORE[@]}" --no-fail-fast --test core_integration -- "$@"
