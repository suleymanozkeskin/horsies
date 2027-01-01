#!/usr/bin/env bash
# Runs the tests of the codec and of the config of the core two times: as the product ships, and with the feature arbitrary_precision
# of serde_json. A crate of an app can turn that feature on for its whole build. serde_json then keeps the text of a number, and gives
# another answer for some of them, for example for `-0`.
#
#   scripts/codec_tests_in_both_forms.sh
#
# The job rust-arbitrary-precision of .github/workflows/tests-full.yml runs the second form with the same filters.
# Needs: the Rust toolchain, and the crates of Cargo.lock on this machine. It needs no server.
# Exit status: 0 when both forms are green, else the one of the last red form. A red form does not stop the other.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
status=0
tests_of_the_form() {
  .github/scripts/cargo-test.sh --offline -p perennial-core-model --lib "$@" -- core::codec core::config || status=$?
}
tests_of_the_form
tests_of_the_form --features arbitrary-precision
exit "$status"
