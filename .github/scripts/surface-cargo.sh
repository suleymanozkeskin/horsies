#!/usr/bin/env bash
# The cargo wrapper of the negative compile cases of the Rust client
# (clients/rust/tests/surface/tests/negative_cases.rs): the test runs `$P2_CARGO <subcommand> <arguments>` with
# P2_TARGET_DIR set. A runner has no build lock, so the wrapper runs cargo with that target folder.
set -euo pipefail

: "${P2_TARGET_DIR:?P2_TARGET_DIR must name the target folder of the cases}"

[ "$#" -ge 1 ] || { echo "usage: surface-cargo.sh <cargo subcommand> [arguments]" >&2; exit 2; }

subcommand="$1"
shift
exec cargo "$subcommand" "$@" --target-dir "$P2_TARGET_DIR"
