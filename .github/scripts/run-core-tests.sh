#!/usr/bin/env bash
# Runs the program of build-core-tests.sh as cargo does: in the folder of the package.
#   run-core-tests.sh <archive .tar.zst> [arguments of the test program]
set -euo pipefail

[ "$#" -ge 1 ] || { echo "usage: run-core-tests.sh <archive .tar.zst> [arguments of the test program]" >&2; exit 2; }
archive="$1"
shift
folder="$(mktemp -d)"
zstd -q -d -c "$archive" | tar -C "$folder" -xf -
cd "$(dirname "${BASH_SOURCE[0]}")/../../core"
# A name filter with no test would pass: a module with a new name leaves its part empty.
skipped=0
for argument in "$@"; do
  if [ "$skipped" -eq 1 ]; then skipped=0; continue; fi
  case "$argument" in
    --skip | --test-threads) skipped=1 ;;
    -*) ;;
    *)
      tests="$("$folder/horsies-core-tests" --list "$argument" | grep -c ': test$' || true)"
      [ "$tests" -gt 0 ] || { echo "::error::no core test has '$argument' in its name" >&2; exit 1; }
      ;;
  esac
done
exec "$folder/horsies-core-tests" "$@"
