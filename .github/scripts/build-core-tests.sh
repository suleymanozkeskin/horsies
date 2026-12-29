#!/usr/bin/env bash
# Compiles the program of the unit tests of the core once, and packs it for the jobs that run it.
#   build-core-tests.sh <archive .tar.zst>
#
# The program is about 616 MB with line tables. It reads files of the repository by the path of the checkout, which is the
# same on every runner. A job runs it with run-core-tests.sh.
set -euo pipefail

[ "$#" -eq 1 ] || { echo "usage: build-core-tests.sh <archive .tar.zst>" >&2; exit 2; }
archive="$1"
# The folder holds a copy of the program; it goes also after a failure.
folder="$(mktemp -d)"
trap 'rm -r "$folder"' EXIT
messages="$folder/messages"

cargo test -p perennial-core --features web,metrics-endpoint --lib --no-run --message-format json-render-diagnostics >"$messages"
program="$(jq -r 'select(.reason == "compiler-artifact" and .profile.test and .target.name == "perennial_core" and .executable) | .executable' "$messages")"
[ -x "$program" ] || { echo "cargo named no single test program of the core: '$program'" >&2; exit 1; }

ln "$program" "$folder/perennial-core-tests" 2>/dev/null || cp "$program" "$folder/perennial-core-tests"
mkdir -p "$(dirname "$archive")"
# A tar file keeps the permission to execute; the files of an artifact lose it.
tar -C "$folder" -cf - perennial-core-tests | zstd -q -T0 -3 -o "$archive"
ls -l "$program" "$archive"
