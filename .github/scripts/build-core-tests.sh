#!/usr/bin/env bash
# Compiles the programs of the unit tests of the core once, one for each crate of core/tests/fixtures/crates.toml, and packs
# them for the jobs that run them.
#   build-core-tests.sh <archive .tar.zst>
#
# The program of perennial-core is about 616 MB with line tables. A program reads files of the repository by the path of the
# checkout, which is the same on every runner. A job runs them with run-core-tests.sh.
set -euo pipefail

[ "$#" -eq 1 ] || { echo "usage: build-core-tests.sh <archive .tar.zst>" >&2; exit 2; }
archive="$1"
crates="$(dirname "${BASH_SOURCE[0]}")/core_crates.py"
arguments="$(python3 -I "$crates" tests)"
programs="$(python3 -I "$crates" programs)"
# The folder holds a copy of the programs; it goes also after a failure.
folder="$(mktemp -d)"
trap 'rm -r "$folder"' EXIT
messages="$folder/messages"

# The arguments hold no space, so the shell divides them at the right places.
# shellcheck disable=SC2086
cargo test $arguments --lib --no-run --message-format json-render-diagnostics >"$messages"

packed=()
while IFS=$'\t' read -r package library _folder; do
  program="$(jq -r --arg library "$library" 'select(.reason == "compiler-artifact" and .profile.test and .target.name == $library and .executable) | .executable' "$messages")"
  [ -x "$program" ] || { echo "cargo named no single test program of $package: '$program'" >&2; exit 1; }
  ln "$program" "$folder/$package-tests" 2>/dev/null || cp "$program" "$folder/$package-tests"
  packed+=("$package-tests")
  ls -l "$program"
done <<<"$programs"

mkdir -p "$(dirname "$archive")"
# A tar file keeps the permission to execute; the files of an artifact lose it.
tar -C "$folder" -cf - "${packed[@]}" | zstd -q -T0 -3 -o "$archive"
ls -l "$archive"
