#!/usr/bin/env bash
# Runs the programs of build-core-tests.sh as cargo does: each one in the folder of its package, one after the other, with the
# same arguments. Fails when a name filter matches no test of any program (require-tests.sh). A red program does not stop the
# next one; the exit code is that of the last red one.
#   run-core-tests.sh <archive .tar.zst> [arguments of the test programs]
set -euo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/require-tests.sh"

[ "$#" -ge 1 ] || { echo "usage: run-core-tests.sh <archive .tar.zst> [arguments of the test programs]" >&2; exit 2; }
archive="$1"
shift
scripts="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repository="$(cd "$scripts/../.." && pwd)"
programs="$(python3 -I "$scripts/core_crates.py" programs)"
# The unpacked programs go at the end, also after a red test. So a program does not take the place of this shell (exec), and
# the shell hands a stop signal on to it: a cancelled job must not leave a program that holds its databases.
folder="$(mktemp -d)"
trap 'rm -r "$folder"' EXIT
zstd -q -d -c "$archive" | tar -C "$folder" -xf -

# The answers of all programs together, for require_tests.
core_tests() {
  local package _library crate_folder
  while IFS=$'\t' read -r package _library crate_folder; do
    (cd "$repository/$crate_folder" && "$folder/$package-tests" "$@") || return 1
  done <<<"$programs"
}

require_tests core_tests "$@"
result=0
program=""
stopped=0
trap 'stopped=1; [ -z "$program" ] || kill -TERM "$program" 2>/dev/null || true' TERM INT HUP
while IFS=$'\t' read -r package _library crate_folder; do
  [ "$stopped" -eq 0 ] || break
  cd "$repository/$crate_folder"
  "$folder/$package-tests" "$@" &
  program=$!
  status=0
  wait "$program" || status=$?
  # A signal ends the first `wait` before the program has ended.
  while kill -0 "$program" 2>/dev/null; do
    status=0
    wait "$program" || status=$?
  done
  program=""
  [ "$status" -eq 0 ] || result="$status"
done <<<"$programs"
# 143: ended by SIGTERM. A run that was stopped is not green, also when no program ran at that moment.
[ "$stopped" -eq 0 ] || [ "$result" -ne 0 ] || result=143
exit "$result"
