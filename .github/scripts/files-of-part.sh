#!/usr/bin/env bash
# Prints the files of one part of a test suite, one per line.
#
# Usage: .github/scripts/files-of-part.sh <part> <parts> <git pathspec>...
#   <part>   the number of the part, from 1 to <parts>
#
# The list comes from the repository, sorted, and the parts take its files in turn. So each file is in exactly one part,
# and a new file is in a part by itself. A pathspec that names no file, or a part with none, is an error: a suite that
# runs nothing must not be green.
set -euo pipefail

part="$1"
parts="$2"
shift 2

if ! [[ "$part" =~ ^[0-9]+$ && "$parts" =~ ^[0-9]+$ ]] || (( part < 1 || part > parts )); then
  echo "error: part $part of $parts" >&2
  exit 2
fi

files="$(git ls-files -- "$@" | LC_ALL=C sort | awk -v part="$part" -v parts="$parts" '(NR - 1) % parts == part - 1')"
if [ -z "$files" ]; then
  echo "error: part $part of $parts has no file: $*" >&2
  exit 1
fi
printf '%s\n' "$files"
