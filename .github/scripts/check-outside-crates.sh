#!/usr/bin/env bash
# Runs `cargo check` on each Rust crate that is a workspace of its own.
#
# The commands on the root workspace do not reach these crates: the examples, the test crates of the Rust client, the
# worker of the fault suite. The list comes from the repository, so a new crate is checked from its first commit.
#
# Usage: .github/scripts/check-outside-crates.sh [--list]
#   --list   print the folders that a run checks, and check nothing
#
# Exit status: nonzero if a crate does not compile, if its Cargo.lock is not complete, or if git lists no such crate.
# Every crate is checked, also after a failure.
set -euo pipefail

# Prints why a crate is not checked here, or nothing.
exception_of() {
  case "$1" in
    core/fuzz) echo "has no Cargo.lock and needs a nightly compiler" ;;
  esac
}

folders=()
while IFS= read -r manifest; do
  folder="$(dirname "$manifest")"
  reason="$(exception_of "$folder")"
  if [ -n "$reason" ]; then
    echo "not checked: $folder, $reason" >&2
  else
    folders+=("$folder")
  fi
done < <(git ls-files '*/Cargo.toml' | xargs grep -lE '^\[workspace\]')
if [ "${#folders[@]}" -eq 0 ]; then
  echo "::error::git lists no crate that is a workspace of its own, so nothing would be checked" >&2
  exit 1
fi

if [ "${1:-}" = "--list" ]; then
  printf '%s\n' "${folders[@]}"
  exit 0
fi

failed=()
for folder in "${folders[@]}"; do
  echo "::group::cargo check $folder"
  # --workspace: the workspaces of the programs have more than one member.
  if ! cargo check --locked --workspace --all-targets --manifest-path "$folder/Cargo.toml"; then
    failed+=("$folder")
  fi
  echo "::endgroup::"
done

if [ "${#failed[@]}" -gt 0 ]; then
  echo "::error::these crates do not compile, or their Cargo.lock is not complete: ${failed[*]}"
  exit 1
fi
echo "${#folders[@]} crates outside the root workspace compile"
