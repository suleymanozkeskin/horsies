#!/usr/bin/env bash
# Checks the format of each Rust crate that is a workspace of its own, and runs `cargo clippy` on it. With no `-D warnings`:
# a warning stays a warning, and a lint that the manifest of a crate denies (`undocumented_unsafe_blocks`) fails the check.
#
# The commands on the root workspace do not reach these crates: the examples, the test crates of the Rust client, the
# worker of the fault suite. The list comes from the repository, so a new crate is checked from its first commit.
#
# Usage: .github/scripts/check-outside-crates.sh [--list | --format | --compile <folder>...]
#   --list     print the folders that a run compiles, and check nothing
#   --format   check the format alone: no compile
#   --compile  compile the crates of these folders alone, and check no format. Each folder must be one that --list prints.
#              A caller can so compile several groups of the crates at the same time, each with its own CARGO_TARGET_DIR.
#
# Exit status: nonzero if a crate is not formatted, if it does not compile, if its Cargo.lock is not complete, if git lists
# no such crate, or if --compile gets no folder or one that --list does not print.
# Every crate is checked, also after a failure.
set -euo pipefail

# Prints why a crate is not compiled here, or nothing. Its format is checked all the same.
exception_of() {
  case "$1" in
    core/fuzz) echo "has no Cargo.lock and needs a nightly compiler" ;;
  esac
}

folders=()
every_folder=()
while IFS= read -r manifest; do
  folder="$(dirname "$manifest")"
  every_folder+=("$folder")
  reason="$(exception_of "$folder")"
  if [ -n "$reason" ]; then
    echo "not compiled: $folder, $reason" >&2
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

# Compiles the crate of each folder that is given, and ends with 1 when one of them does not compile.
compile() {
  local folder failed=()
  for folder in "$@"; do
    echo "::group::cargo clippy $folder"
    # --workspace: the workspaces of the programs have more than one member.
    if ! cargo clippy --locked --workspace --all-targets --manifest-path "$folder/Cargo.toml"; then
      failed+=("$folder")
    fi
    echo "::endgroup::"
  done
  if [ "${#failed[@]}" -gt 0 ]; then
    echo "::error::these crates do not compile, break a lint that their manifest denies, or their Cargo.lock is not complete: ${failed[*]}"
    return 1
  fi
  echo "$# crates outside the root workspace compile"
}

if [ "${1:-}" = "--compile" ]; then
  shift
  if [ "$#" -eq 0 ]; then
    echo "::error::--compile needs the folder of at least one crate" >&2
    exit 1
  fi
  # A here-string and no pipe: with pipefail, a `grep -q` that ends at the first match makes a pipe fail while printf still writes.
  listed="$(printf '%s\n' "${folders[@]}")"
  for folder in "$@"; do
    if ! grep -Fxq -- "$folder" <<< "$listed"; then
      echo "::error::$folder is no folder that --list prints" >&2
      exit 1
    fi
  done
  compile "$@"
  exit
fi

# Checks the format of each member of the workspace in the folder $1. The members are named: `cargo fmt` alone takes the root
# package only, and `--all` takes also each crate that a member uses.
format_is_right() {
  local members arguments=()
  members="$(cargo metadata --no-deps --format-version 1 --manifest-path "$1/Cargo.toml" |
    python3 -I -c 'import json, sys; print(*(package["name"] for package in json.load(sys.stdin)["packages"]), sep="\n")')" || return 1
  while IFS= read -r member; do arguments+=(--package "$member"); done <<<"$members"
  cargo fmt --check --manifest-path "$1/Cargo.toml" "${arguments[@]}"
}

unformatted=()
for folder in "${every_folder[@]}"; do
  if ! format_is_right "$folder"; then
    unformatted+=("$folder")
  fi
done
if [ "${#unformatted[@]}" -gt 0 ]; then
  echo "::error::these crates are not formatted, run cargo fmt in the folder of each file above: ${unformatted[*]}"
else
  echo "${#every_folder[@]} crates outside the root workspace are formatted"
fi
if [ "${1:-}" = "--format" ]; then
  [ "${#unformatted[@]}" -eq 0 ]
  exit
fi

compile "${folders[@]}"
[ "${#unformatted[@]}" -eq 0 ]
