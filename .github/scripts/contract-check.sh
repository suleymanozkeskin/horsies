#!/usr/bin/env bash
# The contract check (tools/contract-check) for one commit.
#
#   contract-check.sh <base-commit> [<release-version> <release-ref>]
#
# <base-commit> is the merge base on main: the first parent of a pull request
# merge commit, the previous tip of main for a push, the merge base with
# origin/main otherwise. With <release-version> and <release-ref>, rule 4 runs
# too: <release-ref> is the ref of the release itself, and the previous release
# tag is the newest v* tag that is an ancestor of it, other than the tag of
# the release.
#
# Environment: HORSIES_CONTRACT_DATABASE_URL, the URL of an empty database.
#
# Every failure of this script fails the job: no step is skipped, and a base,
# a tag or a file that cannot be read is an error. A file that is absent at a
# commit is a state of its own only when both contract files are absent
# together.
set -euo pipefail

SNAPSHOT_PATH="core/contract/contract.snapshot"
LINE_PATH="core/contract/release_line"

fail() {
  echo "::error::contract check: $*" >&2
  exit 1
}

[ "$#" -eq 1 ] || [ "$#" -eq 3 ] || fail "usage: contract-check.sh <base-commit> [<release-version> <release-ref>]"
base_commit="$1"
git cat-file -e "${base_commit}^{commit}" || fail "the base commit ${base_commit} is not in the clone"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# Prints how many of the two contract files the commit holds.
contract_files_at() {
  git ls-tree --name-only "$1" -- "$SNAPSHOT_PATH" "$LINE_PATH" | wc -l | tr -d ' '
}

arguments=(check --snapshot "$SNAPSHOT_PATH" --release-line "$LINE_PATH")

# Assigned first: set -e does not fire for a failing command inside a case word.
base_files="$(contract_files_at "$base_commit")"
case "$base_files" in
  2)
    git show "${base_commit}:${SNAPSHOT_PATH}" > "$work/base.snapshot"
    git show "${base_commit}:${LINE_PATH}" > "$work/base.release_line"
    arguments+=(--base-snapshot "$work/base.snapshot" --base-release-line "$work/base.release_line")
    ;;
  0)
    arguments+=(--base-not-committed)
    ;;
  *)
    fail "the base commit ${base_commit} holds one of the two contract files, not both"
    ;;
esac

if [ "$#" -eq 3 ]; then
  version="$2"
  release_ref="$3"
  # Release tags only (vX.Y.Z): a pre-release tag sorts above its release.
  release_tags="$(git tag --merged "$release_ref" --list 'v[0-9]*' --sort=-v:refname)"
  previous_tag="$(printf '%s\n' "$release_tags" | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | grep -vx "v${version}" | head -n 1 || true)"
  [ -n "$previous_tag" ] || fail "no release tag before ${version} is an ancestor of ${release_ref}"
  arguments+=(--release-version "$version")
  tag_files="$(contract_files_at "$previous_tag")"
  case "$tag_files" in
    2)
      git show "${previous_tag}:${LINE_PATH}" > "$work/previous.release_line"
      arguments+=(--previous-release-line "$work/previous.release_line")
      ;;
    0)
      arguments+=(--previous-release-before-check)
      ;;
    *)
      fail "the tag ${previous_tag} holds one of the two contract files, not both"
      ;;
  esac
fi

cargo run --quiet --locked -p horsies-contract-check --bin horsies-contract-snapshot -- "${arguments[@]}"
echo "contract check passed"
