#!/usr/bin/env bash
# The contract check (tools/contract-check) for one commit.
#
#   contract-check.sh [<release-version> <release-ref>]
#
# With no argument: the committed snapshot must be the snapshot of this build.
# With <release-version> and <release-ref>, the ref of the release itself, a
# patch release must also keep the contract of the previous release. That is the
# newest v* tag that is an ancestor of the ref, other than the tag of the release.
# A minor release (X.Y.0) may change the contract, so nothing of an earlier release
# is read for it: that release can hold no snapshot.
#
# Environment: PERENNIAL_CONTRACT_DATABASE_URL, the URL of an empty database.
#
# Every failure of this script fails the job: no step is skipped, and a tag or a
# file that cannot be read is an error.
set -euo pipefail

SNAPSHOT_PATH="core/contract/contract.snapshot"

fail() {
  echo "::error::contract check: $*" >&2
  exit 1
}

[ "$#" -eq 0 ] || [ "$#" -eq 2 ] || fail "usage: contract-check.sh [<release-version> <release-ref>]"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

arguments=(check --snapshot "$SNAPSHOT_PATH")

if [ "$#" -eq 2 ]; then
  version="$1"
  release_ref="$2"
  arguments+=(--release-version "$version")
  case "$version" in
    *.*.0) echo "release ${version} is a minor release: no comparison with an earlier contract" ;;
    *)
      # Release tags only (vX.Y.Z): a pre-release tag sorts above its release.
      release_tags="$(git tag --merged "$release_ref" --list 'v[0-9]*' --sort=-v:refname)"
      previous_tag="$(printf '%s\n' "$release_tags" | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | grep -vx "v${version}" | head -n 1 || true)"
      [ -n "$previous_tag" ] || fail "no release tag before ${version} is an ancestor of ${release_ref}"
      git show "${previous_tag}:${SNAPSHOT_PATH}" > "$work/previous.snapshot" || fail "the tag ${previous_tag} holds no ${SNAPSHOT_PATH}"
      arguments+=(--previous-snapshot "$work/previous.snapshot")
      ;;
  esac
fi

cargo run --quiet --locked -p perennial-contract-check --bin perennial-contract-snapshot -- "${arguments[@]}"
echo "contract check passed"
