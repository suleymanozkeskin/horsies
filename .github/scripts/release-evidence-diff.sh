#!/usr/bin/env bash
# Is the code of a release tag the code that its evidence tested? Run it before the tag, in a clone with both commits.
#
#   .github/scripts/release-evidence-diff.sh <release commit> <commit to tag>
#
# The guarantees page and its results are committed after the test run, so the tag comes after the release commit. Between
# the two, only the files of release-evidence-files.txt may differ, in the whole tree. The list is the one of the release
# commit. The CI workflow may only gain lines. In CHANGELOG.md and its page, only the date of the newest release may change:
# it is set at the publish. The commit that results.json names must lie between the two.
#
# Reads git only. Exit 0: yes. 1: no, with each cause. 2: a wrong call.
set -uo pipefail
list=.github/scripts/release-evidence-files.txt
workflow=.github/workflows/tests.yml
results=faults/evidence/results.json
changelogs=(CHANGELOG.md website/src/content/docs/changelog.md)

[ $# -eq 2 ] || { echo "usage: $0 <release commit> <commit to tag>" >&2; exit 2; }
root=$(git rev-parse --show-toplevel) || { echo "not inside a git repository" >&2; exit 2; }
cd "$root" || exit 2
release=$(git rev-parse --verify --quiet "$1^{commit}") || { echo "not a commit: $1" >&2; exit 2; }
tagged=$(git rev-parse --verify --quiet "$2^{commit}") || { echo "not a commit: $2" >&2; exit 2; }
allowed=$(git show "$release:$list") || { echo "the release commit has no $list" >&2; exit 2; }
changed=$(git diff --no-renames --name-only "$release" "$tagged") || exit 2

bad=0
fail() { echo "NO: $*"; bad=1; }
git merge-base --is-ancestor "$release" "$tagged" || fail "the release commit is not in the history of the commit to tag"
others=$(grep -vxF -f <(printf '%s\n' "$allowed") <<<"$changed")
if [ -n "$others" ]; then
  fail "these files differ from the release commit and are not in $list:"
  while IFS= read -r file; do echo "    $file"; done <<<"$others"
fi
removed=$(git diff --numstat "$release" "$tagged" -- "$workflow" | cut -f2)
[ "${removed:-0}" = 0 ] || fail "$workflow lost or changed $removed line(s); it may only gain lines"
newest=$(git show "$release:CHANGELOG.md" 2>/dev/null | grep -m1 '^## \[[0-9]')
for file in "${changelogs[@]}"; do
  lines=$(git diff --no-ext-diff --no-color -U0 "$release" "$tagged" -- "$file" | sed -n '/^@@/,$p')
  [ -n "$lines" ] || continue
  # One hunk of two lines: the heading of the newest release, and the same heading with another date.
  { read -r hunk; IFS= read -r before; IFS= read -r after; IFS= read -r more; } <<<"$lines"
  date=${after#"+${newest%% - *} - "}
  [[ $hunk == @@* && $before == "-$newest" && -z ${more:-} && $date =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] ||
    fail "$file differs in more than the date of '$newest'"
done
tested=$(git show "$tagged:$results" 2>/dev/null | python3 -I -c 'import json, sys; print(json.load(sys.stdin)["commit"])' 2>/dev/null)
if [ -z "$tested" ]; then
  fail "the commit to tag has no readable $results"
elif ! git merge-base --is-ancestor "$release" "$tested" 2>/dev/null || ! git merge-base --is-ancestor "$tested" "$tagged" 2>/dev/null; then
  fail "the evidence is of $tested, which does not lie between the release commit and the commit to tag"
fi
[ "$bad" = 0 ] || exit 1
echo "YES: the evidence is of $tested, and only these files differ from the release commit $release:"
while IFS= read -r file; do echo "    $file"; done <<<"$changed"
