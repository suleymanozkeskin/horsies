#!/usr/bin/env bash
# Copies each image of .github/image-copies.json from its source to its copy, with every platform and the same digest.
#   copy-images.sh [list file]
#
# A copy that has the digest already is left as it is, so a later run pulls nothing from the source.
#
# Needs: skopeo with a login that may push to the registry of the copies, and jq.
# Exit status: nonzero if an image is not copied, or if a copy cannot be read without a login. The other images of the list
# are still copied.
set -euo pipefail

list="${1:-$(dirname "${BASH_SOURCE[0]}")/../image-copies.json}"

# digest_of [options of skopeo inspect] <image>: the digest of what the registry serves; fails when it serves nothing.
digest_of() { skopeo inspect --raw "$@" | sha256sum | sed 's/^\([0-9a-f]*\).*/sha256:\1/'; }

rows="$(jq -er '.images[] | [.source, .tag, .digest, .copy] | @tsv' "$list")"
red=0
while IFS=$'\t' read -r source tag digest copy; do
  if [ "$(digest_of "docker://$copy@$digest" 2>/dev/null)" = "$digest" ]; then
    echo "there    $copy:$tag@$digest"
  elif skopeo copy --all --preserve-digests "docker://$source@$digest" "docker://$copy:$tag" \
    && [ "$(digest_of "docker://$copy:$tag")" = "$digest" ]; then
    echo "copied   $copy:$tag@$digest"
  else
    echo "::error::$source:$tag@$digest is not copied to $copy"
    red=1
    continue
  fi
  # A new package is private, and the jobs that use the copies have no login.
  if [ "$(digest_of --no-creds "docker://$copy@$digest" 2>/dev/null)" != "$digest" ]; then
    echo "::error::$copy cannot be read without a login: set the package to public in its settings on GitHub"
    red=1
  fi
done <<<"$rows"
exit "$red"
