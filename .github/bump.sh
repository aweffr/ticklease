#!/usr/bin/env bash
# Prepare the same release tree in every matrix job and in the publisher.
set -euo pipefail
latest=$(git tag --merged HEAD --sort=-v:refname | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | sed -n '1p')
IFS=. read -r major minor patch <<<"${latest#v}"
case "$1" in
  minor) minor=$((minor + 1)); patch=0 ;;
  patch) patch=$((patch + 1)) ;;
  # A new major requires updating Go module/import paths first.
  major) major=$((major + 1)); minor=0; patch=0 ;;
  *) exit 2 ;;
esac
tag="v$major.$minor.$patch"
test -s "releases/$tag.md" || { echo "Missing releases/$tag.md" >&2; exit 1; }
module=$(awk '/^module / {print $2}' go.mod)
if (( major >= 2 )) && [[ $module != */v$major ]]; then
  echo "Update Go major import paths before releasing $tag" >&2
  exit 1
fi
sed -Ei "s|($module(/drivers/postgres)?@)v[0-9]+\.[0-9]+\.[0-9]+|\\1$tag|g" README.md
sed -Ei "s|($module(/drivers/postgres)? )v[0-9]+\.[0-9]+\.[0-9]+|\\1$tag|g" drivers/postgres/go.mod examples/web/go.mod integration/go.mod
echo "$tag"
