#!/usr/bin/env bash
# Works out the next version from the last one and the labels on the pull requests being released.
#
#   next-version.sh <last version> <labels, one per line or space separated>
#
# Prints two lines: "bump=<major|minor|patch|none>" and "version=<x.y.z>" (empty when bump is none).
# The biggest label wins: major over minor over patch. With no version label at all, the change is a patch.
# "skip-release" means no release, unless a version label is also there, which is refused as a contradiction.
set -euo pipefail

last="${1:?usage: next-version.sh <last version> <labels>}"
labels=" $(echo "${2:-}" | tr '\n,' '  ') "

if ! [[ "$last" =~ ^([0-9]+)\.([0-9]+)\.([0-9]+)$ ]]; then
  echo "error: \"$last\" is not a version like 1.2.3" >&2
  exit 2
fi
major="${BASH_REMATCH[1]}"; minor="${BASH_REMATCH[2]}"; patch="${BASH_REMATCH[3]}"

has() { [[ "$labels" == *" $1 "* ]]; }

bump=patch
has minor && bump=minor
has major && bump=major

if has skip-release; then
  if has major || has minor || has patch; then
    echo "error: \"skip-release\" is set together with a version label. Remove one of them." >&2
    exit 3
  fi
  echo "bump=none"
  echo "version="
  exit 0
fi

case "$bump" in
  major) major=$((major + 1)); minor=0; patch=0 ;;
  minor) minor=$((minor + 1)); patch=0 ;;
  patch) patch=$((patch + 1)) ;;
esac

echo "bump=$bump"
echo "version=$major.$minor.$patch"
