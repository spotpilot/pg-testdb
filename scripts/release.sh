#!/usr/bin/env bash
# Bump the crate version, commit, tag and push. The tag push triggers
# .github/workflows/release.yml, which publishes to crates.io.
#
# Usage: scripts/release.sh patch|minor|major
set -euo pipefail

cd "$(dirname "$0")/.."

part=${1:-}
case "$part" in
  patch | micro | minor | major) ;;
  *)
    echo "usage: $0 patch|minor|major" >&2
    exit 1
    ;;
esac

if [ "$(git branch --show-current)" != main ]; then
  echo "error: not on main" >&2
  exit 1
fi
if [ -n "$(git status --porcelain)" ]; then
  echo "error: working tree is not clean" >&2
  exit 1
fi
git fetch --quiet origin main
if [ "$(git rev-parse HEAD)" != "$(git rev-parse origin/main)" ]; then
  echo "error: main is not in sync with origin/main" >&2
  exit 1
fi

current=$(cargo metadata --no-deps --format-version 1 | jq -r '.packages[0].version')
IFS=. read -r major minor patch <<<"${current%%[-+]*}"
case "$part" in
  major) new="$((major + 1)).0.0" ;;
  minor) new="$major.$((minor + 1)).0" ;;
  *) new="$major.$minor.$((patch + 1))" ;;
esac
tag="v$new"

if git rev-parse --quiet --verify "refs/tags/$tag" >/dev/null; then
  echo "error: tag $tag already exists" >&2
  exit 1
fi

read -r -p "Release $current -> $new and push $tag? [y/N] " answer
[ "$answer" = y ] || [ "$answer" = Y ] || exit 1

# Replace only the first `version = ...` line, which is the [package] one.
awk -v new="$new" '
  !done && /^version = "/ { print "version = \"" new "\""; done = 1; next }
  { print }
' Cargo.toml >Cargo.toml.tmp
mv Cargo.toml.tmp Cargo.toml
cargo update --quiet --workspace # sync Cargo.lock

git commit --quiet -m "chore: Release $tag" Cargo.toml Cargo.lock
git tag -a "$tag" -m "$tag"
git push --atomic origin main "$tag"

echo "Pushed $tag; follow the release at https://github.com/spotpilot/pg-testdb/actions"
