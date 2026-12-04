#!/usr/bin/env bash
# Cut a release: tag origin/main as vYYYY.M.D.N (UTC date, N counts up from
# 1 each day), push the tag and publish a GitHub release, which runs the
# Release workflow. --dry-run only prints the next tag.
set -euo pipefail

dry_run=0
case "${1:-}" in
  "") ;;
  --dry-run) dry_run=1 ;;
  *) echo "usage: $0 [--dry-run]" >&2; exit 2 ;;
esac

git fetch --quiet --tags --force origin main
today=$(date -u +%Y.%-m.%-d)
n=0
for t in $(git tag --list "v$today.*"); do
  k=${t#"v$today."}
  if [[ $k =~ ^[0-9]+$ ]] && ((10#$k > n)); then n=$((10#$k)); fi
done
tag="v$today.$((n + 1))"

if ((dry_run)); then
  echo "$tag"
  exit 0
fi
git tag -s -a "$tag" -m "$tag" origin/main
git push origin "refs/tags/$tag"
gh release create "$tag" --verify-tag --generate-notes
