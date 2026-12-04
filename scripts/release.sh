#!/usr/bin/env bash
# Cut a release: tag origin/main as vYYYY.M.D (UTC date) for the day's first
# release and vYYYY.M.D.1, .2, ... after it, as tc-os does. Push the tag and
# publish a GitHub release, which runs the Release workflow. --dry-run only
# prints the next tag.
set -euo pipefail

dry_run=0
case "${1:-}" in
  "") ;;
  --dry-run) dry_run=1 ;;
  *) echo "usage: $0 [--dry-run]" >&2; exit 2 ;;
esac

git fetch --quiet --tags --force origin main
today=$(date -u +%Y.%-m.%-d)
tag="v$today"
n=-1
for t in $(git tag --list "v$today" "v$today.*"); do
  k=${t#"v$today"}
  k=${k#.}
  k=${k:-0}
  if [[ $k =~ ^[0-9]+$ ]] && ((10#$k > n)); then n=$((10#$k)); fi
done
if ((n >= 0)); then tag="v$today.$((n + 1))"; fi

if ((dry_run)); then
  echo "$tag"
  exit 0
fi
git tag -s -a "$tag" -m "$tag" origin/main
git push origin "refs/tags/$tag"
gh release create "$tag" --verify-tag --generate-notes
