#!/usr/bin/env bash
# scripts/release-notes.sh: print the CHANGELOG.md section of one release,
# for the GitHub release notes.
#
#   scripts/release-notes.sh v0.2.0 > notes.md
#
# The tag's "## [0.2.0]" section must exist: the release workflow fails
# rather than publish a release whose notes leave out its upgrade notes.
# Before tagging, rename "## Unreleased" to "## [0.2.0] - YYYY-MM-DD" and
# start a new empty "## Unreleased" above it (see CONTRIBUTING.md).
set -euo pipefail

tag=${1:?usage: release-notes.sh <tag>}
version=${tag#v}
changelog=${2:-"$(dirname "$0")/../CHANGELOG.md"}

notes=$(awk -v v="$version" '
  index($0, "## [" v "]") == 1 { found = 1; next }
  found && /^## / { exit }
  found { print }
' "$changelog")

# Drop leading and trailing blank lines.
notes=$(printf '%s\n' "$notes" | sed -e '/./,$!d' | sed -e ':a' -e '/^\n*$/{$d;N;ba' -e '}')

if [ -z "$notes" ]; then
  echo "release-notes.sh: CHANGELOG.md has no \"## [$version]\" section with content" >&2
  exit 1
fi
printf '%s\n' "$notes"
