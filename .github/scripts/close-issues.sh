#!/usr/bin/env bash
# Close every open issue carrying a label.
#
# Usage: close-issues.sh <label> <comment>
#
# Requires GH_TOKEN with issues: write, and GH_REPO (or run inside a checkout).
set -euo pipefail

for number in $(gh issue list --state open --label "$1" --json number --jq '.[].number'); do
  gh issue close "$number" --comment "$2"
done
