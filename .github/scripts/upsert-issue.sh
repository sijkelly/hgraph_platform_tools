#!/usr/bin/env bash
# Open an issue, or update the open one carrying the same label.
#
# Usage: upsert-issue.sh <label> <title> <body-file>
#
# The checks run daily, so an unchanged problem must stay quiet: while the title
# stays the same only the issue's description is refreshed, which notifies nobody.
# A new issue is assigned to the repository's owner and a new title adds a
# comment, so both notify. Keep run-specific detail out of the title.
#
# Writes news=true or news=false to GITHUB_OUTPUT.
# Requires GH_TOKEN with issues: write, and GH_REPO (or run inside a checkout).
set -euo pipefail

label="$1"
title="$2"
body_file="$3"

gh label create "$label" --color B60205 --description "Raised by scheduled upstream checks" --force >/dev/null

news=true
existing="$(gh issue list --state open --label "$label" --limit 1 --json number --jq '.[0].number // empty')"
if [[ -z "$existing" ]]; then
  gh issue create --title "$title" --label "$label" --assignee "${GITHUB_REPOSITORY_OWNER:-@me}" --body-file "$body_file"
else
  old_title="$(gh issue view "$existing" --json title --jq .title)"
  gh issue edit "$existing" --title "$title" --body-file "$body_file" >/dev/null
  if [[ "$old_title" == "$title" ]]; then
    news=false
  else
    gh issue comment "$existing" --body "Now: $title. The description above has the details."
  fi
  echo "Updated issue #$existing"
fi
echo "news=$news" >> "${GITHUB_OUTPUT:-/dev/null}"
