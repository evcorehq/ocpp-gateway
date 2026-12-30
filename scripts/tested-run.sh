#!/usr/bin/env bash
# Prints the id of a CI run of a pull request that passed with the files of
# HEAD. Prints nothing when there is none. A merge gives the files a new commit,
# so this compares the files (the Git tree), not the commit.
set -euo pipefail

tree="$(git rev-parse 'HEAD^{tree}')"
runs="$(gh api \
  "repos/{owner}/{repo}/actions/workflows/ci.yml/runs?event=pull_request&status=success&per_page=100" \
  --jq '.workflow_runs[] | "\(.head_commit.tree_id) \(.id)"')"
awk -v tree="${tree}" '$1 == tree && !found { print $2; found = 1 }' <<<"${runs}"
