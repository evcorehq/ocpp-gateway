#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat >&2 <<'EOF'
usage: scripts/release.sh vX.Y.Z ["tag message"]

Runs release checks, creates a signed tag, pushes it, and publishes a GitHub
release with notes extracted from CHANGELOG.md.

Requirements:
- Clean git working tree
- On branch 'main' and up-to-date with origin/main
- A successful Full tests run for the files of that commit
- GPG configured for signed tags (git tag -s)
- GitHub CLI authenticated (gh auth login)
EOF
  exit 2
}

if [[ $# -lt 1 || $# -gt 2 ]]; then
  usage
fi

tag="$1"
tag_message="${2:-Release ${tag}}"

if [[ ! "${tag}" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "invalid tag '${tag}': expected vX.Y.Z" >&2
  exit 2
fi

# An untracked file counts too: make check would test it, but the tag would not
# have it.
changes="$(git status --porcelain --untracked-files=all)"
if [[ -n "${changes}" ]]; then
  echo "working tree is not clean; commit or stash changes first" >&2
  exit 1
fi

branch="$(git rev-parse --abbrev-ref HEAD)"
if [[ "${branch}" != "main" ]]; then
  echo "release must be run from branch 'main' (current: ${branch})" >&2
  exit 1
fi

git fetch origin --tags

if ! git show-ref --verify --quiet "refs/remotes/origin/main"; then
  echo "origin/main not found; is 'origin' configured?" >&2
  exit 1
fi

head_sha="$(git rev-parse HEAD)"
origin_main_sha="$(git rev-parse origin/main)"
if [[ "${head_sha}" != "${origin_main_sha}" ]]; then
  echo "main is not up-to-date with origin/main" >&2
  echo "HEAD:        ${head_sha}" >&2
  echo "origin/main: ${origin_main_sha}" >&2
  echo "push main before releasing" >&2
  exit 1
fi

if git show-ref --verify --quiet "refs/tags/${tag}"; then
  echo "tag '${tag}' already exists locally" >&2
  exit 1
fi

if git ls-remote --tags origin "${tag}" | grep -q "${tag}$"; then
  echo "tag '${tag}' already exists on origin" >&2
  exit 1
fi

if gh release view "${tag}" >/dev/null 2>&1; then
  echo "GitHub release '${tag}' already exists; refusing to overwrite" >&2
  exit 1
fi

# The repository name comes from the module path in go.mod, so the script is
# the same in every repository.
name="$(basename "$(go list -m)")"
tmp_notes="$(mktemp -t "${name}-release-notes.XXXXXX")"
trap 'rm -f "${tmp_notes}"' EXIT

if ! bash scripts/release-notes.sh "${tag}" >"${tmp_notes}"; then
  echo "CHANGELOG.md section for '${tag}' not found" >&2
  exit 1
fi

# The Full tests workflow runs the long suites: macOS, Windows, and the fuzz
# targets and benchmarks if there are any. It passed on the release branch, and
# the merge gave those files a new commit, so compare the files (the Git tree),
# not the commit.
if ! full_test_trees="$(gh api \
  "repos/{owner}/{repo}/actions/workflows/full-tests.yml/runs?status=success&per_page=100" \
  --jq '.workflow_runs[].head_commit.tree_id')"; then
  echo "cannot read the Full tests runs from GitHub" >&2
  exit 1
fi
if ! grep -qxF "$(git rev-parse 'HEAD^{tree}')" <<<"${full_test_trees}"; then
  echo "no successful Full tests run for the files of ${head_sha}" >&2
  echo "start one with: gh workflow run full-tests.yml --ref main" >&2
  echo "release when it passes" >&2
  exit 1
fi

echo "running quality gates (make check)..." >&2
make check

echo "creating signed tag '${tag}'..." >&2
git tag -s "${tag}" -m "${tag_message}"

echo "pushing tag '${tag}'..." >&2
if ! git push origin "refs/tags/${tag}"; then
  # Without the tag on origin nothing is released, so remove the local tag: it
  # would stop the next run. Ask the addresses that the push went to; they can
  # differ from the one that fetch uses. ls-remote compares the end of a name,
  # so look for the full name in its answer.
  push_urls="$(git remote get-url --push --all origin)"
  on_origin=no
  while IFS= read -r url; do
    # The push used this address as it is. ls-remote can read it as the name of
    # a remote, or rewrite it with an insteadOf rule, and ask another repository.
    if [[ "$(git ls-remote --get-url "${url}")" != "${url}" ]] ||
      ! refs="$(git ls-remote "${url}" "refs/tags/${tag}")"; then
      on_origin=unknown
    elif [[ "${refs}"$'\n' == *$'\t'"refs/tags/${tag}"$'\n'* ]]; then
      on_origin=yes
      break
    fi
  done <<<"${push_urls}"

  case "${on_origin}" in
    no)
      git tag -d "${tag}" >/dev/null
      echo "origin does not have the tag '${tag}'; removed the local tag" >&2
      echo "fix the push, then run this script again" >&2
      ;;
    yes)
      echo "the push failed, but origin has the tag '${tag}'; kept the local tag" >&2
      echo "check the Release workflow: the tag starts it" >&2
      ;;
    *)
      echo "cannot check whether origin has the tag '${tag}'" >&2
      echo "if it does not, run: git tag -d ${tag}" >&2
      ;;
  esac
  exit 1
fi

# The tag push starts the Release workflow, which also creates the release.
# Whichever runs first creates it; the other leaves it as it is.
if gh release view "${tag}" >/dev/null 2>&1; then
  echo "GitHub release '${tag}' was created by the Release workflow" >&2
else
  echo "publishing GitHub release '${tag}'..." >&2
  gh release create "${tag}" \
    --title "${tag}" \
    --notes-file "${tmp_notes}" \
    --verify-tag
fi

echo "done: released ${tag}" >&2

