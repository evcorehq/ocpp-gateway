#!/usr/bin/env bats
#
# Tests of release.sh. Each test runs the script in a temporary clone with
# a local bare repository as origin. gh, go, make and gpg are fakes on
# PATH, so no test reaches GitHub, runs the real quality gates or needs a
# signing key. The fakes write what they were asked to do to ${LOG}.

setup() {
  export LOG="${BATS_TEST_TMPDIR}/log"
  export STATE="${BATS_TEST_TMPDIR}/state"
  FAKEBIN="${BATS_TEST_TMPDIR}/fakebin"
  ORIGIN="${BATS_TEST_TMPDIR}/origin.git"
  REPO="${BATS_TEST_TMPDIR}/repo"
  mkdir -p "${FAKEBIN}" "${STATE}"
  : > "${LOG}"

  # gh: "release view" succeeds when ${STATE}/release exists, or from the
  # call number in ${STATE}/view-ok-from on. "release create" is logged
  # with the notes it was given. "api" prints the trees that Full tests
  # passed for: those in ${STATE}/full-test-trees, or the tree of HEAD without
  # that file. It fails when ${STATE}/api-fails exists.
  cat > "${FAKEBIN}/gh" <<'EOF'
#!/usr/bin/env bash
echo "gh $*" >> "${LOG}"
if [[ "$1 $2" == "release view" ]]; then
  calls="$(cat "${STATE}/view-calls" 2>/dev/null || echo 0)"
  calls=$((calls + 1))
  echo "${calls}" > "${STATE}/view-calls"
  if [[ -e "${STATE}/release" ]]; then
    exit 0
  fi
  if [[ -e "${STATE}/view-ok-from" ]] && ((calls >= $(cat "${STATE}/view-ok-from"))); then
    exit 0
  fi
  exit 1
fi
if [[ "$1" == "api" ]]; then
  if [[ -e "${STATE}/api-fails" ]]; then
    exit 1
  fi
  if [[ -e "${STATE}/full-test-trees" ]]; then
    cat "${STATE}/full-test-trees"
  else
    git rev-parse 'HEAD^{tree}'
  fi
  exit 0
fi
if [[ "$1 $2" == "release create" ]]; then
  while [[ $# -gt 0 ]]; do
    if [[ "$1" == "--notes-file" ]]; then
      cp "$2" "${STATE}/notes"
    fi
    shift
  done
fi
exit 0
EOF

  # go: only "go list -m" is used, for the repository name.
  cat > "${FAKEBIN}/go" <<'EOF'
#!/usr/bin/env bash
echo "go $*" >> "${LOG}"
echo "github.com/evcorehq/demo"
EOF

  # make: logs its targets and fails when ${STATE}/make-fails exists.
  cat > "${FAKEBIN}/make" <<'EOF'
#!/usr/bin/env bash
echo "make $*" >> "${LOG}"
if [[ -e "${STATE}/make-fails" ]]; then
  exit 2
fi
exit 0
EOF

  # gpg: answers git tag -s with a made-up signature.
  cat > "${FAKEBIN}/gpg" <<'EOF'
#!/usr/bin/env bash
echo "gpg sign" >> "${LOG}"
cat > /dev/null
echo "[GNUPG:] SIG_CREATED D 1 8 00 0 0000000000000000000000000000000000000000" >&2
printf -- '-----BEGIN PGP SIGNATURE-----\n\nfake\n-----END PGP SIGNATURE-----\n'
EOF
  chmod +x "${FAKEBIN}"/*
  export PATH="${FAKEBIN}:${PATH}"

  # Keep the user's and the system's Git settings out of the tests.
  export GIT_CONFIG_GLOBAL="${BATS_TEST_TMPDIR}/gitconfig"
  export GIT_CONFIG_NOSYSTEM=1
  git config --global user.name "Test"
  git config --global user.email "test@example.com"
  git config --global user.signingkey "test@example.com"
  git config --global gpg.program "${FAKEBIN}/gpg"
  git config --global init.defaultBranch main
  git config --global commit.gpgsign false

  git init --quiet --bare "${ORIGIN}"
  git init --quiet "${REPO}"
  cd "${REPO}"
  mkdir scripts
  cp "${BATS_TEST_DIRNAME}/release.sh" "${BATS_TEST_DIRNAME}/release-notes.sh" scripts/
  cat > CHANGELOG.md <<'EOF'
# Changelog

## [Unreleased]

## [1.2.0] - 2026-02-01

- Add B. ([#7])

[#7]: https://example.com/pull/7
EOF
  git add .
  git commit --quiet -m "chore: first commit"
  git remote add origin "${ORIGIN}"
  git push --quiet origin main
}

# release runs the script the way a person does, from the repository root.
release() {
  run bash scripts/release.sh "$@"
}

@test "no argument prints the usage and exits 2" {
  release
  [ "${status}" -eq 2 ]
  [[ "${output}" == *"usage: scripts/release.sh vX.Y.Z"* ]]
}

@test "three arguments exit 2" {
  release v1.2.0 message extra
  [ "${status}" -eq 2 ]
}

@test "a tag that is not vX.Y.Z exits 2" {
  for tag in 1.2.0 v1.2 v1.2.0-rc1 vX.Y.Z; do
    release "${tag}"
    [ "${status}" -eq 2 ]
    [[ "${output}" == *"invalid tag '${tag}'"* ]]
  done
}

@test "an unstaged change stops the release" {
  echo change >> CHANGELOG.md
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"working tree is not clean"* ]]
}

@test "a staged change stops the release" {
  echo change >> CHANGELOG.md
  git add CHANGELOG.md
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"working tree is not clean"* ]]
}

@test "an untracked file stops the release" {
  # make check would test the file, but the tag does not have it.
  echo 'package demo' > untracked.go
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"working tree is not clean"* ]]
  [ -z "$(git tag --list)" ]
}

@test "an ignored file does not stop the release" {
  echo reports > .gitignore
  git add .gitignore
  git commit --quiet -m "chore: ignore the reports"
  git push --quiet origin main
  echo result > reports
  release v1.2.0
  [ "${status}" -eq 0 ]
}

@test "a branch other than main stops the release" {
  git checkout --quiet -b feature/x
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"must be run from branch 'main' (current: feature/x)"* ]]
}

@test "a missing origin/main stops the release" {
  git remote remove origin
  git init --quiet --bare "${BATS_TEST_TMPDIR}/empty.git"
  git remote add origin "${BATS_TEST_TMPDIR}/empty.git"
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"origin/main not found"* ]]
}

@test "a commit that is not on origin/main stops the release" {
  git commit --quiet --allow-empty -m "chore: not pushed"
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"main is not up-to-date with origin/main"* ]]
}

@test "a tag that exists locally stops the release" {
  git tag v1.2.0
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"already exists locally"* ]]
}

@test "a tag that exists on origin stops the release" {
  # The script fetches the tags first, so the tag is then local too.
  git -C "${ORIGIN}" tag v1.2.0 main
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"already exists"* ]]
}

@test "an existing GitHub release stops the release" {
  : > "${STATE}/release"
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"GitHub release 'v1.2.0' already exists"* ]]
  [ -z "$(git tag --list)" ]
}

@test "a version with no CHANGELOG.md section stops the release" {
  release v3.0.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"CHANGELOG.md section for 'v3.0.0' not found"* ]]
  run grep -q '^make' "${LOG}"
  [ "${status}" -ne 0 ]
}

@test "a commit that Full tests did not pass for stops the release" {
  # Full tests passed for the first commit. Another change went into main.
  git rev-parse 'HEAD^{tree}' > "${STATE}/full-test-trees"
  echo change > file
  git add file
  git commit --quiet -m "fix: a later change"
  git push --quiet origin main
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"no successful Full tests run"* ]]
  [[ "${output}" == *"gh workflow run full-tests.yml --ref main"* ]]
  [ -z "$(git tag --list)" ]
  run grep -q '^make' "${LOG}"
  [ "${status}" -ne 0 ]
}

@test "no successful Full tests run at all stops the release" {
  : > "${STATE}/full-test-trees"
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"no successful Full tests run"* ]]
}

@test "a Full tests run of another commit with the same files is enough" {
  # A merge gives the release branch a new commit on main with the same tree.
  git rev-parse 'HEAD^{tree}' > "${STATE}/full-test-trees"
  git commit --quiet --allow-empty -m "chore: same files"
  git push --quiet origin main
  release v1.2.0
  [ "${status}" -eq 0 ]
  [ "$(git -C "${ORIGIN}" cat-file -t v1.2.0)" = "tag" ]
}

@test "Full tests runs that GitHub does not list stop the release" {
  : > "${STATE}/api-fails"
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"cannot read the Full tests runs"* ]]
  [ -z "$(git tag --list)" ]
}

@test "the workflow that the script asks for exists" {
  workflow="$(sed -n 's|.*/workflows/\([^/]*\)/runs.*|\1|p' "${BATS_TEST_DIRNAME}/release.sh")"
  [ -n "${workflow}" ]
  [ -f "${BATS_TEST_DIRNAME}/../.github/workflows/${workflow}" ]
}

@test "failing quality gates stop the release before the tag" {
  : > "${STATE}/make-fails"
  release v1.2.0
  [ "${status}" -ne 0 ]
  [ -z "$(git tag --list)" ]
  [ -z "$(git -C "${ORIGIN}" tag --list)" ]
  run grep -q '^gh release create' "${LOG}"
  [ "${status}" -ne 0 ]
}

@test "a tag that origin refuses is removed, so the release can run again" {
  printf '#!/usr/bin/env bash\nexit 1\n' > "${ORIGIN}/hooks/pre-receive"
  chmod +x "${ORIGIN}/hooks/pre-receive"
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"origin does not have the tag 'v1.2.0'"* ]]
  [ -z "$(git tag --list)" ]
  run grep -q '^gh release create' "${LOG}"
  [ "${status}" -ne 0 ]

  rm "${ORIGIN}/hooks/pre-receive"
  release v1.2.0
  [ "${status}" -eq 0 ]
  [ "$(git -C "${ORIGIN}" cat-file -t v1.2.0)" = "tag" ]
}

@test "a tag stays when origin cannot say whether it has it" {
  # The quality gates pass, and then origin is gone.
  cat > "${FAKEBIN}/make" <<'EOF'
#!/usr/bin/env bash
git remote set-url origin "${STATE}/gone.git"
EOF
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"cannot check whether origin has the tag 'v1.2.0'"* ]]
  [ "$(git tag --list)" = "v1.2.0" ]
}

@test "a tag stays when origin has it although the push failed" {
  # The push goes to two places: origin takes the tag, the other is gone.
  git remote set-url --push origin "${ORIGIN}"
  git remote set-url --push --add origin "${STATE}/gone.git"
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"origin has the tag 'v1.2.0'"* ]]
  [[ "${output}" != *"cannot check"* ]]
  [ "$(git tag --list)" = "v1.2.0" ]
  [ "$(git -C "${ORIGIN}" tag --list)" = "v1.2.0" ]
}

@test "a tag stays when only the push address of origin has it" {
  # Origin is read from one repository and pushed to others.
  git clone -q --bare "${ORIGIN}" "${STATE}/push.git"
  git remote set-url --push origin "${STATE}/push.git"
  git remote set-url --push --add origin "${STATE}/gone.git"
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"origin has the tag 'v1.2.0'"* ]]
  [ "$(git tag --list)" = "v1.2.0" ]
  [ "$(git -C "${STATE}/push.git" tag --list)" = "v1.2.0" ]
}

@test "a tag stays when git would rewrite the push address a second time" {
  # The push goes to push.git, but ls-remote would ask other.git.
  git clone -q --bare "${ORIGIN}" "${STATE}/push.git"
  git clone -q --bare "${ORIGIN}" "${STATE}/other.git"
  printf '#!/bin/sh\nexit 1\n' > "${ORIGIN}/hooks/pre-receive"
  chmod +x "${ORIGIN}/hooks/pre-receive"
  git config "url.${STATE}/push.git.insteadOf" alias:push
  git config "url.${STATE}/other.git.insteadOf" "${STATE}/push.git"
  git remote set-url --push origin alias:push
  git remote set-url --push --add origin "${ORIGIN}"
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"cannot check whether origin has the tag 'v1.2.0'"* ]]
  [ "$(git tag --list)" = "v1.2.0" ]
  [ "$(git -C "${STATE}/push.git" tag --list)" = "v1.2.0" ]
}

@test "a tag stays when the push address is also the name of a remote" {
  git clone -q --bare "${ORIGIN}" destination
  git clone -q --bare "${ORIGIN}" "${STATE}/other.git"
  echo /destination >> .git/info/exclude
  printf '#!/bin/sh\nexit 1\n' > "${ORIGIN}/hooks/pre-receive"
  chmod +x "${ORIGIN}/hooks/pre-receive"
  git remote add destination "${STATE}/other.git"
  git remote set-url --push origin destination
  git remote set-url --push --add origin "${ORIGIN}"
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"cannot check whether origin has the tag 'v1.2.0'"* ]]
  [ "$(git tag --list)" = "v1.2.0" ]
  [ "$(git -C destination tag --list)" = "v1.2.0" ]
}

@test "a branch of origin with the name of the tag is not the tag" {
  # ls-remote compares the end of a name, so it also finds this branch.
  git -C "${ORIGIN}" update-ref refs/heads/refs/tags/v1.2.0 main
  printf '#!/bin/sh\nexit 1\n' > "${ORIGIN}/hooks/pre-receive"
  chmod +x "${ORIGIN}/hooks/pre-receive"
  release v1.2.0
  [ "${status}" -eq 1 ]
  [[ "${output}" == *"origin does not have the tag 'v1.2.0'"* ]]
  [ -z "$(git tag --list)" ]
}

@test "a release runs the quality gates, signs and pushes the tag, and publishes the notes" {
  release v1.2.0
  [ "${status}" -eq 0 ]
  [[ "${output}" == *"done: released v1.2.0"* ]]
  grep -qx 'make check' "${LOG}"
  grep -qx 'gpg sign' "${LOG}"
  [ "$(git cat-file -t v1.2.0)" = "tag" ]
  [ "$(git -C "${ORIGIN}" cat-file -t v1.2.0)" = "tag" ]
  [ "$(git tag --list --format='%(contents:subject)' v1.2.0)" = "Release v1.2.0" ]
  grep -q '^gh release create v1.2.0 --title v1.2.0 --notes-file .* --verify-tag$' "${LOG}"
  grep -qx -- '- Add B. (\[#7\])' "${STATE}/notes"
  grep -qxF '[#7]: https://example.com/pull/7' "${STATE}/notes"
}

@test "the second argument is the tag message" {
  release v1.2.0 "Second release"
  [ "${status}" -eq 0 ]
  [ "$(git tag --list --format='%(contents:subject)' v1.2.0)" = "Second release" ]
}

@test "the notes file is named after the module and removed at the end" {
  release v1.2.0
  [ "${status}" -eq 0 ]
  grep -qx 'go list -m' "${LOG}"
  notes="$(sed -n 's/^gh release create .* --notes-file \([^ ]*\) .*$/\1/p' "${LOG}")"
  [[ "$(basename "${notes}")" == demo-release-notes.* ]]
  [ ! -e "${notes}" ]
}

@test "a release that the Release workflow already created is left as it is" {
  # The first view, before the tag, finds nothing; the second finds the
  # release that the workflow made after the tag push.
  echo 2 > "${STATE}/view-ok-from"
  release v1.2.0
  [ "${status}" -eq 0 ]
  [[ "${output}" == *"was created by the Release workflow"* ]]
  [ "$(git -C "${ORIGIN}" cat-file -t v1.2.0)" = "tag" ]
  run grep -q '^gh release create' "${LOG}"
  [ "${status}" -ne 0 ]
}
