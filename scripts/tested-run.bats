#!/usr/bin/env bats

# Tests of tested-run.sh. gh is a fake on PATH: it prints ${RUNS}.

setup() {
  SCRIPT="${BATS_TEST_DIRNAME}/tested-run.sh"
  RUNS="${BATS_TEST_TMPDIR}/runs"
  export RUNS
  mkdir "${BATS_TEST_TMPDIR}/bin" "${BATS_TEST_TMPDIR}/repo"
  cat > "${BATS_TEST_TMPDIR}/bin/gh" <<'EOF'
#!/usr/bin/env bash
cat "${RUNS}"
EOF
  chmod +x "${BATS_TEST_TMPDIR}/bin/gh"
  PATH="${BATS_TEST_TMPDIR}/bin:${PATH}"
  cd "${BATS_TEST_TMPDIR}/repo"
  git init --quiet
  echo a > a
  git add a
  git -c user.name=t -c user.email=t@example.com -c commit.gpgsign=false \
    commit --quiet --message a
  TREE="$(git rev-parse 'HEAD^{tree}')"
}

@test "prints the newest run that passed with the same files" {
  printf '%s\n' "other 1" "${TREE} 2" "${TREE} 3" > "${RUNS}"
  run bash "${SCRIPT}"
  [ "${status}" -eq 0 ]
  [ "${output}" = "2" ]
}

@test "prints nothing when no run had the same files" {
  echo "other 1" > "${RUNS}"
  run bash "${SCRIPT}"
  [ "${status}" -eq 0 ]
  [ -z "${output}" ]
}

@test "fails when GitHub does not answer" {
  run bash "${SCRIPT}"
  [ "${status}" -ne 0 ]
}
