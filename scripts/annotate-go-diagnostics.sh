#!/usr/bin/env bash
set -euo pipefail

level="${1:-error}"

# A line has no line break, so there is none to replace. The replacements have no quotes: bash 3.2 of macOS would keep them.
encode() {
  local value="$1"
  value="${value//'%'/%25}"
  value="${value//$'\r'/%0D}"
  printf '%s' "${value}"
}

# encode_file also encodes a comma, because it separates the properties of an
# annotation. The patterns below let no colon into a file name.
encode_file() {
  local value
  value="$(encode "$1")"
  printf '%s' "${value//,/%2C}"
}

# read fails for a last line without a line break, but it still fills raw.
while IFS= read -r raw || [[ -n "${raw}" ]]; do
  if [[ -z "${raw}" ]]; then
    continue
  fi

  raw="${raw#vet: }" # go vet writes it before a compile error
  line="$(encode "${raw}")"

  if [[ "${raw}" =~ ^([^:]+):([0-9]+):([0-9]+):[[:space:]](.*)$ ]]; then
    file="${BASH_REMATCH[1]}"
    line_no="${BASH_REMATCH[2]}"
    col_no="${BASH_REMATCH[3]}"
    message="$(encode "${BASH_REMATCH[4]}")"
    echo "::${level} file=$(encode_file "${file}"),line=${line_no},col=${col_no}::${message}"
    continue
  fi

  if [[ "${raw}" =~ ^([^:]+):([0-9]+):[[:space:]](.*)$ ]]; then
    file="${BASH_REMATCH[1]}"
    line_no="${BASH_REMATCH[2]}"
    message="$(encode "${BASH_REMATCH[3]}")"
    echo "::${level} file=$(encode_file "${file}"),line=${line_no}::${message}"
    continue
  fi

  echo "::${level}::${line}"
done

