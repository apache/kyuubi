#!/usr/bin/env bash

#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Build the release artifacts twice from clean checkouts at different paths and
# compare the resulting archives and Maven artifacts.

set -euo pipefail

# Match the documented build environment for the clean checkouts.
umask 022

usage() {
  cat << 'EOF'
Usage: check-reproducible-build.sh [--source-only]

Builds the release artifacts twice from two clean checkouts of the current
commit at different paths (one detached HEAD, one temporary branch), and
compares:

  - apache-kyuubi-<version>-source.tgz and its .sha512 file
  - apache-kyuubi-<version>-bin.tgz and its .sha512 file (unless --source-only)
  - all Maven target JARs, including source, Javadoc and Scaladoc JARs, and
    flattened POMs (unless --source-only)

The working tree must be clean so both checkouts build the same commit.

Environment variables:
  KEEP_REPRO_WORK=1  keep the temporary checkouts and logs after the run
EOF
}

SOURCE_ONLY=false
while [[ $# -gt 0 ]]; do
  case "$1" in
    --source-only)
      SOURCE_ONLY=true
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
  shift
done

if ! command -v python3 >/dev/null 2>&1; then
  echo "Error: python3 is required to read the project version from pom.xml" >&2
  exit 1
fi

if [[ "${SOURCE_ONLY}" != "true" ]]; then
  if ! command -v tar >/dev/null 2>&1; then
    echo "Error: tar is required" >&2
    exit 1
  fi
  if ! { tar --version 2>/dev/null | grep -q 'GNU tar' || \
         { command -v gtar >/dev/null 2>&1 && gtar --version 2>/dev/null | grep -q 'GNU tar'; }; }; then
    echo "Error: GNU tar (tar or gtar) is required to build reproducible archives" >&2
    exit 1
  fi
fi

if command -v sha512sum >/dev/null 2>&1; then
  sha512_file() { sha512sum "$1" | awk '{print $1}'; }
else
  sha512_file() { shasum -a 512 "$1" | awk '{print $1}'; }
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(git -C "${SCRIPT_DIR}" rev-parse --show-toplevel)"

if [[ -n "$(git -C "${REPO_ROOT}" status --porcelain)" ]]; then
  echo "Error: the working tree must be clean so both checkouts build the same commit" >&2
  exit 1
fi

COMMIT="$(git -C "${REPO_ROOT}" rev-parse HEAD)"
SOURCE_DATE_EPOCH="${SOURCE_DATE_EPOCH:-$(git -C "${REPO_ROOT}" log -1 --format=%ct "${COMMIT}")}"
export SOURCE_DATE_EPOCH
if date -u -d "@${SOURCE_DATE_EPOCH}" +%Y-%m-%dT%H:%M:%SZ >/dev/null 2>&1; then
  PROJECT_BUILD_OUTPUT_TIMESTAMP="$(date -u -d "@${SOURCE_DATE_EPOCH}" +%Y-%m-%dT%H:%M:%SZ)"
else
  PROJECT_BUILD_OUTPUT_TIMESTAMP="$(date -u -r "${SOURCE_DATE_EPOCH}" +%Y-%m-%dT%H:%M:%SZ)"
fi
export PROJECT_BUILD_OUTPUT_TIMESTAMP

VERSION="$(python3 - "${REPO_ROOT}/pom.xml" << 'PY'
import sys
import xml.etree.ElementTree as ET

namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
root = ET.parse(sys.argv[1]).getroot()
print(root.findtext("m:version", namespaces=namespace).strip())
PY
)"

TMP_ROOT="${TMPDIR:-/tmp}"
TMP_ROOT="${TMP_ROOT%/}"
WORK_DIR="$(mktemp -d "${TMP_ROOT}/kyuubi-repro.XXXXXX")"
CHECKOUT_A="${WORK_DIR}/checkout-a"
CHECKOUT_B="${WORK_DIR}/checkout-b"
LOG_A="${WORK_DIR}/build-a.log"
LOG_B="${WORK_DIR}/build-b.log"
TMP_BRANCH="kyuubi-repro-check-b-$$"

cleanup() {
  local rc=$?
  if [[ -n "${WORK_DIR:-}" && -d "${WORK_DIR}" ]]; then
    if [[ $rc -ne 0 || "${KEEP_REPRO_WORK:-0}" == "1" ]]; then
      echo "Build checkouts and logs kept in ${WORK_DIR}" >&2
      echo "Clean up with:" >&2
      echo "  git -C '${REPO_ROOT}' worktree remove --force '${CHECKOUT_A}'" >&2
      echo "  git -C '${REPO_ROOT}' worktree remove --force '${CHECKOUT_B}'" >&2
      echo "  git -C '${REPO_ROOT}' branch -D '${TMP_BRANCH}'" >&2
    else
      git -C "${REPO_ROOT}" worktree remove --force "${CHECKOUT_A}" >/dev/null 2>&1 || true
      git -C "${REPO_ROOT}" worktree remove --force "${CHECKOUT_B}" >/dev/null 2>&1 || true
      git -C "${REPO_ROOT}" branch -D "${TMP_BRANCH}" >/dev/null 2>&1 || true
      rm -rf "${WORK_DIR}"
    fi
  fi
  exit $rc
}
trap cleanup EXIT

echo "Commit:            ${COMMIT}"
echo "Version:           ${VERSION}"
echo "SOURCE_DATE_EPOCH: ${SOURCE_DATE_EPOCH}"

git -C "${REPO_ROOT}" worktree add --detach "${CHECKOUT_A}" "${COMMIT}" >/dev/null
git -C "${REPO_ROOT}" worktree add -b "${TMP_BRANCH}" "${CHECKOUT_B}" "${COMMIT}" >/dev/null

build_checkout() {
  local name="$1"
  local checkout="$2"
  local log="$3"

  echo "Building ${name} in ${checkout}..."
  if ! (
    cd "${checkout}"
    export SOURCE_DATE_EPOCH
    export PROJECT_BUILD_OUTPUT_TIMESTAMP
    export RELEASE_VERSION="${VERSION}"
    export SKIP_GPG=true
    export TZ=UTC
    build/release/create-package.sh source
    if [[ "${SOURCE_ONLY}" != "true" ]]; then
      build/release/create-package.sh binary
      build/mvn -DskipTests \
        -Dgpg.skip=true \
        -Dspotless.check.skip=true \
        -Drat.skip=true \
        -Dscalastyle.skip=true \
        -Papache-release,flink-provided,spark-provided,hive-provided \
        -Dproject.build.outputTimestamp="${PROJECT_BUILD_OUTPUT_TIMESTAMP}" \
        clean install
    fi
  ) > "${log}" 2>&1; then
    echo "Error: build ${name} failed; last 100 lines of ${log}:" >&2
    tail -n 100 "${log}" >&2
    exit 1
  fi
}

collect_maven_artifacts() {
  local checkout="$1"
  local output="$2"

  (
    cd "${checkout}"
    {
      find . -type f -path '*/target/*' -name '*.jar'
      find . -type f -name '.flattened-pom.xml'
    } | LC_ALL=C sort | while IFS= read -r file; do
      printf '%s  %s\n' "$(sha512_file "${file}")" "${file}"
    done
  ) > "${output}"
}

compare_release_file() {
  local filename="$1"
  local file_a="${CHECKOUT_A}/work/release/${filename}"
  local file_b="${CHECKOUT_B}/work/release/${filename}"

  if [[ ! -f "${file_a}" || ! -f "${file_b}" ]]; then
    echo "Error: expected release artifact not found: ${filename}" >&2
    exit 1
  fi

  local hash_a hash_b
  hash_a="$(sha512_file "${file_a}")"
  hash_b="$(sha512_file "${file_b}")"
  if [[ "${hash_a}" != "${hash_b}" ]]; then
    echo "MISMATCH: ${filename}" >&2
    echo "  A: ${hash_a}" >&2
    echo "  B: ${hash_b}" >&2
    exit 1
  fi
  echo "  OK  ${filename} (${hash_a})"
}

build_checkout "A" "${CHECKOUT_A}" "${LOG_A}"
build_checkout "B" "${CHECKOUT_B}" "${LOG_B}"

echo "Comparing release archives..."
compare_release_file "apache-kyuubi-${VERSION}-source.tgz"
compare_release_file "apache-kyuubi-${VERSION}-source.tgz.sha512"

if [[ "${SOURCE_ONLY}" != "true" ]]; then
  compare_release_file "apache-kyuubi-${VERSION}-bin.tgz"
  compare_release_file "apache-kyuubi-${VERSION}-bin.tgz.sha512"

  echo "Comparing Maven artifacts..."
  collect_maven_artifacts "${CHECKOUT_A}" "${WORK_DIR}/maven-a.sha512"
  collect_maven_artifacts "${CHECKOUT_B}" "${WORK_DIR}/maven-b.sha512"
  if ! diff -u "${WORK_DIR}/maven-a.sha512" "${WORK_DIR}/maven-b.sha512" > "${WORK_DIR}/maven.diff"; then
    echo "MISMATCH: Maven artifacts differ:" >&2
    head -n 100 "${WORK_DIR}/maven.diff" >&2
    exit 1
  fi
  echo "  OK  $(wc -l < "${WORK_DIR}/maven-a.sha512" | tr -d ' ') Maven artifacts match"
fi

echo "Reproducibility check passed for ${VERSION} (${COMMIT})."
