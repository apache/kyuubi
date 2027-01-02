<!--
- Licensed to the Apache Software Foundation (ASF) under one or more
- contributor license agreements.  See the NOTICE file distributed with
- this work for additional information regarding copyright ownership.
- The ASF licenses this file to You under the Apache License, Version 2.0
- (the "License"); you may not use this file except in compliance with
- the License.  You may obtain a copy of the License at
-
-   http://www.apache.org/licenses/LICENSE-2.0
-
- Unless required by applicable law or agreed to in writing, software
- distributed under the License is distributed on an "AS IS" BASIS,
- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
- See the License for the specific language governing permissions and
- limitations under the License.
-->

# Reproducible Builds

A build is reproducible when building the same source with the same toolchain produces bit-for-bit
identical artifacts. Reproducible release artifacts are required for the Apache Trusted Releases (ATR)
[GitHub Actions upload workflow](https://releases.apache.org/docs/github-actions-uploads) and for
signing artifacts with an ASF Infrastructure-managed release signing key.

## Build inputs

Kyuubi derives the build timestamp from the commit being built and passes it to Maven, the archives and
the Maven plugins:

- `SOURCE_DATE_EPOCH` is the Unix timestamp of the commit (`git log -1 --format=%ct`). Override it only
  when rebuilding an existing release with the value recorded by the release manager.
- `project.build.outputTimestamp` is the same timestamp in ISO-8601 UTC form. Release scripts pass it
  to Maven explicitly; the default in `pom.xml` is only a placeholder for local builds.
- The build timezone is pinned to `UTC` and the umask is pinned to `022`, because JAR entries
  record filesystem permissions. Check out the source with `umask 022` as well.
- `build/dist` creates the binary archive with GNU tar (`--sort=name`, fixed mtime, uid/gid 0,
  normalized modes and deterministic PAX headers) and `gzip -n -9`.
- `build/release/create-package.sh` creates the source archive with `git archive --format=tar |
  gzip -n -9`.
- ScalaDoc JARs are normalized by Maven Antrun after `scala-maven-plugin` creates them, because
  `scala-maven-plugin:doc-jar` does not honor `project.build.outputTimestamp`. Maven GPG signing runs
  after this normalization.
- `kyuubi-version-info.properties` records the commit revision and timestamp, the Java specification
  version and fixed `user`, `url` and `branch` values, so it does not depend on the local checkout
  or JDK patch release. If `.git` is unavailable, the revision is `<unknown>` and the date fields
  fall back to `SOURCE_DATE_EPOCH` (or the 1980 placeholder).

Release builds must use the same toolchain as the reference build:

- a Linux build environment (the CI workflow uses `ubuntu-24.04`);
- Temurin JDK 17;
- Maven 3.9.14 via `build/mvn`;
- Node.js v24.11.1 and pnpm v11.18.0, downloaded by `frontend-maven-plugin` from the versions pinned
  in `pom.xml`;
- GNU tar and `gzip`;
- `TZ=UTC`.

On macOS, install GNU tar (`brew install gnu-tar`) or run the build in a Linux container. BSD tar is
not supported for creating release archives. Windows is not a supported release build platform, and
local Windows builds are not expected to be byte-identical to Linux release artifacts.

## Building and checking locally

The release scripts compute `SOURCE_DATE_EPOCH` and `project.build.outputTimestamp` automatically:

```shell
export RELEASE_VERSION=1.13.1
export SKIP_GPG=true
build/release/create-package.sh source
build/release/create-package.sh binary
```

This writes `work/release/apache-kyuubi-${RELEASE_VERSION}-source.tgz` and
`work/release/apache-kyuubi-${RELEASE_VERSION}-bin.tgz`, along with their SHA-512 checksums. Use
`SKIP_GPG=true` for a rebuild that only verifies the bytes; signing is done by the release manager or
the automated release workflow.

The following script builds the release twice from two clean checkouts of the current commit in
different paths (one detached HEAD and one temporary branch, to catch ref-dependent metadata) and
compares the source and binary archives and all Maven target JARs, including source, Javadoc and
ScalaDoc JARs:

```shell
build/release/check-reproducible-build.sh
```

The working tree must be clean because the check builds committed checkouts. Both checkouts use the
documented `umask 022`; the umask pin is intentional and is not a variable exercised by the check. Use
`--source-only` for a quick archive check. The GitHub Actions workflow
`.github/workflows/reproducible-build.yml` runs the same script in CI. Set `KEEP_REPRO_WORK=1` to keep
the temporary checkouts and build logs for investigation.

## Independent rebuild on trusted hardware

Before publishing a release signed by an automated release key, a committer or the release manager must
independently rebuild the candidate on trusted hardware under their control (not on GitHub Actions) and
confirm that the artifacts are bit-for-bit identical:

1. Check out the tagged source commit recorded for the release. Use a git checkout of the tag, not the
   extracted source archive: `LICENSE-binary`, `licenses-binary/` and `NOTICE-binary` are marked
   `export-ignore` in `.gitattributes` and are needed to build the binary distribution, and
   `dist/RELEASE` records the git revision.
2. Use the toolchain listed in [Build inputs](#build-inputs), including `umask 022`. Prefer a clean
   container or a clean local Maven repository so dependency resolution does not depend on an existing
   developer environment.
3. Set `SOURCE_DATE_EPOCH` to the source commit timestamp (or the value used for the candidate) and
   build the source and binary archives with `SKIP_GPG=true` as shown above.
4. Compare the SHA-512 of every rebuilt artifact with the corresponding file in the ATR candidate
   (the files uploaded by the release workflow). All files must match. Also verify the Maven artifacts
   built with the `apache-release` profile if they are part of the vote.
5. Report the result on the vote thread and to the release manager. Any difference means the candidate
   must not be published; investigate the difference and fix the build environment or build scripts
   before re-running the release.

The comparison needs to happen before publication: the automated signature proves which workflow
created the files, while the independent rebuild proves that the files correspond to the tagged source.
