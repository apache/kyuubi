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

# Release Guide

## Introduction

The Apache Kyuubi project periodically declares and publishes releases. A release is one or more packages
of the project artifact(s) that are approved for general public distribution and use. They may come with various
degrees of caveat regarding their perceived quality and potential for change, such as "alpha", "beta", "incubating",
"stable", etc.

The Kyuubi community treats releases with great importance. They are a public face of the project and most users
interact with the project only through the releases. Releases are signed off by the entire Kyuubi community in a
public vote.

Each release is executed by a Release Manager, who is selected among the Kyuubi committers. This document describes
the process that the Release Manager follows to perform a release. Any changes to this process should be discussed
and adopted on the [dev mailing list](mailto:dev@kyuubi.apache.org).

Kyuubi releases are managed through [Apache Trusted Releases (ATR)](https://releases.apache.org/).
ATR holds the release candidate during the vote, commits the approved artifacts to the Apache distribution
repository, and sends the vote and announcement emails. The ATR documentation is the reference for the platform
itself; this guide describes how Kyuubi uses it.

Please remember that publishing software has legal consequences. This guide complements the foundation-wide
[Product Release Policy](https://www.apache.org/legal/release-policy.html) and
[Release Distribution Policy](https://www.apache.org/legal/release-policy.html#release-distribution).

### Overview

The release process consists of several steps:

1. Decide to release
2. Prepare for the release
3. Cut branch off for __feature__ release
4. Build a release candidate
5. Compose the release candidate in ATR
6. Vote on the release candidate
7. If necessary, fix any issues and go back to step 4.
8. Finish the release in ATR
9. Promote the release
10. Publish docker image

## Decide to release

Deciding to release and selecting a Release Manager is the first step of the release process. This is a consensus-based
decision of the entire community.

Anybody can propose a release on the [dev mailing list](mailto:dev@kyuubi.apache.org), giving a solid argument and
nominating a committer as the Release Manager (including themselves). There’s no formal process, no vote requirements,
and no timing requirements. Any objections should be resolved by consensus before starting the release.

In general, the community prefers to have a rotating set of 1-2 Release Managers. Keeping a small core set of managers
allows enough people to build expertise in this area and improve processes over time, without Release Managers needing
to re-learn the processes for each release. That said, if you are a committer interested in serving the community in
this way, please reach out to the community on the [dev mailing list](mailto:dev@kyuubi.apache.org).

### Checklist to proceed to the next step

1. Community agrees to release
2. Community selects a Release Manager

## Prepare for the release

Before your first release, you should perform one-time configuration steps. This will set up your security keys for
signing the release, your ATR access, and access to the Nexus staging repository.

### One-time setup instructions

#### ASF authentication and ATR

ATR uses the ASF's multi-factor authentication. Register at [mfa.apache.org](https://mfa.apache.org/) before your
first release, then sign in at [releases.apache.org](https://releases.apache.org/).

Any PMC member can act as a Release Manager in ATR. A PMC member can also designate a committer who is not on the
PMC as a Release Manager from the committee page.

#### Java Home

An available environment variable `JAVA_HOME`, you can do `echo $JAVA_HOME` to check it.
Note that, the Java 17 or 21 is required since 1.11.0, for earlier versions, it requires Java 8.

#### Subversion

Subversion is no longer used to stage candidates. It is only needed if the committee maintains its `KEYS` file in
SVN rather than in ATR. Kyuubi currently maintains `KEYS` in SVN, so the Release Manager still needs `svn` to add a
new signing key. Please refer to
https://www.apache.org/dev/version-control.html#https-svn for details.

#### GPG Key

You need to have a GPG key to sign the release artifacts. Please be aware of the ASF-wide
[release signing guidelines](https://infra.apache.org/release-signing.html), which ATR enforces. In particular:

- New keys must be RSA of at least 4096 bits, or an elliptic curve key such as Ed25519 or ECDSA on P-256 or stronger.
- Pre-existing keys must be RSA of at least 2048 bits. DSA keys and RSA keys shorter than 2048 bits cannot sign releases.
- The key, or the subkey that signs, must be able to sign, must not have expired, and must not be revoked.
- The key must carry an email address that ATR can link to your ASF account, ideally your `@apache.org` address.

If you don’t have a GPG key associated with your Apache account, please create one according to the guidelines.

Determine your Apache GPG Key and Key ID, as follows:

```shell
gpg --list-keys --keyid-format SHORT
```

This will list your GPG keys. One of these should reflect your Apache account, for example:

```shell
pub   rsa4096 2021-08-30 [SC]
      8FC8075E1FDC303276C676EE8001952629BCC75D
uid           [ultimate] Cheng Pan <chengpan@apache.org>
sub   rsa4096 2021-08-30 [E]
```

Here, the key ID is the 8-digit hex string in the pub line: `29BCC75D`.

To export the PGP public key, using:

```shell
gpg --armor --export 29BCC75D
```

If you have more than one gpg key, you can specify the default key as the following:

```
echo 'default-key <key-fpr>' > ~/.gnupg/gpg.conf
```

The last step is to make the key available to ATR. With the default ATR `KEYS` mode, ATR imports the committee's
`KEYS` file from SVN, so update the `KEYS` file with your code signing key:

```shell
svn checkout --depth=files "https://dist.apache.org/repos/dist/release/kyuubi" work/svn-kyuubi

(gpg --list-sigs "${ASF_USERNAME}@apache.org" && gpg --export --armor "${ASF_USERNAME}@apache.org") >> work/svn-kyuubi/KEYS

svn commit --username "${ASF_USERNAME}" --password "${ASF_PASSWORD}" --message "Update KEYS" work/svn-kyuubi
```

If the committee has switched ATR to manage the `KEYS` file, add the public key on the ATR keys page instead.

In order to make yourself have the right permission to stage java artifacts in Apache Nexus staging repository, please submit your GPG public key to ubuntu server via

```shell
gpg --keyserver hkp://keyserver.ubuntu.com --send-keys ${PUBLIC_KEY} # send public key to ubuntu server
gpg --keyserver hkp://keyserver.ubuntu.com --recv-keys ${PUBLIC_KEY} # verify
```

#### Nexus credentials

`ASF_USERNAME` and `ASF_PASSWORD` are still used by `build/release/asf-settings.xml` to deploy to the Apache Nexus
staging repository. You can either set them in `~/.bashrc` or `~/.zshrc`, or export them in the terminal every time.

```shell
export ASF_USERNAME=<your apache username>
export ASF_PASSWORD=<your apache password>
```

#### ATR upload credentials

Uploading through the ATR web interface needs no extra credentials. If you prefer to script the upload, create one
of the following:

- a [personal access token](https://releases.apache.org/tokens) for the `atr` command-line client or the JSON API.
- an [SSH public key](https://releases.apache.org/keys) for `rsync`.

## Cut branch if for feature release

Kyuubi uses the version pattern `{MAJOR_VERSION}.{MINOR_VERSION}.{PATCH_VERSION}[-{OPTIONAL_SUFFIX}]`, e.g. `1.12.0`.
__Feature Release__ means `MAJOR_VERSION` or `MINOR_VERSION` changed, and __Patch Release__ means `PATCH_VERSION` changed.

The main step towards preparing a feature release is to create a release branch. This is done via standard Git branching
mechanism and should be announced to the community once the branch is created.

> Note: If you are releasing a patch version, you can ignore this step.

The release branch pattern is `branch-{MAJOR_VERSION}.{MINOR_VERSION}`, e.g. `branch-1.12`.

After cutting release branch, don't forget bump version in `master` branch.

## Build a release candidate

> Don't forget to switch to the release branch!

- Set environment variables.

```shell
export RELEASE_VERSION=<release version, e.g. 1.12.1>
export RELEASE_RC_NO=<RC number, e.g. 0>
export NEXT_VERSION=<e.g. 1.12.2>
```

- Bump version, and create a git tag for the release candidate.

Considering that other committers may merge PRs during your release period, you should accomplish the version change
first, and then come back to the release candidate tag to continue the rest release process.

The tag pattern is `v${RELEASE_VERSION}-rc${RELEASE_RC_NO}`, e.g. `v1.12.1-rc0`

> NOTE: After all the voting passed, be sure to create a final tag with the pattern: `v${RELEASE_VERSION}`

```shell
# Bump to the release version
build/mvn versions:set -DgenerateBackupPoms=false -DnewVersion="${RELEASE_VERSION}"
(cd kyuubi-server/web-ui && npm version "${RELEASE_VERSION}")
git commit -am "[RELEASE] Bump ${RELEASE_VERSION}"

# Create tag
git tag v${RELEASE_VERSION}-rc${RELEASE_RC_NO}

# Prepare for the next development version
build/mvn versions:set -DgenerateBackupPoms=false -DnewVersion="${NEXT_VERSION}-SNAPSHOT"
(cd kyuubi-server/web-ui && npm version "${NEXT_VERSION}-SNAPSHOT")
git commit -am "[RELEASE] Bump ${NEXT_VERSION}-SNAPSHOT"

# Push branch to apache remote repo
git push apache

# Push tag to apache remote repo
git push apache v${RELEASE_VERSION}-rc${RELEASE_RC_NO}

# Go back to release candidate tag
git checkout v${RELEASE_VERSION}-rc${RELEASE_RC_NO}
```

- Package the source and binary artifacts, and publish the jars to the Apache Nexus staging repository.

```shell
build/release/release.sh publish
```

This command writes the release artifacts to `work/release/` and no longer uploads anything to the Apache
distribution repository. ATR publishes the approved files later. If you need to rebuild the tarballs without
deploying to Nexus again, run `build/release/release.sh package`.

To make your release available in the staging repository, you must close the staging repo in the
[Apache Nexus](https://repository.apache.org/#stagingRepositories). Until you close, you can re-run deploying to staging
multiple times. But once closed, it will create a new staging repo. So ensure you close this, so that the next RC (if
need be) is on a new repo. Once everything is good, close the staging repository on Apache Nexus.

- Optionally, generate a pre-release note from GitHub for the release notes.

Goto the [release page](https://github.com/apache/kyuubi/releases) and click the "Draft a new release" button, then it
would jump to a new page to prepare the release.

Filling in all the necessary information required by the form. And in the bottom of the form, choose the "This is a
pre-release" checkbox. Finally, click the "Publish release" button to finish the step.

> Note: the pre-release note is optional and is not the vote target. The ATR candidate page is what voters review.
> After all the voting works are finished, do not forget to inverse the "This is a pre-release" checkbox. The
> pre-release version comes from vx.y.z-rcN tags, and the final version should come from vx.y.z tags.

## Compose the release candidate in ATR

Sign in to [ATR](https://releases.apache.org/), open the `kyuubi` project, and start a new release.

- Version: `${RELEASE_VERSION}`, e.g. `1.12.1`
- Tag: `v${RELEASE_VERSION}-rc${RELEASE_RC_NO}`, e.g. `v1.12.1-rc0`
- Source commit: `git rev-list -n 1 v${RELEASE_VERSION}-rc${RELEASE_RC_NO}`
- Publish location: confirm the form shows `dist/release/kyuubi/kyuubi-${RELEASE_VERSION}`

Upload the six files from `work/release/`:

```text
apache-kyuubi-${RELEASE_VERSION}-source.tgz
apache-kyuubi-${RELEASE_VERSION}-source.tgz.asc
apache-kyuubi-${RELEASE_VERSION}-source.tgz.sha512
apache-kyuubi-${RELEASE_VERSION}-bin.tgz
apache-kyuubi-${RELEASE_VERSION}-bin.tgz.asc
apache-kyuubi-${RELEASE_VERSION}-bin.tgz.sha512
```

The browser upload on the ATR compose page is optional. If you run the release build on a remote machine, upload
the files with the `atr` command-line client or `rsync`. Kyuubi no longer stages candidates in `dist/dev`; do not
use the SVN import option on the ATR upload page.

### Upload with the `atr` client

Install the client (Python 3.12+ or [uv](https://docs.astral.sh/uv/getting-started/installation/)):

```shell
uv tool install "apache-trusted-releases @ git+https://github.com/apache/tooling-releases-client"
```

Create a personal access token on the [Tokens page](https://releases.apache.org/tokens), then configure the client.
`atr set tokens.pat` prompts for the token without showing it:

```shell
atr set asf.uid "${ASF_USERNAME}"
atr set tokens.pat
atr jwt refresh
```

Start the release and record the source commit. If you already started the release in the web UI, skip
`atr release start`.

```shell
atr release start kyuubi "${RELEASE_VERSION}"
atr release commit kyuubi "${RELEASE_VERSION}" \
  "$(git rev-list -n 1 v${RELEASE_VERSION}-rc${RELEASE_RC_NO})"
```

Upload the six files from `work/release/`:

```shell
for f in \
  "apache-kyuubi-${RELEASE_VERSION}-source.tgz" \
  "apache-kyuubi-${RELEASE_VERSION}-source.tgz.asc" \
  "apache-kyuubi-${RELEASE_VERSION}-source.tgz.sha512" \
  "apache-kyuubi-${RELEASE_VERSION}-bin.tgz" \
  "apache-kyuubi-${RELEASE_VERSION}-bin.tgz.asc" \
  "apache-kyuubi-${RELEASE_VERSION}-bin.tgz.sha512"; do
  atr upload kyuubi "${RELEASE_VERSION}" "${f}" "work/release/${f}"
done
```

To upload the whole directory over `rsync` instead of uploading files one by one, add an SSH key on the [keys
page](https://releases.apache.org/keys) and run `atr rsync kyuubi "${RELEASE_VERSION}" work/release/`.

Wait for the checks and inspect blockers and concerns:

```shell
atr check wait kyuubi "${RELEASE_VERSION}" --timeout 300
atr check blockers kyuubi "${RELEASE_VERSION}" --members
atr check concerns kyuubi "${RELEASE_VERSION}" --members
```

### Upload with `rsync`

Add an SSH public key on the [keys page](https://releases.apache.org/keys). The ATR upload page shows the exact
`rsync` command for the release, including the ATR host. The command has this form:

```shell
# Use the host shown on the ATR upload page for this release.
ATR_HOST=releases.apache.org
rsync -av -e 'ssh -p 2222' work/release/ \
  "${ASF_USERNAME}@${ATR_HOST}:/kyuubi/${RELEASE_VERSION}/"
```

`rsync` sends the contents of `work/release/`, so keep only the release files in that directory. It does not record
the source commit; record it on the ATR compose page, or with the client:

```shell
atr release commit kyuubi "${RELEASE_VERSION}" \
  "$(git rev-list -n 1 v${RELEASE_VERSION}-rc${RELEASE_RC_NO})"
```

ATR runs archive, signature, checksum, license and source-comparison checks. Resolve any blocker before starting the
vote. Every upload creates a new revision, so you can replace files and re-run the checks without losing history.

Once the Nexus staging repository is closed, record it in the ATR compose phase with "Record from a staging
repository", for example `https://repository.apache.org/content/repositories/orgapachekyuubi-<N>/`. This tells ATR
which Maven Central packages belong to the release. Recording it is optional if the project does not expect Maven
distributions, but it is recommended for Kyuubi.

## Vote on the release candidate

Start the vote in ATR. ATR sends the vote email to `dev@kyuubi.apache.org` with the candidate page, the `KEYS` file,
the tag and commit, and any recorded staging repositories.

- If possible, attach a draft of the release notes with the email.
- Recommend representing the voting closing time in UTC format.
- Make sure the email is in text format and the links are correct.

The candidate stays in ATR for the whole vote, so every voter reviews the same revision. Votes are cast by replying
to the thread; ATR tallies the replies, but the Release Manager must check the tally against the thread before
resolving the vote.

Release votes should remain open for at least 72 hours. Once the vote is done, resolve it in ATR. A passing vote moves
the candidate to the finish phase; a failed or canceled vote returns it to compose so that a new revision can be built.

## Finish the release

After the vote passes, publish the release from ATR, or select "Automatically publish to SVN distribution area when
this vote resolves" when starting the vote. ATR commits the approved files to
`dist/release/kyuubi/kyuubi-${RELEASE_VERSION}/` and records the publication. Do not move or rename the published
files afterwards: ATR does not follow moved files, and the release catalog will be wrong.

Verify that the resources are present in https://downloads.apache.org/kyuubi/. It may take a while for them to be
visible. This will be mirrored throughout the Apache network.

For Maven Central Repository, release from the [Apache Nexus Repository Manager](https://repository.apache.org/).
Log in, open "Staging Repositories", find the one voted on, select and click "Release" and confirm. If successful, it
should show up under https://repository.apache.org/content/repositories/releases/org/apache/kyuubi/ and the same under
https://repository.apache.org/content/groups/maven-staging-group/org/apache/kyuubi/ (look for the correct release version).
After some time this will be synced to [Maven Central](https://search.maven.org/) automatically.

Finally, announce the release from ATR. ATR waits until the artifacts are reachable on the download servers, and
until every expected third-party distribution has been found or ignored, before sending the announcement. You can
write the announcement in advance with "Announce when ready".

Archive the previous release in the same cycle, either with ATR's auto-archive setting or from the release page. For
example, releasing `1.12.1` archives `1.12.0`; it must not archive `1.13.0`, which is a different cycle.

## Promote the release

### Update Website

Fork and clone [Apache Kyuubi website](https://github.com/apache/kyuubi-website)

1. Add a new markdown file in `src/zh/news/`, `src/en/news/`
2. Add a new markdown file in `src/zh/release/`, `src/en/release/`
3. Update `releases` defined in `hugo.toml`'s `[params]` part.

You can use `build/release/pre_gen_release_notes.py` to generate the commit log and the contributor list
for the release note. Note that the generated lists are only for draft and you still need to edit them.

### Create an Announcement

ATR sends the canonical announcement to `announce@apache.org` and `dev@kyuubi.apache.org`. Use
`build/release/script/announce.sh` to generate the text for the Kyuubi website and for lists that ATR does not send
to, such as `user@spark.apache.org`.

If you send a copy to `user@spark.apache.org` yourself, use your `@apache.org` address.

Enjoy an adult beverage of your choice, and congratulations on making a Kyuubi release.

## Keep other artifacts up-to-date

- Docker Image: https://github.com/apache/kyuubi-docker/blob/master/release/release_guide.md
- Helm Charts: https://github.com/apache/kyuubi/blob/master/charts/kyuubi/Chart.yaml
- Playground: https://github.com/apache/kyuubi/blob/master/docker/playground/.env

If you list Docker Hub in the ATR project's expected distributions, publish the image before announcing the release;
otherwise ATR holds the announcement until the image exists. If you prefer to publish the image after the
announcement, leave Docker Hub out of the expected distributions for this release and record it afterwards.
