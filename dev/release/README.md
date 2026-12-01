<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Release

## Overview

  1. Test the revision to be released
  2. Set `Project.toml` to the release version (for example, `3.0.0`) and commit the change
  3. Prepare RC and vote (detailed later)
  4. Publish (detailed later)

### Prepare RC and vote

Run `dev/release/release_rc.sh` on working copy of `git@github.com:apache/arrow-julia` not your fork:

```console
$ git clone git@github.com:apache/arrow-julia.git
$ dev/release/release_rc.sh ${RC}
(Send a vote email to dev@arrow.apache.org.
 You can use a draft shown by release_rc.sh for the email.)
```

Here is an example to release RC1:

```console
$ dev/release/release_rc.sh 1
```

The argument of `release_rc.sh` is the RC number. If RC1 has a problem, we'll increment the RC number such as RC2, RC3 and so on.

Keep the vote open for at least 72 hours. A release requires at least three
binding `+1` votes from PMC members and more binding positive votes than
binding negative votes. See the [ASF voting
rules](https://www.apache.org/foundation/voting.html) and the [Arrow release
guide](https://arrow.apache.org/docs/dev/developers/release.html).

Requirements to run `release_rc.sh`:

  * You must be an Apache Arrow committer or PMC member
  * You must prepare your PGP key for signing

If you don't have a PGP key, https://infra.apache.org/release-signing.html#generate may be helpful.

Your PGP key must be registered to the followings:

  * https://dist.apache.org/repos/dist/dev/arrow/KEYS
  * https://dist.apache.org/repos/dist/release/arrow/KEYS

See the header comment of them how to add a PGP key.

Apache arrow committers can update them by Subversion client with their ASF account. e.g.:

```console
$ svn co https://dist.apache.org/repos/dist/dev/arrow
$ cd arrow
$ editor KEYS
$ svn ci KEYS
```

### Publish

We need to do the followings to publish a new release:

  * Publish to apache.org
  * Publish to the Julia General registry

Run `dev/release/release.sh` to publish to apache.org:

```console
$ dev/release/release.sh ${VERSION} ${RC}
```

Here is an example to release 2.2.1 RC1:

```console
$ dev/release/release.sh 2.2.1 1
```

Publishing removes superseded RCs for the version just released and older stable Julia releases from the distribution directory. Other versions undergoing a vote and published versions newer than a backport stay available.

Add the release to ASF's report database via [Apache Committee Report Helper](https://reporter.apache.org/addrelease.html?arrow).

To register the source approved by the PMC, resolve the approved RC tag to its
commit. For example, for version 3.0.0 RC2 run:

```console
$ git rev-parse 'v3.0.0-rc2^{commit}'
```

Open that commit on GitHub and post:

```markdown
@JuliaRegistrator register
```

For a breaking release, include release notes in the same comment so General
can auto-merge the registration. For example, the Arrow 3.0 comment can read:

```markdown
@JuliaRegistrator register

Release notes:

Breaking changes include a Julia 1.10 minimum, new column value types, and the
removal of `convert=false`. See the migration guide for replacement calls.
```

Link to the migration guide at the approved commit. JuliaRegistrator will open
a pull request in General. See the [registry's release notes
guidelines](https://juliaregistries.github.io/RegistryCI.jl/stable/guidelines/#Providing-and-updating-release-notes).

When releasing a new ArrowTypes version from this candidate, post a second
comment on the same approved commit:

```markdown
@JuliaRegistrator register subdir=src/ArrowTypes
```

DataStrings is registered separately in [JuliaData/DataStrings.jl](https://github.com/JuliaData/DataStrings.jl).

### Verify

We have a script to verify a RC.

You must install the following commands to use the script:

  * `curl`
  * `gpg`
  * `shasum` or `sha256sum`/`sha512sum`
  * `tar`

You don't need to install Julia. If there isn't Julia in system, the latest Julia is automatically installed only for verification.

To verify a RC, run the following command line:

```console
$ dev/release/verify_rc.sh ${VERSION} ${RC}
```

Here is an example to release 2.2.1 RC1:

```console
$ dev/release/verify_rc.sh 2.2.1 1
```

If the verification is succeeded, `RC looks good!` is shown.
