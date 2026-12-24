# Releasing

A release is a decision, not a side effect: merging publishes nothing. A maintainer prepares the
release in a pull request, tries it with a dry run, and then starts the publishing by hand.

## What a release publishes

| Artifact | Name |
|---|---|
| Container image, `amd64` and `arm64` | `ghcr.io/cetingokhan/dqstream:X.Y.Z`, and for a final version also `:X.Y` |
| [Helm chart](../deploy/helm/dqstream/README.md), with the version of the release | `oci://ghcr.io/cetingokhan/charts/dqstream` |
| Archive for Linux per architecture: binary, example configuration, systemd unit, licenses | `dqstream-X.Y.Z-linux-<arch>.tar.gz` |
| Archive for macOS 13 or newer, `amd64` (Intel) only: binary, example configuration, licenses. Not signed by Apple | `dqstream-X.Y.Z-macos-amd64.tar.gz` |
| Checksums | `SHA256SUMS` |
| Build provenance | GitHub attestations of the archives, the image and the chart |
| Tag and GitHub release with the changelog entry | `vX.Y.Z` |

`X.Y.Z` is the version as it is written in `Cargo.toml`, so `0.1.0-rc.1` for a
[release candidate](#release-candidates).

- The binary links to glibc and needs 2.34 or newer. There is no `musl` build, which Vector
  [advises against](https://vector.dev/docs/setup/installation/) for multi-threaded use.
- The chart lives in this repository, so a change of the configuration and of the chart is one
  pull request. Having the version of the release leaves one number to choose, at the price that a
  fix of the chart alone needs a patch release.
- The artifacts hold the official providers. Whoever adds their own
  [builds an image](building.md) and points the chart at it.
- There is no macOS archive for `arm64` (Apple silicon) for now: GitHub repeatedly gave its build
  no runner while `0.1.0-rc.2` was prepared. To bring it back, add the entry to the `macos` matrix
  of [Package](../.github/workflows/package.yml).
- There are no deb or rpm packages until users ask for them.

### Image tags

| Version | Image tags |
|---|---|
| `1.2.3` | `:1.2.3` and `:1.2` |
| `1.2.3-rc.1` | `:1.2.3-rc.1` only |

- `:X.Y` follows the newest patch of a minor version. Patches only fix things, so it is safe to
  follow. A prerelease never gets it: pulling `:X.Y` never gives a candidate.
- There is no `latest`, and no tag for `main`. Before 1.0 a minor version may change the
  configuration or the results, and a tag that moves to it would take people across that change on
  their next pull. Whoever wants to follow a minor version names it, and a decision about `latest`
  is made at 1.0.
- The two images that the tag is made of stay visible as `:X.Y.Z-amd64` and `:X.Y.Z-arm64`. Pull
  the tag without a suffix.

`./dqdev release plan X.Y.Z` prints the tags of a version; the workflow takes them from it.

## Versions

One version for the whole workspace, following [Semantic Versioning](https://semver.org/):

| Change since the last release | Before 1.0 | From 1.0 on |
|---|---|---|
| Fixes only | patch | patch |
| New features, compatible | minor | minor |
| A configuration file or a result is no longer understood as before | minor | major |
| A provider written for the SDK no longer compiles, or has to behave in another way | minor | major |

A change of the configuration or result format also needs what [contracts](contracts.md) says.

### The SDK

`dqstream_sdk` has the version of DQStream, also when nothing in it changed, so a provider says with
one number which DQStream it fits.

- **Breaking**, so a new minor version before 1.0: a method without a default added to a trait; a
  signature, field or variant removed or changed; a field or variant added to a type that is not
  `#[non_exhaustive]`; or a promise in the documentation that a source, output or check now has to
  keep in another way.
- **Not breaking:** a method with a default, a new item, and a new field or variant of a type that
  is `#[non_exhaustive]`: `Record`, `Observation` and `Value`. Give a `match` on `Value` a last
  arm for the values it does not know.
- A new test in the conformance kit is not breaking either: it shows a promise that was not kept.
- The changelog says what a provider has to change.
- `serde_json` is part of the interface, in `Outcome::details` and `Settings`. A new major version
  of it is a breaking change.
- A version on crates.io cannot be replaced or deleted. A bad one is *yanked*, so that no new
  project takes it, and followed by a patch.

The SDK is **not on crates.io yet** ([#43](https://github.com/cetingokhan/dqstream/issues/43)).
The engine and the providers stay out of it: nobody is promised that their interfaces last.
[Building your own DQStream](building.md) takes them from the tag of a release.

**The first time**, a maintainer publishes it by hand from the tag of a release, because crates.io
can trust a workflow only for a crate that exists:

```bash
cargo publish --package dqstream_sdk
```

Then, in the settings of the crate on crates.io, add this repository, the workflow `release.yml`
and the environment `release` as a trusted publisher, and set the repository variable
`PUBLISH_SDK` to `true`. From then on every release publishes the SDK too, with a token that is
made for that run. Until then the workflow only tries the package.

### Release candidates

A version with a hyphen and a label, such as `0.1.0-rc.1`, is a prerelease: it comes before
`0.1.0`, the version it leads up to. A release candidate (`rc.N`) is published to try a release,
the publishing included, before the final version is. Other labels of Semantic Versioning work the
same; build metadata (`+...`) does not, because the tag of an image cannot hold it.

| | Final `X.Y.Z` | Candidate `X.Y.Z-rc.N` |
|---|---|---|
| Image tags | `:X.Y.Z` and `:X.Y` | `:X.Y.Z-rc.N` only |
| GitHub release | an ordinary release | marked as a pre-release |
| Changelog entry | `## [X.Y.Z]`, everything since the last final version | `## [X.Y.Z-rc.N]`, what is new since the last tag |

The order to follow is `0.1.0-rc.1`, then `0.1.0-rc.2` and so on while fixes are needed, then
`0.1.0`. The final version is built again, not promoted from the candidate: the program prints the
version of `Cargo.toml` (`dqstream --version`), which has to be `0.1.0`. So that the final is what
was tried, the pull request that releases `0.1.0` changes nothing but the version and the
changelog: it is built from the code of the last candidate. Nothing enforces the order, and a
patch release usually has no candidate.

`prepare` takes a candidate as the version itself: `./dqdev release prepare 0.1.0-rc.1`.
`Cargo.toml` may hold a version that is not released yet (`0.1.0` is where the project starts), so
a candidate of it is accepted although it comes before it. `patch`, `minor` and `major` count from
a final version; after a candidate, name the next one, `0.1.0-rc.2` or `0.1.0`. A candidate of a
version that has a tag is refused, because it would come after its own release.

### The changelog

[CHANGELOG.md](../CHANGELOG.md) has an entry for every published version, candidates included,
newest first. `prepare` writes it from the subjects of the commits since the last tag (`feat`,
`fix`, `perf`, `refactor`, and anything marked `!`), but for a final version since the last final
version. Someone who upgrades from a final version then reads one entry, with what the candidates
brought. The text of the GitHub release is the entry; `./dqdev release notes X.Y.Z` prints it.

## Steps

**1. Prepare**, on a branch of its own from an up to date `main`:

```bash
./dqdev release prepare minor
```

`patch`, `minor`, `major` or the version itself, such as `0.1.0-rc.1`. It sets the version in
`Cargo.toml`, `Cargo.lock` and the chart's `Chart.yaml`, and adds an entry to [CHANGELOG.md](../CHANGELOG.md).

**2. Review.** Edit the changelog entry for the people who upgrade: say what they have to do, if
anything. Run `./dqdev all` and open a pull request named `chore: release X.Y.Z`.

**3. Try it with a dry run.** On GitHub, under Actions, start the **Release** workflow on the
branch of the pull request, with the version and `dry_run` left on, which is the default. It does
everything a real run does until something would be written, and then reports what it would have
published. Merge the pull request once the dry run and CI have passed.

| | Real run | Dry run |
|---|---|---|
| Started on | `main` only | any branch, `main` included |
| Version prepared, changelog entry, no tag | required | required |
| CI passed on the commit | required | required on `main`, not elsewhere |
| Builds both images and all archives, tries the images and the macOS programs | yes | yes |
| Builds the SDK from its package | yes | yes |
| Shows names, image tags, checksums and release notes | yes | yes, and keeps the archives, `SHA256SUMS` and the notes for 5 days as the artifact `release-X.Y.Z` |
| Login to the registries, image push, SDK on crates.io (if switched on), attestations, tag, GitHub release | yes, after an approval | never |

A dry run is how the release pull request is tried before it is merged, when CI may still be
running, so it may start on a branch. On `main` it is held to the rules of a real run, which shows
whether the real run would start. It needs no approval, and it can run while a real run waits for
one. The images are in the artifacts `package-amd64` and `package-arm64` of the run, as
`image-<arch>.tar.gz` for `docker load`; every run keeps them for 5 days.

**4. Publish.** Once the pull request is merged, start **Release** on `main` with the same version
and `dry_run` switched off. It refuses unless the version is the one in `Cargo.toml`, has a
changelog entry and no tag, and CI passed on that commit. Then it builds, tries the images and
shows what it will publish. A maintainer approves the environment `release`; then it pushes the
image, writes the checksums and the attestations, publishes the SDK if that is switched on, and
creates the tag and the GitHub release. If a
build fails, or the approval is refused, nothing is published and no tag exists; fix and start it
again.

**5. Check.** Run the published image and verify the archive and the image:

```bash
docker run --rm ghcr.io/cetingokhan/dqstream:X.Y.Z --version
```

```bash
sha256sum --check --ignore-missing SHA256SUMS
```

```bash
gh attestation verify dqstream-X.Y.Z-linux-amd64.tar.gz --repo cetingokhan/dqstream
```

```bash
gh attestation verify oci://ghcr.io/cetingokhan/dqstream:X.Y.Z --repo cetingokhan/dqstream
```

For a candidate, also check that the GitHub release is marked as a pre-release and that `:X.Y`
has not moved.

## Hubs

Where people look for what is published. None of this is part of the workflow.

**Once, after the first release that publishes the chart:**

1. In the package settings of `charts/dqstream` on GitHub, make it public. It is created private.
2. On [Artifact Hub](https://artifacthub.io), sign in, and under *Control panel* add a repository
   of kind *Helm charts* with the URL `oci://ghcr.io/cetingokhan/charts/dqstream`. New versions are
   picked up by themselves.
3. To be shown as a verified publisher, put the repository ID that Artifact Hub gives into a file
   `artifacthub-repo.yml` and push it next to the chart, with [ORAS](https://oras.land):

   ```yaml ignore
   repositoryID: <the ID from Artifact Hub>
   ```

   ```bash
   oras push ghcr.io/cetingokhan/charts/dqstream:artifacthub.io --config /dev/null:application/vnd.cncf.artifacthub.config.v1+yaml artifacthub-repo.yml:application/vnd.cncf.artifacthub.repository-metadata.layer.v1.yaml
   ```

The image is on GitHub's registry only. Docker Hub would be a second place to keep in step, and is
added when users ask for it.

## Base images

The base images of the [Dockerfile](../Dockerfile) are pinned by digest, as in
`debian:trixie-slim@sha256:…`. Docker uses only the digest, and the tag tells the reader what the
image is. A release is then built on the images this repository names, not on whatever a tag points
to on the day of the build. The digest is that of the multi-architecture index, so `amd64` and
`arm64` take the same build. [dev/Dockerfile](../dev/Dockerfile) is pinned the same way: CI builds
it, and its toolchain is the one the release is built with. The images of the demo and of the Kafka
used in tests keep their tags, because nothing they build or run is released.

[Dependabot](../.github/dependabot.yml) checks once a week and opens one pull request for all the
base images that have a new build. [Package](../.github/workflows/package.yml) builds and tries the
image for it, as for any change of the `Dockerfile`. Merge it when CI is green; before you prepare
a release, check whether one is open. It never moves the version of `rust`, which changes together
with `rust-toolchain.toml`, nor the major version of AlmaLinux, which keeps the binary at glibc 2.34.

To move an image by hand, change its tag and digest together. This prints the digest to use, the
one of the multi-architecture index and not of a single platform:

```bash
docker buildx imagetools inspect debian:trixie-slim --format '{{.Manifest.Digest}}'
```

**A published image is never rebuilt.** If a base image has a vulnerability, move its digest (merge
the Dependabot pull request, or change it by hand) and release a patch.

## When a release is bad

A published version stays as it was published. Its tag, its image and its archives are never
replaced, moved or deleted, because someone may have pulled, pinned or verified them, and the
workflow refuses a version whose tag or image `:X.Y.Z` exists already. So:

- Edit the GitHub release and tick *pre-release*, so that it is not offered as the latest, say what
  is wrong in its notes, and release a patch.
- A vulnerability in the base image (`debian:trixie-slim`) is fixed the same way: by a patch
  release, built on the current base. The image of the old version is not rebuilt.
- A run that failed after it pushed the image leaves that version spent: no tag, no GitHub release,
  and no way to publish it again. Fix the cause and release the next version, a candidate or a
  patch.

## Once, before the first release

- [x] Check the name; the result is [below](#the-name).
- [x] In the repository settings, create the environment `release`, require an approval by a
  reviewer, and allow deployments from `main` only. A dry run does not use the environment.
- [x] Protect the tags `v*` with a ruleset that blocks updating and deleting them, so that a
  published tag cannot be moved. Creating must stay allowed: the workflow creates the tags.
- [x] Try the workflow with a dry run on the branch of the release pull request of `0.1.0-rc.1`.
- [x] Publish `0.1.0-rc.1` for real. It is the first run of the steps that write (login, push,
  attestations, release), so check the result as in step 5. If something fails, fix it and release
  `0.1.0-rc.2`.
- [x] After the first publish, make the `dqstream` package public in the package settings, and
  check that the image can be pulled without logging in. It is created private.
- [ ] Release `0.1.0`, built from the code of the last candidate.

### The name

Checked on 2026-12-23, before `0.1.0`:

| Where | `dqstream` |
|---|---|
| `ghcr.io/cetingokhan/dqstream`, the GitHub repository | Ours |
| crates.io, also `dqstream_sdk` | Free |
| PyPI, npm, Docker Hub (user) | Free |
| GitHub, organization or user | Free |
| GitHub, other repositories | [Kuwar-Vishnudatt/dqstream](https://github.com/Kuwar-Vishnudatt/dqstream), a data quality monitor for Kafka as well, created on 2026-11-08, no stars, last change on 2026-11-16 |
| Domains | `dqstream.com` is taken. `.io`, `.dev` and `.org` have no name servers, which suggests that they are free |
| Web search | No product of this name. Similar: [Stream DaQ](https://pypi.org/project/streamdaq/), a Python framework for the same purpose, and Qstream, a learning platform |

Trademark registers were not searched. A free name can be taken by anyone until something is
published under it.
