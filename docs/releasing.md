# Releasing

A release is a decision, not a side effect: merging publishes nothing. A maintainer prepares the
release in a pull request and then starts the publishing by hand.

## What a release publishes

| Artifact | Name |
|---|---|
| Container image, `amd64` and `arm64` | `ghcr.io/cetingokhan/dqstream:X.Y.Z` and `:X.Y` |
| Archive per architecture: binary, example configuration, systemd unit, licenses | `dqstream-X.Y.Z-linux-<arch>.tar.gz` |
| Checksums | `SHA256SUMS` |
| Build provenance | GitHub attestations of the archives and the image |
| Tag and GitHub release with the changelog entry | `vX.Y.Z` |

## Versions

One version for the whole workspace, following [Semantic Versioning](https://semver.org/):

| Change since the last release | Before 1.0 | From 1.0 on |
|---|---|---|
| Fixes only | patch | patch |
| New features, compatible | minor | minor |
| A configuration file or a result is no longer understood as before | minor | major |

A change of the configuration or result format also needs what [contracts](contracts.md) says.

## Steps

**1. Prepare**, on a branch of its own from an up to date `main`:

```bash
./dqdev release prepare minor
```

`patch`, `minor`, `major` or the version itself. It sets the version in `Cargo.toml` and
`Cargo.lock` and adds an entry to [CHANGELOG.md](../CHANGELOG.md) from the commit subjects since
the last tag (`feat`, `fix`, `perf`, `refactor`, and anything marked `!`).

**2. Review.** Edit the changelog entry for the people who upgrade: say what they have to do, if
anything. Run `./dqdev all`, open a pull request named `chore: release X.Y.Z`, and merge it once CI
is green.

**3. Publish.** On GitHub, under Actions, start the **Release** workflow on `main` with the
version. It refuses unless the version is the one in `Cargo.toml`, has a changelog entry and no
tag, and CI passed on that commit. Then it builds, tries the image, publishes and creates the tag.
If a build fails, nothing is published and no tag exists; fix and start it again.

**4. Check.** Run the published image (`docker run --rm ghcr.io/cetingokhan/dqstream:X.Y.Z
--version`) and verify an archive:

```bash
sha256sum --check --ignore-missing SHA256SUMS
```

```bash
gh attestation verify dqstream-X.Y.Z-linux-amd64.tar.gz --repo cetingokhan/dqstream
```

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

Releases are not replaced: a tag and an image that someone may have pulled stay as they are. Mark
the GitHub release as a pre-release, say what is wrong in its notes, and release a patch.

## Once, before the first release

- [ ] Check that the name is free where it will be published, and record the result.
- [ ] In the repository settings, create the environment `release` and require an approval.
- [ ] After the first publish, make the `dqstream` package public in the package settings.
