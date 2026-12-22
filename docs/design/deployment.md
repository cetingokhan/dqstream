# Design: packaging and deployment

Status: 2026-12-17. The image, the archive, the systemd unit, the release process and the
Helm chart are **built**. `0.1.0-rc.1` is released, without a chart. It details M4 of the
[project plan](../projectplan.en.md).

## Goal

Install a released DQStream on a server or a Kubernetes cluster with one command, without a Rust
toolchain, and be able to tell which source the running program was built from.

## What other Rust projects offer

| | [Apache Iggy](https://iggy.apache.org/downloads/) | [Vector](https://vector.dev/docs/setup/installation/) |
|---|---|---|
| Container images | Docker Hub, `amd64` and `arm64`, an `edge` tag from the main branch | Docker Hub and GHCR, several base images |
| Helm chart | Yes | Yes, in its own repository |
| Binaries | None; the official release is signed source | Static and `glibc` builds |
| deb, rpm, install script | None | Yes, and a systemd unit |

Iggy is the closer model for a young project: few channels, each built by the release workflow.
Unlike Iggy, DQStream has no foundation mirrors and does not ask users to build from source, so it
also offers binaries.

## Channels

| Order | Artifact | Where | For |
|---|---|---|---|
| 1 | Container image, `amd64` and `arm64` | `ghcr.io/cetingokhan/dqstream` | containers, and the base of the chart |
| 2 | Helm chart | `oci://ghcr.io/cetingokhan/charts/dqstream` | Kubernetes |
| 3 | `tar.gz` with the binary, example configuration and a systemd unit | GitHub Releases | servers without containers |
| Later | deb and rpm | GitHub Releases | only when users ask |

- The image is Debian slim with a non-root user. The binary is built on AlmaLinux 9, so the
  same one runs from glibc 2.34 on; Vector
  [advises against `musl`](https://vector.dev/docs/setup/installation/) for multi-threaded use.
- The base images are pinned by digest and moved by Dependabot pull requests, which CI builds and
  tries. A published image is never rebuilt; a fix in a base image is a patch release. See
  [releasing](../releasing.md#base-images).
- An OCI chart needs no chart index to host.
- Providers are compiled in ([rule](../standards.md#extension-model)), so the published
  artifacts hold the official providers. Someone with their own provider builds an image and
  points the chart at it.
- macOS binaries are not built yet.

## Releases

Publishing is its own process, started by hand: see [releasing](../releasing.md). There is no
image of the main branch and no `latest`, so what runs somewhere is always a version somebody
decided on. A release candidate (`0.1.0-rc.1`) is published like a release, to try the publishing
before the final version, and has only its own image tag. The chart has the version of the release
it installs: one number to choose, at the price that a fix of the chart alone needs a patch release.

## Helm chart

It lives in `deploy/helm/dqstream`, so a change of the configuration and of the chart is one pull
request. The [Package](../../.github/workflows/package.yml) workflow lints it and installs it, with
the image it just built, into a throwaway cluster ([helm-test.sh](../../deploy/helm-test.sh)).

| Object | Choice | Why |
|---|---|---|
| `Deployment` | one replica, `Recreate` | v0.1 runs a single instance |
| `ConfigMap` | `pipelines.yaml` as text from the values, with a checksum annotation; or one of your own | a changed pipeline restarts the pod; text keeps numbers and `${NAME}` as written |
| `Secret` | referred to, never created from plain values | Kafka credentials |
| Security context | non-root, read-only root file system, no capabilities | |
| Volume | only for the file source, the file output and the [state file](../running.md#the-state-file) | the Kafka source keeps its position in Kafka |

`demo.enabled` adds what the [demo stack](../../docker-compose.yml) has: one Kafka broker, Kafka
UI, a publisher and a subscriber, each in a pod of its own. The publisher and the subscriber are
the console tools of the Kafka image, so the demo needs no image that DQStream would have to
publish; the orders are simpler than those of `tools/kafka_publisher`.

## What the program needed first

| Need | Now |
|---|---|
| Secured Kafka clusters | [TLS and SASL](../../providers/kafka/docs/index.md#tls-and-sasl) |
| No passwords in a `ConfigMap` | [`${NAME}`](../running.md#secrets-and-variables) in source, sink and notifier settings |
| Probes | [`/livez` and `/readyz`](../running.md#health) |
| Validating before a rollout | [`dqstream check`](../running.md#command-line) |

So the chart can use a liveness probe on `/livez`, a readiness probe on `/readyz` and a
`Secret` as environment variables. v0.1 is meant to run as one instance, hence one replica.

## Order of work

1. Done: image, archive, systemd unit, release workflow with a dry run and release candidates.
2. Done: `v0.1.0-rc.1`, the first run of the steps that publish.
3. Done: the Helm chart, tested in CI, and added to the release.
4. The next release candidate, which publishes the chart for the first time, then `v0.1.0`.
