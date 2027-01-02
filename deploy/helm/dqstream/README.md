# DQStream Helm chart

Installs [DQStream](https://github.com/cetingokhan/dqstream), a data quality and drift monitor for
data streams, on Kubernetes 1.25 or newer: one instance, running the pipelines you give it.

## Install

Write a [pipeline file](https://cetingokhan.github.io/dqstream/docs/running.html), then:

```bash
helm install dqstream oci://ghcr.io/cetingokhan/charts/dqstream --version <version> --set-file pipelineFile=pipelines.yaml
```

The version of the chart is the version of the DQStream it installs.

## Demo

Everything needed to see DQStream work, in a namespace of its own:

```bash
helm install demo oci://ghcr.io/cetingokhan/charts/dqstream --version <version> --set demo.enabled=true --namespace dqstream-demo --create-namespace
```

It runs DQStream and, each in a pod of its own, a Kafka broker, [Kafka
UI](https://github.com/provectus/kafka-ui), a publisher of test orders and a subscriber that prints
the results. About 1.5 GB of free memory is enough. Follow the results and open the UI with the
commands that `helm install` prints:

```bash
kubectl --namespace dqstream-demo logs --follow deployment/demo-dqstream-demo-subscriber
```

```bash
kubectl --namespace dqstream-demo port-forward service/demo-dqstream-demo-ui 8080
```

The demo checks that at most 5% of the orders lack an `amount`, over windows of 50 orders. Raise
`demo.publisher.nullPercent` to see it fail. It is not for real data: the broker and the UI have no
authentication, and nothing is kept. Remove it with `helm uninstall demo --namespace
dqstream-demo`.

## Passwords

The pipeline file goes into a `ConfigMap`, so write `${NAME}` in it, keep the value in a `Secret`
and give it to the container:

```bash
kubectl create secret generic dqstream-kafka --from-env-file=dqstream.env
```

```yaml
envFrom:
  - secretRef:
      name: dqstream-kafka
```

## State on disk

A pipeline with a `state_file`, a `position_file` or a file output needs a volume:
`--set persistence.enabled=true`. It is mounted at `/var/lib/dqstream`, the working directory, so
relative paths end up on it. Uninstalling the chart deletes a claim that the chart created; use
`persistence.existingClaim` to keep the state.

## Values

| Value | Default | Meaning |
|---|---|---|
| `demo.enabled` | `false` | The [demo](#demo) |
| `pipelineFile` | | The pipeline file as text. This or `existingConfigMap` is required, except in the demo |
| `existingConfigMap` | | A `ConfigMap` with the key `pipelines.yaml` |
| `env`, `envFrom` | `[]` | Environment variables, such as passwords |
| `image.repository`, `image.tag`, `image.digest` | the official image of this version | Another image, such as [your own build](https://cetingokhan.github.io/dqstream/docs/building.html) |
| `persistence.*` | disabled | The volume for state |
| `extraVolumes`, `extraVolumeMounts` | `[]` | Baseline files, CA certificates |
| `resources` | requests 100m CPU, 64Mi | No limits are set |

[values.yaml](values.yaml) lists every value. A value it does not know is refused.

## Probes

`/livez` is the liveness probe and `/readyz` the readiness probe, so the pod is ready only while
every pipeline is running. There is no `Service`: the endpoint has no authentication.

The chart has no value for [metrics](../../../docs/running.md#metrics) yet. Setting
`DQSTREAM_METRICS_ADDRESS` with the `env` value serves them; nothing in the chart tells
Prometheus to collect them.
