# Quickstart

From nothing to the first result on a Kafka topic of your own, in about ten minutes. DQStream reads
the topic with a consumer group of its own and writes the results to a file next to you. It
writes nothing to your topic.

You need a topic with JSON objects, and Docker. Without a topic at hand, start [the
demo](#without-a-topic-of-your-own) first.

## 1. Get the program

In an empty folder, give the image a short name for the commands below. Take the newest version from
the [releases](https://github.com/cetingokhan/dqstream/releases); `profile`, which this page uses, is
in `0.1.0-rc.2` and later:

```bash
docker pull ghcr.io/cetingokhan/dqstream:X.Y.Z && docker tag ghcr.io/cetingokhan/dqstream:X.Y.Z dqstream
```

To try what is not released yet, build the image from the sources instead, which takes several
minutes: `docker build -t dqstream https://github.com/cetingokhan/dqstream.git`.

Then make a shell function that runs it in the current folder, as you:

```bash
dqstream() { docker run --rm -it --user "$(id -u):$(id -g)" -v "$PWD:/work" -w /work -e DQSTREAM_PIPELINES_PATH=profile/pipelines.yaml dqstream "$@"; }
```

A [binary](running.md#installing) for Linux or a Mac works as well. It needs no function, only the
place of the pipeline file:

```bash
export DQSTREAM_PIPELINES_PATH=profile/pipelines.yaml
```

## 2. Say what to read

Write `source.yaml` with your brokers and topic. The group must be one that nothing else uses:

```text
kind: kafka
connection: broker.example.com:9092
topic: orders
group_id: dqstream-quickstart
```

For TLS or a password, add [`security`](../providers/kafka/docs/index.md#tls-and-sasl).

## 3. Let it propose a pipeline

```bash
dqstream profile source.yaml
```

It reads up to 10,000 records, for at most a minute, says what it found, and writes a pipeline file
and, if there were enough numbers, a baseline:

```text
4613 records read from 'orders', 0 of them not valid JSON
  id: text, missing or null in 0; null_ratio
  payload.amount: number, missing or null in 227; null_ratio, psi_drift
  payload.currency: text, missing or null in 0; null_ratio
Baseline: profile/baseline.json
Pipeline: profile/pipelines.yaml
```

Open `profile/pipelines.yaml` and read the thresholds: they follow what these records had. Delete the
fields you do not care about. [What it proposes, and what it cannot know](running.md#proposing-a-pipeline).

## 4. Run it

```bash
dqstream check
```

```bash
dqstream
```

It reads the topic from its beginning and goes on with new records until Ctrl+C. The results are in
`results.ndjson`, one line for each check and window: 1,000 records of a
partition, those of five minutes if they are fewer, or what there is when none came for a minute.

```bash
tail -n 1 results.ndjson
```

`status` says how the check went, `message` why, and `observed` and `threshold` with which numbers.
[Every field of a result](contracts.md).

## Where to go from here

- A condition between fields, such as `amount <= limit`: the
  [`rule` check](../providers/standard/docs/index.md#record-check-rule).
- Results to a Kafka topic or an HTTP address instead of a file: [sinks](running.md#several-sinks-and-notifiers).
- To keep it running: [installing](running.md#installing) on Kubernetes or a Linux server.

To remove the trial, delete the folder and, on the brokers, the group `dqstream-quickstart`.

## Without a topic of your own

The repository has a demo that publishes orders to a Kafka on your machine:

```bash
git clone https://github.com/cetingokhan/dqstream.git && cd dqstream && ./dqdev demo
```

It publishes 5 records a second, so a window is complete after five minutes, and a baseline needs
500 of them. Its brokers are `localhost:9092`. A container reaches them only if it uses the network
of the machine: add `--network host` to the function in step 1. With Docker Desktop this has to be
[switched on](https://docs.docker.com/engine/network/drivers/host/#docker-desktop). `./dqdev demo-down`
removes the demo.

## If it does not work

| What you see | What it means |
|---|---|
| `no record arrived from 'orders'` after a minute | The topic is empty, or another program with the same `group_id` has read or holds it. Take another group |
| `Connection refused`, `Failed to resolve` | The brokers cannot be reached from the container. The address has to be one that the brokers also give out themselves (`advertised.listeners`) |
| `none of the … records … is a JSON object` | The topic has another format, such as Avro. Only JSON [is read](contracts.md) today |
| `'profile/pipelines.yaml' exists already` | A profile never overwrites a file. Delete the folder, or add `--output second` |
| `status` is `error`, `fewer than the 500 needed` | The window had too few numbers to compare with the baseline. Give it more time or records, or lower `min_samples` |
| Nothing in `results.ndjson` | No window is complete yet. On a topic with few records, the first one takes five minutes |
