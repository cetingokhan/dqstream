# Kafka provider

Reads records from a Kafka topic and writes results to one. It is part of the `dqstream` binary.

## Source: `kafka`

```yaml
source:
  kind: kafka
  connection: "localhost:9092"
  topic: orders
  group_id: dqstream-orders
```

| Key | Required | Meaning |
|---|---|---|
| `connection` | yes | Bootstrap servers, for example `b1:9092,b2:9092` |
| `topic` | yes | The topic to read |
| `group_id` | yes | The consumer group. Offsets are committed under this name |
| `security` | no | [TLS and SASL](#tls-and-sasl); a plaintext connection when not set |

A partition is one [lane](../../../docs/glossary.md), and the position of a record is its offset. A group that has no
committed offset starts at the earliest record of the topic.

### When partitions move

The group moves partitions when an instance joins or leaves it, and when partitions are added to
the topic. An instance that is silent for too long drops out of the group, and two instances that
overlap during a restart move partitions too. An instance drops what is taken away from it:

- Its open window, and completed windows that are not published yet, are neither published nor
  committed, and it is not closed as idle.
- Whoever reads the partition next, the same instance included, starts after the last committed
  offset and with a new window. Nothing is lost.

Every rebalance takes all partitions away from every instance and gives them out again (the
`range` and `roundrobin` assignment), so an instance also starts the windows of partitions it
keeps again, by reading their records once more. `count` and `duration` windows come out as they
would have; an `idle` window can cover different records.

### When the brokers are gone

The source logs the error and tries again, waiting 0.5 seconds, then twice as long each time up
to 30 seconds, until a read works. A consumer that is not polled while the brokers refuse
connections queues one error for every attempt, hundreds in half a minute. A poll treats them as
one: it reports the first, skips the rest, and still hands over a record that is behind them. So
reading goes on at the first poll after the brokers are back and the group is joined again, that
is within one wait of 30 seconds plus the time the client needs to reconnect and rejoin; it does
not depend on how long the brokers were away. The same holds while a commit or a publish waits
and the consumer is only kept in its group. Permanent errors still stop the
pipeline, as [below](#when-the-pipeline-stops).

### Brokers on another machine

A source reads over one connection to each broker. How much a broker sends before it hears back is
limited by its setting `socket.send.buffer.bytes`, 100 KiB by default, so one connection gets slower
as the round trip gets longer. With a round trip of 0.5 ms it carried about 320 MB/s in our
measurement, where the same connection needs 320 MB/s for 300,000 records/s of 1 KiB. If you run
the brokers and expect more than about 200 MB/s from one of them, let the operating system choose:

```properties
# server.properties of each broker; takes effect after a restart
socket.send.buffer.bytes=-1
```

With it, one source kept up with 500,000 records/s at the same round trip. Without it, a source that
falls behind can stay behind: each fetch then brings 1 MiB of a partition, the last batch in it is cut
off, and the client throws that part away and fetches it again. With batches of about 0.6 MB that was
43% of what arrived. The measurements are in [decisions](../../../docs/decisions.md).

## Output: `kafka`

Writes one message per result, in the format of the
[result contract](../../../docs/contracts.md). The message key is `pipeline/lane`, so the results
of a partition stay in order.

```yaml
sinks:
  - kind: kafka
    connection: "localhost:9092"
    topic: dqstream-orders-results
```

| Key | Required | Meaning |
|---|---|---|
| `connection` | yes | Bootstrap servers |
| `topic` | yes | The topic the results are written to |
| `security` | no | [TLS and SASL](#tls-and-sasl); a plaintext connection when not set |

## TLS and SASL

The source and each sink take a `security` key:

```yaml
sinks:
  - kind: kafka
    connection: "broker.example.com:9093"
    topic: dqstream-orders-results
    security:
      protocol: sasl_ssl
      mechanism: SCRAM-SHA-512
      username: dqstream
      password: ${KAFKA_PASSWORD}
```

`${KAFKA_PASSWORD}` is taken from the environment, so the file holds no secret; see
[variables](../../../docs/running.md#secrets-and-variables). To write the brokers and `security`
once for several sources and sinks, declare a
[named connection](../../../docs/running.md#named-connections).

| Key | Meaning |
|---|---|
| `protocol` | `plaintext` (the default), `ssl`, `sasl_plaintext` or `sasl_ssl` |
| `mechanism` | With `sasl_`: `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512` |
| `username`, `password` | With `sasl_`: the credentials |
| `ca_file` | PEM certificates that sign the brokers' certificate; the system's when not set |
| `certificate_file`, `key_file` | PEM certificate and key of this client, for mutual TLS |
| `key_password` | Passphrase of `key_file`, if it has one |

The brokers' certificate has to name the host that is connected to. Use `PLAIN` only with
`sasl_ssl`: otherwise the password crosses the network in plain text.

## When the pipeline stops

Most errors are tried again. These stop the pipeline, with a message that names the topic; it is
[started again](../../../docs/running.md#when-a-pipeline-stops) after a wait:

- **The source or the sink is refused:** authentication or authorization fails. Both stop when
  authentication is refused twice, 5 to 90 seconds apart, for the sink with no result delivered in
  between, so that one failure during a rolling restart or a change of password does not stop
  them. The source counts the refusals of all brokers together, also while records arrive from one
  of them. The Kafka client reports a refusal that goes on only about every 30 seconds: a wrong
  password stops the pipeline after up to two minutes of trying. A sink publishes nothing before its first window completes, so the pipeline runs
  until then. A TLS connection that cannot be set up, for example because the brokers'
  certificate is not trusted, is tried again. A client certificate that the brokers reject arrives
  as a TLS error and is tried again too.
- **The topic of the source or the sink is gone:** the brokers say that they do not know it. They
  are asked again 30 seconds later, and once more 10 seconds after that, and both times still do
  not. A topic that was just created, or whose leader is changing, is therefore not given up. The
  Kafka client itself reports a deletion only after about 30 seconds, so a deleted topic stops the
  pipeline about a minute and a half after it is deleted.

A topic has to exist, then, within 40 seconds of the pipeline first needing it: a source needs
its topic at the start, a sink when it has its first results. A broker that creates topics
automatically (`auto.create.topics.enable`) creates a missing or deleted result topic again, with
its default settings, and the pipeline goes on. It does not create a source topic for DQStream.

## Guarantees and limits

- The source and the sink pass the SDK's [conformance
  kit](../../../docs/writing-a-check.md#the-conformance-kit), on a broker that runs inside the
  test. Its error cases are settings that are refused when the source or sink is built (a topic
  that is a pattern, incomplete SASL) and, for the source, a consumer group that the broker
  refuses. A transient failure, and a sink that cannot publish, are not in the kit: the
  provider's own tests and `./dqdev it` cover them.
- Offsets are committed only after their results are published, so delivery is at-least-once.
  Remove duplicates by the result's `id`.
- The producer is idempotent and waits for all in-sync replicas. A result that is not delivered
  within 30 seconds counts as not published, and is tried again.
- A large batch of results is sent in groups of at most 4 MiB, each delivered before the next
  one is sent. After a failure the whole batch is sent again, so results that had arrived are
  written twice.
- A batch is sent to its end once it has begun. A partition that is taken away is looked at
  before each attempt, and a request to shut down after a failed one; neither is looked at
  between the groups of a batch.
  Only a batch of more than 4 MiB has more than one group. A group that is not delivered within
  30 seconds fails the batch at once, so shutting down waits at most that long on a cluster that
  is failing; on one that is only slow, it waits until the last group is delivered. If the
  process is stopped before that, nothing is committed and the windows are read and published
  again. A consumer of the result topic can see a result of a partition that was taken away
  after the results that its new owner published, and an older window after a newer one; the
  `id` and the window's positions tell them apart.
- While results cannot be published, the consumer pauses its partitions and stays in its group.
- While a commit waits for the brokers for more than a second, the consumer pauses its partitions and
  stays in its group in the same way, so that a lost connection does not keep it from hearing of a
  rebalance.
- A partition that moves while its results are being published can get them written twice, with
  the same `id`, or, for an `idle` window, two results whose offsets overlap. The same happens
  when an instance learns only afterwards that it had dropped out of the group.
- The cooperative assignment and static membership are not supported.
- A failed authentication or authorization, and a topic that is gone, [stop the
  pipeline](#when-the-pipeline-stops).
- Connections are plaintext unless `security` says otherwise. Kerberos and OAuth are not
  supported.
- The source asks the client library to read ahead 16 MiB. The library may go beyond that by what
  one fetch brings in (1 MiB per partition, 16 MiB in all), so with many partitions and a group that
  is behind, plan for more. Keys, headers and what the library notes for each message come on top,
  so with very small records it holds more than these figures.
- [Several workers](../../../docs/running.md#several-workers) of a pipeline can share the topic. Each is
  a consumer of the same group and reads ahead 16 MiB divided by their number, but at least 4 MiB. A
  worker that gets no partition, because the group has more consumers than the topic has partitions,
  is logged as a warning.
- The topic is one name. A name that starts with `^`, which the client library takes as a
  pattern, is refused.
