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

## Output: `kafka`

Writes one message per result, in the format of the
[result contract](../../../docs/contracts.md). The message key is `pipeline/lane`, so the results
of a partition stay in order.

```yaml
sink:
  kind: kafka
  connection: "localhost:9092"
  topic: dqstream-orders-results
```

| Key | Required | Meaning |
|---|---|---|
| `connection` | yes | Bootstrap servers |
| `topic` | yes | The topic the results are written to |
| `security` | no | [TLS and SASL](#tls-and-sasl); a plaintext connection when not set |

## TLS and SASL

The source and the sink each take a `security` key:

```yaml
sink:
  kind: kafka
  connection: "broker.example.com:9093"
  topic: dqstream-orders-results
  security:
    protocol: sasl_ssl
    mechanism: SCRAM-SHA-512
    username: dqstream
    password: ${KAFKA_PASSWORD}
```

`${KAFKA_PASSWORD}` is taken from the environment, so the file holds no secret; see
[variables](../../../docs/running.md#secrets-and-variables).

| Key | Meaning |
|---|---|
| `protocol` | `plaintext` (the default), `ssl`, `sasl_plaintext` or `sasl_ssl` |
| `mechanism` | With `sasl_`: `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512` |
| `username`, `password` | With `sasl_`: the credentials |
| `ca_file` | PEM certificates that sign the brokers' certificate; the system's when not set |
| `certificate_file`, `key_file` | PEM certificate and key of this client, for mutual TLS |
| `key_password` | Passphrase of `key_file`, if it has one |

The brokers' certificate has to name the host that is connected to. Use `PLAIN` only with
`sasl_ssl`: otherwise the password crosses the network as it is.

## Guarantees and limits

- Offsets are committed only after their results are published, so delivery is at-least-once.
  Remove duplicates by the result's `id`.
- The producer is idempotent and waits for all in-sync replicas. A result that is not delivered
  within 30 seconds counts as not published, and is tried again.
- A large batch of results is sent in groups of at most 4 MiB, each delivered before the next
  one is sent. After a failure the whole batch is sent again, so results that had arrived are
  written twice.
- While results cannot be published, the consumer pauses its partitions and stays in its group.
- An authorization or authentication failure stops the pipeline. Other errors are tried again.
- Connections are plaintext unless `security` says otherwise. Kerberos and OAuth are not
  supported.
- The source reads ahead at most 16 MiB.
