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

## Guarantees and limits

- Offsets are committed only after their results are published, so delivery is at-least-once.
  Remove duplicates by the result's `id`.
- The producer is idempotent and waits for all in-sync replicas. A result that is not delivered
  within 30 seconds counts as not published, and is tried again.
- While results cannot be published, the consumer pauses its partitions and stays in its group.
- An authorization or authentication failure stops the pipeline. Other errors are tried again.
- Connections are plaintext: TLS and SASL are not implemented.
- The source reads ahead at most 16 MiB.
