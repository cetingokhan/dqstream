# Message formats

Status: **proposal**, 2026-12-22. Of the [roadmap](#roadmap), step 2 is built; no format but JSON
is. DQStream reads JSON only, also with a schema id in front; every other payload is counted in
`records.malformed`.

This page says how other stream processors handle message formats, what we measured, and in which
order DQStream should add them without giving up its [memory rules](providers.md#memory-rules).

## In short

- **Order:** plain text, then Avro with a schema registry, then Protobuf. JSON is done.
- **Approach:** compile the schema and the configured fields into a plan, once per schema, and walk
  the payload with it. Never build a document tree. No project we read does this for all formats.
- **First step:** the interfaces, which are built. They change what the SDK promises, so they came
  before the SDK is published ([#43](https://github.com/cetingokhan/dqstream/issues/43)).
- **Main risk:** not decoding speed but the registry: it brings network calls, failures and
  untrusted schema ids onto the record path.

## Which formats matter

We found no survey that measures which formats Kafka topics use; articles that give percentages
name no source. As a stand-in, this is how many Java files on GitHub mention each Kafka
deserializer (code search, 2026-12-22):

| Deserializer | Files | Stands for |
|---|---|---|
| `StringDeserializer` | 60,416 | Text, and JSON read as text. Inflated: most record keys use it too |
| `JsonDeserializer` | 20,160 | JSON |
| `ByteArrayDeserializer` | 10,384 | Anything, decoded by the application |
| `KafkaAvroDeserializer` | 3,052 | Avro with a schema registry |
| `KafkaProtobufDeserializer` | 467 | Protobuf with a schema registry |
| `KafkaJsonSchemaDeserializer` | 279 | JSON with a schema registry |

This counts public code, not traffic. Companies' private code, where Avro and Protobuf are at home,
is not in it. The order is usable; the ratios are not.

## What others do

Read at the commits linked. "Tree" means that every field of every record is decoded into an owned
value before one is looked at.

| Project | Avro | Protobuf | Schema cache | A record that cannot be read |
|---|---|---|---|---|
| [Vector](https://github.com/vectordotdev/vector/blob/d20d2df3600b838173e647a41ccaf90828bf0d5a/lib/codecs/src/decoding/format/avro.rs) (Rust) | Tree; one fixed schema, the id is cut off and ignored | Tree, descriptor file | None | Error for that record |
| [Arroyo](https://github.com/ArroyoSystems/arroyo/blob/fbf15e9d698b5267b652d37257bc24e8361a7a9c/crates/arroyo-formats/src/avro/de.rs) (Rust) | Tree, then converted to JSON | Tree, then converted to JSON | By id, no limit | Setting: fail or drop |
| [RisingWave](https://github.com/risingwavelabs/risingwave/blob/d2c4cc525371ee41386e1e00c48706fa603b9c7f/src/connector/src/parser/avro/parser.rs) (Rust) | Tree; the writer's schema by id, resolved to the reader's | Tree; one descriptor for all ids | By id, no limit | Skipped, counted, logged at a limited rate |
| [Materialize](https://github.com/MaterializeInc/materialize/blob/2e7259a3103adc0d2545310ba5575971cbca3a30/src/interchange/src/avro/decode.rs) (Rust) | Own fork of the Avro library; visitor that writes straight into a row | Tree; one descriptor, only the first message of a file | By id | Kept apart from passing errors |
| [Redpanda Connect](https://github.com/redpanda-data/connect/blob/1544a83dc26e6b3cf9ed987a02545cc06819a8a3/internal/impl/confluent/processor_schema_registry_decode.go) (Go) | Whole record | Whole record, with a [parser compiled at run time](https://github.com/redpanda-data/connect/blob/1544a83dc26e6b3cf9ed987a02545cc06819a8a3/internal/impl/protobuf/common/decode_hyperpb.go) | By id, dropped after 10 minutes unused | Error for that record |
| [Timeplus Proton](https://github.com/timeplus-io/proton/blob/46d24e8ec61fadbf04914870ceacbb058b3a7cfb/src/Processors/Formats/Impl/AvroRowInputFormat.cpp) (C++) | **Compiled per schema: a read or a skip function for each field** | Not read | By id, no limit | Skips to the next message |
| [Flink](https://github.com/apache/flink/blob/b8fbc86c602802e92a791d2302bd96f6cbf7c5ae/flink-formats/flink-avro-confluent-registry/src/main/java/org/apache/flink/formats/avro/registry/confluent/ConfluentSchemaRegistryCoder.java) (Java) | Writer's schema by id | Not read | In the registry client | The same exception type for bad bytes and for a registry that fails |

### What we take

- **Proton: a plan per schema.** Unwanted fields are skipped, not decoded. This fits us better than
  it fits them, because we read a few fields and never the row.
- **Materialize: two kinds of error.** Its decoder returns "this record is bad" and "try again
  later" separately. We need the same split: the first is `malformed`, the second pauses.
- **Redpanda Connect: one request per missing schema**, with a time limit, and a check that the
  number of message indexes fits the payload before memory is reserved for them.
- **RisingWave: the registry is a choice of its own**, apart from the format. It supports several
  registries, each with its own framing.

### What we avoid

- **Ignoring the schema id in Avro** (Vector). Avro bytes have no field names or types, so the wrong
  schema gives wrong values without an error. Reading the schema from a registry is among
  Vector's most wanted Avro requests
  ([vector#19546](https://github.com/vectordotdev/vector/issues/19546)).
- **Caches without a limit.** The id comes from the payload, so whoever writes to the topic decides
  how many entries there are.
- **Trusting the length.** Arroyo's Avro function reads bytes 0 to 4 without checking that they
  exist. Our lints do not catch this either; fuzzing does.
- **Converting to JSON first**, as Arroyo does: it pays for two trees.

## What we measured

A throwaway prototype, 2026-12-22: Apple M2 Pro, one thread, system allocator, records in memory.
One order of 15 fields with a nested record and a list of 8 items, the same content in each format;
5 fields are read, 2 of them nested. Median of 7 runs of 100,000 records.

| Path | Size | ns per record | Allocations |
|---|---|---|---|
| JSON, our `Extractor` | 1091 B | 981 | 1 |
| JSON, `serde_json::Value` | 1091 B | 3835 | 76 |
| **Avro, plan** (prototype) | 688 B | **407** | **0** |
| Avro, `apache-avro` 0.23 | 688 B | 2645 | 74 |
| **Protobuf, plan** (prototype) | 740 B | **170** | **0** |
| Protobuf, `prost-reflect` 0.16 | 740 B | 2928 | 34 |

- The plan is about 6 times faster than the library for Avro and 17 times for Protobuf, and
  allocates nothing. With the libraries, both formats would be slower than our JSON.
- Protobuf is ahead partly because it says how long each nested message is, so the 8 items are
  skipped at once, and because the prototype checks UTF-8 only in the fields it reads. The Avro
  prototype walks every item and checks all text.
- **Limits:** one record shape, one machine that was not otherwise idle, and no logical types,
  recursive schemas, maps or merged messages tested. It shows the approach is worth building, not
  what the finished decoder will reach.

A finding for correctness: all 688 shortened versions of the Avro record were refused, but **22 of the
740 shortened Protobuf records were accepted**. Protobuf cut between two fields is a valid message.
A low `malformed` count therefore says less for Protobuf than for JSON or Avro, and the
documentation has to say so.

### Libraries

| Library | License | Use |
|---|---|---|
| [`apache-avro`](https://crates.io/crates/apache-avro) 0.23 | Apache-2.0 | **Read schemas with it, not records.** Also the reference in tests |
| [`arrow-avro`](https://crates.io/crates/arrow-avro) 60.2 | Apache-2.0 | No: decodes into Arrow batches, which stay out of the core path |
| [`serde_avro_fast`](https://crates.io/crates/serde_avro_fast) 2.1 | MPL-2.0 | No: the license is not in [deny.toml](../../deny.toml) |
| [`prost-reflect`](https://crates.io/crates/prost-reflect) 0.16 | MIT or Apache-2.0 | **Read descriptors with it, not records.** Also the reference in tests |
| [`regex`](https://crates.io/crates/regex) 1 | MIT or Apache-2.0 | Yes: time grows linearly with the input, whatever the pattern |
| [`csv-core`](https://crates.io/crates/csv-core) 0.1 | Unlicense or MIT | Candidate for delimited text: works without allocating |
| [`schema_registry_converter`](https://crates.io/crates/schema_registry_converter) 6.1 | MIT or Apache-2.0 | To be compared with a small client of our own |

[`buffa`](https://crates.io/crates/buffa) 0.9, a newer Protobuf library, was not examined. Look at it
before the Protobuf step.

## Design

### Format is a property of the source

```yaml ignore
connections:
  registry: { url: "https://registry:8081" }
pipelines:
  - name: orders
    source: { kind: kafka, connection_ref: main, topic: orders, group_id: dq }
    format: { kind: avro, registry: { kind: confluent, connection_ref: registry } } # json when left out
    targets:
      - field: amount
        extract: { mode: path, rule: $.payload.amount }
```

One topic has one format, so it is not repeated for each field. `json_root` keeps working and means
`path` on JSON. A mode that does not fit the format is refused at start. The configuration format
is a contract, so this needs [an issue first](../standards.md#behavior).

### Decoding

- A decoder has the shape of today's `Extractor`: built from the paths, `extract(payload)`, then
  `value(index)`. Text is borrowed from the payload.
- Formats start as a closed set inside the engine. They become an SDK extension point only when
  someone needs one we do not ship; that is easier to add than to take back.
- Avro needs no reader's schema. Paths are looked up in each writer's schema, so a field that an
  older producer did not have is `Missing`. That is what a quality check should see, not a default
  filled in on the way.
- Whatever is left after an Avro record makes it malformed. It is the only sign of a wrong schema.

### When the schema is not known yet

`RecordHandler::record` is synchronous and the payload is only lent, so a schema cannot be fetched
in the middle of a batch. The proposal:

1. The decoder says which schema it needs, and the handler tells the source to **stop**.
2. The source keeps that one record and ends the batch.
3. The engine fetches the schema, builds the plan and polls again. The source starts with the kept
   record.

This costs one copied record per new schema, and nothing for all others. The signal is built:
`RecordHandler::record` answers `Flow::Stop`, and the conformance kit checks that a source keeps
the record. Fetching the schema is not.

| What happens | Behavior |
|---|---|
| Registry down, slow or refusing for now | Pause and retry with backoff, commit nothing. **Never** count as malformed |
| Registry refuses our credentials | Permanent error: stop the pipeline |
| The id does not exist | Malformed. Remember the id for a short time, so that broken records do not become a flood of requests |
| Schema cannot be parsed, or is too large or too deep | Malformed, logged once for each id |
| A configured field is not in the schema | `Missing`, logged once for each schema |
| Cache full | Drop the schema unused for longest. The limit is a setting |

A schema never changes under its id, so entries do not expire.

### Framing

Confluent has two framings, and [reads both](https://github.com/confluentinc/schema-registry/blob/7aa17f241fb0d7c49d17be95d0d7b52943eb9203/schema-serializer/src/main/java/io/confluent/kafka/serializers/schema/id/DualSchemaIdDeserializer.java):
first a header, then the start of the payload.

| Where | Bytes |
|---|---|
| Payload | `0x00`, 4-byte id; for Protobuf, then the message indexes |
| Header `__value_schema_id` | `0x01`, 16-byte GUID; for Protobuf, then the message indexes |

`Record::headers` lends the headers, and Kafka parses them only when one is asked for. None of the
decoders in the table above that we read looks at the header.

JSON written with Confluent's JSON Schema serializer has the same 5 bytes in front. The extractor
skips them, which needs no registry: JSON never starts with a zero byte.

### Values

| Matter | Today | Proposal |
|---|---|---|
| Whole numbers above 2^53 | Exact, as `Integer(i128)`; JSON gives those that fit 64 bits | Every format uses it. Ids are often this large, and a duplicate check must tell them apart |
| Avro `decimal` | - | `Number`, with the loss documented; exact decimals when a check needs them |
| Timestamps | - | The number as stored. Its unit matters to the freshness check ([#34](https://github.com/cetingokhan/dqstream/issues/34)) |
| Enum | - | Its name, as text, borrowed from the plan |
| Bytes | - | A `Bytes` value; never text by guessing |
| Protobuf field without presence | - | Its default value. The sender cannot say "missing", so `null_ratio` cannot see it; documented and warned about at start |
| Record without a payload (a Kafka tombstone) | Malformed | Counted apart. On a compacted topic it is a deletion, not an error |

`Value` is `non_exhaustive`, so a new variant compiles everywhere, but a check that knows only
`Number` quietly ignores whole numbers. This is why it came before the SDK is published. Checks
that need an amount use `Value::as_f64`, which takes both.

## Roadmap

Each step can be released alone and has a gate. A step that misses its gate is not merged.

| Step | Content | Milestone proposed |
|---|---|---|
| **1. See the problem** | Share of unreadable records ([#84](https://github.com/cetingokhan/dqstream/issues/84)); tombstones counted apart | M3 |
| **2. Interfaces** (built) | Stop signal in `RecordHandler`, headers and an optional payload in `Record`, exact integers in `Value`. Skip the 5 bytes of framed JSON | Before [#43](https://github.com/cetingokhan/dqstream/issues/43), in M4 |
| **3. Text** ([#169](https://github.com/cetingokhan/dqstream/issues/169), [#170](https://github.com/cetingokhan/dqstream/issues/170), [#171](https://github.com/cetingokhan/dqstream/issues/171)) | The `format` setting and the decoder seam in the engine, which no other format needs before; `text`: the whole payload as one value; `regex` with named groups; then delimited text | First after v0.1 |
| **4. Avro from a file** ([#172](https://github.com/cetingokhan/dqstream/issues/172)) | Plan and walker with one schema from a file; no network | After v0.1 |
| **5. Schema registry** ([#173](https://github.com/cetingokhan/dqstream/issues/173)) | Client as a provider, cache, failure rules above, both framings; Avro uses it | After v0.1 |
| **6. Protobuf** ([#174](https://github.com/cetingokhan/dqstream/issues/174)) | Descriptor file first, then the registry, message indexes and imports | After v0.1 |
| **7. On demand** ([#175](https://github.com/cetingokhan/dqstream/issues/175), [#176](https://github.com/cetingokhan/dqstream/issues/176)) | AWS Glue, MessagePack, CBOR, Avro single-object encoding | When someone asks |

Step 4 comes before step 5 on purpose: the decoder is proven before failures of the network are
added. A production Avro topic normally needs both.

### Gates

| Principle | Every step from 2 on |
|---|---|
| Performance | JSON does not get slower: `./dqdev bench` before and after, recorded in [decisions](../decisions.md) |
| Performance | No allocation for each record, shown by the [allocation test](../development.md#allocation-tests). The library alternative is measured next to it |
| Memory | Peak memory stays under the limit in CI, also with the schema cache full |
| Correctness | The same values as the reference library on generated schemas and records |
| Stability | A fuzz target for each decoder. Lengths, depth and item counts are limited, zero-size items included |
| Stability | For step 5, tests in which the registry is down, slow, wrong or restarted: no record is lost, and none is called malformed because of it |

## Open questions

1. Are Protobuf text fields that nobody reads checked for UTF-8? JSON has the same question, see
   the entry on malformed records in [decisions](../decisions.md).
2. Which registries besides Confluent's do users have? Many others offer the same interface.
