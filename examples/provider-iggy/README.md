# A starting point for an Apache Iggy provider

**Not a working provider yet.** DQStream does not build, test or ship this crate. It is here for
whoever takes on the Iggy issues, starting with
[the design](https://github.com/cetingokhan/dqstream/issues/45). Copy it, change it, or start over.

It reads with the Iggy client, as the Kafka provider does with its own. The issues also consider a
plugin for the Iggy connector runtime; this code does not settle that.

## What is here

[`src/lib.rs`](src/lib.rs) has a provider with one source, `kind: iggy`:

| DQStream | Here |
|---|---|
| Lane | A partition of the topic |
| Position | The offset of the message |
| `poll` | Asks the partitions in turn, from the offset after the last message that was read |
| `commit` | Stores the offset of each partition on the server, under the name of the consumer |

```yaml
source:
  kind: iggy
  config:
    connection: "${IGGY_URL}"    # iggy://user:password@localhost:8090
    stream: shop
    topic: orders
    consumer: dqstream-orders    # one for each pipeline
```

## What is missing

- [ ] The design: client or connector plugin, and the version of the client
- [ ] The output, and `reads_from` with `writes_to`
- [ ] Partitions that are added while it runs: today they are seen only after a restart
- [ ] Messages that were deleted before they were read: today they are skipped in silence
- [ ] Whether a request that is cancelled halfway leaves the connection usable, and what happens
  when the server restarts
- [ ] Headers of a message, and `memory_bound`
- [ ] The dependencies: the client brings HTTP, QUIC and a second TLS library with it
- [ ] Tests with the [conformance kit](../../docs/writing-a-check.md#the-conformance-kit), and
  against a real server
- [ ] Documentation in `providers/iggy/docs/index.md`

## Try it

It is a workspace of its own, so run Cargo in this folder:

```bash
cd examples/provider-iggy && cargo check
```

When it is ready, move it to `providers/iggy` and follow
[a provider of your own](../../docs/writing-a-check.md#a-provider-of-your-own).
