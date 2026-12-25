# A starting point for a Redis Streams provider

**Not a working provider yet.** DQStream does not build, test or ship this crate. It is here for
whoever takes on [the issue](https://github.com/cetingokhan/dqstream/issues/219), where the open
questions are. Copy it, change it, or start over.

## What is here

[`src/lib.rs`](src/lib.rs) has a provider with one source, `kind: redis`:

| DQStream | Here |
|---|---|
| Lane | One stream key, always lane 0 |
| Position | The entry ID, `<ms>-<seq>`, as one 128-bit number |
| `poll` | `XREAD` after the last entry that was read |
| `commit` | `SET` of the entry ID in a key of its own |

```yaml
source:
  kind: redis
  config:
    connection: "${REDIS_URL}"
    stream: orders
    field: data                      # the field of an entry that holds the JSON document
    position_key: dqstream:orders    # one for each pipeline
```

## What is missing

- [ ] The decisions in the issue, such as how to commit and which client library to use
- [ ] The output, which writes results with `XADD`, and `reads_from` with `writes_to`
- [ ] Entries that were trimmed before they were read: today they are skipped in silence
- [ ] A limit in bytes for what is read ahead, and `memory_bound`
- [ ] TLS, without a second TLS library
- [ ] Tests with the [conformance kit](../../docs/writing-a-check.md#the-conformance-kit), and
  against a real server
- [ ] Documentation in `providers/redis/docs/index.md`

## Try it

It is a workspace of its own, so run Cargo in this folder:

```bash
cd examples/provider-redis && cargo test
```

When it is ready, move it to `providers/redis` and follow
[a provider of your own](../../docs/writing-a-check.md#a-provider-of-your-own).
