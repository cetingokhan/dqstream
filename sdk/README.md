# dqstream_sdk

The interfaces between [DQStream](https://github.com/cetingokhan/dqstream), a data quality engine
for streams, and its providers. Implement one of these traits to add:

| Trait | Adds |
|---|---|
| `Check` | a data quality rule over a window of records |
| `RecordCheck` | the same over several fields of each record |
| `Source` | a stream to read |
| `Output` | a place for results |
| `Notifier` | someone to tell about alerts |

A provider is compiled into the binary; DQStream never loads code at run time. This crate knows no
broker and needs no async runtime.

- [Writing a check or a provider](https://cetingokhan.github.io/dqstream/writing-a-check.html)
- [Building a DQStream with your provider](https://cetingokhan.github.io/dqstream/building.html)
- [A complete example](https://github.com/cetingokhan/dqstream/tree/main/examples/custom-build)

The cargo feature `conformance` adds the test kit that every source, output and check has to pass.
Switch it on in your `[dev-dependencies]` only.

## Versions

The SDK has the version of the DQStream it belongs to. **Before 1.0, a minor version may change the
interfaces**, and a patch does not: `dqstream_sdk = "0.1"` takes the patches of 0.1 and nothing
later. See the
[version policy](https://cetingokhan.github.io/dqstream/releasing.html#the-sdk).

Licensed under the Apache License, Version 2.0.
