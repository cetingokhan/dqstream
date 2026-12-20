# Changelog

What changed in each release of DQStream. Versions follow
[Semantic Versioning](https://semver.org/); before 1.0, a minor version may change the
configuration or the results. A release candidate, such as `0.1.0-rc.1`, has an entry of its own,
and the entry of a final version covers everything since the last final version.
`cargo xtask release prepare` adds the entries, see [releasing](docs/releasing.md).

<!-- releases -->

## [0.1.0-rc.1] - 2026-12-21

The first release candidate of DQStream. There is nothing to migrate from. The configuration and
the format of the results are described in the documentation, and before 1.0 a minor version may
change them.

### Added

- Kafka source and Kafka result sink; positions are committed only after the results are stored, so
  a restart reads again at worst (#55, #59)
- windows by number of records or by time, one for each partition, with results that carry a
  deterministic ID (#59)
- checks `null_ratio`, `duplicate_ratio`, `text_pattern` and `numeric_statistics`, the records that
  break a rule listed in the result, and an alert after N failing windows in a row (#56, #98, #100,
  #116, #134)
- file source and file output (#58)
- several sinks per pipeline, optional sinks, and the notifier interface (#28, #133)
- named connections, TLS and SASL, and values of variables kept out of logs and refusals (#111)
- health probes and what a production installation needs from the program (#68)
- a provider SDK with a conformance kit, a guide for writing a check, and a benchmark driver with
  the first published results (#55, #58, #96, #130)

### Fixed

- keep the results on the home page a table on narrow screens (#145)
- skip the read errors queued while the broker was away (#143)
- keep serving the consumer while a commit waits for a lost broker (#141)
- findings of the second whole-project review (#128)
- stop when the Kafka sink is refused or a topic is gone (#115)
- require window_size with window_duration (#112)
- drop the windows of partitions that are taken away (#99)
- fail when no pipeline is left, and other review findings (#57)

### Changed

- forget the oldest alert windows in constant time, and bound all of them together (#160)
- write the Kafka result messages into reused buffers (#155)
- coalesce commits by time (#149)
- file source reads in large blocks (#150)
- hash the shared prefix of result IDs once per window (#151)
- send results without lingering (#147)
- lighter key lookup and duplicate set, and an archive of comparisons (#140)
