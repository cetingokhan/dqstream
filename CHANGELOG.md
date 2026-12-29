# Changelog

What changed in each release of DQStream. Versions follow
[Semantic Versioning](https://semver.org/); before 1.0, a minor version may change the
configuration or the results. A release candidate, such as `0.1.0-rc.1`, has an entry of its own,
and the entry of a final version covers everything since the last final version.
`cargo xtask release prepare` adds the entries, see [releasing](docs/releasing.md).

<!-- releases -->

## [0.1.0-rc.3] - 2026-12-29

The third release candidate. It adds two checks for the fields of a record and their types, and
recovers by itself from more problems.

### Upgrading from 0.1.0-rc.2

- A sink that writes to the file or the Kafka topic that its own pipeline reads is refused. Give it
  another one; `dqstream check` says so without reading a record.

What behaves differently:

- A pipeline that stopped is started again while another one runs: after 10 seconds, then with waits
  that double up to 5 minutes. It stayed stopped before. If no pipeline is running, the program
  still exits with code 1. A wrong password is tried again in the same way, which matters where
  failed logins lock an account.
- One failed authentication does not stop a Kafka source any more, because a broker that restarts
  can cause it. The source stops after two refusals 5 to 90 seconds apart.
- A file source whose input was replaced or cut short is reported as `retrying`, and the log says
  why. It stayed `running` before.

For providers, the SDK has new methods, all with a default, so an existing provider still builds:
`RecordCheck::object`, `Source::reads_from` and `Output::writes_to`.

### Added

- checks: `value_type` for the type of a field, and `schema_drift` for fields that are missing or
  that nobody listed (#223)
- a comparison with Flink, Arroyo, Stream DaQ and Deequ, and the tool to repeat it (#213)

### Fixed

- start stopped pipelines again and notice a replaced input (#218)

### Changed

- the container image is built on a newer Debian base image (#222)

## [0.1.0-rc.2] - 2026-12-24

The second release candidate, and the first with a Helm chart and with an archive for macOS.
There is no macOS archive for Apple silicon (`arm64`) yet; the container image runs there.

### Upgrading from 0.1.0-rc.1

A pipeline file that was accepted before may now be refused; `dqstream check` says so without
reading a record.

- A tag (`!name`) on a key, or on a map or list of a fixed shape such as `source`, is refused. It
  was ignored before. A duplicate key is refused too.
- A number with a leading zero, such as `007`, is read as a number. Quote it where a setting
  expects text, such as `group_id`.
- Two parts that write the same file, or a `position_file` that is the source's own input, are
  refused.

What behaves differently:

- Whole numbers that fit 64 bits are kept exact, so `duplicate_ratio` tells apart ids above 2^53
  that it took for equal before, and the values listed in `violations` are no longer rounded.
- JSON with the 5 bytes of a schema registry in front is read instead of being counted as
  malformed.
- `/readyz` reports `retrying` after three failed commits in a row.

For providers, the SDK interfaces changed in ways that break a build: `Value` has `Integer(i128)`,
`Record` is built with `Record::new` and its payload is optional, and `RecordHandler::record`
answers `Flow`.

### Added

- a Helm chart with a demo (#183)
- an archive for macOS on Intel, and a quickstart (#196)
- `dqstream profile` proposes a pipeline and a baseline from a sample (#195)
- checks: `psi_drift` against a baseline file (#167), `rule` over several fields of a record
  (#193), and `unreadable_ratio` (#194)
- an HTTP sink and notifier (#187)
- a memory budget that the settings are checked against before the start (#188)
- a sink can publish only failed or problem results (#166)
- SDK interfaces for more message formats, and custom builds (#177)

### Fixed

- sync a new results file's folder, stand by while saving, keep lanes and idle clocks right (#189)
- refuse shared files, report failing commits and cover lost lanes (#178)

### Changed

- the pipeline file is read with `oneyaml` (#186)
- checks of several fields do not slow down the path of every record (#197)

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
- stop at the first poll if the `position_file` cannot be written, refuse a topic that starts with
  `^`, and keep the values of settings out of debug output (#128)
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
