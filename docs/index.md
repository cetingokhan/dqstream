# DQStream

A memory-efficient data quality and drift monitor for streaming data, written in Rust.

DQStream is in early development. [What works today](../README.md#what-works-today) lists
what you can use now, and the [project plan](projectplan.en.md) what comes next.

## Start here

| You want to | Read |
|---|---|
| Try it on a stream of your own | [Quickstart](quickstart.md) |
| Install and run it | [Running DQStream](running.md) |
| Configure a pipeline | [Configuration](../README.md#configuration) |
| Choose checks, or use files and HTTP | [Standard provider](../providers/standard/docs/index.md) |
| Connect a stream broker | [Kafka provider](../providers/kafka/docs/index.md), the first one; others [are planned](../README.md#providers) |
| Notice when a field's distribution drifts | [Detecting drift](drift.md) |
| Notice when fields are missing, new or of another type | [`schema_drift`](../providers/standard/docs/index.md#record-check-schema_drift) and [`value_type`](../providers/standard/docs/index.md#check-value_type) |
| Use its results | [Result and configuration contracts](contracts.md) |
| Know what a word means here, such as lane | [Terms](glossary.md) |
| Add a check or a provider | [Writing a check or a provider](writing-a-check.md) |
| Build a DQStream with a provider of my own | [Building your own DQStream](building.md) |
| Contribute | [Contributing](../CONTRIBUTING.md) and the [development guide](development.md) |
