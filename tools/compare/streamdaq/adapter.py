# Licensed under the Apache License, Version 2.0
# See LICENSE file for details.

"""Makes Stream DaQ check a Kafka topic in windows of time and publish results in DQStream's format.

Stream DaQ measures; a small function at the end turns what it measured into our result messages.
"""

import hashlib
import json
import multiprocessing
import os
import sys
from datetime import UTC, datetime

import pathway as pw
from streamdaq.checks import WindowDataQualityCheck
from streamdaq.custom import measure
from streamdaq.measures import (
    Count,
    DistinctCount,
    Max,
    Min,
    MissingCount,
    MissingFraction,
    RegexFraction,
)
from streamdaq.sessions import Session
from streamdaq.tasks import Task

STATISTICS = ("minimum", "maximum", "mean", "sum", "standard_deviation")


def numeric_statistics(column):
    """A measure of our own: Stream DaQ's Mean, Sum and StandardDeviation take no nulls."""

    @measure(columns=[column], name=f"Statistics_{column}")
    def statistics(data):
        import numpy

        values = numpy.array([v for v in data[column] if v is not None], dtype=float)
        if values.size == 0:
            return None
        return tuple(
            float(value)
            for value in (values.min(), values.max(), values.mean(), values.sum(), values.std())
        )

    return statistics()


def read(work):
    """The input topic as a table: the checked fields, and where and when a record was written."""
    types = {field["name"]: (str if field["text"] else float) for field in work["fields"]}
    schema = pw.schema_from_types(**{name: kind | None for name, kind in types.items()})
    table = pw.io.kafka.read(
        {
            "bootstrap.servers": work["brokers"],
            "group.id": work["input"],
            "auto.offset.reset": "earliest",
        },
        topic=work["input"],
        format="json",
        schema=schema,
        json_field_paths={name: f"/payload/{name}" for name in types},
        with_metadata=True,
        autocommit_duration_ms=int(os.environ.get("STREAMDAQ_COMMIT_MS", "100")),
        max_backlog_size=int(os.environ.get("STREAMDAQ_BACKLOG", "0")) or None,
    )
    # A text that is null becomes an empty one, which Stream DaQ also counts as missing:
    # its RegexFraction stops with an error on null.
    texts = {
        name: pw.coalesce(pw.this[name], "") for name, kind in types.items() if kind is str
    }
    return table.select(
        *[pw.this[name] for name in types if name not in texts],
        **texts,
        lane=pw.this._metadata["partition"].as_int(unwrap=True),
        offset=pw.this._metadata["offset"].as_int(unwrap=True),
        at=pw.this._metadata["timestamp_millis"].as_int(unwrap=True),
    )


def checks(work):
    """What Stream DaQ measures in every window."""
    yield WindowDataQualityCheck("first", Min("offset"))
    yield WindowDataQualityCheck("last", Max("offset"))
    yield WindowDataQualityCheck("records", Count("offset"))
    yield WindowDataQualityCheck("start", Min("at"))
    yield WindowDataQualityCheck("end", Max("at"))
    for field in work["fields"]:
        name = field["name"]
        kinds = {check["kind"]: check["config"] for check in field["checks"]}
        if "null_ratio" in kinds:
            yield WindowDataQualityCheck(f"{name}_missing", MissingFraction(name))
        if {"duplicate_ratio", "text_pattern"} & kinds.keys():
            yield WindowDataQualityCheck(f"{name}_nulls", MissingCount(name))
        if "duplicate_ratio" in kinds:
            yield WindowDataQualityCheck(f"{name}_distinct", DistinctCount(name))
        if config := kinds.get("text_pattern"):
            # The whole value has to match, and the length is counted in characters.
            pattern = (
                rf"\A(?=(?s:.{{{config['min_length']},{config['max_length']}}})\Z)"
                rf"(?:{config['pattern']})\Z"
            )
            yield WindowDataQualityCheck(f"{name}_matching", RegexFraction(name, pattern))
        if "numeric_statistics" in kinds:
            yield WindowDataQualityCheck(f"{name}_statistics", numeric_statistics(name))


def judge(kind, config, name, row):
    """The status, the observed value and the limit of one of our checks."""
    records = row["records"]
    if kind == "null_ratio":
        observed, limit = row[f"{name}_missing"], config["max_null_ratio"]
    elif kind == "duplicate_ratio":
        limit = config["max_duplicate_ratio"]
        nulls = row[f"{name}_nulls"]
        values = records - nulls
        # Stream DaQ counts null as one more distinct value; we leave it out.
        distinct = row[f"{name}_distinct"] - (nulls > 0)
        observed = (values - distinct) / values if values else None
    elif kind == "text_pattern":
        limit = config["max_invalid_ratio"]
        # Stream DaQ divides by all records, null included; we divide by the texts.
        values = records - row[f"{name}_nulls"]
        observed = 1.0 - row[f"{name}_matching"] * records / values if values else None
    else:
        statistics = row[f"{name}_statistics"]
        if statistics is None:
            return "error", None, None
        within = all(
            config.get(f"{statistic}_lower", value)
            <= value
            <= config.get(f"{statistic}_upper", value)
            for statistic, value in zip(STATISTICS, statistics, strict=True)
        )
        return ("passed" if within else "failed"), None, None
    if observed is None:
        return "error", None, limit
    return ("passed" if observed <= limit else "failed"), observed, limit


def messages(work, row):
    """Our result messages for a window, as `docs/contracts.md` describes them."""

    def time(millis):
        return datetime.fromtimestamp(millis / 1000, UTC).isoformat().replace("+00:00", "Z")

    window = {
        "stream": work["input"],
        "lane": row["lane"],
        "first_position": str(row["first"]),
        "last_position": str(row["last"]),
        "record_count": row["records"],
        "start_time": time(row["start"]),
        "end_time": time(row["end"]),
        "close_reason": "duration",
    }
    for field in work["fields"]:
        name = field["name"]
        for check in field["checks"]:
            kind = check["kind"]
            status, observed, limit = judge(kind, check["config"], name, row)
            identity = "\x1f".join(
                [
                    "dqstream.result.v1",
                    work["pipeline"],
                    window["stream"],
                    str(window["lane"]),
                    window["first_position"],
                    window["last_position"],
                    name,
                    kind,
                ]
            )
            yield json.dumps(
                {
                    "schema_version": 1,
                    "id": hashlib.sha256(identity.encode()).hexdigest(),
                    "pipeline": work["pipeline"],
                    "window": window,
                    "target": name,
                    "check": {"name": kind, "kind": kind},
                    "status": status,
                    "severity": {"passed": "info", "failed": "warning", "error": "critical"}[
                        status
                    ],
                    "observed": observed,
                    "threshold": limit,
                    # Stream DaQ does not report records it could not parse.
                    "records": {"evaluated": row["records"], "malformed": 0},
                    "message": f"{kind} {status}",
                }
            )


def write(table, work):
    """Publishes the windows with Pathway's own Kafka writer."""
    names = [name for name in table.column_names() if name not in ("window_start", "window_end")]

    def format_row(*values):
        return tuple(messages(work, dict(zip(names, values, strict=True))))

    results = table.select(
        result=pw.apply_with_type(format_row, tuple[str, ...], *[table[name] for name in names])
    ).flatten(pw.this.result)
    pw.io.kafka.write(
        results,
        {"bootstrap.servers": work["brokers"]},
        work["results"],
        format="plaintext",
        value=results.result,
    )


def main():
    with open(sys.argv[1], encoding="utf-8") as file:
        work = json.load(file)
    task = Task(
        name="compare",
        input=read,
        input_kwargs={"work": work},
        output=write,
        output_kwargs={"work": work},
        windowby_column="at",
        groupby_column="lane",
        # Time goes on for all partitions together, so one that is behind needs some.
        wait_for_late=int(os.environ.get("STREAMDAQ_LATE_MS", "500")),
        include_streamdaq_metadata=False,
    )
    task.add_window_checks(
        *checks(work), window=pw.temporal.tumbling(duration=work["window_ms"])
    )
    Session(tasks=[task], clear=True).start()
    for process in multiprocessing.active_children():
        process.join()
    # The stream has no end, so this is an error, which the task has printed.
    sys.exit(1)


if __name__ == "__main__":
    main()
