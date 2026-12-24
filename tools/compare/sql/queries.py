# Licensed under the Apache License, Version 2.0
# See LICENSE file for details.

"""Writes our checks as streaming SQL for Flink or Arroyo, with results in DQStream's format.

Both engines get the same query; what their dialects write differently is in the two classes.
Usage: queries.py flink|arroyo <work.json>. Prints the SQL.
"""

import json
import os
import sys

STATISTICS = {
    "minimum": "min({})",
    "maximum": "max({})",
    "mean": "avg({})",
    "sum": "sum({})",
    "standard_deviation": "stddev_pop({})",
}


def text(value):
    """A string literal."""
    return "'" + value.replace("'", "''") + "'"


class Flink:
    """Flink SQL: a window table function, and the time and place of a record as metadata."""

    double = "DOUBLE"
    varchar = "STRING"

    def tables(self, work):
        late = os.environ.get("FLINK_LATE_MS", "1")
        fields = ", ".join(
            f"`{f['name']}` {'STRING' if f['text'] else 'DOUBLE'}" for f in work["fields"]
        )
        # Flink keeps a watermark for each partition, so 1 ms is enough: it says that several
        # records may have the same time. A reader without a partition would hold the time back.
        return f"""
CREATE TABLE input (
  `payload` ROW<{fields}>,
  `lane` INT METADATA FROM 'partition' VIRTUAL,
  `place` BIGINT METADATA FROM 'offset' VIRTUAL,
  `ts` TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
  WATERMARK FOR `ts` AS `ts` - INTERVAL '{int(late) / 1000:.3f}' SECOND
) WITH (
  'connector' = 'kafka',
  'properties.bootstrap.servers' = {text(work["brokers"])},
  'properties.group.id' = {text(work["input"])},
  'topic' = {text(work["input"])},
  'scan.startup.mode' = 'earliest-offset',
  'scan.parallelism' = '{min(work["partitions"], work["cores"])}',
  'format' = 'json'
);
CREATE TABLE results (`result` STRING) WITH (
  'connector' = 'kafka',
  'properties.bootstrap.servers' = {text(work["brokers"])},
  'topic' = {text(work["results"])},
  'format' = 'raw'
);"""

    def field(self, name):
        return f"`payload`.`{name}`"

    def source(self, work):
        size = work["window_ms"] / 1000
        return (
            f"TABLE(TUMBLE(TABLE input, DESCRIPTOR(`ts`), INTERVAL '{size:.3f}' SECOND(5,3)))",
            "`lane`, `window_start`, `window_end`",
        )

    def time(self, aggregate):
        # The metadata column has the precision of the record, milliseconds.
        return f"DATE_FORMAT({aggregate}(`ts`), 'yyyy-MM-dd''T''HH:mm:ss.SSS') || 'Z'"

    def matches(self, name, pattern):
        return f"REGEXP({name}, {text(pattern)})"

    def separator(self):
        return "CHR(31)"

    def digest(self, value):
        return f"SHA256({value})"

    def rows(self, messages):
        return f"CROSS JOIN UNNEST(ARRAY[{messages}]) AS m (`result`)"


class Arroyo:
    """Arroyo SQL: the window is a function in GROUP BY."""

    double = "DOUBLE"
    varchar = "TEXT"

    def tables(self, work):
        late = int(os.environ.get("ARROYO_LATE_MS", "1"))
        fields = ", ".join(
            f"{f['name']} {'TEXT' if f['text'] else 'DOUBLE'}" for f in work["fields"]
        )
        return f"""
CREATE TABLE input (
  payload STRUCT<{fields}>,
  lane INT METADATA FROM 'partition',
  place BIGINT METADATA FROM 'offset_id',
  at BIGINT NOT NULL METADATA FROM 'timestamp',
  ts TIMESTAMP NOT NULL GENERATED ALWAYS AS (CAST(to_timestamp_millis(at) AS TIMESTAMP)) STORED,
  WATERMARK FOR ts AS
    COALESCE(CAST(to_timestamp_millis(at - {late}) AS TIMESTAMP), TIMESTAMP '1970-01-01T00:00:00')
) WITH (
  connector = 'kafka',
  type = 'source',
  bootstrap_servers = {text(work["brokers"])},
  topic = {text(work["input"])},
  'source.offset' = 'earliest',
  format = 'json'
);
CREATE TABLE results (value TEXT) WITH (
  connector = 'kafka',
  type = 'sink',
  bootstrap_servers = {text(work["brokers"])},
  topic = {text(work["results"])},
  format = 'raw_string'
);"""

    def field(self, name):
        return f"payload.{name}"

    def source(self, work):
        return "input", f"lane, tumble(INTERVAL '{work['window_ms']} milliseconds')"

    def time(self, aggregate):
        return f"to_char({aggregate}(ts), '%Y-%m-%dT%H:%M:%S%.3fZ')"

    def matches(self, name, pattern):
        return f"regexp_like({name}, {text(pattern)})"

    def separator(self):
        return "chr(31)"

    def digest(self, value):
        return f"encode(sha256({value}), 'hex')"

    def rows(self, messages):
        return None


def verdict(dialect, name, check):
    """The conditions and values of one check: error, passed, observed and threshold."""
    config = check["config"]
    kind = check["kind"]
    if kind == "null_ratio":
        limit = config["max_null_ratio"]
        observed = f"(1 - CAST({name}_values AS {dialect.double}) / record_count)"
        return "record_count = 0", f"{observed} <= {limit}", observed, limit
    empty = f"{name}_values = 0"
    if kind == "duplicate_ratio":
        limit = config["max_duplicate_ratio"]
        observed = f"(1 - CAST({name}_distinct AS {dialect.double}) / {name}_values)"
        return empty, f"{observed} <= {limit}", observed, limit
    if kind == "text_pattern":
        limit = config["max_invalid_ratio"]
        observed = f"(1 - CAST({name}_matching AS {dialect.double}) / {name}_values)"
        return empty, f"{observed} <= {limit}", observed, limit
    limits = []
    for statistic in STATISTICS:
        for bound, sign in (("lower", ">="), ("upper", "<=")):
            if (limit := config.get(f"{statistic}_{bound}")) is not None:
                limits.append(f"{name}_{statistic} {sign} CAST({limit!r} AS {dialect.double})")
    return empty, " AND ".join(limits) or "TRUE", None, None


def message(dialect, work, name, check):
    """An expression for the result message of one check."""
    kind = check["kind"]
    empty, passed, observed, limit = verdict(dialect, name, check)

    def status(error, good, bad):
        return f"CASE WHEN {empty} THEN '{error}' WHEN {passed} THEN '{good}' ELSE '{bad}' END"

    def number(value):
        return f"CAST({value} AS {dialect.varchar})"

    seen = f"COALESCE({number(f'CASE WHEN {empty} THEN NULL ELSE {observed} END')}, 'null')"
    identity = f" || {dialect.separator()} || ".join(
        [
            text("dqstream.result.v1"),
            text(work["pipeline"]),
            text(work["input"]),
            number("lane"),
            number("first_position"),
            number("last_position"),
            text(name),
            text(kind),
        ]
    )
    parts = [
        text('{"schema_version":1,"id":"'),
        dialect.digest(identity),
        text(f'","pipeline":"{work["pipeline"]}","window":{{"stream":"{work["input"]}","lane":'),
        number("lane"),
        text(',"first_position":"'),
        number("first_position"),
        text('","last_position":"'),
        number("last_position"),
        text('","record_count":'),
        number("record_count"),
        text(',"start_time":"'),
        "start_time",
        text('","end_time":"'),
        "end_time",
        text(
            f'","close_reason":"duration"}},"target":"{name}",'
            f'"check":{{"name":"{kind}","kind":"{kind}"}},"status":"'
        ),
        status("error", "passed", "failed"),
        text('","severity":"'),
        status("critical", "info", "warning"),
        text('","observed":'),
        seen if observed else text("null"),
        text(f',"threshold":{json.dumps(limit)},"records":{{"evaluated":'),
        number("record_count"),
        # Neither engine reports records it could not read here.
        text(f',"malformed":0}},"message":"{kind} '),
        status("error", "passed", "failed"),
        text('"}'),
    ]
    return " || ".join(parts)


def measures(dialect, work):
    """What is computed in every window."""
    yield "min(place) AS first_position"
    yield "max(place) AS last_position"
    yield "count(*) AS record_count"
    yield f"{dialect.time('min')} AS start_time"
    yield f"{dialect.time('max')} AS end_time"
    for field in work["fields"]:
        name = field["name"]
        column = dialect.field(name)
        configs = {check["kind"]: check["config"] for check in field["checks"]}
        yield f"count({column}) AS {name}_values"
        if "duplicate_ratio" in configs:
            yield f"count(DISTINCT {column}) AS {name}_distinct"
        if config := configs.get("text_pattern"):
            # The whole value has to match, and the length is counted in characters.
            whole = dialect.matches(column, rf"\A(?:{config['pattern']})\z")
            length = (
                f"character_length({column}) BETWEEN "
                f"{config['min_length']} AND {config['max_length']}"
            )
            yield f"sum(CASE WHEN {whole} AND {length} THEN 1 ELSE 0 END) AS {name}_matching"
        if "numeric_statistics" in configs:
            for statistic, function in STATISTICS.items():
                yield f"{function.format(column)} AS {name}_{statistic}"


def query(dialect, work):
    """The statements to run."""
    source, groups = dialect.source(work)
    computed = ",\n  ".join(measures(dialect, work))
    messages = [
        message(dialect, work, field["name"], check)
        for field in work["fields"]
        for check in field["checks"]
    ]
    windows = f"SELECT lane,\n  {computed}\nFROM {source}\nGROUP BY {groups}"
    if isinstance(dialect, Flink):
        listed = ",\n".join(f"m{index}" for index in range(len(messages)))
        named = ",\n".join(f"{m} AS m{index}" for index, m in enumerate(messages))
        return (
            f"{dialect.tables(work)}\n"
            f"CREATE TEMPORARY VIEW windows AS {windows};\n"
            f"CREATE TEMPORARY VIEW messages AS SELECT {named} FROM windows;\n"
            f"INSERT INTO results SELECT m.`result` FROM messages {dialect.rows(listed)};\n"
        )
    listed = ",\n".join(messages)
    return (
        f"{dialect.tables(work)}\n"
        f"CREATE VIEW windows AS ({windows});\n"
        f"INSERT INTO results SELECT unnest(make_array({listed})) FROM windows;\n"
    )


if __name__ == "__main__":
    with open(sys.argv[2], encoding="utf-8") as file:
        print(query({"flink": Flink, "arroyo": Arroyo}[sys.argv[1]](), json.load(file)))
