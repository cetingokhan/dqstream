# Comparison with other tools

What DQStream and four other tools need for the same data quality work. **Measured on 2026-12-24
on one server**, with the driver of the [benchmarks](benchmarks.md). Every tool read the same topic,
did the same four checks on the same windows, and had the same 4 processors and 6 GiB of memory.
Every result of every tool was checked; a run with a wrong or missing result has no figures.

| Tool | Version | What it is |
|---|---|---|
| DQStream | commit [`edec37b`](https://github.com/cetingokhan/dqstream/commit/edec37b) | a data quality monitor for streams, in Rust |
| [Flink](https://flink.apache.org) | 2.3.1 | a stream processor, on Java; the checks are SQL of ours |
| [Arroyo](https://github.com/ArroyoSystems/arroyo) | 0.16.0 | a stream processor, in Rust; the checks are SQL of ours |
| [Stream DaQ](https://github.com/Bilpapster/stream-DaQ) | 2.1.0 on Pathway 0.32.1 | a data quality library for streams, Python on a Rust engine |
| [Deequ](https://github.com/awslabs/deequ) | 2.1.0 on Spark 3.5.10 | a data quality library for tables at rest, in Scala; the windows are the work of our adapter |

The adapters, their settings and how each check is expressed in each tool are in
[`tools/compare`](https://github.com/cetingokhan/dqstream/tree/main/tools/compare). What was tried
for the settings is in [decisions](decisions.md).

## The same load

10,000 records per second, which all five sustain. Medians of five runs, with the lowest and highest
run.

| Tool | Records/s | p50 | p99 | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|
| DQStream | 10,000 | 4 ms (4–4) | 7 ms (7–9) | 13 MiB (13–13) | 0.09 | 8.65 |
| Flink | 10,000 | 39 ms (37–39) | 64 ms (56–74) | 3,173 MiB (3,158–3,223) | 0.29 | 28.95 |
| Arroyo | 10,000 | 644 ms (481–665) | 1,034 ms (1,030–1,036) | 156 MiB (155–161) | 0.28 | 28.05 |
| Stream DaQ | 10,000 | 626 ms (612–643) | 679 ms (663–707) | 521 MiB (515–523) | 0.93 | 92.68 |
| Deequ | 10,000 | 1,334 ms (1,245–1,345) | 2,851 ms (2,750–2,931) | 3,253 MiB (3,094–3,536) | 2.94 | 293.24 |

100,000 records per second. Deequ did not keep up with this rate; Stream DaQ was not run, because it
did not sustain 50,000.

| Tool | Records/s | p50 | p99 | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|
| DQStream | 100,000 | 5 ms (5–5) | 8 ms (8–9) | 15 MiB (14–16) | 0.28 | 2.77 |
| Flink | 100,000 | 57 ms (55–58) | 88 ms (82–108) | 3,202 MiB (3,139–3,278) | 0.77 | 7.76 |
| Arroyo | 100,000 | 709 ms (697–732) | 1,035 ms (1,034–1,037) | 157 MiB (155–163) | 0.58 | 5.82 |

## Highest rate

The highest rate at which latency does not keep growing, by the
[definition](design/benchmarking.md#sustainable-throughput) of the benchmarks: searched in steps of
60 s until the bounds are 5% apart, then run five times for 160 s. 90% of it was run five times too.

| Tool | Records/s | p50 | p99 | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|
| DQStream, 3 processes | 1,162,000 | 7 ms (7–8) | 82 ms (58–133) | 62 MiB (53–66) | 2.69 | 2.33 |
| DQStream, 3 processes, 90% | 1,045,800 | 7 ms (7–7) | 25 ms (17–26) | 44 MiB (37–49) | 2.32 | 2.24 |
| Arroyo | 961,000 | 530 ms (503–542) | 638 ms (636–658) | 253 MiB (227–295) | 3.65 | 3.80 |
| Flink | 688,000 | 2,406 ms (240–2,837) | 2,625 ms (1,621–3,162) | 3,745 MiB (3,633–3,775) | 3.95 | 5.69 |
| Flink, 90% | 619,200 | 153 ms (153–159) | 212 ms (210–221) | 3,701 MiB (3,641–3,726) | 3.55 | 5.73 |
| DQStream, 1 process | 520,000 | 42 ms (33–50) | 173 ms (154–441) | 57 MiB (51–61) | 1.46 | 2.82 |
| DQStream, 1 process, 90% | 468,000 | 10 ms (10–11) | 50 ms (42–72) | 48 MiB (45–53) | 1.20 | 2.59 |
| Deequ | 44,000 | 1,992 ms (1,817–2,146) | 3,158 ms (2,786–3,526) | 3,267 MiB (3,191–3,419) | 3.28 | 73.90 |
| Deequ, 90% | 39,600 | 1,913 ms (1,890–1,988) | 2,951 ms (2,871–3,121) | 3,301 MiB (3,167–3,366) | 3.25 | 81.38 |
| Stream DaQ | 38,700 | 948 ms (939–966) | 1,102 ms (1,054–1,285) | 928 MiB (923–946) | 2.63 | 67.62 |

- One process of DQStream works through a pipeline on one processor and leaves the others idle. Three
  processes in one consumer group, within the same limits, share the partitions. All steps of their
  search were sustained, up to its bound of 1,200,000, so they may sustain more.
- Arroyo sustained 1,012,000 in a step of 60 s but not in a run of 160 s: it fell behind, and the
  broker dropped records that it had not read. The figure is the next one tried, 5% lower.
- Stream DaQ sustained 43,000 in the search but not in every run of 160 s: in one it fell far behind.
  The figure is that of 90%.

> **Where DQStream is behind, and what comes next.** With one process, Arroyo and Flink sustain more
> than DQStream, because one pipeline uses little more than one processor. Workers, which let one
> pipeline use several processors within one process, are described in
> [issue #201](https://github.com/cetingokhan/dqstream/issues/201), and we plan to add them soon. The
> comparison will be measured again with them. Until then, run several processes in one consumer group.

## Load test

The load raised step by step until a tool does not keep up. One run of 60 s per step: median latency,
peak memory and cores in use.

The last step of a tool, the one it did not sustain, is marked by how it ended:

- **not sustained**: the run reached its end, but the tool fell further and further behind. The latency
  is then a matter of how long the run is: a longer run gives a higher one.
- **stopped**: more than 10 s of records were waiting, so the driver ended the run early. What was
  measured until then covers different spans of time and is not comparable.

| Records/s | DQStream, 3 processes | DQStream, 1 process | Flink | Arroyo | Stream DaQ | Deequ |
|---|---|---|---|---|---|---|
| 10,000 | 5 ms, 21 MiB, 0.10 | 4 ms, 13 MiB, 0.08 | 40 ms, 3,176 MiB, 0.32 | 578 ms, 152 MiB, 0.27 | 614 ms, 512 MiB, 0.94 | 1,362 ms, 3,254 MiB, 3.09 |
| 25,000 | 5 ms, 22 MiB, 0.14 | 4 ms, 14 MiB, 0.11 | 44 ms, 3,220 MiB, 0.41 | 602 ms, 150 MiB, 0.33 | 802 ms, 736 MiB, 1.80 | 1,359 ms, 3,271 MiB, 3.12 |
| 50,000 | 5 ms, 22 MiB, 0.19 | 5 ms, 14 MiB, 0.16 | 49 ms, 3,142 MiB, 0.52 | 552 ms, 165 MiB, 0.41 | stopped | 2,106 ms, 2,907 MiB, 3.36 |
| 100,000 | 4 ms, 23 MiB, 0.29 | 5 ms, 14 MiB, 0.27 | 57 ms, 3,256 MiB, 0.82 | 612 ms, 156 MiB, 0.58 |  | stopped |
| 200,000 | 5 ms, 24 MiB, 0.49 | 6 ms, 16 MiB, 0.48 | 83 ms, 3,253 MiB, 1.32 | 502 ms, 161 MiB, 0.96 |  |  |
| 300,000 | 6 ms, 29 MiB, 0.70 | 7 ms, 19 MiB, 0.72 | 104 ms, 3,253 MiB, 1.91 | 484 ms, 172 MiB, 1.35 |  |  |
| 400,000 | 7 ms, 29 MiB, 0.89 | 8 ms, 28 MiB, 1.00 | 120 ms, 3,550 MiB, 2.35 | 433 ms, 163 MiB, 1.68 |  |  |
| 500,000 | 8 ms, 30 MiB, 1.11 | 12 ms, 42 MiB, 1.30 | 134 ms, 3,598 MiB, 2.91 | 419 ms, 170 MiB, 2.01 |  |  |
| 600,000 | 8 ms, 30 MiB, 1.31 | not sustained: 4,998 ms, 45 MiB, 1.47 | 156 ms, 3,647 MiB, 3.47 | 398 ms, 170 MiB, 2.35 |  |  |
| 700,000 | 7 ms, 30 MiB, 1.51 |  | not sustained: 2,947 ms, 3,672 MiB, 3.94 | 397 ms, 179 MiB, 2.70 |  |  |
| 800,000 | 7 ms, 34 MiB, 1.73 |  |  | 418 ms, 193 MiB, 3.05 |  |  |
| 900,000 | 7 ms, 48 MiB, 1.93 |  |  | 409 ms, 205 MiB, 3.38 |  |  |
| 1,000,000 | 7 ms, 36 MiB, 2.17 |  |  | 416 ms, 272 MiB, 3.69 |  |  |

The steps are single runs, so a rate at the edge can differ from the search above: Deequ sustained
50,000 here, with 2.0 s of records waiting, the most we allow, and did not sustain 46,000 there.

With 1,728 MiB for its task manager instead of the rest of the limit, at 500,000 records per
second, one run:

| Tool | Records/s | p50 | p99 | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|
| Flink, less memory | 500,000 | 91 ms (91–91) | 119 ms (119–119) | 1,979 MiB (1,979–1,979) | 2.92 | 5.85 |

## One processor

The same load test with one processor and 6 GiB for each tool. One run per step.

| Records/s | DQStream | Flink | Arroyo | Stream DaQ | Deequ |
|---|---|---|---|---|---|
| 10,000 | 4 ms, 13 MiB, 0.07 | 36 ms, 1,824 MiB, 0.21 | 542 ms, 138 MiB, 0.14 | 925 ms, 471 MiB, 0.58 | stopped |
| 25,000 | 4 ms, 13 MiB, 0.10 | 41 ms, 1,816 MiB, 0.27 | 522 ms, 138 MiB, 0.19 | stopped |  |
| 50,000 | 5 ms, 13 MiB, 0.14 | 50 ms, 1,824 MiB, 0.34 | 520 ms, 139 MiB, 0.27 |  |  |
| 100,000 | 5 ms, 14 MiB, 0.23 | 77 ms, 1,840 MiB, 0.55 | 418 ms, 139 MiB, 0.45 |  |  |
| 200,000 | 6 ms, 15 MiB, 0.43 | 1,153 ms, 1,861 MiB, 0.99 | 407 ms, 144 MiB, 0.81 |  |  |
| 300,000 | 7 ms, 17 MiB, 0.61 | stopped | stopped |  |  |
| 400,000 | 8 ms, 35 MiB, 0.79 |  |  |  |  |
| 500,000 | not sustained: 1,641 ms, 54 MiB, 1.00 |  |  |  |  |

## Working off a backlog

3 million records that are already waiting, of 30 s of event time. The first figure counts from the
start of the tool to its last result, the second from its first result; medians of five runs. The
amount is small, because the broker keeps its data in memory: most of the time of the slower
starters is their start, so read the figures as a restart after a short stop and not as a rate.

| Tool | Window | Records/s | After the first result | First result after | Peak memory |
|---|---|---|---|---|---|
| DQStream | 1 s | 511,278 (496,797–517,597) | 542,090 | 0.4 s | 43 MiB |
| DQStream | 10 s | 505,651 (501,748–510,679) | 883,869 | 2.0 s | 42 MiB |
| Flink | 1 s | 103,546 (103,006–104,893) | 381,551 | 20.5 s | 3,493 MiB |
| Flink | 10 s | 75,828 (74,141–76,936) | 793,877 | 24.1 s | 3,605 MiB |
| Arroyo | 1 s | 271,197 (256,136–276,742) | 310,966 | 1.4 s | 429 MiB |
| Arroyo | 10 s | 250,285 (247,535–274,974) | 410,966 | 4.0 s | 405 MiB |
| Deequ | 1 s | 27,743 (27,550–27,907) | 106,820 | 77.6 s | 2,933 MiB |
| Deequ | 10 s | 24,115 (23,948–24,361) | 267,471 | 76.5 s | 2,491 MiB |

Stream DaQ has no figure: records were missing from a window, so the run is void. The likely cause is
that its clock is shared by all partitions: a backlog is not read evenly, and records of one partition
can come later than the 500 ms it waits. A longer wait was not tried here, because then the last window
does not close. A second attempt with a broker that keeps 6 GiB ended the same way.

## Longer windows

10,000 records per second, one run each: median latency, peak memory.

| Window | DQStream | Flink | Arroyo | Stream DaQ | Deequ |
|---|---|---|---|---|---|
| 1 s | 4 ms, 14 MiB | 36 ms, 3,149 MiB | 645 ms, 163 MiB | 627 ms, 522 MiB | 1,285 ms, 3,254 MiB |
| 10 s | 4 ms, 13 MiB | 60 ms, 3,179 MiB | 624 ms, 154 MiB | 1,771 ms, 1,387 MiB | 3,011 ms, 3,051 MiB |
| 60 s | 5 ms, 13 MiB | 43 ms, 3,246 MiB | 293 ms, 159 MiB | 7,800 ms, 5,000 MiB | 9,558 ms, 3,388 MiB |

The runs have 357, 36 and 6 windows, so the latency at 60 s is only a rough figure.

## One check

The load test with 4 processors and only `null_ratio` on each field. One run per step, up to
1,000,000. The run of DQStream was repeated, because the broker had run out of memory and was
started again during the first one.

In the steps marked with \* records were missing at first; for DQStream and Flink the likely cause is
that the broker had dropped them before they were read. They were measured again five times with a
broker that keeps 6 GiB, and show the medians of those runs. All five of Stream DaQ were stopped.

| Records/s | DQStream | Flink | Arroyo | Stream DaQ | Deequ |
|---|---|---|---|---|---|
| 10,000 | 5 ms, 12 MiB, 0.08 | 40 ms, 3,049 MiB, 0.29 | 599 ms, 148 MiB, 0.25 | 606 ms, 514 MiB, 0.95 | 321 ms, 1,992 MiB, 0.66 |
| 25,000 | 4 ms, 12 MiB, 0.10 | 37 ms, 3,055 MiB, 0.36 | 516 ms, 147 MiB, 0.28 | 725 ms, 732 MiB, 1.81 | 1,268 ms, 2,339 MiB, 0.81 |
| 50,000 | 5 ms, 13 MiB, 0.14 | 40 ms, 3,051 MiB, 0.49 | 577 ms, 150 MiB, 0.37 | stopped \* | 488 ms, 3,031 MiB, 1.09 |
| 100,000 | 5 ms, 13 MiB, 0.23 | 45 ms, 3,069 MiB, 0.70 | 590 ms, 151 MiB, 0.51 |  | 1,513 ms, 2,654 MiB, 1.61 |
| 200,000 | 6 ms, 15 MiB, 0.43 | 62 ms, 3,088 MiB, 1.15 | 487 ms, 154 MiB, 0.82 |  | 997 ms, 1,899 MiB, 2.54 |
| 300,000 | 6 ms, 17 MiB, 0.61 | 80 ms, 3,354 MiB, 1.59 | 442 ms, 153 MiB, 1.15 |  | stopped |
| 400,000 | 7 ms, 19 MiB, 0.82 | 93 ms, 3,201 MiB, 2.01 | 427 ms, 156 MiB, 1.44 |  |  |
| 500,000 | 8 ms, 31 MiB, 1.06 | 102 ms, 3,393 MiB, 2.47 | 392 ms, 169 MiB, 1.73 |  |  |
| 600,000 | 19 ms, 47 MiB, 1.53 | 115 ms, 3,611 MiB, 2.82 | 407 ms, 158 MiB, 2.05 |  |  |
| 700,000 | not sustained: 4,444 ms, 44 MiB, 1.69 \* | 114 ms, 3,638 MiB, 3.24 | 387 ms, 170 MiB, 2.30 |  |  |
| 800,000 |  | 134 ms, 3,608 MiB, 3.76 | 397 ms, 163 MiB, 2.65 |  |  |
| 900,000 |  | not sustained: 3,009 ms, 3,641 MiB, 3.90 \* | 387 ms, 167 MiB, 2.89 |  |  |
| 1,000,000 |  |  | 401 ms, 184 MiB, 3.19 |  |  |

## Above the limit

What DQStream, and Flink for one check, do with more than they sustain: 60 s at a rate that is too
high, with a broker that keeps 6 GiB instead of 4 so that it does not drop what still waits. In these
runs neither tool stopped or missed a record. They went on at the rate they can process, and the rest
waited, so the latency grew for as long as the load lasted. Medians of the runs.

| Tool and work | Offered records/s | Processed records/s | p50 | p99 | Peak memory | Cores | Runs |
|---|---|---|---|---|---|---|---|
| DQStream, four checks | 600,000 | 533,000 | 4,876 ms | 7,510 ms | 46 MiB | 1.47 | 5 |
| DQStream, four checks, one processor | 500,000 | 489,000 | 1,125 ms | 1,672 ms | 48 MiB | 1.00 | 5 |
| DQStream, one check | 650,000 | 621,000 | 1,673 ms | 2,556 ms | 46 MiB | 1.70 | 3 |
| DQStream, one check | 700,000 | 622,000 | 4,444 ms | 7,088 ms | 44 MiB | 1.69 | 5 |
| Flink, one check | 900,000 | 840,000 | 3,009 ms | 4,268 ms | 3,641 MiB | 3.90 | 5 |

These are figures of one process of DQStream, which uses fewer than two of its four processors. At
700,000 records per second with four checks all three runs are void: records were missing from a
result, most likely because even 6 GiB were not enough to hold what waited.

## Test setup

| | |
|---|---|
| Machine | A virtual machine (VMware) with 16 virtual CPUs of an Intel Xeon Platinum 8452Y and 31 GiB of memory; x86-64 |
| Tool | processors 0 to 3 and 6 GiB, through a control group; alone on them, one tool at a time |
| Broker and driver | the other 12 processors; Kafka 3.9.0, one broker, plaintext, **its data in memory**, about 4 GiB of the input at a time (6 GiB where it says so) |
| Load | 1 pipeline, 3 partitions, 5 fields, 1 KiB records, windows of 1 s of event time per partition |
| Checks | `null_ratio` and `duplicate_ratio` on all fields, `text_pattern` on the two with text, `numeric_statistics` on the three with numbers |
| Memory | the sum of the proportional set sizes of all processes of the tool, at its highest |

Before each measured run every tool got 45 s at 5,000 records per second, so that starting and
compiling is not counted; only the peak of the memory includes it.

## How far the figures go

- One machine, one shape of records, one broker with its data in memory. Other machines and other
  work give other figures.
- The tools are tuned as their documentation says, within what we tried. Someone who knows one of them
  well may get more out of it.
- Latency depends on when a tool closes a window. Arroyo moves its event time on at most once per
  second of it, Stream DaQ waits 500 ms for late records, Deequ works in batches of 1 s. These are
  properties or needed settings of the tools, not time spent on the checks.
- Memory depends on what a tool is given. Flink and Spark reserve much of their limit and would run
  with less.
- Flink, Spark and Arroyo run queries of any kind on clusters of machines. DQStream has only checks,
  and a pipeline does not spread over processors by itself yet.
- The broker keeps only a few seconds of records at the highest rates. A tool that stalls for longer
  loses records and fails the run, where a broker with a disk would let it catch up.
- Checkpoints of the other tools were written to memory.
- A load far above what a tool sustains was not tried: generator and broker do not carry it for the
  fastest.

## Repeat it

```bash
./dqdev compare -- scenario load --checks compared --tool arroyo --cores 4 --memory-mib 6144 --window 1
```

The options are described in
[`tools/compare`](https://github.com/cetingokhan/dqstream/tree/main/tools/compare). The raw reports of
all runs above are in [comparison-2026-12-24.json](benchmarks/comparison-2026-12-24.json).
