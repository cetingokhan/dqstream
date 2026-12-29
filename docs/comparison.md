# Comparison with other tools

What DQStream and four other tools need for the same data quality work. **Measured on 2026-12-27
and 28 on one server**, with the driver of the [benchmarks](benchmarks.md). Every tool read the same topic,
did the same six checks on the same windows, and had the same 4 processors and 6 GiB of memory.
Every result of every tool was checked; a run with a wrong or missing result has no figures.

| Tool | Version | What it is |
|---|---|---|
| DQStream | commit [`1b5cf09`](https://github.com/cetingokhan/dqstream/commit/1b5cf09) | a data quality monitor for streams, in Rust |
| [Flink](https://flink.apache.org) | 2.3.1 | a stream processor, on Java; the checks are SQL of ours, with one function in Java |
| [Arroyo](https://github.com/ArroyoSystems/arroyo) | 0.16.0 | a stream processor, in Rust; the checks are SQL of ours |
| [Stream DaQ](https://github.com/Bilpapster/stream-DaQ) | 2.1.0 on Pathway 0.32.1 | a data quality library for streams, Python on a Rust engine |
| [Deequ](https://github.com/awslabs/deequ) | 2.1.0 on Spark 3.5.10 | a data quality library for tables at rest, in Scala; the windows are the work of our adapter |

The adapters, their settings and how each check is expressed in each tool are in
[`tools/compare`](https://github.com/cetingokhan/dqstream/tree/main/tools/compare). What was tried
for the settings is in [decisions](decisions.md).

Two of the six checks are new since the last comparison: `value_type`, the type of each field, and
`schema_drift`, whether fields are missing or new. In the other tools they are SQL or small functions
of ours. They cost Arroyo the most: its SQL parses a record again for each field it looks at, and a
function of its own might do better. With `null_ratio` alone it sustains more than one process of
DQStream, see [one check](#one-check).

## The same load

10,000 records per second, which all five sustain. Medians of five runs, with the lowest and highest
run.

| Tool | Records/s | p50 | p99 | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|
| DQStream | 10,000 | 4 ms (4–5) | 7 ms (7–8) | 14 MiB (13–14) | 0.09 | 9.40 |
| Flink | 10,000 | 38 ms (37–40) | 76 ms (72–77) | 3,294 MiB (3,262–3,347) | 0.33 | 33.30 |
| Arroyo | 10,000 | 678 ms (636–687) | 1,037 ms (1,035–1,038) | 158 MiB (157–163) | 0.41 | 41.48 |
| Stream DaQ | 10,000 | 646 ms (637–686) | 682 ms (672–723) | 561 MiB (557–573) | 1.28 | 127.76 |
| Deequ | 10,000 | 1,397 ms (1,349–1,457) | 2,895 ms (2,742–3,107) | 2,993 MiB (2,988–3,703) | 3.10 | 310.50 |

100,000 records per second. Deequ and Stream DaQ were not run, because they did not sustain 50,000 and
25,000 in the load test.

| Tool | Records/s | p50 | p99 | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|
| DQStream | 100,000 | 6 ms (6–6) | 9 ms (9–10) | 15 MiB (15–16) | 0.32 | 3.23 |
| Flink | 100,000 | 58 ms (56–59) | 88 ms (80–94) | 3,256 MiB (3,231–3,364) | 1.05 | 10.54 |
| Arroyo | 100,000 | 718 ms (706–757) | 1,040 ms (1,039–1,042) | 166 MiB (166–168) | 1.44 | 14.39 |

## Highest rate

The highest rate at which latency does not keep growing, by the
[definition](design/benchmarking.md#sustainable-throughput) of the benchmarks: searched in steps of
60 s until the bounds are 5% apart, then run five times for 160 s. 90% of it was run five times too.

| Tool | Records/s | p50 | p99 | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|
| DQStream, 3 processes | 1,162,000 | 10 ms (9–13) | 142 ms (104–254) | 77 MiB (74–81) | 3.09 | 2.69 |
| DQStream, 3 processes, 90% | 1,045,800 | 8 ms (7–8) | 47 ms (39–79) | 57 MiB (52–62) | 2.68 | 2.57 |
| DQStream, 1 process | 468,000 | 50 ms (30–73) | 234 ms (73–350) | 57 MiB (56–61) | 1.40 | 3.00 |
| DQStream, 1 process, 90% | 421,200 | 12 ms (10–12) | 52 ms (37–112) | 47 MiB (35–59) | 1.19 | 2.84 |
| Flink | 466,000 | 132 ms (128–137) | 270 ms (196–414) | 3,668 MiB (3,568–3,719) | 3.73 | 8.00 |
| Flink, 90% | 419,400 | 120 ms (120–123) | 176 ms (168–186) | 3,625 MiB (3,589–3,710) | 3.38 | 8.06 |
| Arroyo | 240,000 | 705 ms (691–749) | 946 ms (921–973) | 175 MiB (172–213) | 2.87 | 11.96 |
| Deequ | 25,000 | 2,057 ms (1,936–2,495) | 3,449 ms (3,284–3,748) | 3,228 MiB (3,163–3,526) | 3.33 | 131.50 |
| Deequ, 90% | 22,500 | 1,895 ms (1,871–1,921) | 2,919 ms (2,899–3,013) | 3,275 MiB (2,926–3,468) | 3.26 | 144.99 |
| Stream DaQ | 20,700 | 818 ms (796–850) | 883 ms (855–919) | 760 MiB (748–776) | 2.22 | 107.22 |

- One process of DQStream works through a pipeline on one processor and leaves the others idle. Three
  processes in one consumer group, within the same limits, share the partitions. All steps of their
  search were sustained, up to its bound of 1,200,000, so they may sustain more.
- Arroyo sustained 281,000 in a step of 60 s but not in every run of 160 s: in the fourth it fell 19 s
  behind. At 90% of that, 252,900, the third run ended without the results of its last windows. So
  252,900 and 240,000 were run five times more; the figure is the higher rate that all five sustained,
  240,000.
- Stream DaQ sustained 23,000 in the search but not in every run of 160 s: in one, 7 s of records were
  waiting at the end. The figure is that of 90%.

> **Where DQStream is behind, and what comes next.** One pipeline uses little more than one processor.
> With six checks, one process of DQStream therefore sustains about as much as Flink, which uses
> almost all four processors. With [one check](#one-check) Arroyo and Flink sustain more. Workers,
> which let one pipeline use several processors within one process, are described in
> [issue #201](https://github.com/cetingokhan/dqstream/issues/201), and we plan to add them soon. The
> comparison will be measured again with them. Until then, run several processes in one consumer group.

## Load test

The load raised step by step until a tool does not keep up. One run of 60 s per step, for
Flink at least three: median latency, peak memory and cores in use.

The last step of a tool, the one it did not sustain, is marked by how it ended:

- **not sustained**: the run reached its end, but the tool fell further and further behind. The latency
  then depends on the length of the run: a longer run gives a higher one.
- **stopped**: more than 10 s of records were waiting, so the driver ended the run early. What was
  measured until then covers different spans of time and is not comparable.

| Records/s | DQStream, 3 processes | DQStream, 1 process | Flink | Arroyo | Stream DaQ | Deequ |
|---|---|---|---|---|---|---|
| 10,000 | 4 ms, 21 MiB, 0.12 | 4 ms, 13 MiB, 0.09 | 38 ms, 3,253 MiB, 0.36 | 592 ms, 155 MiB, 0.42 | 668 ms, 560 MiB, 1.29 | 1,549 ms, 3,192 MiB, 3.23 |
| 25,000 | 5 ms, 22 MiB, 0.16 | 5 ms, 14 MiB, 0.13 | 42 ms, 3,209 MiB, 0.47 | 593 ms, 155 MiB, 0.59 | stopped | 2,071 ms, 3,162 MiB, 3.39 |
| 50,000 | 5 ms, 22 MiB, 0.21 | 5 ms, 14 MiB, 0.18 | 47 ms, 3,269 MiB, 0.67 | 565 ms, 167 MiB, 0.83 |  | stopped |
| 100,000 | 5 ms, 23 MiB, 0.33 | 6 ms, 15 MiB, 0.30 | 56 ms, 3,236 MiB, 1.01 | 585 ms, 165 MiB, 1.37 |  |  |
| 200,000 | 5 ms, 25 MiB, 0.56 | 6 ms, 16 MiB, 0.54 | 80 ms, 3,293 MiB, 1.71 | 498 ms, 168 MiB, 2.45 |  |  |
| 300,000 | 6 ms, 28 MiB, 0.78 | 8 ms, 29 MiB, 0.81 | 97 ms, 3,671 MiB, 2.44 | 476 ms, 232 MiB, 3.47 |  |  |
| 400,000 | 6 ms, 29 MiB, 1.00 | 10 ms, 54 MiB, 1.08 | 116 ms, 3,649 MiB, 3.14 | stopped |  |  |
| 500,000 | 7 ms, 32 MiB, 1.21 | not sustained: 1,060 ms, 50 MiB, 1.42 | 788 ms, 3,560 MiB, 3.92 |  |  |  |
| 600,000 | 7 ms, 30 MiB, 1.44 |  | stopped |  |  |  |
| 700,000 | 7 ms, 31 MiB, 1.68 |  |  |  |  |  |
| 800,000 | 7 ms, 40 MiB, 1.91 |  |  |  |  |  |
| 900,000 | 7 ms, 32 MiB, 2.15 |  |  |  |  |  |
| 1,000,000 | 7 ms, 51 MiB, 2.44 |  |  |  |  |  |

The steps are single runs, except those of Flink. Its first run at 500,000 had a median of 1,480 ms, far
above the step before, so all its steps were run at least three times more, and the table has the
medians of these repeats. Up to 400,000 they were close to the first runs. The steps near its limit, with
three more rates and the lowest and highest run:

| Records/s | Runs | p50 | p99 | Cores |
|---|---|---|---|---|
| 400,000 | 5 | 116 ms (115–118) | 194 ms (160–263) | 3.14 |
| 425,000 | 3 | 122 ms (116–129) | 185 ms (176–241) | 3.34 |
| 450,000 | 3 | 125 ms (124–129) | 217 ms (197–237) | 3.49 |
| 475,000 | 3 | 131 ms (129–147) | 549 ms (399–561) | 3.68 |
| 500,000 | 8 | 788 ms (151–1,796) | 1,124 ms (587–1,909) | 3.92 |

At 500,000 almost all four processors are in use, and the highest median is twelve times the
lowest, so a single run says little there. All runs in this table were sustained, but the search above
ended lower: there Flink did not sustain 487,000.

With 1,728 MiB for its task manager instead of the rest of the limit, at 400,000 records per
second, one run:

| Tool | Records/s | p50 | p99 | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|
| Flink, less memory | 400,000 | 59 ms (59–59) | 211 ms (211–211) | 2,077 MiB (2,077–2,077) | 3.11 | 7.78 |

## One processor

The same load test with one processor and 6 GiB for each tool. One run per step.

| Records/s | DQStream | Flink | Arroyo | Stream DaQ | Deequ |
|---|---|---|---|---|---|
| 10,000 | 4 ms, 13 MiB, 0.07 | 38 ms, 1,830 MiB, 0.24 | 528 ms, 140 MiB, 0.24 | 1,198 ms, 500 MiB, 0.86 | stopped |
| 25,000 | 5 ms, 13 MiB, 0.11 | 48 ms, 1,851 MiB, 0.30 | 532 ms, 139 MiB, 0.38 | stopped |  |
| 50,000 | 5 ms, 13 MiB, 0.15 | 54 ms, 1,845 MiB, 0.40 | 501 ms, 142 MiB, 0.64 |  |  |
| 100,000 | 6 ms, 14 MiB, 0.26 | 82 ms, 1,867 MiB, 0.66 | stopped |  |  |
| 200,000 | 7 ms, 15 MiB, 0.47 | stopped |  |  |  |
| 300,000 | 8 ms, 18 MiB, 0.68 |  |  |  |  |
| 400,000 | 11 ms, 33 MiB, 0.89 |  |  |  |  |
| 500,000 | not sustained: 5,024 ms, 46 MiB, 1.00 |  |  |  |  |

## Working off a backlog

3 million records that are already waiting, of 30 s of event time. The first figure counts from the
start of the tool to its last result, the second from its first result; medians of five runs. The
amount is small, because the broker keeps its data in memory: most of the time of the slower
starters is their start, so read the figures as a restart after a short stop and not as a rate.

| Tool | Window | Records/s | After the first result | First result after | Peak memory |
|---|---|---|---|---|---|
| DQStream | 1 s | 476,399 (469,178–478,763) | 503,511 | 0.4 s | 42 MiB |
| DQStream | 10 s | 475,010 (471,492–479,976) | 817,628 | 2.2 s | 42 MiB |
| Flink | 1 s | 92,213 (91,004–92,669) | 325,280 | 22.5 s | 3,454 MiB |
| Flink | 10 s | 67,311 (67,207–67,975) | 640,232 | 27.1 s | 3,543 MiB |
| Arroyo | 1 s | 189,807 (188,138–192,845) | 219,341 | 2.2 s | 488 MiB |
| Arroyo | 10 s | 183,882 (178,725–185,098) | 371,376 | 6.4 s | 488 MiB |
| Deequ | 1 s | 26,569 (26,518–26,666) | 98,945 | 79.9 s | 2,624 MiB |
| Deequ | 10 s | 23,278 (23,026–23,313) | 235,189 | 78.9 s | 2,746 MiB |

Stream DaQ has no figure: it needed more memory than its limit of 6 GiB before the backlog was done.

## Longer windows

10,000 records per second, one run each: median latency, peak memory.

| Window | DQStream | Flink | Arroyo | Stream DaQ | Deequ |
|---|---|---|---|---|---|
| 1 s | 5 ms, 14 MiB | 37 ms, 3,215 MiB | 650 ms, 158 MiB | 682 ms, 562 MiB | 1,481 ms, 2,797 MiB |
| 10 s | 5 ms, 14 MiB | 54 ms, 3,358 MiB | 429 ms, 156 MiB | 1,956 ms, 1,625 MiB | 3,236 ms, 3,242 MiB |
| 60 s | 4 ms, 13 MiB | 45 ms, 3,323 MiB | 259 ms, 169 MiB | not sustained | not sustained |

The runs have 357, 36 and 6 windows, so the latency at 60 s is only a rough figure.

Deequ and Stream DaQ did not get through windows of 60 s with six checks, although both did with four
in the comparison before this one. Deequ published no result in any of four runs while it used less
than one processor; we did not find out why, and it may be our adapter. In three runs the
memory of Stream DaQ grew to more than 5 GiB: twice it fell behind, once it reached its limit.

## One check

The load test with 4 processors and only `null_ratio` on each field. One run per step, up to
1,000,000.

| Records/s | DQStream | Flink | Arroyo | Stream DaQ | Deequ |
|---|---|---|---|---|---|
| 10,000 | 4 ms, 12 MiB, 0.09 | 40 ms, 3,053 MiB, 0.31 | 595 ms, 150 MiB, 0.25 | 645 ms, 511 MiB, 0.94 | 260 ms, 2,967 MiB, 0.63 |
| 25,000 | 5 ms, 12 MiB, 0.11 | 42 ms, 3,063 MiB, 0.36 | 585 ms, 148 MiB, 0.29 | 715 ms, 745 MiB, 1.82 | 1,253 ms, 2,865 MiB, 0.79 |
| 50,000 | 5 ms, 12 MiB, 0.14 | 41 ms, 3,078 MiB, 0.47 | 535 ms, 148 MiB, 0.36 | wrong result | 1,336 ms, 3,041 MiB, 0.99 |
| 100,000 | 5 ms, 13 MiB, 0.24 | 47 ms, 3,102 MiB, 0.66 | 577 ms, 151 MiB, 0.52 |  | 1,515 ms, 1,768 MiB, 1.56 |
| 200,000 | 6 ms, 15 MiB, 0.43 | 61 ms, 3,100 MiB, 1.10 | 487 ms, 153 MiB, 0.82 |  | 1,021 ms, 1,987 MiB, 2.63 |
| 300,000 | 7 ms, 16 MiB, 0.62 | 78 ms, 3,253 MiB, 1.59 | 419 ms, 161 MiB, 1.12 |  | stopped |
| 400,000 | 7 ms, 18 MiB, 0.84 | 96 ms, 3,419 MiB, 2.04 | 419 ms, 161 MiB, 1.44 |  |  |
| 500,000 | 9 ms, 30 MiB, 1.08 | 102 ms, 3,605 MiB, 2.47 | 379 ms, 158 MiB, 1.72 |  |  |
| 600,000 | 17 ms, 43 MiB, 1.50 | 113 ms, 3,624 MiB, 2.88 | 386 ms, 166 MiB, 2.02 |  |  |
| 700,000 | not sustained: 4,826 ms, 41 MiB, 1.66 | 119 ms, 3,683 MiB, 3.25 | 407 ms, 169 MiB, 2.31 |  |  |
| 800,000 |  | 121 ms, 3,611 MiB, 3.67 | 387 ms, 181 MiB, 2.62 |  |  |
| 900,000 |  | not sustained: 3,424 ms, 3,640 MiB, 3.92 | 406 ms, 201 MiB, 2.96 |  |  |
| 1,000,000 |  |  | 369 ms, 225 MiB, 3.26 |  |  |

At 50,000 records per second records were missing from a result of Stream DaQ, so that run has no
figures.

## Above the limit

What DQStream does with more than it sustains: 60 s at a rate that is too high. In these runs it did
not stop or miss a record. It went on at the rate it can process, and the rest waited, so the latency
grew for as long as the load lasted. Medians of the runs; the processed rate is worked out from how
fast the latency grew.

| Tool and work | Offered records/s | Processed records/s | p50 | p99 | Peak memory | Cores | Runs |
|---|---|---|---|---|---|---|---|
| DQStream, six checks | 500,000 | 485,000 | 1,272 ms | 1,903 ms | 51 MiB | 1.42 | 5 |
| DQStream, six checks, one processor | 450,000 | 429,000 | 1,943 ms | 2,936 ms | 51 MiB | 1.00 | 5 |

These are figures of one process of DQStream, which uses fewer than two of its four processors.

## Test setup

| | |
|---|---|
| Machine | A virtual machine (VMware) with 16 virtual CPUs of an Intel Xeon Platinum 8452Y and 31 GiB of memory; x86-64 |
| Tool | processors 0 to 3 and 6 GiB, through a control group; alone on them, one tool at a time |
| Broker and driver | the other 12 processors; Kafka 3.9.0, one broker, plaintext, **its data in memory**, about 6 GiB of the input at a time |
| Load | 1 pipeline, 3 partitions, 5 fields, 1 KiB records, windows of 1 s of event time per partition |
| Checks | `null_ratio`, `duplicate_ratio` and `value_type` on all fields, `text_pattern` on the two with text, `numeric_statistics` on the three with numbers, `schema_drift` on the object that holds them |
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
all runs above are in [comparison-2026-12-28.json](benchmarks/comparison-2026-12-28.json). A report has no
figures if one of its runs failed; for the two of Arroyo at 281,000 and 252,900 (`top-arroyo` and
`full-arroyo-252900`) the file has the lines that the driver printed for each run, as `printed`.
