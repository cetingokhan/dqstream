# Benchmarks

Speed and memory under the reference load of the [plan](projectplan.en.md#7-memory-and-performance-targets):
1 pipeline, 3 partitions, 5 fields, 1 KiB records, 100,000 records per second. Each field has a
`null_ratio` check.

## Run them

With Docker only, on Linux in the development container:

```bash
./dqdev bench
```

Or on the host, against the demo Kafka (`./dqdev demo`):

```bash
cargo xtask bench
```

`-- core` measures without Kafka, `-- engine` only the binary. The engine runs write about 5 GB
to the broker and delete their topics afterwards.

| Measurement | What it does |
|---|---|
| core | Extraction and checks of 3 million records on one thread, median of 5 runs |
| steady load | Produces 100,000 records per second for 30 seconds while `dqstream` checks them |
| catching up | Starts `dqstream` on 1.5 million waiting records, with windows of 1,000 and 100,000 |

Memory is the peak resident set of the `dqstream` process: `VmHWM` on Linux, `ps` sampled every
100 ms elsewhere.

## Results, 2026-12-17

Apple M2 Pro (12 cores, 32 GB), macOS 26.7.3, Docker 29.10.2 with 12 CPUs and 16 GB. One Kafka
3.9.0 broker on the same machine.

| | macOS, broker in Docker | Linux container, same network |
|---|---|---|
| core, per record | 327 ns (3.0 million/s) | 323 ns (3.1 million/s) |
| steady load: peak memory | 29 to 34 MiB | 11 MiB |
| steady load: behind after the last record | 0.0 s | 0.0 s |
| catching up, window 1,000 | 133,000/s, 15 MiB | 523,000/s, 37 MiB |
| catching up, window 100,000 | 141,000/s, 15 to 18 MiB | 1,160,000/s, 36 MiB |

The macOS engine figures were measured twice, the Linux ones once. On macOS the records cross
Docker's port forwarding, which limits the catch-up rate.

## What the measurements changed

Before tuning, on macOS: 112 MiB under the steady load, and 101 MiB at 73,000 records per second
when catching up with a window of 1,000.

- `librdkafka` read ahead up to 64 MiB whenever the engine was behind. The Kafka source now limits
  this to 16 MiB, and lets it read again after 10 ms instead of a second; the small limit with the
  default wait brought the catch-up rate down to 30,000 per second.
- With small windows, the time went into waiting for each publish and commit. The engine now takes
  up to 10,000 records before publishing, so several windows share one round trip.

## What these numbers do not say

- One machine, one broker, no network between hosts, no TLS.
- Only `null_ratio`; checks that keep more state will use more.
- Records are JSON without escaped strings.
- Nothing runs these in CI yet, so a regression is only noticed when someone runs them.
