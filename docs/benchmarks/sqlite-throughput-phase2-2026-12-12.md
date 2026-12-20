# SQLite throughput, phase 2 (2026-12-12)

Phase 2 extends the phase 1 harness (`scripts/bench_sqlite_throughput_phase1.py`) with
larger corpora, higher concurrency, and several independent database files in parallel.
Raw artifacts: `bench-sqlite-phase2-20261212/` in the internal benchmark archive.

## Environment

- Host: 16-thread AMD Ryzen 7 8700G, 30 GB RAM, NVMe, Linux, Python venv, aiosqlite.
- CPU governor was `powersave` for the whole run (clock varies). Absolute numbers are
  therefore indicative; the ratios between cells are the useful result. The hardware
  state before and after each batch is in `env-*.txt`.
- Embedding dim 768, warmup 64, one shared connection with the backend write lock.

## Results

Single database file, 100k corpus (three repeats, rounded):

| concurrency | throughput (ops/s) | p50 (ms) | p95 (ms) |
|---|---|---|---|
| 25  | 259-264 | 91-92  | 128-136 |
| 50  | 257-259 | 183-185 | 263-282 |
| 100 | 257-259 | 367-368 | 546-557 |

Throughput is flat in concurrency; latency grows in proportion. The single writer path
serializes, so extra concurrency only adds queueing delay.

Corpus size, concurrency 25, single file:

| corpus | throughput (ops/s) | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---|---|---|---|
| 10k  | 269.5 | 87.9  | 130.6 | 165.3 |
| 100k | 259-264 | 91-92 | 128-136 | 172-182 |
| 1M   | 238.0 | 100.0 | 131.2 | 209.7 |

A 100x larger corpus costs about 12% throughput. There is no collapse at 1M rows
(1M inserts took 4201 s; peak resident memory stayed within the host's budget with
the packed-vector generator described below).

Separate database files, 100k corpus each, concurrency 25 per process:

| processes | per-process ops/s | aggregate ops/s | p50 (ms) | p95 (ms) |
|---|---|---|---|---|
| 1 | ~260 | ~260 | 91 | 130 |
| 2 | 206 | 412 | 107 | 226 |
| 4 | 157 | 627 | 135 | 337 |

Independent files scale, with diminishing returns (2.4x aggregate at 4 files).

## Method notes and caveats

- The first 1M attempt exhausted memory because the harness built every record, with a
  Python float list per vector, up front. The harness change in this branch packs vectors
  into an `array("f")` and builds records on access; results for smaller corpora are
  unaffected.
- Because of the governor, a rerun on another day can differ by tens of percent in
  absolute terms. Within one batch the cells were stable (repeats within about 2%).
- This measures the insert path through the shared-connection model only; read
  throughput and mixed workloads are out of scope.

## Reading

For a single SQLite file, plan around roughly 240-270 writes per second on this class
of host regardless of client concurrency. Higher aggregate rates need multiple files
or one of the server engines.
