# actor-bench

Process-isolated cross-runtime Rust actor benchmark suite with hardware-grouped historical records.

## Frameworks Compared

| Engine | Runtime Model | Mailbox Policy |
|---|---|---|
| `glommio-actors` | Glommio `io_uring` thread-per-core (`!Send` local + `Send` cross-shard) | Bounded (matched capacity) |
| `actors-tokio` | Tokio `LocalSet` thread-per-core (`!Send` local + `Send` cross-shard) | Bounded (matched capacity) |
| `actix` | Tokio `LocalSet` per `Arbiter` thread (`!Send` actors) | Bounded `send`, unbounded `do_send` |
| `kameo` | Tokio `current_thread` (1 core) / `multi_thread(4)` (4 cores) | Bounded (`mailbox::bounded`) |
| `ractor` | Tokio `current_thread` (1 core) / `multi_thread(4)` (4 cores) | Unbounded (`ractor` native) |
| `raw-tokio` | Bare Tokio tasks over `tokio::sync::mpsc` + `oneshot` | Bounded reference floor |

## Methodology

- **Process isolation and rotated order:** The orchestrator runs each `(group, engine)` pair sequentially in a fresh child process so runtimes never share thread pools, allocators, or scheduler state, rotating which engine goes first across groups to prevent systematic thermal drift.
- **Equal core budget and out-of-the-box defaults:** Group A runs on 1 core/thread. Groups B, C, D, and E pin every contender to 4 worker threads/shards (plus 1 idle/driver main thread). All engines run with tracing disabled and out-of-the-box mailbox batching defaults. Thread-per-core entity placement uses identical FNV-1a `HashPartitioner` mapping across `glommio-actors`, `actors-tokio`, and `actix`.
- **Deterministic workloads and checksums:** Every engine executes the exact same pre-generated operation sequence and asserts the exact expected total balance/sum after every run so dropped or skipped work fails loudly.
- **Hardware-grouped records:** Saved runs are written to `results/<hardware-slug>/<YYYY-MM-DD>-<label>.{json,md}` along with `LATEST.md`, capturing CPU model, physical/logical cores, Linux kernel, `rustc` version, filesystem types, and exact crate versions/git commits from `Cargo.lock`.

## Workload Groups

1. `local` (1 core): `local_tell_burst_10k`, `local_ask_ping_pong`, `local_spawn_teardown_1k`
2. `multicore` (4 cores): `xcore_ask_rtt`, `xcore_burst_10k`, `fanin_4to1_40k`, `ring_100_actors_10k_hops` (1 token, interleaved `i % 4`), `ring_100_actors_10k_hops_contiguous` (1 token, contiguous 25/shard), `ring_100_actors_64_tokens` (64 concurrent tokens x 1k hops, interleaved `i % 4`)
3. `entities` (4 cores, 1,000 stateful entities): `entities_1k_uniform_40k`, `entities_1k_skewed_40k` (80% traffic to 20 hot keys)
4. `backpressure` (4 cores, cap=64): `backpressure_cap64_slow_consumer_20k`
5. `tail-latency` (4 cores, `hdrhistogram`, 64 concurrent asks, 100k measured): `tail_uniform_c64_100k`, `tail_mixed_interference_c64_100k` (99% fast entities + 1% 20us heavy entities)
6. `wal` (1 shard, `glommio-actors` vs `actors-tokio`): `wal_32_entities_64b_every_batch_tmpfs`, `wal_32_entities_64b_every_batch_nvme`, `wal_64_entities_1k_nosync_nvme`, `wal_recovery_1000_frames_nvme`

## Usage

Run the full suite and save JSON + Markdown records under `results/<hardware-slug>/`:

```bash
cargo run --release -- run --save --label baseline
```

Run a subset of groups or engines:

```bash
cargo run --release -- run --groups local,multicore --engines glommio-actors,actors-tokio,actix
```

Compare two historical JSON runs (for example, before and after a runtime update):

```bash
cargo run --release -- compare \
  results/<hardware-slug>/2026-12-16-baseline.json \
  results/<hardware-slug>/2026-12-20-post-pr334.json
```
