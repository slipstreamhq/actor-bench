# Actor Benchmark Report (actor-opt-stage1)

## Environment

- **Timestamp (UTC):** `2026-12-16T19:58:01Z`
- **Hardware slug:** `amd-ryzen-threadripper-pro-9975wx-32-cores-32c-64t-linux`
- **CPU:** `AMD Ryzen Threadripper PRO 9975WX 32-Cores` (32 physical cores / 64 logical threads)
- **OS / Kernel:** `Linux 7.3.8-1-cachyos` (x86_64)
- **Compiler:** `rustc 1.100.0 (0ef1bc386 2026-11-09)`
- **Filesystems:** `temp_dir` = `tmpfs`, NVMe WAL dir = `xfs`
- **Crate versions:**
  - `actix`: `0.13.6`
  - `actor-core`: `0.2.2`
  - `actors-tokio`: `0.4.2 (7823c5b5)`
  - `glommio`: `0.13.0 (a0908eff)`
  - `glommio-actors`: `0.1.0 (93250a69)`
  - `hdrhistogram`: `7.6.0`
  - `journal-core`: `0.1.1`
  - `kameo`: `0.22.2`
  - `ractor`: `0.16.6`
  - `tokio`: `1.54.2`

## Group: `local`

### `local_tell_burst_10k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors (local)` | bounded(256) | 220.28 us | 22.0 ns | **45.40M/s** | 500 | !Send LocalRef |
| `glommio-actors (shared)` | bounded(256) | 422.05 us | 42.2 ns | **23.70M/s** | 500 | Send ActorRef same-shard |
| `actors-tokio (local)` | bounded(256) | 198.58 us | 19.9 ns | **50.36M/s** | 500 | !Send LocalRef on LocalSet |
| `actors-tokio (shared)` | bounded(256) | 384.75 us | 38.5 ns | **25.99M/s** | 500 | Send ActorRef same-shard |
| `actix` | unbounded (do_send) | 369.90 us | 37.0 ns | **27.04M/s** | 500 | do_send bypasses mailbox cap |
| `kameo` | bounded(256) | 1.86 ms | 185.9 ns | **5.38M/s** | 500 | Tokio current_thread |
| `ractor` | unbounded | 988.31 us | 98.8 ns | **10.12M/s** | 500 | Tokio current_thread, unbounded cast |
| `raw-tokio` | bounded(256) | 450.03 us | 45.0 ns | **22.22M/s** | 500 | bare mpsc::channel reference floor |

### `local_ask_ping_pong`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors (local)` | bounded(256) | 89.21 us | 89.2 ns | **11.21M/s** | 500 | !Send LocalRef |
| `glommio-actors (shared)` | bounded(256) | 155.24 us | 155.2 ns | **6.44M/s** | 500 | Send ActorRef same-shard |
| `actors-tokio (local)` | bounded(256) | 223.16 us | 223.2 ns | **4.48M/s** | 500 | !Send LocalRef on LocalSet |
| `actors-tokio (shared)` | bounded(256) | 278.06 us | 278.1 ns | **3.60M/s** | 500 | Send ActorRef same-shard |
| `actix` | bounded(256) | 253.94 us | 253.9 ns | **3.94M/s** | 500 |  |
| `kameo` | bounded(256) | 397.00 us | 397.0 ns | **2.52M/s** | 500 | Tokio current_thread |
| `ractor` | unbounded | 309.22 us | 309.2 ns | **3.23M/s** | 500 | Tokio current_thread |
| `raw-tokio` | bounded(256) | 223.88 us | 223.9 ns | **4.47M/s** | 500 | bare mpsc + oneshot reference floor |

### `local_spawn_teardown_1k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors (local)` | bounded(256) | 315.27 us | 315.3 ns | **3.17M/s** | 40 | LocalActorSystem::shutdown gate wait |
| `actors-tokio (local)` | bounded(256) | 424.16 us | 424.2 ns | **2.36M/s** | 40 | LocalActorSystem::shutdown TaskGate wait |
| `actix` | bounded(256) | 335.77 us | 335.8 ns | **2.98M/s** | 40 | waits for all 1k Actor::stopped() hooks |
| `kameo` | bounded(256) | 1.52 ms | 1.52 us | **656.2K/s** | 40 | stop_gracefully + wait_for_shutdown |
| `ractor` | unbounded | 1.01 ms | 1.01 us | **993.7K/s** | 40 | Actor::spawn + stop + JoinHandle await |
| `raw-tokio` | bounded(256) | 312.38 us | 312.4 ns | **3.20M/s** | 40 | drop senders + JoinHandle await |

## Group: `multicore`

### `xcore_ask_rtt`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 2.35 ms | 4.70 us | **212.7K/s** | 492 | Unbound(4), driver -> shard 1 |
| `actors-tokio` | bounded(1024) | 1.06 ms | 2.11 us | **473.0K/s** | 500 | 4 LocalSet shards, driver -> shard 1 |
| `actix` | bounded(1024) | 1.14 ms | 2.28 us | **437.9K/s** | 500 | 4 Arbiters, driver -> Arbiter 1 |
| `kameo` | bounded(1024) | 1.46 ms | 2.92 us | **342.2K/s** | 500 | Tokio multi_thread(4), main -> worker |
| `ractor` | unbounded | 1.14 ms | 2.27 us | **440.3K/s** | 500 | Tokio multi_thread(4), main -> worker |
| `raw-tokio` | bounded(1024) | 1.15 ms | 2.31 us | **433.7K/s** | 500 | Tokio multi_thread(4), main -> worker |

### `xcore_burst_10k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 338.55 us | 33.9 ns | **29.54M/s** | 500 |  |
| `actors-tokio` | bounded(1024) | 323.66 us | 32.4 ns | **30.90M/s** | 500 |  |
| `actix` | unbounded (do_send) | 2.24 ms | 223.8 ns | **4.47M/s** | 500 | do_send bypasses mailbox cap |
| `kameo` | bounded(1024) | 2.89 ms | 288.6 ns | **3.46M/s** | 415 |  |
| `ractor` | unbounded | 1.69 ms | 168.6 ns | **5.93M/s** | 500 | unbounded cast |
| `raw-tokio` | bounded(1024) | 713.07 us | 71.3 ns | **14.03M/s** | 500 |  |

### `fanin_4to1_40k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 2.56 ms | 64.0 ns | **15.64M/s** | 40 |  |
| `actors-tokio` | bounded(1024) | 3.68 ms | 92.0 ns | **10.86M/s** | 40 |  |
| `actix` | unbounded (do_send) | 3.99 ms | 99.8 ns | **10.02M/s** | 40 | do_send bypasses mailbox cap |
| `kameo` | bounded(1024) | 11.09 ms | 277.3 ns | **3.61M/s** | 40 |  |
| `ractor` | unbounded | 8.02 ms | 200.6 ns | **4.98M/s** | 40 | unbounded cast |
| `raw-tokio` | bounded(1024) | 4.26 ms | 106.5 ns | **9.39M/s** | 40 |  |

### `ring_100_actors_10k_hops`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(64) | 24.22 ms | 2.42 us | **412.8K/s** | 40 | 1 token, interleaved i%4 (100% cross-shard) |
| `actors-tokio` | bounded(64) | 12.81 ms | 1.28 us | **780.6K/s** | 40 | 1 token, interleaved i%4 (100% cross-shard) |
| `actix` | unbounded (do_send) | 12.11 ms | 1.21 us | **825.5K/s** | 40 | 1 token, interleaved i%4 (100% cross-shard) |
| `kameo` | bounded(64) | 3.36 ms | 335.8 ns | **2.98M/s** | 40 | 1 token, Tokio multi_thread(4) (LIFO co-locates on 1 worker) |
| `ractor` | unbounded | 2.48 ms | 247.9 ns | **4.03M/s** | 40 | 1 token, Tokio multi_thread(4) (LIFO co-locates on 1 worker) |
| `raw-tokio` | bounded(64) | 1.36 ms | 135.8 ns | **7.37M/s** | 40 | 1 token, Tokio multi_thread(4) (LIFO co-locates on 1 worker) |

### `ring_100_actors_10k_hops_contiguous`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(64) | 1.94 ms | 194.2 ns | **5.15M/s** | 40 | 1 token, contiguous 25/shard (96% same-shard) |
| `actors-tokio` | bounded(64) | 1.41 ms | 141.3 ns | **7.08M/s** | 40 | 1 token, contiguous 25/shard (96% same-shard) |
| `actix` | unbounded (do_send) | 1.22 ms | 121.9 ns | **8.20M/s** | 40 | 1 token, contiguous 25/shard (96% same-shard) |
| `kameo` | bounded(64) | N/A | N/A | N/A | 0 | Tokio multi_thread(4) has no shard pinning, see ring_100_actors_10k_hops (LIFO single-worker) |
| `ractor` | unbounded | N/A | N/A | N/A | 0 | Tokio multi_thread(4) has no shard pinning, see ring_100_actors_10k_hops (LIFO single-worker) |
| `raw-tokio` | bounded(64) | N/A | N/A | N/A | 0 | Tokio multi_thread(4) has no shard pinning, see ring_100_actors_10k_hops (LIFO single-worker) |

### `ring_100_actors_64_tokens`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(128) | 2.25 ms | 35.1 ns | **28.47M/s** | 40 | 64 concurrent tokens x 1k hops, interleaved i%4 |
| `actors-tokio` | bounded(128) | 1.32 ms | 20.6 ns | **48.60M/s** | 40 | 64 concurrent tokens x 1k hops, interleaved i%4 |
| `actix` | unbounded (do_send) | 1.34 ms | 20.9 ns | **47.81M/s** | 40 | 64 concurrent tokens x 1k hops, interleaved i%4 |
| `kameo` | bounded(128) | 9.54 ms | 149.1 ns | **6.71M/s** | 40 | 64 concurrent tokens x 1k hops, multi_thread(4) |
| `ractor` | unbounded | 2.74 ms | 42.8 ns | **23.37M/s** | 40 | 64 concurrent tokens x 1k hops, multi_thread(4) |
| `raw-tokio` | bounded(128) | 2.47 ms | 38.6 ns | **25.89M/s** | 40 | 64 concurrent tokens x 1k hops, multi_thread(4) |

## Group: `entities`

### `entities_1k_uniform_40k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 5.36 ms | 134.1 ns | **7.46M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actors-tokio` | bounded(1024) | 4.27 ms | 106.7 ns | **9.37M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actix` | unbounded (do_send) | 4.08 ms | 102.0 ns | **9.80M/s** | 40 | static Arc<Vec<Addr>> + HashPartitioner + do_send |
| `kameo` | bounded(1024) | 3.25 ms | 81.3 ns | **12.30M/s** | 40 | static Arc<Vec<ActorRef>> |
| `ractor` | unbounded | 2.24 ms | 56.0 ns | **17.84M/s** | 40 | static Arc<Vec<ActorRef>> + unbounded cast |
| `raw-tokio` | bounded(1024) | 1.28 ms | 32.0 ns | **31.29M/s** | 40 | static Arc<Vec<mpsc::Sender>> floor |

### `entities_1k_skewed_40k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 4.76 ms | 119.0 ns | **8.40M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actors-tokio` | bounded(1024) | 3.76 ms | 94.1 ns | **10.63M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actix` | unbounded (do_send) | 3.56 ms | 89.1 ns | **11.23M/s** | 40 | static Arc<Vec<Addr>> + HashPartitioner + do_send |
| `kameo` | bounded(1024) | 3.47 ms | 86.7 ns | **11.54M/s** | 40 | static Arc<Vec<ActorRef>> |
| `ractor` | unbounded | 2.37 ms | 59.3 ns | **16.87M/s** | 40 | static Arc<Vec<ActorRef>> + unbounded cast |
| `raw-tokio` | bounded(1024) | 1.51 ms | 37.9 ns | **26.42M/s** | 40 | static Arc<Vec<mpsc::Sender>> floor |

## Group: `backpressure`

### `backpressure_cap64_slow_consumer_20k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(64) | 4.56 ms | 228.2 ns | **4.38M/s** | 40 | async bounded tell().await |
| `actors-tokio` | bounded(64) | 4.99 ms | 249.3 ns | **4.01M/s** | 40 | async bounded tell().await |
| `actix` | unbounded (do_send) | N/A | N/A | N/A | 0 | Addr::do_send bypasses capacity; no async bounded fire-and-forget tell |
| `kameo` | bounded(64) | 9.31 ms | 465.7 ns | **2.15M/s** | 40 | async bounded tell().send().await |
| `ractor` | unbounded | N/A | N/A | N/A | 0 | ractor uses unbounded Tokio mpsc channels natively |
| `raw-tokio` | bounded(64) | 5.60 ms | 280.1 ns | **3.57M/s** | 40 | bare mpsc::Sender::send().await floor |

## Group: `tail-latency`

### `tail_uniform_c64_100k`

| Engine | Mailbox | Throughput | p50 | p95 | p99 | p99.9 | Max | Notes |
|---|---|---:|---:|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | **6.70M/s** | 9.93 us | 13.97 us | 15.76 us | 18.67 us | 829.44 us | 64 concurrent asks across 1k ShardRegion entities |
| `actors-tokio` | bounded(1024) | **8.38M/s** | 8.05 us | 11.82 us | 13.81 us | 22.66 us | 755.71 us | 64 concurrent asks across 1k ShardRegion entities |
| `actix` | bounded(1024) | **8.33M/s** | 8.04 us | 11.75 us | 13.47 us | 20.56 us | 892.41 us | 4 Arbiters (HashPartitioner), 64 concurrent asks across 1k entities |
| `kameo` | bounded(1024) | **9.19M/s** | 440.0 ns | 18.88 us | 25.81 us | 93.31 us | 494.33 us | Tokio multi_thread(4), 64 concurrent asks across 1k entities |
| `ractor` | unbounded | **11.51M/s** | 331.0 ns | 13.22 us | 16.78 us | 53.76 us | 643.58 us | Tokio multi_thread(4), 64 concurrent asks across 1k entities |
| `raw-tokio` | bounded(1024) | **16.70M/s** | 220.0 ns | 8.77 us | 11.57 us | 70.21 us | 649.22 us | Tokio multi_thread(4), 64 concurrent asks across 1k entities |

### `tail_mixed_interference_c64_100k`

| Engine | Mailbox | Throughput | p50 | p95 | p99 | p99.9 | Max | Notes |
|---|---|---:|---:|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | **4.64M/s** | 8.52 us | 38.78 us | 58.56 us | 87.94 us | 618.50 us | fast-entity p50..p99.9 under 1% 20us heavy neighbors |
| `actors-tokio` | bounded(1024) | **4.96M/s** | 6.80 us | 40.70 us | 65.79 us | 126.91 us | 677.38 us | fast-entity p50..p99.9 under 1% 20us heavy neighbors |
| `actix` | bounded(1024) | **5.01M/s** | 6.35 us | 41.09 us | 61.44 us | 97.09 us | 560.13 us | 4 Arbiters (HashPartitioner), fast-entity p50..p99.9 under 1% heavy |
| `kameo` | bounded(1024) | **6.69M/s** | 391.0 ns | 35.04 us | 60.29 us | 95.55 us | 395.01 us | Tokio multi_thread(4), fast-entity p50..p99.9 under 1% heavy |
| `ractor` | unbounded | **6.66M/s** | 691.0 ns | 35.01 us | 60.03 us | 103.17 us | 230.91 us | Tokio multi_thread(4), fast-entity p50..p99.9 under 1% heavy |
| `raw-tokio` | bounded(1024) | **9.36M/s** | 231.0 ns | 27.68 us | 48.93 us | 84.35 us | 540.16 us | Tokio multi_thread(4), fast-entity p50..p99.9 under 1% heavy |

## Group: `wal`

### `wal_32_entities_64b_every_batch_tmpfs`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | group-commit | 31.55 us | 985.9 ns | **1.01M/s** | 40 | GlommioWal io_uring on temp_dir (tmpfs) |
| `actors-tokio` | group-commit | 25.75 us | 804.8 ns | **1.24M/s** | 40 | TokioWal spawn_blocking on temp_dir (tmpfs) |

### `wal_32_entities_64b_every_batch_nvme`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | group-commit | 8.37 ms | 261.53 us | **3.8K/s** | 40 | GlommioWal io_uring real fdatasync |
| `actors-tokio` | group-commit | 8.45 ms | 263.98 us | **3.8K/s** | 40 | TokioWal spawn_blocking real sync_data |

### `wal_64_entities_1k_nosync_nvme`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | group-commit | 35.77 us | 558.9 ns | **1.79M/s** | 40 | GlommioWal io_uring 1 KiB NoSync |
| `actors-tokio` | group-commit | 49.09 us | 767.1 ns | **1.30M/s** | 40 | TokioWal spawn_blocking 1 KiB NoSync |

### `wal_recovery_1000_frames_nvme`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | recovery-scan | 65.65 us | 65.6 ns | **15.23M/s** | 40 | GlommioWal::open CRC32C + index rebuild (warm page cache) |
| `actors-tokio` | recovery-scan | 63.86 us | 63.9 ns | **15.66M/s** | 40 | TokioWal::open CRC32C + index rebuild (warm page cache) |

