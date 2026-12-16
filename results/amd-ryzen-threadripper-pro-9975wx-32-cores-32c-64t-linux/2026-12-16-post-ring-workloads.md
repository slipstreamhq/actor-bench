# Actor Benchmark Report (post-ring-workloads)

## Environment

- **Timestamp (UTC):** `2026-12-16T16:38:25Z`
- **Hardware slug:** `amd-ryzen-threadripper-pro-9975wx-32-cores-32c-64t-linux`
- **CPU:** `AMD Ryzen Threadripper PRO 9975WX 32-Cores` (32 physical cores / 64 logical threads)
- **OS / Kernel:** `Linux 7.3.8-1-cachyos` (x86_64)
- **Compiler:** `rustc 1.100.0 (0ef1bc386 2026-11-09)`
- **Filesystems:** `/tmp` = `tmpfs`, NVMe WAL dir = `xfs`
- **Crate versions:**
  - `actix`: `0.13.6`
  - `actor-core`: `0.2.1`
  - `actors-tokio`: `0.4.1 (1fa51f82)`
  - `glommio`: `0.13.0 (a0908eff)`
  - `glommio-actors`: `0.1.0 (500ac4b1)`
  - `hdrhistogram`: `7.6.0`
  - `journal-core`: `0.1.1`
  - `kameo`: `0.22.2`
  - `ractor`: `0.16.6`
  - `tokio`: `1.54.2`

## Group: `local`

### `local_tell_burst_10k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors (local)` | bounded(256) | 401.13 us | 40.1 ns | **24.93M/s** | 500 | !Send LocalRef |
| `glommio-actors (shared)` | bounded(256) | 537.31 us | 53.7 ns | **18.61M/s** | 500 | Send ActorRef same-shard |
| `actors-tokio (local)` | bounded(256) | 409.70 us | 41.0 ns | **24.41M/s** | 500 | !Send LocalRef on LocalSet |
| `actors-tokio (shared)` | bounded(256) | 547.44 us | 54.7 ns | **18.27M/s** | 500 | Send ActorRef same-shard |
| `actix` | cap(256) / do_send | 357.87 us | 35.8 ns | **27.95M/s** | 500 | do_send bypasses mailbox cap |
| `kameo` | bounded(256) | 1.95 ms | 195.4 ns | **5.12M/s** | 500 | Tokio current_thread |
| `ractor` | unbounded | 1.30 ms | 130.2 ns | **7.68M/s** | 500 | Tokio current_thread, unbounded cast |
| `raw-tokio` | bounded(256) | 449.93 us | 45.0 ns | **22.23M/s** | 500 | bare mpsc::channel reference floor |

### `local_ask_ping_pong`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors (local)` | bounded(256) | 126.89 us | 126.9 ns | **7.88M/s** | 500 | !Send LocalRef |
| `glommio-actors (shared)` | bounded(256) | 201.74 us | 201.7 ns | **4.96M/s** | 500 | Send ActorRef same-shard |
| `actors-tokio (local)` | bounded(256) | 240.52 us | 240.5 ns | **4.16M/s** | 500 | !Send LocalRef on LocalSet |
| `actors-tokio (shared)` | bounded(256) | 311.76 us | 311.8 ns | **3.21M/s** | 500 | Send ActorRef same-shard |
| `actix` | bounded(256) | 251.90 us | 251.9 ns | **3.97M/s** | 500 |  |
| `kameo` | bounded(256) | 401.53 us | 401.5 ns | **2.49M/s** | 500 | Tokio current_thread |
| `ractor` | unbounded | 336.32 us | 336.3 ns | **2.97M/s** | 500 | Tokio current_thread |
| `raw-tokio` | bounded(256) | 219.15 us | 219.1 ns | **4.56M/s** | 500 | bare mpsc + oneshot reference floor |

### `local_spawn_teardown_1k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors (local)` | bounded(256) | 693.15 us | 693.1 ns | **1.44M/s** | 40 | LocalActorSystem::shutdown gate wait |
| `actors-tokio (local)` | bounded(256) | 672.96 us | 673.0 ns | **1.49M/s** | 40 | LocalActorSystem::shutdown TaskGate wait |
| `actix` | bounded(256) | 339.63 us | 339.6 ns | **2.94M/s** | 40 | waits for all 1k Actor::stopped() hooks |
| `kameo` | bounded(256) | 1.56 ms | 1.56 us | **640.2K/s** | 40 | stop_gracefully + wait_for_shutdown |
| `ractor` | unbounded | 1.03 ms | 1.03 us | **970.2K/s** | 40 | Actor::spawn + stop + JoinHandle await |
| `raw-tokio` | bounded(256) | 311.65 us | 311.7 ns | **3.21M/s** | 40 | drop senders + JoinHandle await |

## Group: `multicore`

### `xcore_ask_rtt`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 2.29 ms | 4.57 us | **218.8K/s** | 500 | Unbound(4), driver -> shard 1 |
| `actors-tokio` | bounded(1024) | 1.15 ms | 2.29 us | **436.6K/s** | 500 | 4 LocalSet shards, driver -> shard 1 |
| `actix` | bounded(1024) | 1.10 ms | 2.20 us | **455.5K/s** | 500 | 4 Arbiters, driver -> Arbiter 1 |
| `kameo` | bounded(1024) | 1.22 ms | 2.44 us | **410.4K/s** | 500 | Tokio multi_thread(4), main -> worker |
| `ractor` | unbounded | 1.44 ms | 2.89 us | **346.3K/s** | 500 | Tokio multi_thread(4), main -> worker |
| `raw-tokio` | bounded(1024) | 1.06 ms | 2.12 us | **471.9K/s** | 500 | Tokio multi_thread(4), main -> worker |

### `xcore_burst_10k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 502.58 us | 50.3 ns | **19.90M/s** | 500 |  |
| `actors-tokio` | bounded(1024) | 363.64 us | 36.4 ns | **27.50M/s** | 500 |  |
| `actix` | cap(1024) / do_send | 2.20 ms | 219.8 ns | **4.55M/s** | 500 | do_send bypasses mailbox cap |
| `kameo` | bounded(1024) | 2.75 ms | 274.5 ns | **3.64M/s** | 437 |  |
| `ractor` | unbounded | 2.21 ms | 221.1 ns | **4.52M/s** | 500 | unbounded cast |
| `raw-tokio` | bounded(1024) | 758.85 us | 75.9 ns | **13.18M/s** | 500 |  |

### `fanin_4to1_40k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 4.50 ms | 112.6 ns | **8.88M/s** | 40 |  |
| `actors-tokio` | bounded(1024) | 5.20 ms | 130.1 ns | **7.69M/s** | 40 |  |
| `actix` | cap(1024) / do_send | 3.99 ms | 99.7 ns | **10.03M/s** | 40 | do_send bypasses mailbox cap |
| `kameo` | bounded(1024) | 11.81 ms | 295.2 ns | **3.39M/s** | 40 |  |
| `ractor` | unbounded | 8.97 ms | 224.2 ns | **4.46M/s** | 40 | unbounded cast |
| `raw-tokio` | bounded(1024) | 4.28 ms | 106.9 ns | **9.35M/s** | 40 |  |

### `ring_100_actors_10k_hops`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(64) | 24.24 ms | 2.42 us | **412.6K/s** | 40 | 1 token, interleaved i%4 (100% cross-shard) |
| `actors-tokio` | bounded(64) | 13.25 ms | 1.33 us | **754.5K/s** | 40 | 1 token, interleaved i%4 (100% cross-shard) |
| `actix` | cap(64) / do_send | 12.10 ms | 1.21 us | **826.5K/s** | 40 | 1 token, interleaved i%4 (100% cross-shard) |
| `kameo` | bounded(64) | 3.81 ms | 380.5 ns | **2.63M/s** | 40 | 1 token, Tokio multi_thread(4) |
| `ractor` | unbounded | 2.65 ms | 264.7 ns | **3.78M/s** | 40 | 1 token, Tokio multi_thread(4) |
| `raw-tokio` | bounded(64) | 1.27 ms | 126.7 ns | **7.90M/s** | 40 | 1 token, Tokio multi_thread(4) |

### `ring_100_actors_10k_hops_contiguous`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(64) | 2.37 ms | 237.3 ns | **4.21M/s** | 40 | 1 token, contiguous 25/shard (96% same-shard) |
| `actors-tokio` | bounded(64) | 1.89 ms | 189.4 ns | **5.28M/s** | 40 | 1 token, contiguous 25/shard (96% same-shard) |
| `actix` | cap(64) / do_send | 1.19 ms | 119.2 ns | **8.39M/s** | 40 | 1 token, contiguous 25/shard (96% same-shard) |
| `kameo` | bounded(64) | 3.45 ms | 345.1 ns | **2.90M/s** | 40 | 1 token, Tokio multi_thread(4) (unpinned) |
| `ractor` | unbounded | 2.68 ms | 267.5 ns | **3.74M/s** | 40 | 1 token, Tokio multi_thread(4) (unpinned) |
| `raw-tokio` | bounded(64) | 1.28 ms | 128.2 ns | **7.80M/s** | 40 | 1 token, Tokio multi_thread(4) (unpinned) |

### `ring_100_actors_64_tokens`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(128) | 2.92 ms | 45.7 ns | **21.90M/s** | 40 | 64 concurrent tokens x 1k hops, interleaved i%4 |
| `actors-tokio` | bounded(128) | 1.74 ms | 27.3 ns | **36.69M/s** | 40 | 64 concurrent tokens x 1k hops, interleaved i%4 |
| `actix` | cap(128) / do_send | 1.32 ms | 20.7 ns | **48.37M/s** | 40 | 64 concurrent tokens x 1k hops, interleaved i%4 |
| `kameo` | bounded(128) | 10.14 ms | 158.4 ns | **6.31M/s** | 40 | 64 concurrent tokens x 1k hops, multi_thread(4) |
| `ractor` | unbounded | 3.53 ms | 55.1 ns | **18.15M/s** | 40 | 64 concurrent tokens x 1k hops, multi_thread(4) |
| `raw-tokio` | bounded(128) | 2.45 ms | 38.3 ns | **26.08M/s** | 40 | 64 concurrent tokens x 1k hops, multi_thread(4) |

## Group: `entities`

### `entities_1k_uniform_40k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 6.08 ms | 152.0 ns | **6.58M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actors-tokio` | bounded(1024) | 4.86 ms | 121.5 ns | **8.23M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actix` | cap(1024) / do_send | 4.08 ms | 101.9 ns | **9.81M/s** | 40 | static Arc<Vec<Addr>> + do_send |
| `kameo` | bounded(1024) | 3.30 ms | 82.6 ns | **12.11M/s** | 40 | static Arc<Vec<ActorRef>> |
| `ractor` | unbounded | 2.44 ms | 61.0 ns | **16.41M/s** | 40 | static Arc<Vec<ActorRef>> + unbounded cast |
| `raw-tokio` | bounded(1024) | 1.35 ms | 33.9 ns | **29.52M/s** | 40 | static Arc<Vec<mpsc::Sender>> floor |

### `entities_1k_skewed_40k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 5.23 ms | 130.8 ns | **7.64M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actors-tokio` | bounded(1024) | 4.17 ms | 104.2 ns | **9.59M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actix` | cap(1024) / do_send | 3.75 ms | 93.8 ns | **10.66M/s** | 40 | static Arc<Vec<Addr>> + do_send |
| `kameo` | bounded(1024) | 3.53 ms | 88.4 ns | **11.32M/s** | 40 | static Arc<Vec<ActorRef>> |
| `ractor` | unbounded | 2.55 ms | 63.8 ns | **15.68M/s** | 40 | static Arc<Vec<ActorRef>> + unbounded cast |
| `raw-tokio` | bounded(1024) | 1.58 ms | 39.5 ns | **25.34M/s** | 40 | static Arc<Vec<mpsc::Sender>> floor |

## Group: `backpressure`

### `backpressure_cap64_slow_consumer_20k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(64) | 5.19 ms | 259.7 ns | **3.85M/s** | 40 | async bounded tell().await |
| `actors-tokio` | bounded(64) | 6.28 ms | 313.8 ns | **3.19M/s** | 40 | async bounded tell().await |
| `actix` | bounded(64) / do_send bypasses | N/A | N/A | N/A | 0 | Addr::do_send bypasses capacity; no async bounded fire-and-forget tell |
| `kameo` | bounded(64) | 9.60 ms | 480.2 ns | **2.08M/s** | 40 | async bounded tell().send().await |
| `ractor` | unbounded | N/A | N/A | N/A | 0 | ractor uses unbounded Tokio mpsc channels natively |
| `raw-tokio` | bounded(64) | 5.24 ms | 262.2 ns | **3.81M/s** | 40 | bare mpsc::Sender::send().await floor |

## Group: `tail-latency`

### `tail_uniform_c64_100k`

| Engine | Mailbox | Throughput | p50 | p95 | p99 | p99.9 | Max | Notes |
|---|---|---:|---:|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | **6.29M/s** | 10.52 us | 15.05 us | 17.39 us | 25.04 us | 892.93 us | 64 concurrent asks across 1k ShardRegion entities |
| `actors-tokio` | bounded(1024) | **7.38M/s** | 9.16 us | 13.53 us | 15.46 us | 19.61 us | 844.80 us | 64 concurrent asks across 1k ShardRegion entities |
| `actix` | bounded(1024) | **8.28M/s** | 7.98 us | 11.83 us | 13.62 us | 17.05 us | 1.05 ms | 4 Arbiters, 64 concurrent asks across 1k entities |
| `kameo` | bounded(1024) | **8.89M/s** | 431.0 ns | 20.61 us | 30.94 us | 106.75 us | 600.06 us | Tokio multi_thread(4), 64 concurrent asks across 1k entities |
| `ractor` | unbounded | **10.79M/s** | 341.0 ns | 17.52 us | 28.66 us | 54.37 us | 586.75 us | Tokio multi_thread(4), 64 concurrent asks across 1k entities |
| `raw-tokio` | bounded(1024) | **16.65M/s** | 230.0 ns | 8.58 us | 9.93 us | 81.47 us | 543.23 us | Tokio multi_thread(4), 64 concurrent asks across 1k entities |

### `tail_mixed_interference_c64_100k`

| Engine | Mailbox | Throughput | p50 | p95 | p99 | p99.9 | Max | Notes |
|---|---|---:|---:|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | **4.36M/s** | 9.13 us | 40.29 us | 62.69 us | 136.70 us | 590.34 us | fast-entity p50..p99.9 under 1% 20us heavy neighbors |
| `actors-tokio` | bounded(1024) | **4.78M/s** | 7.80 us | 40.16 us | 60.00 us | 91.26 us | 599.04 us | fast-entity p50..p99.9 under 1% 20us heavy neighbors |
| `actix` | bounded(1024) | **3.12M/s** | 3.67 us | 72.32 us | 106.30 us | 169.09 us | 618.50 us | 4 Arbiters, fast-entity p50..p99.9 under 1% heavy |
| `kameo` | bounded(1024) | **6.60M/s** | 451.0 ns | 32.67 us | 50.88 us | 74.11 us | 407.04 us | Tokio multi_thread(4), fast-entity p50..p99.9 under 1% heavy |
| `ractor` | unbounded | **7.38M/s** | 341.0 ns | 31.10 us | 53.57 us | 90.94 us | 402.94 us | Tokio multi_thread(4), fast-entity p50..p99.9 under 1% heavy |
| `raw-tokio` | bounded(1024) | **9.34M/s** | 201.0 ns | 26.48 us | 50.37 us | 90.69 us | 362.75 us | Tokio multi_thread(4), fast-entity p50..p99.9 under 1% heavy |

## Group: `wal`

### `wal_32_entities_64b_every_batch_tmpfs`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | group-commit | 29.35 us | 917.2 ns | **1.09M/s** | 40 | GlommioWal io_uring on /tmp |
| `actors-tokio` | group-commit | 26.45 us | 826.5 ns | **1.21M/s** | 40 | TokioWal spawn_blocking on /tmp |

### `wal_32_entities_64b_every_batch_nvme`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | group-commit | 5.63 ms | 176.08 us | **5.7K/s** | 40 | GlommioWal io_uring real fdatasync |
| `actors-tokio` | group-commit | 5.14 ms | 160.57 us | **6.2K/s** | 40 | TokioWal spawn_blocking real sync_data |

### `wal_64_entities_1k_nosync_nvme`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | group-commit | 35.93 us | 561.4 ns | **1.78M/s** | 40 | GlommioWal io_uring 1 KiB NoSync |
| `actors-tokio` | group-commit | 71.05 us | 1.11 us | **900.8K/s** | 40 | TokioWal spawn_blocking 1 KiB NoSync |

### `wal_recovery_1000_frames_nvme`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | recovery-scan | 74.86 us | 74.9 ns | **13.36M/s** | 40 | GlommioWal::open CRC32C + index rebuild |
| `actors-tokio` | recovery-scan | 97.86 us | 97.9 ns | **10.22M/s** | 40 | TokioWal::open CRC32C + index rebuild |

