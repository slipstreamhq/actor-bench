# Actor Benchmark Report (fair-defaults)

## Environment

- **Timestamp (UTC):** `2026-12-16T17:16:50Z`
- **Hardware slug:** `amd-ryzen-threadripper-pro-9975wx-32-cores-32c-64t-linux`
- **CPU:** `AMD Ryzen Threadripper PRO 9975WX 32-Cores` (32 physical cores / 64 logical threads)
- **OS / Kernel:** `Linux 7.3.8-1-cachyos` (x86_64)
- **Compiler:** `rustc 1.100.0 (0ef1bc386 2026-11-09)`
- **Filesystems:** `temp_dir` = `tmpfs`, NVMe WAL dir = `xfs`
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
| `glommio-actors (local)` | bounded(256) | 397.82 us | 39.8 ns | **25.14M/s** | 500 | !Send LocalRef |
| `glommio-actors (shared)` | bounded(256) | 526.11 us | 52.6 ns | **19.01M/s** | 500 | Send ActorRef same-shard |
| `actors-tokio (local)` | bounded(256) | 468.14 us | 46.8 ns | **21.36M/s** | 500 | !Send LocalRef on LocalSet |
| `actors-tokio (shared)` | bounded(256) | 600.45 us | 60.0 ns | **16.66M/s** | 500 | Send ActorRef same-shard |
| `actix` | unbounded (do_send) | 364.85 us | 36.5 ns | **27.41M/s** | 500 | do_send bypasses mailbox cap |
| `kameo` | bounded(256) | 1.86 ms | 186.4 ns | **5.36M/s** | 500 | Tokio current_thread |
| `ractor` | unbounded | 980.19 us | 98.0 ns | **10.20M/s** | 500 | Tokio current_thread, unbounded cast |
| `raw-tokio` | bounded(256) | 450.21 us | 45.0 ns | **22.21M/s** | 500 | bare mpsc::channel reference floor |

### `local_ask_ping_pong`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors (local)` | bounded(256) | 136.05 us | 136.1 ns | **7.35M/s** | 500 | !Send LocalRef |
| `glommio-actors (shared)` | bounded(256) | 198.17 us | 198.2 ns | **5.05M/s** | 500 | Send ActorRef same-shard |
| `actors-tokio (local)` | bounded(256) | 264.28 us | 264.3 ns | **3.78M/s** | 500 | !Send LocalRef on LocalSet |
| `actors-tokio (shared)` | bounded(256) | 333.56 us | 333.6 ns | **3.00M/s** | 500 | Send ActorRef same-shard |
| `actix` | bounded(256) | 248.33 us | 248.3 ns | **4.03M/s** | 500 |  |
| `kameo` | bounded(256) | 391.67 us | 391.7 ns | **2.55M/s** | 500 | Tokio current_thread |
| `ractor` | unbounded | 312.94 us | 312.9 ns | **3.20M/s** | 500 | Tokio current_thread |
| `raw-tokio` | bounded(256) | 223.71 us | 223.7 ns | **4.47M/s** | 500 | bare mpsc + oneshot reference floor |

### `local_spawn_teardown_1k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors (local)` | bounded(256) | 667.64 us | 667.6 ns | **1.50M/s** | 40 | LocalActorSystem::shutdown gate wait |
| `actors-tokio (local)` | bounded(256) | 687.06 us | 687.1 ns | **1.46M/s** | 40 | LocalActorSystem::shutdown TaskGate wait |
| `actix` | bounded(256) | 335.81 us | 335.8 ns | **2.98M/s** | 40 | waits for all 1k Actor::stopped() hooks |
| `kameo` | bounded(256) | 1.53 ms | 1.53 us | **654.2K/s** | 40 | stop_gracefully + wait_for_shutdown |
| `ractor` | unbounded | 1.02 ms | 1.02 us | **980.3K/s** | 40 | Actor::spawn + stop + JoinHandle await |
| `raw-tokio` | bounded(256) | 311.80 us | 311.8 ns | **3.21M/s** | 40 | drop senders + JoinHandle await |

## Group: `multicore`

### `xcore_ask_rtt`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 2.63 ms | 5.27 us | **189.8K/s** | 427 | Unbound(4), driver -> shard 1 |
| `actors-tokio` | bounded(1024) | 1.16 ms | 2.31 us | **432.9K/s** | 500 | 4 LocalSet shards, driver -> shard 1 |
| `actix` | bounded(1024) | 1.06 ms | 2.12 us | **471.9K/s** | 500 | 4 Arbiters, driver -> Arbiter 1 |
| `kameo` | bounded(1024) | 1.34 ms | 2.68 us | **373.4K/s** | 500 | Tokio multi_thread(4), main -> worker |
| `ractor` | unbounded | 1.20 ms | 2.41 us | **415.5K/s** | 500 | Tokio multi_thread(4), main -> worker |
| `raw-tokio` | bounded(1024) | 1.33 ms | 2.67 us | **374.7K/s** | 500 | Tokio multi_thread(4), main -> worker |

### `xcore_burst_10k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 491.72 us | 49.2 ns | **20.34M/s** | 500 |  |
| `actors-tokio` | bounded(1024) | 631.04 us | 63.1 ns | **15.85M/s** | 500 |  |
| `actix` | unbounded (do_send) | 2.21 ms | 220.5 ns | **4.53M/s** | 500 | do_send bypasses mailbox cap |
| `kameo` | bounded(1024) | 2.86 ms | 285.9 ns | **3.50M/s** | 420 |  |
| `ractor` | unbounded | 1.68 ms | 168.4 ns | **5.94M/s** | 500 | unbounded cast |
| `raw-tokio` | bounded(1024) | 704.41 us | 70.4 ns | **14.20M/s** | 500 |  |

### `fanin_4to1_40k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 6.04 ms | 151.0 ns | **6.62M/s** | 40 |  |
| `actors-tokio` | bounded(1024) | 6.75 ms | 168.9 ns | **5.92M/s** | 40 |  |
| `actix` | unbounded (do_send) | 3.97 ms | 99.2 ns | **10.08M/s** | 40 | do_send bypasses mailbox cap |
| `kameo` | bounded(1024) | 11.63 ms | 290.8 ns | **3.44M/s** | 40 |  |
| `ractor` | unbounded | 8.05 ms | 201.2 ns | **4.97M/s** | 40 | unbounded cast |
| `raw-tokio` | bounded(1024) | 4.20 ms | 105.0 ns | **9.52M/s** | 40 |  |

### `ring_100_actors_10k_hops`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(64) | 24.25 ms | 2.43 us | **412.3K/s** | 40 | 1 token, interleaved i%4 (100% cross-shard) |
| `actors-tokio` | bounded(64) | 13.49 ms | 1.35 us | **741.1K/s** | 40 | 1 token, interleaved i%4 (100% cross-shard) |
| `actix` | unbounded (do_send) | 12.07 ms | 1.21 us | **828.3K/s** | 40 | 1 token, interleaved i%4 (100% cross-shard) |
| `kameo` | bounded(64) | 3.47 ms | 347.1 ns | **2.88M/s** | 40 | 1 token, Tokio multi_thread(4) (LIFO co-locates on 1 worker) |
| `ractor` | unbounded | 2.51 ms | 250.9 ns | **3.99M/s** | 40 | 1 token, Tokio multi_thread(4) (LIFO co-locates on 1 worker) |
| `raw-tokio` | bounded(64) | 1.29 ms | 128.5 ns | **7.78M/s** | 40 | 1 token, Tokio multi_thread(4) (LIFO co-locates on 1 worker) |

### `ring_100_actors_10k_hops_contiguous`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(64) | 2.31 ms | 231.0 ns | **4.33M/s** | 40 | 1 token, contiguous 25/shard (96% same-shard) |
| `actors-tokio` | bounded(64) | 1.87 ms | 187.0 ns | **5.35M/s** | 40 | 1 token, contiguous 25/shard (96% same-shard) |
| `actix` | unbounded (do_send) | 1.25 ms | 125.5 ns | **7.97M/s** | 40 | 1 token, contiguous 25/shard (96% same-shard) |
| `kameo` | bounded(64) | N/A | N/A | N/A | 0 | Tokio multi_thread(4) has no shard pinning, see ring_100_actors_10k_hops (LIFO single-worker) |
| `ractor` | unbounded | N/A | N/A | N/A | 0 | Tokio multi_thread(4) has no shard pinning, see ring_100_actors_10k_hops (LIFO single-worker) |
| `raw-tokio` | bounded(64) | N/A | N/A | N/A | 0 | Tokio multi_thread(4) has no shard pinning, see ring_100_actors_10k_hops (LIFO single-worker) |

### `ring_100_actors_64_tokens`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(128) | 2.61 ms | 40.8 ns | **24.48M/s** | 40 | 64 concurrent tokens x 1k hops, interleaved i%4 |
| `actors-tokio` | bounded(128) | 1.82 ms | 28.4 ns | **35.24M/s** | 40 | 64 concurrent tokens x 1k hops, interleaved i%4 |
| `actix` | unbounded (do_send) | 1.36 ms | 21.3 ns | **47.01M/s** | 40 | 64 concurrent tokens x 1k hops, interleaved i%4 |
| `kameo` | bounded(128) | 9.40 ms | 146.8 ns | **6.81M/s** | 40 | 64 concurrent tokens x 1k hops, multi_thread(4) |
| `ractor` | unbounded | 2.83 ms | 44.2 ns | **22.60M/s** | 40 | 64 concurrent tokens x 1k hops, multi_thread(4) |
| `raw-tokio` | bounded(128) | 2.45 ms | 38.3 ns | **26.11M/s** | 40 | 64 concurrent tokens x 1k hops, multi_thread(4) |

## Group: `entities`

### `entities_1k_uniform_40k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 6.23 ms | 155.6 ns | **6.42M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actors-tokio` | bounded(1024) | 4.62 ms | 115.5 ns | **8.66M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actix` | unbounded (do_send) | 4.02 ms | 100.4 ns | **9.96M/s** | 40 | static Arc<Vec<Addr>> + HashPartitioner + do_send |
| `kameo` | bounded(1024) | 3.23 ms | 80.8 ns | **12.37M/s** | 40 | static Arc<Vec<ActorRef>> |
| `ractor` | unbounded | 2.24 ms | 56.1 ns | **17.82M/s** | 40 | static Arc<Vec<ActorRef>> + unbounded cast |
| `raw-tokio` | bounded(1024) | 1.32 ms | 32.9 ns | **30.40M/s** | 40 | static Arc<Vec<mpsc::Sender>> floor |

### `entities_1k_skewed_40k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 5.24 ms | 130.9 ns | **7.64M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actors-tokio` | bounded(1024) | 4.09 ms | 102.3 ns | **9.78M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actix` | unbounded (do_send) | 3.62 ms | 90.6 ns | **11.04M/s** | 40 | static Arc<Vec<Addr>> + HashPartitioner + do_send |
| `kameo` | bounded(1024) | 3.42 ms | 85.6 ns | **11.68M/s** | 40 | static Arc<Vec<ActorRef>> |
| `ractor` | unbounded | 2.37 ms | 59.2 ns | **16.89M/s** | 40 | static Arc<Vec<ActorRef>> + unbounded cast |
| `raw-tokio` | bounded(1024) | 1.49 ms | 37.2 ns | **26.87M/s** | 40 | static Arc<Vec<mpsc::Sender>> floor |

## Group: `backpressure`

### `backpressure_cap64_slow_consumer_20k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(64) | 5.20 ms | 260.0 ns | **3.85M/s** | 40 | async bounded tell().await |
| `actors-tokio` | bounded(64) | 6.40 ms | 320.0 ns | **3.12M/s** | 40 | async bounded tell().await |
| `actix` | unbounded (do_send) | N/A | N/A | N/A | 0 | Addr::do_send bypasses capacity; no async bounded fire-and-forget tell |
| `kameo` | bounded(64) | 9.26 ms | 463.1 ns | **2.16M/s** | 40 | async bounded tell().send().await |
| `ractor` | unbounded | N/A | N/A | N/A | 0 | ractor uses unbounded Tokio mpsc channels natively |
| `raw-tokio` | bounded(64) | 5.52 ms | 276.0 ns | **3.62M/s** | 40 | bare mpsc::Sender::send().await floor |

## Group: `tail-latency`

### `tail_uniform_c64_100k`

| Engine | Mailbox | Throughput | p50 | p95 | p99 | p99.9 | Max | Notes |
|---|---|---:|---:|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | **2.87M/s** | 7.75 us | 89.28 us | 99.01 us | 146.30 us | 1.47 ms | 64 concurrent asks across 1k ShardRegion entities |
| `actors-tokio` | bounded(1024) | **7.22M/s** | 9.13 us | 13.67 us | 15.73 us | 20.22 us | 1.10 ms | 64 concurrent asks across 1k ShardRegion entities |
| `actix` | bounded(1024) | **8.41M/s** | 8.00 us | 11.63 us | 13.38 us | 23.92 us | 1.13 ms | 4 Arbiters (HashPartitioner), 64 concurrent asks across 1k entities |
| `kameo` | bounded(1024) | **8.97M/s** | 430.0 ns | 24.14 us | 34.43 us | 65.66 us | 798.21 us | Tokio multi_thread(4), 64 concurrent asks across 1k entities |
| `ractor` | unbounded | **11.47M/s** | 321.0 ns | 18.70 us | 30.25 us | 56.26 us | 498.69 us | Tokio multi_thread(4), 64 concurrent asks across 1k entities |
| `raw-tokio` | bounded(1024) | **15.90M/s** | 200.0 ns | 11.97 us | 18.93 us | 58.72 us | 866.82 us | Tokio multi_thread(4), 64 concurrent asks across 1k entities |

### `tail_mixed_interference_c64_100k`

| Engine | Mailbox | Throughput | p50 | p95 | p99 | p99.9 | Max | Notes |
|---|---|---:|---:|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | **4.31M/s** | 9.21 us | 41.47 us | 61.02 us | 85.63 us | 603.65 us | fast-entity p50..p99.9 under 1% 20us heavy neighbors |
| `actors-tokio` | bounded(1024) | **4.75M/s** | 7.70 us | 41.18 us | 63.36 us | 99.97 us | 590.85 us | fast-entity p50..p99.9 under 1% 20us heavy neighbors |
| `actix` | bounded(1024) | **4.97M/s** | 6.32 us | 40.67 us | 63.07 us | 101.89 us | 665.09 us | 4 Arbiters (HashPartitioner), fast-entity p50..p99.9 under 1% heavy |
| `kameo` | bounded(1024) | **6.66M/s** | 401.0 ns | 36.26 us | 58.72 us | 95.10 us | 358.14 us | Tokio multi_thread(4), fast-entity p50..p99.9 under 1% heavy |
| `ractor` | unbounded | **7.64M/s** | 311.0 ns | 31.41 us | 54.91 us | 81.02 us | 410.37 us | Tokio multi_thread(4), fast-entity p50..p99.9 under 1% heavy |
| `raw-tokio` | bounded(1024) | **9.45M/s** | 210.0 ns | 26.57 us | 46.02 us | 95.10 us | 514.82 us | Tokio multi_thread(4), fast-entity p50..p99.9 under 1% heavy |

## Group: `wal`

### `wal_32_entities_64b_every_batch_tmpfs`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | group-commit | 28.41 us | 887.9 ns | **1.13M/s** | 40 | GlommioWal io_uring on temp_dir (tmpfs) |
| `actors-tokio` | group-commit | 25.54 us | 798.2 ns | **1.25M/s** | 40 | TokioWal spawn_blocking on temp_dir (tmpfs) |

### `wal_32_entities_64b_every_batch_nvme`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | group-commit | 5.45 ms | 170.30 us | **5.9K/s** | 40 | GlommioWal io_uring real fdatasync |
| `actors-tokio` | group-commit | 5.11 ms | 159.64 us | **6.3K/s** | 40 | TokioWal spawn_blocking real sync_data |

### `wal_64_entities_1k_nosync_nvme`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | group-commit | 44.79 us | 699.9 ns | **1.43M/s** | 40 | GlommioWal io_uring 1 KiB NoSync |
| `actors-tokio` | group-commit | 66.52 us | 1.04 us | **962.1K/s** | 40 | TokioWal spawn_blocking 1 KiB NoSync |

### `wal_recovery_1000_frames_nvme`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | recovery-scan | 73.98 us | 74.0 ns | **13.52M/s** | 40 | GlommioWal::open CRC32C + index rebuild (warm page cache) |
| `actors-tokio` | recovery-scan | 95.56 us | 95.6 ns | **10.46M/s** | 40 | TokioWal::open CRC32C + index rebuild (warm page cache) |

