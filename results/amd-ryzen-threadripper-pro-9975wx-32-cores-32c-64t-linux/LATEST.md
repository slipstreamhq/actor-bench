# Actor Benchmark Report (post-tls-slab)

## Environment

- **Timestamp (UTC):** `2026-12-16T15:22:04Z`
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
| `glommio-actors (local)` | bounded(256) | 414.85 us | 41.5 ns | **24.11M/s** | 500 | !Send LocalRef |
| `glommio-actors (shared)` | bounded(256) | 516.58 us | 51.7 ns | **19.36M/s** | 500 | Send ActorRef same-shard |
| `actors-tokio (local)` | bounded(256) | 439.38 us | 43.9 ns | **22.76M/s** | 500 | !Send LocalRef on LocalSet |
| `actors-tokio (shared)` | bounded(256) | 560.24 us | 56.0 ns | **17.85M/s** | 500 | Send ActorRef same-shard |
| `actix` | cap(256) / do_send | 356.78 us | 35.7 ns | **28.03M/s** | 500 | do_send bypasses mailbox cap |
| `kameo` | bounded(256) | 1.96 ms | 195.7 ns | **5.11M/s** | 500 | Tokio current_thread |
| `ractor` | unbounded | 1.32 ms | 132.3 ns | **7.56M/s** | 500 | Tokio current_thread, unbounded cast |
| `raw-tokio` | bounded(256) | 449.71 us | 45.0 ns | **22.24M/s** | 500 | bare mpsc::channel reference floor |

### `local_ask_ping_pong`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors (local)` | bounded(256) | 127.60 us | 127.6 ns | **7.84M/s** | 500 | !Send LocalRef |
| `glommio-actors (shared)` | bounded(256) | 202.88 us | 202.9 ns | **4.93M/s** | 500 | Send ActorRef same-shard |
| `actors-tokio (local)` | bounded(256) | 240.00 us | 240.0 ns | **4.17M/s** | 500 | !Send LocalRef on LocalSet |
| `actors-tokio (shared)` | bounded(256) | 309.60 us | 309.6 ns | **3.23M/s** | 500 | Send ActorRef same-shard |
| `actix` | bounded(256) | 245.84 us | 245.8 ns | **4.07M/s** | 500 |  |
| `kameo` | bounded(256) | 415.07 us | 415.1 ns | **2.41M/s** | 500 | Tokio current_thread |
| `ractor` | unbounded | 335.93 us | 335.9 ns | **2.98M/s** | 500 | Tokio current_thread |
| `raw-tokio` | bounded(256) | 220.01 us | 220.0 ns | **4.55M/s** | 500 | bare mpsc + oneshot reference floor |

### `local_spawn_teardown_1k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors (local)` | bounded(256) | 677.16 us | 677.2 ns | **1.48M/s** | 40 | LocalActorSystem::shutdown gate wait |
| `actors-tokio (local)` | bounded(256) | 694.65 us | 694.6 ns | **1.44M/s** | 40 | LocalActorSystem::shutdown TaskGate wait |
| `actix` | bounded(256) | 338.87 us | 338.9 ns | **2.95M/s** | 40 | waits for all 1k Actor::stopped() hooks |
| `kameo` | bounded(256) | 1.58 ms | 1.58 us | **632.7K/s** | 40 | stop_gracefully + wait_for_shutdown |
| `ractor` | unbounded | 1.04 ms | 1.04 us | **961.0K/s** | 40 | Actor::spawn + stop + JoinHandle await |
| `raw-tokio` | bounded(256) | 311.98 us | 312.0 ns | **3.21M/s** | 40 | drop senders + JoinHandle await |

## Group: `multicore`

### `xcore_ask_rtt`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 2.28 ms | 4.57 us | **218.8K/s** | 500 | Unbound(4), driver -> shard 1 |
| `actors-tokio` | bounded(1024) | 1.16 ms | 2.32 us | **430.2K/s** | 500 | 4 LocalSet shards, driver -> shard 1 |
| `actix` | bounded(1024) | 1.19 ms | 2.39 us | **418.7K/s** | 500 | 4 Arbiters, driver -> Arbiter 1 |
| `kameo` | bounded(1024) | 1.29 ms | 2.58 us | **388.0K/s** | 500 | Tokio multi_thread(4), main -> worker |
| `ractor` | unbounded | 1.30 ms | 2.61 us | **383.3K/s** | 500 | Tokio multi_thread(4), main -> worker |
| `raw-tokio` | bounded(1024) | 1.06 ms | 2.12 us | **472.0K/s** | 500 | Tokio multi_thread(4), main -> worker |

### `xcore_burst_10k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 490.57 us | 49.1 ns | **20.39M/s** | 500 |  |
| `actors-tokio` | bounded(1024) | 585.78 us | 58.6 ns | **17.07M/s** | 500 |  |
| `actix` | cap(1024) / do_send | 2.25 ms | 224.7 ns | **4.45M/s** | 500 | do_send bypasses mailbox cap |
| `kameo` | bounded(1024) | 2.94 ms | 293.6 ns | **3.41M/s** | 410 |  |
| `ractor` | unbounded | 2.30 ms | 230.4 ns | **4.34M/s** | 500 | unbounded cast |
| `raw-tokio` | bounded(1024) | 743.33 us | 74.3 ns | **13.45M/s** | 500 |  |

### `fanin_4to1_40k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 4.49 ms | 112.2 ns | **8.91M/s** | 40 |  |
| `actors-tokio` | bounded(1024) | 5.05 ms | 126.2 ns | **7.92M/s** | 40 |  |
| `actix` | cap(1024) / do_send | 4.01 ms | 100.2 ns | **9.98M/s** | 40 | do_send bypasses mailbox cap |
| `kameo` | bounded(1024) | 11.38 ms | 284.4 ns | **3.52M/s** | 40 |  |
| `ractor` | unbounded | 8.86 ms | 221.5 ns | **4.51M/s** | 40 | unbounded cast |
| `raw-tokio` | bounded(1024) | 4.22 ms | 105.5 ns | **9.48M/s** | 40 |  |

### `ring_100_actors_10k_hops`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(64) | 24.44 ms | 2.44 us | **409.1K/s** | 40 |  |
| `actors-tokio` | bounded(64) | 13.16 ms | 1.32 us | **759.8K/s** | 40 |  |
| `actix` | cap(64) / do_send | 12.08 ms | 1.21 us | **827.9K/s** | 40 |  |
| `kameo` | bounded(64) | 3.47 ms | 346.6 ns | **2.89M/s** | 40 |  |
| `ractor` | unbounded | 2.66 ms | 266.0 ns | **3.76M/s** | 40 |  |
| `raw-tokio` | bounded(64) | 1.28 ms | 128.4 ns | **7.79M/s** | 40 |  |

## Group: `entities`

### `entities_1k_uniform_40k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 6.06 ms | 151.4 ns | **6.61M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actors-tokio` | bounded(1024) | 4.62 ms | 115.6 ns | **8.65M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actix` | cap(1024) / do_send | 4.19 ms | 104.8 ns | **9.54M/s** | 40 | static Arc<Vec<Addr>> + do_send |
| `kameo` | bounded(1024) | 3.40 ms | 85.1 ns | **11.76M/s** | 40 | static Arc<Vec<ActorRef>> |
| `ractor` | unbounded | 2.45 ms | 61.3 ns | **16.31M/s** | 40 | static Arc<Vec<ActorRef>> + unbounded cast |
| `raw-tokio` | bounded(1024) | 1.31 ms | 32.7 ns | **30.56M/s** | 40 | static Arc<Vec<mpsc::Sender>> floor |

### `entities_1k_skewed_40k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 5.25 ms | 131.1 ns | **7.63M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actors-tokio` | bounded(1024) | 4.20 ms | 105.0 ns | **9.52M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actix` | cap(1024) / do_send | 3.75 ms | 93.7 ns | **10.68M/s** | 40 | static Arc<Vec<Addr>> + do_send |
| `kameo` | bounded(1024) | 3.59 ms | 89.7 ns | **11.15M/s** | 40 | static Arc<Vec<ActorRef>> |
| `ractor` | unbounded | 2.55 ms | 63.6 ns | **15.72M/s** | 40 | static Arc<Vec<ActorRef>> + unbounded cast |
| `raw-tokio` | bounded(1024) | 1.50 ms | 37.6 ns | **26.58M/s** | 40 | static Arc<Vec<mpsc::Sender>> floor |

## Group: `backpressure`

### `backpressure_cap64_slow_consumer_20k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(64) | 5.17 ms | 258.7 ns | **3.87M/s** | 40 | async bounded tell().await |
| `actors-tokio` | bounded(64) | 6.24 ms | 311.9 ns | **3.21M/s** | 40 | async bounded tell().await |
| `actix` | bounded(64) / do_send bypasses | N/A | N/A | N/A | 0 | Addr::do_send bypasses capacity; no async bounded fire-and-forget tell |
| `kameo` | bounded(64) | 9.56 ms | 477.8 ns | **2.09M/s** | 40 | async bounded tell().send().await |
| `ractor` | unbounded | N/A | N/A | N/A | 0 | ractor uses unbounded Tokio mpsc channels natively |
| `raw-tokio` | bounded(64) | 7.03 ms | 351.6 ns | **2.84M/s** | 40 | bare mpsc::Sender::send().await floor |

## Group: `tail-latency`

### `tail_uniform_c64_100k`

| Engine | Mailbox | Throughput | p50 | p95 | p99 | p99.9 | Max | Notes |
|---|---|---:|---:|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | **6.15M/s** | 10.70 us | 14.85 us | 16.59 us | 24.19 us | 1.16 ms | 64 concurrent asks across 1k ShardRegion entities |
| `actors-tokio` | bounded(1024) | **7.52M/s** | 9.21 us | 13.41 us | 15.22 us | 18.59 us | 887.81 us | 64 concurrent asks across 1k ShardRegion entities |
| `actix` | bounded(1024) | **8.50M/s** | 7.92 us | 11.76 us | 13.59 us | 19.20 us | 966.65 us | 4 Arbiters, 64 concurrent asks across 1k entities |
| `kameo` | bounded(1024) | **8.67M/s** | 441.0 ns | 21.18 us | 38.98 us | 79.68 us | 629.76 us | Tokio multi_thread(4), 64 concurrent asks across 1k entities |
| `ractor` | unbounded | **11.06M/s** | 350.0 ns | 16.69 us | 19.70 us | 54.62 us | 595.97 us | Tokio multi_thread(4), 64 concurrent asks across 1k entities |
| `raw-tokio` | bounded(1024) | **17.04M/s** | 181.0 ns | 11.00 us | 20.11 us | 50.02 us | 455.17 us | Tokio multi_thread(4), 64 concurrent asks across 1k entities |

### `tail_mixed_interference_c64_100k`

| Engine | Mailbox | Throughput | p50 | p95 | p99 | p99.9 | Max | Notes |
|---|---|---:|---:|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | **4.39M/s** | 9.13 us | 40.13 us | 58.24 us | 90.75 us | 557.57 us | fast-entity p50..p99.9 under 1% 20us heavy neighbors |
| `actors-tokio` | bounded(1024) | **4.69M/s** | 7.64 us | 42.62 us | 63.62 us | 99.14 us | 569.34 us | fast-entity p50..p99.9 under 1% 20us heavy neighbors |
| `actix` | bounded(1024) | **3.06M/s** | 3.75 us | 70.97 us | 108.29 us | 166.66 us | 762.88 us | 4 Arbiters, fast-entity p50..p99.9 under 1% heavy |
| `kameo` | bounded(1024) | **6.34M/s** | 470.0 ns | 36.48 us | 64.35 us | 113.47 us | 457.47 us | Tokio multi_thread(4), fast-entity p50..p99.9 under 1% heavy |
| `ractor` | unbounded | **7.43M/s** | 341.0 ns | 31.01 us | 51.49 us | 88.96 us | 563.20 us | Tokio multi_thread(4), fast-entity p50..p99.9 under 1% heavy |
| `raw-tokio` | bounded(1024) | **9.60M/s** | 230.0 ns | 26.08 us | 46.40 us | 80.13 us | 353.79 us | Tokio multi_thread(4), fast-entity p50..p99.9 under 1% heavy |

## Group: `wal`

### `wal_32_entities_64b_every_batch_tmpfs`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | group-commit | 28.88 us | 902.6 ns | **1.11M/s** | 40 | GlommioWal io_uring on /tmp |
| `actors-tokio` | group-commit | 24.98 us | 780.5 ns | **1.28M/s** | 40 | TokioWal spawn_blocking on /tmp |

### `wal_32_entities_64b_every_batch_nvme`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | group-commit | 5.27 ms | 164.64 us | **6.1K/s** | 40 | GlommioWal io_uring real fdatasync |
| `actors-tokio` | group-commit | 5.45 ms | 170.39 us | **5.9K/s** | 40 | TokioWal spawn_blocking real sync_data |

### `wal_64_entities_1k_nosync_nvme`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | group-commit | 44.74 us | 699.0 ns | **1.43M/s** | 40 | GlommioWal io_uring 1 KiB NoSync |
| `actors-tokio` | group-commit | 67.00 us | 1.05 us | **955.2K/s** | 40 | TokioWal spawn_blocking 1 KiB NoSync |

### `wal_recovery_1000_frames_nvme`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | recovery-scan | 74.46 us | 74.5 ns | **13.43M/s** | 40 | GlommioWal::open CRC32C + index rebuild |
| `actors-tokio` | recovery-scan | 96.90 us | 96.9 ns | **10.32M/s** | 40 | TokioWal::open CRC32C + index rebuild |

