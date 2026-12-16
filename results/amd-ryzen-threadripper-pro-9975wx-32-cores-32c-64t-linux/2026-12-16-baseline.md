# Actor Benchmark Report (baseline)

## Environment

- **Timestamp (UTC):** `2026-12-16T14:40:07Z`
- **Hardware slug:** `amd-ryzen-threadripper-pro-9975wx-32-cores-32c-64t-linux`
- **CPU:** `AMD Ryzen Threadripper PRO 9975WX 32-Cores` (32 physical cores / 64 logical threads)
- **OS / Kernel:** `Linux 7.3.8-1-cachyos` (x86_64)
- **Compiler:** `rustc 1.100.0 (0ef1bc386 2026-11-09)`
- **Filesystems:** `/tmp` = `tmpfs`, NVMe WAL dir = `xfs`
- **Crate versions:**
  - `actix`: `0.13.6`
  - `actor-core`: `0.2.1`
  - `actors-tokio`: `0.4.1 (7152c9bb)`
  - `glommio`: `0.13.0 (a0908eff)`
  - `glommio-actors`: `0.1.0 (fb034fac)`
  - `hdrhistogram`: `7.6.0`
  - `journal-core`: `0.1.1`
  - `kameo`: `0.22.2`
  - `ractor`: `0.16.6`
  - `tokio`: `1.54.2`

## Group: `local`

### `local_tell_burst_10k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors (local)` | bounded(256) | 410.49 us | 41.0 ns | **24.36M/s** | 500 | !Send LocalRef |
| `glommio-actors (shared)` | bounded(256) | 533.17 us | 53.3 ns | **18.76M/s** | 500 | Send ActorRef same-shard |
| `actors-tokio (local)` | bounded(256) | 421.63 us | 42.2 ns | **23.72M/s** | 500 | !Send LocalRef on LocalSet |
| `actors-tokio (shared)` | bounded(256) | 544.00 us | 54.4 ns | **18.38M/s** | 500 | Send ActorRef same-shard |
| `actix` | cap(256) / do_send | 359.21 us | 35.9 ns | **27.84M/s** | 500 | do_send bypasses mailbox cap |
| `kameo` | bounded(256) | 1.96 ms | 195.8 ns | **5.11M/s** | 500 | Tokio current_thread |
| `ractor` | unbounded | 1.33 ms | 133.4 ns | **7.50M/s** | 500 | Tokio current_thread, unbounded cast |
| `raw-tokio` | bounded(256) | 449.65 us | 45.0 ns | **22.24M/s** | 500 | bare mpsc::channel reference floor |

### `local_ask_ping_pong`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors (local)` | bounded(256) | 128.45 us | 128.5 ns | **7.79M/s** | 500 | !Send LocalRef |
| `glommio-actors (shared)` | bounded(256) | 196.09 us | 196.1 ns | **5.10M/s** | 500 | Send ActorRef same-shard |
| `actors-tokio (local)` | bounded(256) | 252.05 us | 252.0 ns | **3.97M/s** | 500 | !Send LocalRef on LocalSet |
| `actors-tokio (shared)` | bounded(256) | 305.16 us | 305.2 ns | **3.28M/s** | 500 | Send ActorRef same-shard |
| `actix` | bounded(256) | 244.93 us | 244.9 ns | **4.08M/s** | 500 |  |
| `kameo` | bounded(256) | 402.86 us | 402.9 ns | **2.48M/s** | 500 | Tokio current_thread |
| `ractor` | unbounded | 345.96 us | 346.0 ns | **2.89M/s** | 500 | Tokio current_thread |
| `raw-tokio` | bounded(256) | 218.95 us | 218.9 ns | **4.57M/s** | 500 | bare mpsc + oneshot reference floor |

### `local_spawn_teardown_1k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors (local)` | bounded(256) | 721.93 us | 721.9 ns | **1.39M/s** | 40 | LocalActorSystem::shutdown gate wait |
| `actors-tokio (local)` | bounded(256) | 736.13 us | 736.1 ns | **1.36M/s** | 40 | LocalActorSystem::shutdown TaskGate wait |
| `actix` | bounded(256) | 331.44 us | 331.4 ns | **3.02M/s** | 40 | waits for all 1k Actor::stopped() hooks |
| `kameo` | bounded(256) | 1.58 ms | 1.58 us | **632.7K/s** | 40 | stop_gracefully + wait_for_shutdown |
| `ractor` | unbounded | 1.04 ms | 1.04 us | **962.0K/s** | 40 | Actor::spawn + stop + JoinHandle await |
| `raw-tokio` | bounded(256) | 312.95 us | 312.9 ns | **3.20M/s** | 40 | drop senders + JoinHandle await |

## Group: `multicore`

### `xcore_ask_rtt`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 2.44 ms | 4.87 us | **205.3K/s** | 492 | Unbound(4), driver -> shard 1 |
| `actors-tokio` | bounded(1024) | 1.25 ms | 2.50 us | **399.8K/s** | 500 | 4 LocalSet shards, driver -> shard 1 |
| `actix` | bounded(1024) | 1.28 ms | 2.55 us | **391.7K/s** | 500 | 4 Arbiters, driver -> Arbiter 1 |
| `kameo` | bounded(1024) | 1.19 ms | 2.37 us | **421.8K/s** | 500 | Tokio multi_thread(4), main -> worker |
| `ractor` | unbounded | 1.27 ms | 2.54 us | **394.1K/s** | 500 | Tokio multi_thread(4), main -> worker |
| `raw-tokio` | bounded(1024) | 1.04 ms | 2.07 us | **482.9K/s** | 500 | Tokio multi_thread(4), main -> worker |

### `xcore_burst_10k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 492.08 us | 49.2 ns | **20.32M/s** | 500 |  |
| `actors-tokio` | bounded(1024) | 616.56 us | 61.6 ns | **16.22M/s** | 500 |  |
| `actix` | cap(1024) / do_send | 2.21 ms | 221.0 ns | **4.52M/s** | 500 | do_send bypasses mailbox cap |
| `kameo` | bounded(1024) | 2.96 ms | 295.8 ns | **3.38M/s** | 407 |  |
| `ractor` | unbounded | 2.27 ms | 227.3 ns | **4.40M/s** | 500 | unbounded cast |
| `raw-tokio` | bounded(1024) | 694.74 us | 69.5 ns | **14.40M/s** | 500 |  |

### `fanin_4to1_40k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 4.41 ms | 110.2 ns | **9.07M/s** | 40 |  |
| `actors-tokio` | bounded(1024) | 5.18 ms | 129.6 ns | **7.71M/s** | 40 |  |
| `actix` | cap(1024) / do_send | 4.00 ms | 100.0 ns | **10.00M/s** | 40 | do_send bypasses mailbox cap |
| `kameo` | bounded(1024) | 11.83 ms | 295.8 ns | **3.38M/s** | 40 |  |
| `ractor` | unbounded | 8.77 ms | 219.1 ns | **4.56M/s** | 40 | unbounded cast |
| `raw-tokio` | bounded(1024) | 4.24 ms | 106.0 ns | **9.43M/s** | 40 |  |

### `ring_100_actors_10k_hops`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(64) | 24.37 ms | 2.44 us | **410.4K/s** | 40 |  |
| `actors-tokio` | bounded(64) | 13.53 ms | 1.35 us | **739.2K/s** | 40 |  |
| `actix` | cap(64) / do_send | 12.13 ms | 1.21 us | **824.3K/s** | 40 |  |
| `kameo` | bounded(64) | 3.43 ms | 343.3 ns | **2.91M/s** | 40 |  |
| `ractor` | unbounded | 2.62 ms | 262.3 ns | **3.81M/s** | 40 |  |
| `raw-tokio` | bounded(64) | 1.25 ms | 124.5 ns | **8.03M/s** | 40 |  |

## Group: `entities`

### `entities_1k_uniform_40k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 5.97 ms | 149.2 ns | **6.70M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actors-tokio` | bounded(1024) | 4.94 ms | 123.4 ns | **8.11M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actix` | cap(1024) / do_send | 4.09 ms | 102.3 ns | **9.78M/s** | 40 | static Arc<Vec<Addr>> + do_send |
| `kameo` | bounded(1024) | 3.40 ms | 85.0 ns | **11.77M/s** | 40 | static Arc<Vec<ActorRef>> |
| `ractor` | unbounded | 2.45 ms | 61.3 ns | **16.31M/s** | 40 | static Arc<Vec<ActorRef>> + unbounded cast |
| `raw-tokio` | bounded(1024) | 1.32 ms | 33.0 ns | **30.31M/s** | 40 | static Arc<Vec<mpsc::Sender>> floor |

### `entities_1k_skewed_40k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | 5.29 ms | 132.2 ns | **7.57M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actors-tokio` | bounded(1024) | 4.40 ms | 110.1 ns | **9.08M/s** | 40 | built-in ShardRegion (DirectShardTransport) |
| `actix` | cap(1024) / do_send | 3.69 ms | 92.3 ns | **10.83M/s** | 40 | static Arc<Vec<Addr>> + do_send |
| `kameo` | bounded(1024) | 3.64 ms | 91.1 ns | **10.97M/s** | 40 | static Arc<Vec<ActorRef>> |
| `ractor` | unbounded | 2.75 ms | 68.8 ns | **14.53M/s** | 40 | static Arc<Vec<ActorRef>> + unbounded cast |
| `raw-tokio` | bounded(1024) | 1.57 ms | 39.3 ns | **25.44M/s** | 40 | static Arc<Vec<mpsc::Sender>> floor |

## Group: `backpressure`

### `backpressure_cap64_slow_consumer_20k`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(64) | 5.24 ms | 261.9 ns | **3.82M/s** | 40 | async bounded tell().await |
| `actors-tokio` | bounded(64) | 6.18 ms | 309.2 ns | **3.23M/s** | 40 | async bounded tell().await |
| `actix` | bounded(64) / do_send bypasses | N/A | N/A | N/A | 0 | Addr::do_send bypasses capacity; no async bounded fire-and-forget tell |
| `kameo` | bounded(64) | 9.38 ms | 469.1 ns | **2.13M/s** | 40 | async bounded tell().send().await |
| `ractor` | unbounded | N/A | N/A | N/A | 0 | ractor uses unbounded Tokio mpsc channels natively |
| `raw-tokio` | bounded(64) | 6.43 ms | 321.3 ns | **3.11M/s** | 40 | bare mpsc::Sender::send().await floor |

## Group: `tail-latency`

### `tail_uniform_c64_100k`

| Engine | Mailbox | Throughput | p50 | p95 | p99 | p99.9 | Max | Notes |
|---|---|---:|---:|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | **5.47M/s** | 10.94 us | 16.30 us | 23.57 us | 103.61 us | 1.77 ms | 64 concurrent asks across 1k ShardRegion entities |
| `actors-tokio` | bounded(1024) | **5.99M/s** | 9.23 us | 16.83 us | 25.05 us | 94.02 us | 1.48 ms | 64 concurrent asks across 1k ShardRegion entities |
| `actix` | bounded(1024) | **6.58M/s** | 8.10 us | 15.70 us | 38.72 us | 115.71 us | 1.63 ms | 4 Arbiters, 64 concurrent asks across 1k entities |
| `kameo` | bounded(1024) | **8.07M/s** | 1.02 us | 21.81 us | 28.93 us | 43.71 us | 1.18 ms | Tokio multi_thread(4), 64 concurrent asks across 1k entities |
| `ractor` | unbounded | **5.29M/s** | 1.08 us | 48.32 us | 81.66 us | 150.01 us | 2.08 ms | Tokio multi_thread(4), 64 concurrent asks across 1k entities |
| `raw-tokio` | bounded(1024) | **9.59M/s** | 511.0 ns | 14.50 us | 30.48 us | 280.57 us | 2.18 ms | Tokio multi_thread(4), 64 concurrent asks across 1k entities |

### `tail_mixed_interference_c64_100k`

| Engine | Mailbox | Throughput | p50 | p95 | p99 | p99.9 | Max | Notes |
|---|---|---:|---:|---:|---:|---:|---:|---|
| `glommio-actors` | bounded(1024) | **4.34M/s** | 9.27 us | 41.12 us | 59.71 us | 88.70 us | 657.41 us | fast-entity p50..p99.9 under 1% 20us heavy neighbors |
| `actors-tokio` | bounded(1024) | **4.15M/s** | 8.07 us | 45.41 us | 67.97 us | 102.59 us | 688.64 us | fast-entity p50..p99.9 under 1% 20us heavy neighbors |
| `actix` | bounded(1024) | **2.46M/s** | 5.78 us | 91.33 us | 113.98 us | 154.75 us | 679.93 us | 4 Arbiters, fast-entity p50..p99.9 under 1% heavy |
| `kameo` | bounded(1024) | **4.49M/s** | 1.22 us | 51.58 us | 72.00 us | 115.84 us | 707.07 us | Tokio multi_thread(4), fast-entity p50..p99.9 under 1% heavy |
| `ractor` | unbounded | **4.57M/s** | 1.09 us | 57.02 us | 95.23 us | 147.46 us | 1.26 ms | Tokio multi_thread(4), fast-entity p50..p99.9 under 1% heavy |
| `raw-tokio` | bounded(1024) | **8.04M/s** | 421.0 ns | 31.36 us | 55.62 us | 89.73 us | 1.34 ms | Tokio multi_thread(4), fast-entity p50..p99.9 under 1% heavy |

## Group: `wal`

### `wal_32_entities_64b_every_batch_tmpfs`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | group-commit | 27.74 us | 866.9 ns | **1.15M/s** | 40 | GlommioWal io_uring on /tmp |
| `actors-tokio` | group-commit | 25.81 us | 806.7 ns | **1.24M/s** | 40 | TokioWal spawn_blocking on /tmp |

### `wal_32_entities_64b_every_batch_nvme`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | group-commit | 5.66 ms | 176.85 us | **5.7K/s** | 40 | GlommioWal io_uring real fdatasync |
| `actors-tokio` | group-commit | 5.17 ms | 161.70 us | **6.2K/s** | 40 | TokioWal spawn_blocking real sync_data |

### `wal_64_entities_1k_nosync_nvme`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | group-commit | 46.52 us | 727.0 ns | **1.38M/s** | 40 | GlommioWal io_uring 1 KiB NoSync |
| `actors-tokio` | group-commit | 66.72 us | 1.04 us | **959.3K/s** | 40 | TokioWal spawn_blocking 1 KiB NoSync |

### `wal_recovery_1000_frames_nvme`

| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |
|---|---|---:|---:|---:|---:|---|
| `glommio-actors` | recovery-scan | 86.03 us | 86.0 ns | **11.62M/s** | 40 | GlommioWal::open CRC32C + index rebuild |
| `actors-tokio` | recovery-scan | 100.53 us | 100.5 ns | **9.95M/s** | 40 | TokioWal::open CRC32C + index rebuild |

