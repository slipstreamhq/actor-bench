//! Process-isolated cross-runtime Rust actor benchmark suite (`actor-bench`).
//!
//! Shared workload parameters, deterministic schedules, CPU work units,
//! measurement helpers, JSON/Markdown serialization, and historical diffing.

#![forbid(unsafe_code)]

pub mod engines;
pub mod hw;

use std::{
    collections::BTreeMap,
    fmt,
    future::Future,
    hint::black_box,
    time::{Duration, Instant},
};

use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};

use crate::hw::HardwareProfile;

// ============================================================================
// Shared Workload Constants (Identical Across Every Framework)
// ============================================================================

/// Worker core budget for all multi-core groups (B, C, D, E).
pub const MULTICORE_WORKERS: usize = 4;

/// Bounded mailbox capacity for Group A (single-core).
pub const LOCAL_MAILBOX_CAP: usize = 256;

/// Bounded mailbox capacity for Group B and Group C (multi-core).
pub const MULTICORE_MAILBOX_CAP: usize = 1024;

/// Bounded mailbox capacity for Group D (explicit backpressure stress).
pub const BACKPRESSURE_MAILBOX_CAP: usize = 64;

/// Messages per burst in `local_tell_burst_10k` and `xcore_burst_10k`.
pub const BURST_MSGS: u64 = 10_000;

/// Actors spawned and torn down per round in `local_spawn_teardown_1k`.
pub const SPAWN_TEARDOWN_ACTORS: usize = 1_000;

/// Messages sent per producer in `fanin_4to1_40k` (4 producers * 10,000 = 40,000).
pub const FANIN_MSGS_PER_PRODUCER: u64 = 10_000;

/// Ring size and total token hops in single-token ring workloads.
pub const RING_ACTORS: usize = 100;
pub const RING_HOPS: u64 = 10_000;

/// Multi-token ring parameters (`64` concurrent tokens * `1,000` hops = `64,000` hops/round).
/// Mailbox capacity (`128`) exceeds token count (`64`) so circular backpressure cannot deadlock.
pub const RING_MULTI_TOKENS: usize = 64;
pub const RING_MULTI_HOPS_PER_TOKEN: u64 = 1_000;
pub const RING_MULTI_MAILBOX_CAP: usize = 128;

/// Number of stateful account/wallet entities in Groups C and E.
pub const ENTITY_COUNT: usize = 1_000;

/// Operations per concurrent driver task in Group C (4 drivers * 10,000 = 40,000 ops/round).
pub const ENTITY_OPS_PER_WORKER: usize = 10_000;

/// Messages pushed through bounded cap=64 slow consumer in Group D.
pub const BACKPRESSURE_MSGS: u64 = 20_000;

/// CPU work iterations per message in Group D (~200 ns deterministic mix).
pub const BACKPRESSURE_WORK_ITERS: u32 = 160;

/// Concurrency level and measured asks in Group E (`tail_latency`).
pub const TAIL_CONCURRENCY: usize = 64;
pub const TAIL_WARMUP_ASKS: usize = 500_000;
pub const TAIL_MEASURED_ASKS: usize = 100_000;

/// CPU work iterations for the 1% heavy entities in `tail_mixed_interference_c64_100k` (~20 us).
pub const TAIL_HEAVY_WORK_ITERS: u32 = 16_000;

/// WAL group-commit batch parameters in Group F.
pub const WAL_ENTITIES_32: usize = 32;
pub const WAL_ENTITIES_64: usize = 64;
pub const WAL_RECOVERY_FRAMES: usize = 1_000;

// ============================================================================
// Identifiers & Result Schema
// ============================================================================

/// Actor framework / baseline runtime under test.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum EngineId {
    GlommioActors,
    ActorsTokio,
    Actix,
    Kameo,
    Ractor,
    RawTokio,
}

impl EngineId {
    /// All six engines in canonical display order.
    pub const ALL: &'static [Self] = &[
        Self::GlommioActors,
        Self::ActorsTokio,
        Self::Actix,
        Self::Kameo,
        Self::Ractor,
        Self::RawTokio,
    ];

    /// Engines supporting Group F (built-in per-shard WAL persistence).
    pub const WAL_ENGINES: &'static [Self] = &[Self::GlommioActors, Self::ActorsTokio];

    /// Canonical CLI slug.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::GlommioActors => "glommio-actors",
            Self::ActorsTokio => "actors-tokio",
            Self::Actix => "actix",
            Self::Kameo => "kameo",
            Self::Ractor => "ractor",
            Self::RawTokio => "raw-tokio",
        }
    }

    /// Parses a CLI engine slug.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "glommio-actors" => Some(Self::GlommioActors),
            "actors-tokio" => Some(Self::ActorsTokio),
            "actix" => Some(Self::Actix),
            "kameo" => Some(Self::Kameo),
            "ractor" => Some(Self::Ractor),
            "raw-tokio" => Some(Self::RawTokio),
            _ => None,
        }
    }
}

impl fmt::Display for EngineId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Benchmark group selector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum GroupId {
    Local,
    Multicore,
    Entities,
    Backpressure,
    TailLatency,
    Wal,
}

impl GroupId {
    /// All six benchmark groups in execution order.
    pub const ALL: &'static [Self] = &[
        Self::Local,
        Self::Multicore,
        Self::Entities,
        Self::Backpressure,
        Self::TailLatency,
        Self::Wal,
    ];

    /// Canonical CLI slug.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Multicore => "multicore",
            Self::Entities => "entities",
            Self::Backpressure => "backpressure",
            Self::TailLatency => "tail-latency",
            Self::Wal => "wal",
        }
    }

    /// Parses a CLI group slug.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "local" => Some(Self::Local),
            "multicore" => Some(Self::Multicore),
            "entities" => Some(Self::Entities),
            "backpressure" => Some(Self::Backpressure),
            "tail-latency" | "tail_latency" => Some(Self::TailLatency),
            "wal" => Some(Self::Wal),
            _ => None,
        }
    }
}

impl fmt::Display for GroupId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Single measured benchmark row emitted by a worker process.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchRecord {
    pub group: String,
    pub bench: String,
    pub engine: String,
    pub mailbox: String,
    pub cores: usize,
    pub rounds: usize,
    pub ops_per_round: u64,
    pub unit: String,
    pub median_ns: f64,
    pub min_ns: f64,
    pub max_ns: f64,
    pub ns_per_op: f64,
    pub throughput_per_sec: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p50_ns: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p95_ns: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p99_ns: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p999_ns: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hist_max_ns: Option<u64>,
    pub checksum: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

impl BenchRecord {
    /// Constructs a `Not Applicable` placeholder row for honest capability reporting.
    pub fn not_applicable(
        group: GroupId,
        bench: &str,
        engine: &str,
        mailbox: &str,
        cores: usize,
        reason: &str,
    ) -> Self {
        Self {
            group: group.as_str().to_owned(),
            bench: bench.to_owned(),
            engine: engine.to_owned(),
            mailbox: mailbox.to_owned(),
            cores,
            rounds: 0,
            ops_per_round: 0,
            unit: String::from("N/A"),
            median_ns: 0.0,
            min_ns: 0.0,
            max_ns: 0.0,
            ns_per_op: 0.0,
            throughput_per_sec: 0.0,
            p50_ns: None,
            p95_ns: None,
            p99_ns: None,
            p999_ns: None,
            hist_max_ns: None,
            checksum: 0,
            note: Some(reason.to_owned()),
        }
    }
}

/// Complete historical benchmark report stored in `results/<hardware-slug>/`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunReport {
    pub schema_version: u32,
    pub timestamp_utc: String,
    pub label: String,
    pub hardware: HardwareProfile,
    pub records: Vec<BenchRecord>,
}

// ============================================================================
// Deterministic Workloads & CPU Mixing Units
// ============================================================================

/// Fast deterministic SplitMix64 PRNG so every framework executes identical workloads.
#[derive(Clone, Debug)]
pub struct DeterministicRng {
    state: u64,
}

impl DeterministicRng {
    pub const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    #[inline]
    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    #[inline]
    pub fn next_usize(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound
    }
}

/// Deterministic CPU work unit (integer SplitMix64 mixing loop) preventing DCE.
#[inline(never)]
pub fn cpu_work_unit(seed: u64, iters: u32) -> u64 {
    let mut x = black_box(seed) ^ 0xA076_1D64_78BD_642F;
    for _ in 0..iters {
        x = x.wrapping_mul(0xE703_7ED1_A0B4_28DB).wrapping_add(0x8EBC_6AF0_9C88_C6E3);
        x ^= x >> 29;
    }
    black_box(x)
}

/// Single operation in the Group C sharded entity workload.
#[derive(Debug, Clone, Copy)]
pub enum EntityOp {
    Deposit { entity_id: usize, amount: u64 },
    Balance { entity_id: usize },
}

/// Pre-generates identical per-worker operation sequences and expected total deposits.
pub fn generate_entity_schedule(
    workers: usize,
    ops_per_worker: usize,
    skewed: bool,
) -> (Vec<Vec<EntityOp>>, u64) {
    let mut schedules = Vec::with_capacity(workers);
    let mut expected_deposits = 0u64;

    for w in 0..workers {
        let mut rng = DeterministicRng::new(
            (if skewed { 0x51EE_0000 } else { 0x1111_0000 }) ^ ((w as u64 + 1) * 0x9E37_79B9),
        );
        let mut ops = Vec::with_capacity(ops_per_worker);
        for step in 0..ops_per_worker {
            let entity_id = if skewed {
                if rng.next_usize(100) < 80 {
                    rng.next_usize(20)
                } else {
                    20 + rng.next_usize(ENTITY_COUNT - 20)
                }
            } else {
                rng.next_usize(ENTITY_COUNT)
            };
            // 80% Deposit (tell), 20% Balance (ask).
            if step % 5 == 4 {
                ops.push(EntityOp::Balance { entity_id });
            } else {
                let amount = (rng.next_u64() % 100) + 1;
                expected_deposits = expected_deposits.wrapping_add(amount);
                ops.push(EntityOp::Deposit { entity_id, amount });
            }
        }
        schedules.push(ops);
    }

    (schedules, expected_deposits)
}

/// Expected triangular sum for `0..BURST_MSGS`.
pub const fn burst_expected_sum(n: u64) -> u64 {
    n * (n - 1) / 2
}

// ============================================================================
// Measurement Helpers
// ============================================================================

/// Configuration for timed round measurements.
#[derive(Debug, Clone, Copy)]
pub struct MeasureConfig {
    pub warmup_rounds: usize,
    pub min_rounds: usize,
    pub max_rounds: usize,
    pub min_total_duration: Duration,
}

impl MeasureConfig {
    /// Standard setting for fast throughput/RTT loops (~1.2s measured).
    pub const STANDARD: Self = Self {
        warmup_rounds: 3,
        min_rounds: 7,
        max_rounds: 500,
        min_total_duration: Duration::from_millis(1_200),
    };

    /// Compact setting for heavier rounds like spawn-teardown or 40k entity batches.
    pub const HEAVY: Self = Self {
        warmup_rounds: 2,
        min_rounds: 5,
        max_rounds: 40,
        min_total_duration: Duration::from_millis(1_200),
    };
}

/// Runs warmup rounds followed by measured rounds and summarizes into a [`BenchRecord`].
#[allow(clippy::too_many_arguments)]
pub fn measure_sync<F>(
    group: GroupId,
    bench: &str,
    engine: &str,
    mailbox: &str,
    cores: usize,
    ops_per_round: u64,
    unit: &str,
    cfg: MeasureConfig,
    note: Option<String>,
    mut run_round: F,
) -> BenchRecord
where
    F: FnMut() -> u64,
{
    for _ in 0..cfg.warmup_rounds {
        let _ = black_box(run_round());
    }

    let mut samples_ns = Vec::with_capacity(cfg.min_rounds);
    let mut last_checksum = 0u64;
    let total_start = Instant::now();

    while samples_ns.len() < cfg.max_rounds
        && (samples_ns.len() < cfg.min_rounds || total_start.elapsed() < cfg.min_total_duration)
    {
        let t0 = Instant::now();
        last_checksum = black_box(run_round());
        let elapsed_ns = t0.elapsed().as_nanos() as f64;
        samples_ns.push(elapsed_ns.max(1.0));
    }

    summarize_samples(
        group,
        bench,
        engine,
        mailbox,
        cores,
        ops_per_round,
        unit,
        &mut samples_ns,
        last_checksum,
        note,
    )
}

/// Async equivalent of [`measure_sync`] keeping every round inside one outer
/// executor invocation so per-round `block_on`/`ex.run` re-entry never skews timing.
#[allow(clippy::too_many_arguments)]
pub async fn measure_async<F, Fut>(
    group: GroupId,
    bench: &str,
    engine: &str,
    mailbox: &str,
    cores: usize,
    ops_per_round: u64,
    unit: &str,
    cfg: MeasureConfig,
    note: Option<String>,
    mut run_round: F,
) -> BenchRecord
where
    F: FnMut() -> Fut,
    Fut: Future<Output = u64>,
{
    for _ in 0..cfg.warmup_rounds {
        let _ = black_box(run_round().await);
    }

    let mut samples_ns = Vec::with_capacity(cfg.min_rounds);
    let mut last_checksum = 0u64;
    let total_start = Instant::now();

    while samples_ns.len() < cfg.max_rounds
        && (samples_ns.len() < cfg.min_rounds || total_start.elapsed() < cfg.min_total_duration)
    {
        let t0 = Instant::now();
        last_checksum = black_box(run_round().await);
        let elapsed_ns = t0.elapsed().as_nanos() as f64;
        samples_ns.push(elapsed_ns.max(1.0));
    }

    summarize_samples(
        group,
        bench,
        engine,
        mailbox,
        cores,
        ops_per_round,
        unit,
        &mut samples_ns,
        last_checksum,
        note,
    )
}

/// Summarizes a completed latency histogram + total wall elapsed time into a [`BenchRecord`].
#[allow(clippy::too_many_arguments)]
pub fn summarize_histogram(
    group: GroupId,
    bench: &str,
    engine: &str,
    mailbox: &str,
    cores: usize,
    total_ops: u64,
    elapsed: Duration,
    hist: &Histogram<u64>,
    checksum: u64,
    note: Option<String>,
) -> BenchRecord {
    let elapsed_ns = (elapsed.as_nanos() as f64).max(1.0);
    let secs = elapsed_ns / 1e9;
    let throughput = (total_ops as f64) / secs;
    let p50 = hist.value_at_quantile(0.50);
    let p95 = hist.value_at_quantile(0.95);
    let p99 = hist.value_at_quantile(0.99);
    let p999 = hist.value_at_quantile(0.999);
    let hmax = hist.max();

    BenchRecord {
        group: group.as_str().to_owned(),
        bench: bench.to_owned(),
        engine: engine.to_owned(),
        mailbox: mailbox.to_owned(),
        cores,
        rounds: 1,
        ops_per_round: total_ops,
        unit: String::from("asks/s"),
        median_ns: elapsed_ns,
        min_ns: elapsed_ns,
        max_ns: elapsed_ns,
        ns_per_op: p50 as f64,
        throughput_per_sec: throughput,
        p50_ns: Some(p50),
        p95_ns: Some(p95),
        p99_ns: Some(p99),
        p999_ns: Some(p999),
        hist_max_ns: Some(hmax),
        checksum,
        note,
    }
}

#[allow(clippy::too_many_arguments)]
pub fn summarize_samples(
    group: GroupId,
    bench: &str,
    engine: &str,
    mailbox: &str,
    cores: usize,
    ops_per_round: u64,
    unit: &str,
    samples_ns: &mut [f64],
    checksum: u64,
    note: Option<String>,
) -> BenchRecord {
    samples_ns.sort_by(|a, b| a.total_cmp(b));
    let n = samples_ns.len();
    let median_ns = if n % 2 == 1 {
        samples_ns[n / 2]
    } else {
        0.5 * (samples_ns[n / 2 - 1] + samples_ns[n / 2])
    };
    let min_ns = samples_ns[0];
    let max_ns = samples_ns[n - 1];
    let ns_per_op = median_ns / (ops_per_round.max(1) as f64);
    let throughput_per_sec = (ops_per_round as f64) / (median_ns / 1e9);

    BenchRecord {
        group: group.as_str().to_owned(),
        bench: bench.to_owned(),
        engine: engine.to_owned(),
        mailbox: mailbox.to_owned(),
        cores,
        rounds: n,
        ops_per_round,
        unit: unit.to_owned(),
        median_ns,
        min_ns,
        max_ns,
        ns_per_op,
        throughput_per_sec,
        p50_ns: None,
        p95_ns: None,
        p99_ns: None,
        p999_ns: None,
        hist_max_ns: None,
        checksum,
        note,
    }
}

// ============================================================================
// Formatting, Markdown Scoreboard, and Historical Diff
// ============================================================================

/// Formats a nanosecond latency value into human-readable `ns`, `us`, or `ms`.
pub fn fmt_ns(ns: f64) -> String {
    if ns >= 1_000_000.0 {
        format!("{:.2} ms", ns / 1_000_000.0)
    } else if ns >= 1_000.0 {
        format!("{:.2} us", ns / 1_000.0)
    } else {
        format!("{:.1} ns", ns)
    }
}

/// Formats throughput cleanly (`K/s`, `M/s`, etc.).
pub fn fmt_rate(rate: f64) -> String {
    if rate >= 1_000_000.0 {
        format!("{:.2}M/s", rate / 1_000_000.0)
    } else if rate >= 1_000.0 {
        format!("{:.1}K/s", rate / 1_000.0)
    } else {
        format!("{:.0}/s", rate)
    }
}

/// Renders a full Markdown report suitable for committing under `results/<hardware-slug>/`.
pub fn render_markdown_report(report: &RunReport) -> String {
    let mut out = String::new();
    out.push_str(&format!("# Actor Benchmark Report ({})\n\n", report.label));
    out.push_str("## Environment\n\n");
    out.push_str(&format!("- **Timestamp (UTC):** `{}`\n", report.timestamp_utc));
    out.push_str(&format!(
        "- **Hardware slug:** `{}`\n",
        report.hardware.hardware_slug
    ));
    out.push_str(&format!(
        "- **CPU:** `{}` ({} physical cores / {} logical threads)\n",
        report.hardware.cpu_model, report.hardware.physical_cores, report.hardware.logical_cpus
    ));
    out.push_str(&format!(
        "- **OS / Kernel:** `{}` ({})\n",
        report.hardware.kernel, report.hardware.arch
    ));
    out.push_str(&format!("- **Compiler:** `{}`\n", report.hardware.rustc_version));
    out.push_str(&format!(
        "- **Filesystems:** `temp_dir` = `{}`, NVMe WAL dir = `{}`\n",
        report.hardware.tmp_fs, report.hardware.nvme_fs
    ));
    out.push_str("- **Crate versions:**\n");
    for (k, v) in &report.hardware.crate_versions {
        out.push_str(&format!("  - `{k}`: `{v}`\n"));
    }
    out.push('\n');

    // Group records preserving canonical group and benchmark order.
    let mut by_group: BTreeMap<&str, Vec<&BenchRecord>> = BTreeMap::new();
    for rec in &report.records {
        by_group.entry(rec.group.as_str()).or_default().push(rec);
    }

    for group in GroupId::ALL {
        let Some(rows) = by_group.get(group.as_str()) else {
            continue;
        };
        out.push_str(&format!("## Group: `{}`\n\n", group.as_str()));

        // Preserve first-seen benchmark order within group.
        let mut bench_order: Vec<&str> = Vec::new();
        for r in rows {
            if !bench_order.contains(&r.bench.as_str()) {
                bench_order.push(r.bench.as_str());
            }
        }

        for bench in bench_order {
            let bench_rows: Vec<&BenchRecord> = rows
                .iter()
                .copied()
                .filter(|r| r.bench == bench)
                .collect();
            let is_hist = bench_rows.iter().any(|r| r.p50_ns.is_some());

            out.push_str(&format!("### `{bench}`\n\n"));
            if is_hist {
                out.push_str(
                    "| Engine | Mailbox | Throughput | p50 | p95 | p99 | p99.9 | Max | Notes |\n",
                );
                out.push_str("|---|---|---:|---:|---:|---:|---:|---:|---|\n");
                for r in bench_rows {
                    if r.unit == "N/A" {
                        out.push_str(&format!(
                            "| `{}` | {} | N/A | N/A | N/A | N/A | N/A | N/A | {} |\n",
                            r.engine,
                            r.mailbox,
                            r.note.as_deref().unwrap_or("")
                        ));
                    } else {
                        out.push_str(&format!(
                            "| `{}` | {} | **{}** | {} | {} | {} | {} | {} | {} |\n",
                            r.engine,
                            r.mailbox,
                            fmt_rate(r.throughput_per_sec),
                            fmt_ns(r.p50_ns.unwrap_or(0) as f64),
                            fmt_ns(r.p95_ns.unwrap_or(0) as f64),
                            fmt_ns(r.p99_ns.unwrap_or(0) as f64),
                            fmt_ns(r.p999_ns.unwrap_or(0) as f64),
                            fmt_ns(r.hist_max_ns.unwrap_or(0) as f64),
                            r.note.as_deref().unwrap_or("")
                        ));
                    }
                }
            } else {
                out.push_str(
                    "| Engine | Mailbox | Median Batch | Per-Op | Throughput | Rounds | Notes |\n",
                );
                out.push_str("|---|---|---:|---:|---:|---:|---|\n");
                for r in bench_rows {
                    if r.unit == "N/A" {
                        out.push_str(&format!(
                            "| `{}` | {} | N/A | N/A | N/A | 0 | {} |\n",
                            r.engine,
                            r.mailbox,
                            r.note.as_deref().unwrap_or("")
                        ));
                    } else {
                        out.push_str(&format!(
                            "| `{}` | {} | {} | {} | **{}** | {} | {} |\n",
                            r.engine,
                            r.mailbox,
                            fmt_ns(r.median_ns),
                            fmt_ns(r.ns_per_op),
                            fmt_rate(r.throughput_per_sec),
                            r.rounds,
                            r.note.as_deref().unwrap_or("")
                        ));
                    }
                }
            }
            out.push('\n');
        }
    }

    out
}

/// Renders a side-by-side comparison table between two historical JSON reports.
pub fn render_comparison(base: &RunReport, target: &RunReport) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "# Comparison: `{}` ({}) vs `{}` ({})\n\n",
        base.label, base.timestamp_utc, target.label, target.timestamp_utc
    ));
    if base.hardware.hardware_slug != target.hardware.hardware_slug {
        out.push_str(&format!(
            "WARNING: Hardware mismatch (`{}` vs `{}`). Results are not directly comparable.\n\n",
            base.hardware.hardware_slug, target.hardware.hardware_slug
        ));
    }

    let mut base_map: BTreeMap<(&str, &str, &str), &BenchRecord> = BTreeMap::new();
    for r in &base.records {
        base_map.insert((r.group.as_str(), r.bench.as_str(), r.engine.as_str()), r);
    }

    out.push_str(
        "| Group | Benchmark | Engine | Base Rate | New Rate | Rate Delta | Base p99/op | New p99/op |\n",
    );
    out.push_str("|---|---|---|---:|---:|---:|---:|---:|\n");

    for r in &target.records {
        if r.unit == "N/A" {
            continue;
        }
        let Some(b) = base_map.get(&(r.group.as_str(), r.bench.as_str(), r.engine.as_str())) else {
            continue;
        };
        if b.unit == "N/A" || b.throughput_per_sec <= 0.0 {
            continue;
        }
        let pct = ((r.throughput_per_sec - b.throughput_per_sec) / b.throughput_per_sec) * 100.0;
        let base_lat = match (b.p99_ns, b.p999_ns) {
            (Some(p99), Some(p999)) => {
                format!("p99 {} / p99.9 {}", fmt_ns(p99 as f64), fmt_ns(p999 as f64))
            }
            (Some(p99), None) => format!("p99 {}", fmt_ns(p99 as f64)),
            _ => fmt_ns(b.ns_per_op),
        };
        let new_lat = match (r.p99_ns, r.p999_ns) {
            (Some(p99), Some(p999)) => {
                format!("p99 {} / p99.9 {}", fmt_ns(p99 as f64), fmt_ns(p999 as f64))
            }
            (Some(p99), None) => format!("p99 {}", fmt_ns(p99 as f64)),
            _ => fmt_ns(r.ns_per_op),
        };
        out.push_str(&format!(
            "| `{}` | `{}` | `{}` | {} | {} | {:+.1}% | {} | {} |\n",
            r.group,
            r.bench,
            r.engine,
            fmt_rate(b.throughput_per_sec),
            fmt_rate(r.throughput_per_sec),
            pct,
            base_lat,
            new_lat,
        ));
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_entity_schedule_is_reproducible_and_skewed() {
        let (u1, sum1) = generate_entity_schedule(4, 500, false);
        let (u2, sum2) = generate_entity_schedule(4, 500, false);
        assert_eq!(sum1, sum2);
        assert_eq!(u1.len(), 4);
        assert_eq!(u2[0].len(), 500);

        let (skew, _) = generate_entity_schedule(4, 1_000, true);
        let hot_hits = skew
            .iter()
            .flatten()
            .filter(|op| match op {
                EntityOp::Deposit { entity_id, .. } | EntityOp::Balance { entity_id } => {
                    *entity_id < 20
                }
            })
            .count();
        assert!(
            hot_hits > 3_000 && hot_hits < 3_400,
            "expected ~80% hot hits out of 4000, got {hot_hits}"
        );
    }

    #[test]
    fn compare_reports_computes_rate_deltas() {
        let hw = hw::HardwareProfile::capture(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")),
            std::path::Path::new("/tmp"),
        );
        assert!(!hw.hardware_slug.is_empty());
        let mut s1 = [1000.0, 1000.0, 1000.0];
        let mut s2 = [500.0, 500.0, 500.0];
        let r1 = summarize_samples(
            GroupId::Local,
            "test_b",
            "glommio-actors",
            "bounded(256)",
            1,
            100,
            "msg/s",
            &mut s1,
            42,
            None,
        );
        let r2 = summarize_samples(
            GroupId::Local,
            "test_b",
            "glommio-actors",
            "bounded(256)",
            1,
            100,
            "msg/s",
            &mut s2,
            42,
            None,
        );
        let rep1 = RunReport {
            schema_version: 1,
            timestamp_utc: String::from("2026-12-16T00:00:00Z"),
            label: String::from("base"),
            hardware: hw.clone(),
            records: vec![r1],
        };
        let rep2 = RunReport {
            schema_version: 1,
            timestamp_utc: String::from("2026-12-17T00:00:00Z"),
            label: String::from("new"),
            hardware: hw,
            records: vec![r2],
        };
        let md = render_markdown_report(&rep1);
        assert!(md.contains("test_b"));
        let diff = render_comparison(&rep1, &rep2);
        assert!(diff.contains("+100.0%"), "diff was:\n{diff}");
    }
}
