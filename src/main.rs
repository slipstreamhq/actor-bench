//! Process-isolated CLI runner and historical scoreboard recorder for `actor-bench`.

#![forbid(unsafe_code)]

use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{SystemTime, UNIX_EPOCH},
};

use actor_bench::{
    BenchRecord, EngineId, GroupId, RunReport, engines, hw::HardwareProfile, render_comparison,
    render_markdown_report,
};
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "actor-bench",
    about = "Process-isolated cross-runtime Rust actor benchmark suite"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run selected benchmark groups sequentially with one fresh process per engine.
    Run {
        /// Comma-separated groups (`local,multicore,entities,backpressure,tail-latency,wal`).
        #[arg(long, value_delimiter = ',')]
        groups: Option<Vec<String>>,
        /// Comma-separated engines (`glommio-actors,actors-tokio,actix,kameo,ractor,raw-tokio`).
        #[arg(long, value_delimiter = ',')]
        engines: Option<Vec<String>>,
        /// Short label attached to the saved report filename (e.g. `baseline`, `post-pr334`).
        #[arg(long, default_value = "baseline")]
        label: String,
        /// Persist JSON and Markdown results under `results/<hardware-slug>/`.
        #[arg(long)]
        save: bool,
        /// Directory on real persistent storage (NVMe/XFS/ext4) for Group F WAL tests.
        #[arg(long)]
        nvme_dir: Option<PathBuf>,
    },
    /// Internal isolated worker subcommand executing one engine + group and emitting JSON.
    Worker {
        #[arg(long)]
        engine: String,
        #[arg(long)]
        group: String,
        #[arg(long)]
        nvme_dir: PathBuf,
    },
    /// Compare two historical JSON benchmark reports side-by-side.
    Compare {
        base: PathBuf,
        new: PathBuf,
    },
}

fn main() {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Run {
            groups,
            engines: engine_filter,
            label,
            save,
            nvme_dir,
        } => run_orchestrator(groups, engine_filter, &label, save, nvme_dir),
        Cmd::Worker {
            engine,
            group,
            nvme_dir,
        } => {
            let eng = EngineId::parse(&engine)
                .unwrap_or_else(|| panic!("unknown engine `{engine}`"));
            let grp = GroupId::parse(&group)
                .unwrap_or_else(|| panic!("unknown group `{group}`"));
            let records = engines::run_worker(eng, grp, &nvme_dir);
            let json = serde_json::to_string(&records).expect("serialize worker records");
            println!("{json}");
        }
        Cmd::Compare { base, new } => {
            let base_report: RunReport = serde_json::from_str(
                &fs::read_to_string(&base).expect("read base JSON report"),
            )
            .expect("parse base JSON report");
            let new_report: RunReport = serde_json::from_str(
                &fs::read_to_string(&new).expect("read new JSON report"),
            )
            .expect("parse new JSON report");
            print!("{}", render_comparison(&base_report, &new_report));
        }
    }
}

fn run_orchestrator(
    groups: Option<Vec<String>>,
    engine_filter: Option<Vec<String>>,
    label: &str,
    save: bool,
    nvme_dir_opt: Option<PathBuf>,
) {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let nvme_dir = nvme_dir_opt.unwrap_or_else(|| {
        std::env::var_os("WAL_BENCH_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| manifest_dir.join("target/wal_bench_nvme"))
    });
    fs::create_dir_all(&nvme_dir).expect("create NVMe WAL benchmark directory");

    let selected_groups: Vec<GroupId> = match groups {
        Some(list) => list
            .iter()
            .map(|s| GroupId::parse(s).unwrap_or_else(|| panic!("unknown group `{s}`")))
            .collect(),
        None => GroupId::ALL.to_vec(),
    };

    let selected_engines: Vec<EngineId> = match engine_filter {
        Some(list) => list
            .iter()
            .map(|s| EngineId::parse(s).unwrap_or_else(|| panic!("unknown engine `{s}`")))
            .collect(),
        None => EngineId::ALL.to_vec(),
    };

    let hardware = HardwareProfile::capture(&manifest_dir, &nvme_dir);
    let exe = std::env::current_exe().expect("resolve current executable path");

    eprintln!(
        "actor-bench: host={} ({}c/{}t) kernel={}",
        hardware.hardware_slug, hardware.physical_cores, hardware.logical_cpus, hardware.kernel
    );

    let mut all_records: Vec<BenchRecord> = Vec::new();
    for (group_idx, group) in selected_groups.iter().enumerate() {
        let mut group_engines: Vec<(usize, EngineId)> = selected_engines
            .iter()
            .copied()
            .enumerate()
            .filter(|(_, e)| *group != GroupId::Wal || EngineId::WAL_ENGINES.contains(e))
            .collect();

        // Rotate execution order across groups to avoid systematic first-runner thermal drift,
        // then restore canonical EngineId display order before merging into the report.
        if !group_engines.is_empty() {
            let rot = group_idx % group_engines.len();
            group_engines.rotate_left(rot);
        }

        let mut group_results: Vec<(usize, Vec<BenchRecord>)> =
            Vec::with_capacity(group_engines.len());
        for (canonical_idx, engine) in group_engines {
            eprintln!("==> running group={} engine={} (isolated process)...", group, engine);
            let output = Command::new(&exe)
                .arg("worker")
                .arg("--engine")
                .arg(engine.as_str())
                .arg("--group")
                .arg(group.as_str())
                .arg("--nvme-dir")
                .arg(&nvme_dir)
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .output()
                .unwrap_or_else(|e| panic!("failed to spawn worker for {engine}/{group}: {e}"));

            if !output.status.success() {
                panic!(
                    "worker process failed for engine={engine} group={group} (status={})",
                    output.status
                );
            }
            let stdout = String::from_utf8(output.stdout).expect("worker stdout UTF-8");
            let records: Vec<BenchRecord> = serde_json::from_str(stdout.trim()).unwrap_or_else(|e| {
                panic!("failed to parse JSON from worker {engine}/{group}: {e}\nraw:\n{stdout}")
            });
            group_results.push((canonical_idx, records));
        }

        group_results.sort_by_key(|(idx, _)| *idx);
        for (_, records) in group_results {
            all_records.extend(records);
        }
    }

    let _ = fs::remove_dir_all(&nvme_dir);

    let (date_prefix, timestamp_utc) = utc_timestamp_strings();
    let report = RunReport {
        schema_version: 1,
        timestamp_utc,
        label: label.to_owned(),
        hardware,
        records: all_records,
    };

    let markdown = render_markdown_report(&report);
    if save {
        let slug_dir = manifest_dir.join("results").join(&report.hardware.hardware_slug);
        fs::create_dir_all(&slug_dir).expect("create results directory");
        let sanitized_label = sanitize_filename(label);
        let base_name = format!("{date_prefix}-{sanitized_label}");
        let json_path = slug_dir.join(format!("{base_name}.json"));
        let md_path = slug_dir.join(format!("{base_name}.md"));
        let latest_path = slug_dir.join("LATEST.md");

        let json_pretty = serde_json::to_string_pretty(&report).expect("serialize JSON report");
        fs::write(&json_path, json_pretty).expect("write JSON report");
        fs::write(&md_path, &markdown).expect("write Markdown report");
        fs::write(&latest_path, &markdown).expect("write LATEST.md");

        eprintln!("Saved JSON report: {}", json_path.display());
        eprintln!("Saved Markdown report: {}", md_path.display());
        eprintln!("Updated latest summary: {}", latest_path.display());
    }

    print!("{markdown}");
}

fn sanitize_filename(s: &str) -> String {
    let mut out = String::new();
    for ch in s.chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            out.push(ch.to_ascii_lowercase());
        } else if !out.ends_with('-') {
            out.push('-');
        }
    }
    let trimmed = out.trim_matches('-');
    if trimmed.is_empty() {
        String::from("run")
    } else {
        trimmed.to_owned()
    }
}

fn utc_timestamp_strings() -> (String, String) {
    // Prefer `date -u` for exact ISO-8601 UTC without external date crate; fallback to unix epoch.
    if let Ok(out) = Command::new("date").args(["-u", "+%Y-%m-%dT%H:%M:%SZ"]).output()
        && out.status.success()
        && let Ok(s) = String::from_utf8(out.stdout)
    {
        let iso = s.trim().to_owned();
        if iso.len() >= 10 {
            return (iso[..10].to_owned(), iso);
        }
    }
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    (format!("epoch-{secs}"), format!("unix:{secs}"))
}

#[allow(dead_code)]
fn _assert_path_ref(_: &Path) {}
