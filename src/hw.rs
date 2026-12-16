//! Hardware, OS, toolchain, and resolved crate-version fingerprinting so every
//! benchmark record is self-describing and grouped cleanly by hardware.

use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    process::Command,
};

use serde::{Deserialize, Serialize};

/// Hardware and software metadata recorded alongside every benchmark run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HardwareProfile {
    /// Filesystem-safe directory slug grouping runs on identical hardware.
    pub hardware_slug: String,
    /// CPU marketing/model string (from `/proc/cpuinfo` on Linux).
    pub cpu_model: String,
    /// Number of physical CPU cores detected.
    pub physical_cores: usize,
    /// Number of logical hardware threads detected.
    pub logical_cpus: usize,
    /// Kernel release string (`uname -sr`).
    pub kernel: String,
    /// Target architecture (`std::env::consts::ARCH`).
    pub arch: String,
    /// Rust compiler version string (`rustc --version`).
    pub rustc_version: String,
    /// Resolved crate versions (and git short SHAs where applicable).
    pub crate_versions: BTreeMap<String, String>,
    /// Filesystem type backing `/tmp` (for tmpfs WAL runs).
    pub tmp_fs: String,
    /// Filesystem type backing the NVMe WAL benchmark directory.
    pub nvme_fs: String,
}

impl HardwareProfile {
    /// Captures the current machine's hardware profile, toolchain version, and
    /// resolved dependency versions from `Cargo.lock` and local sibling repos.
    pub fn capture(manifest_dir: &Path, nvme_dir: &Path) -> Self {
        let cpu_model = read_cpu_model().unwrap_or_else(|| String::from("unknown-cpu"));
        let logical_cpus = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1);
        let physical_cores = read_physical_cores().unwrap_or(logical_cpus);
        let kernel = run_cmd("uname", &["-sr"]).unwrap_or_else(|| String::from("unknown-kernel"));
        let arch = String::from(std::env::consts::ARCH);
        let rustc_version =
            run_cmd("rustc", &["--version"]).unwrap_or_else(|| String::from("unknown-rustc"));

        let hardware_slug = make_hardware_slug(&cpu_model, physical_cores, logical_cpus);
        let mut crate_versions = parse_cargo_lock_versions(&manifest_dir.join("Cargo.lock"));

        // Annotate local workspace repos with their current HEAD short SHA so
        // historical runs pinpoint exact source commits.
        if let Some(sha) = git_short_rev(&manifest_dir.join("../actors-tokio")) {
            let entry = crate_versions
                .entry(String::from("actors-tokio"))
                .or_default();
            if entry.is_empty() {
                *entry = format!("git:{sha}");
            } else {
                entry.push_str(&format!(" ({sha})"));
            }
        }
        if let Some(sha) = git_short_rev(&manifest_dir.join("../glommio-actors")) {
            let entry = crate_versions
                .entry(String::from("glommio-actors"))
                .or_default();
            if entry.is_empty() {
                *entry = format!("git:{sha}");
            } else {
                entry.push_str(&format!(" ({sha})"));
            }
        }

        let tmp_fs = detect_filesystem_type(&std::env::temp_dir());
        let nvme_fs = detect_filesystem_type(nvme_dir);

        Self {
            hardware_slug,
            cpu_model,
            physical_cores,
            logical_cpus,
            kernel,
            arch,
            rustc_version,
            crate_versions,
            tmp_fs,
            nvme_fs,
        }
    }
}

fn read_cpu_model() -> Option<String> {
    let text = fs::read_to_string("/proc/cpuinfo").ok()?;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("model name")
            && let Some((_, val)) = rest.split_once(':')
        {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
    }
    None
}

fn read_physical_cores() -> Option<usize> {
    let text = fs::read_to_string("/proc/cpuinfo").ok()?;
    let mut pairs = std::collections::BTreeSet::new();
    let mut phys_id: Option<u32> = None;
    let mut core_id: Option<u32> = None;
    for line in text.lines() {
        if line.trim().is_empty() {
            if let (Some(p), Some(c)) = (phys_id.take(), core_id.take()) {
                pairs.insert((p, c));
            }
            continue;
        }
        if let Some((k, v)) = line.split_once(':') {
            match k.trim() {
                "physical id" => phys_id = v.trim().parse().ok(),
                "core id" => core_id = v.trim().parse().ok(),
                _ => {}
            }
        }
    }
    if let (Some(p), Some(c)) = (phys_id, core_id) {
        pairs.insert((p, c));
    }
    if pairs.is_empty() {
        None
    } else {
        Some(pairs.len())
    }
}

fn make_hardware_slug(cpu_model: &str, physical_cores: usize, logical_cpus: usize) -> String {
    let mut slug = String::new();
    let mut last_dash = false;
    for ch in cpu_model.chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
            last_dash = false;
        } else if !last_dash && !slug.is_empty() {
            slug.push('-');
            last_dash = true;
        }
    }
    while slug.ends_with('-') {
        slug.pop();
    }
    if slug.is_empty() {
        slug.push_str("unknown");
    }
    format!(
        "{slug}-{physical_cores}c-{logical_cpus}t-{}",
        std::env::consts::OS
    )
}

fn run_cmd(bin: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(bin).args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8(out.stdout).ok()?;
    let trimmed = s.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

fn git_short_rev(repo_dir: &Path) -> Option<String> {
    if !repo_dir.exists() {
        return None;
    }
    let dir_str = repo_dir.to_str()?;
    let sha = run_cmd("git", &["-C", dir_str, "rev-parse", "--short=8", "HEAD"])?;
    let dirty = run_cmd("git", &["-C", dir_str, "status", "--porcelain"])
        .is_some_and(|s| !s.is_empty());
    if dirty {
        Some(format!("{sha}-dirty"))
    } else {
        Some(sha)
    }
}

fn parse_cargo_lock_versions(lock_path: &Path) -> BTreeMap<String, String> {
    const TRACKED: &[&str] = &[
        "actix",
        "actor-core",
        "actors-tokio",
        "glommio",
        "glommio-actors",
        "hdrhistogram",
        "journal-core",
        "kameo",
        "ractor",
        "tokio",
    ];

    let mut out = BTreeMap::new();
    let Ok(text) = fs::read_to_string(lock_path) else {
        return out;
    };

    let mut cur_name: Option<String> = None;
    let mut cur_version: Option<String> = None;
    let mut cur_source: Option<String> = None;

    let flush = |name: Option<String>,
                 version: Option<String>,
                 source: Option<String>,
                 out: &mut BTreeMap<String, String>| {
        if let (Some(n), Some(v)) = (name, version)
            && TRACKED.contains(&n.as_str())
        {
            let formatted = if let Some(src) = source
                && let Some((_, hash)) = src.split_once('#')
            {
                let short = &hash[..hash.len().min(8)];
                format!("{v} ({short})")
            } else {
                v
            };
            out.insert(n, formatted);
        }
    };

    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed == "[[package]]" {
            flush(cur_name.take(), cur_version.take(), cur_source.take(), &mut out);
        } else if let Some(v) = strip_toml_str(trimmed, "name") {
            cur_name = Some(v);
        } else if let Some(v) = strip_toml_str(trimmed, "version") {
            cur_version = Some(v);
        } else if let Some(v) = strip_toml_str(trimmed, "source") {
            cur_source = Some(v);
        }
    }
    flush(cur_name, cur_version, cur_source, &mut out);
    out
}

fn strip_toml_str(line: &str, key: &str) -> Option<String> {
    let rest = line.strip_prefix(key)?.trim_start();
    let rest = rest.strip_prefix('=')?.trim();
    let inner = rest.strip_prefix('"')?.strip_suffix('"')?;
    Some(inner.to_owned())
}

/// Detects the Linux mount filesystem type (e.g. `tmpfs`, `xfs`, `ext4`) for `path`
/// by finding the longest matching mount point in `/proc/mounts`.
pub fn detect_filesystem_type(path: &Path) -> String {
    let resolved = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let path_str = resolved.to_string_lossy();
    let Ok(mounts) = fs::read_to_string("/proc/mounts") else {
        return String::from("unknown");
    };
    let mut best_len = 0usize;
    let mut best_fs = String::from("unknown");
    for line in mounts.lines() {
        let mut parts = line.split_whitespace();
        let _dev = parts.next();
        let Some(mount_point) = parts.next() else {
            continue;
        };
        let Some(fs_type) = parts.next() else {
            continue;
        };
        let matches = if mount_point == "/" {
            path_str.starts_with('/')
        } else {
            path_str == mount_point
                || (path_str.starts_with(mount_point)
                    && path_str.as_bytes().get(mount_point.len()) == Some(&b'/'))
        };
        if matches && mount_point.len() >= best_len {
            best_len = mount_point.len();
            best_fs = fs_type.to_owned();
        }
    }
    best_fs
}
