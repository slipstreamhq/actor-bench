//! Framework-specific benchmark implementations.
//!
//! Each engine runs inside its own isolated OS process spawned by the CLI
//! orchestrator so runtimes never share thread pools, allocators, or scheduler state.

pub mod actix_engine;
pub mod actors_tokio;
pub mod glommio_actors;
pub mod kameo_engine;
pub mod ractor_engine;
pub mod raw_tokio;

use std::path::Path;

use crate::{BenchRecord, EngineId, GroupId};

/// Runs one `(engine, group)` slice inside the current isolated worker process.
pub fn run_worker(engine: EngineId, group: GroupId, nvme_dir: &Path) -> Vec<BenchRecord> {
    match engine {
        EngineId::GlommioActors => glommio_actors::run_group(group, nvme_dir),
        EngineId::ActorsTokio => actors_tokio::run_group(group, nvme_dir),
        EngineId::Actix => actix_engine::run_group(group),
        EngineId::Kameo => kameo_engine::run_group(group),
        EngineId::Ractor => ractor_engine::run_group(group),
        EngineId::RawTokio => raw_tokio::run_group(group),
    }
}
