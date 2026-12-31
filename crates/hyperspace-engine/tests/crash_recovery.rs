//! Process-kill WAL durability.
//!
//! This lives in its own integration-test binary so `Command` does not fork the
//! multithreaded suite that holds `wal.lock` in sibling tests. A fork inherits
//! those lock fds until exec, and a sibling reopen then fails with EAGAIN.

use std::path::Path;

use hyperspace_engine::hnsw::HnswConfig;
use hyperspace_engine::hyper_vector::{EmbeddingVector, MetricKind};
use hyperspace_engine::metric::CosineMetric;
use hyperspace_engine::wal::WalSyncMode;
use hyperspace_engine::HyperspaceEngine;
use hyperspace_engine::HyperspaceEngineImpl;
use serde_json::json;

fn v(coords: Vec<f64>) -> EmbeddingVector {
    EmbeddingVector::new_unchecked(coords, MetricKind::Cosine)
}

fn setup(dir: &Path) -> HyperspaceEngineImpl {
    HyperspaceEngineImpl::open(
        dir,
        WalSyncMode::Strict,
        4,
        Box::new(CosineMetric),
        HnswConfig::default(),
    )
    .unwrap()
}

#[cfg(unix)]
#[tokio::test]
async fn strict_wal_survives_process_kill() {
    const ENV: &str = "HYPERSPACE_TEST_CRASH_WRITER_DIR";
    let q = v(vec![0., 1., 0., 0.]);
    if let Some(dir) = std::env::var_os(ENV) {
        let eng = setup(Path::new(&dir));
        eng.insert("base", q.clone(), json!({"stage":0}))
            .await
            .unwrap();
        if Path::new(&dir).join("with-snapshot").exists() {
            eng.checkpoint().await.unwrap();
        }
        eng.upsert("向量:二", q.clone(), json!({"stage":1}))
            .await
            .unwrap();
        eng.delete("base").await.unwrap();
        // No engine Drop, checkpoint or harness cleanup.
        unsafe {
            libc::raise(libc::SIGKILL);
        }
        unreachable!();
    }
    use std::os::unix::process::ExitStatusExt;
    for snapshot in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        if snapshot {
            std::fs::write(dir.path().join("with-snapshot"), []).unwrap();
        }
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "strict_wal_survives_process_kill"])
            .env(ENV, dir.path())
            .status()
            .unwrap();
        assert_eq!(child.signal(), Some(libc::SIGKILL));
        // A completed rotation before snapshot publication is another valid disk state.
        let wal = hyperspace_engine::wal::EngineWal::open(dir.path(), WalSyncMode::Strict).unwrap();
        wal.rotate().unwrap();
        drop(wal);
        for _ in 0..2 {
            let eng = setup(dir.path());
            assert_eq!(eng.count().await.unwrap(), 1);
            assert_eq!(eng.resolve_iri("向量:二").await.unwrap(), Some(2));
            assert_eq!(
                eng.get_payload("向量:二").await.unwrap(),
                Some(json!({"stage":1}))
            );
            assert_eq!(
                eng.get_vector("向量:二").await.unwrap().unwrap().coords,
                q.coords
            );
            assert!(eng.get_vector("base").await.unwrap().is_none());
            eng.checkpoint().await.unwrap();
        }
    }
}
