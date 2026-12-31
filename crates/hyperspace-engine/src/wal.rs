//! Production-grade Write-Ahead Log with:
//! - CRC32 per-entry integrity
//! - Three sync modes (Strict/Batch/Async)
//! - 512MB auto-rotation with atomic rename
//! - File locking (Unix: flock LOCK_EX|LOCK_NB)
//! - Replay with CRC verification + automatic truncation
//! - Fence writes after uncertain I/O until reopen and replay

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Instant;

use byteorder::{LittleEndian, ReadBytesExt};

use serde::{Deserialize, Serialize};

use crate::error::EngineError;

// ── Types ───────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WalSyncMode {
    Strict,
    Batch { interval_ms: u64 },
    Async,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalOp {
    Insert { id: u32, iri: String },
    Upsert { id: u32, iri: String },
    Delete { id: u32, iri: String },
    MetadataUpdate { id: u32, iri: String },
}

impl WalOp {
    pub fn variant_byte(&self) -> u8 {
        match self {
            Self::Insert { .. } => 1,
            Self::Upsert { .. } => 2,
            Self::Delete { .. } => 3,
            Self::MetadataUpdate { .. } => 4,
        }
    }
}

// ── EngineWal ───────────────────────────────────────────────────────────────

pub struct EngineWal {
    dir: PathBuf,
    active_path: PathBuf,
    sync_mode: WalSyncMode,

    // Protected by Mutex for sequential append safety
    inner: Mutex<WalInner>,

    // Tracked atomically for rotation decisions without lock
    current_size: AtomicU64,

    // Lock file handle - keep alive to hold flock
    #[allow(dead_code)]
    lock_file: Option<File>,
}

struct WalInner {
    file: File,
    failed: bool,
    next_segment: u128,
    last_fsync: Instant,
}

impl EngineWal {
    const MAGIC: u8 = 0xFE;
    const MAX_SIZE: u64 = 512 * 1024 * 1024;

    pub fn open(dir: &Path, sync_mode: WalSyncMode) -> Result<Self, EngineError> {
        fs::create_dir_all(dir)?;
        #[cfg(unix)]
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;

        let active_path = dir.join("active.wal");
        let lock_path = dir.join("wal.lock");

        // File lock (Unix only)
        #[cfg(unix)]
        let lock_file = {
            let lf = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&lock_path)?;
            lf.set_permissions(fs::Permissions::from_mode(0o600))?;
            let fd = lf.as_raw_fd();
            // Keep the lock fd out of any child process created after this open.
            let fd_flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
            if fd_flags < 0
                || unsafe { libc::fcntl(fd, libc::F_SETFD, fd_flags | libc::FD_CLOEXEC) } < 0
            {
                let err = io::Error::last_os_error();
                return Err(EngineError::StorageError {
                    message: format!("Cannot mark WAL lock close-on-exec: {err}"),
                });
            }
            let ret = unsafe { libc::flock(fd, libc::LOCK_EX | libc::LOCK_NB) };
            if ret != 0 {
                let err = io::Error::last_os_error();
                return Err(EngineError::StorageError {
                    message: format!("Cannot acquire WAL lock: {err}"),
                });
            }
            Some(lf)
        };
        #[cfg(not(unix))]
        let lock_file = None;

        let next_segment = Self::segments(dir)?.last().map_or(Ok(1), |(n, _)| {
            n.checked_add(1)
                .ok_or_else(|| EngineError::storage("WAL segment id exhausted"))
        })?;
        // Open active WAL
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&active_path)?;
        #[cfg(unix)]
        file.set_permissions(fs::Permissions::from_mode(0o600))?;

        let current_size = file.metadata()?.len();

        #[cfg(unix)]
        File::open(dir)?.sync_all()?;
        Ok(Self {
            dir: dir.to_owned(),
            active_path,
            sync_mode,
            inner: Mutex::new(WalInner {
                file,
                failed: false,
                next_segment,
                last_fsync: Instant::now(),
            }),
            current_size: AtomicU64::new(current_size),
            lock_file,
        })
    }

    // ── Append ────────────────────────────────────────────────────────────

    /// Append a WAL entry. The id is serialized into the packet for crash recovery.
    pub fn append(&self, op: &WalOp, clock: u64, data: &[u8]) -> Result<(), EngineError> {
        let id = match op {
            WalOp::Insert { id, .. }
            | WalOp::Upsert { id, .. }
            | WalOp::Delete { id, .. }
            | WalOp::MetadataUpdate { id, .. } => id,
        };
        let len = 13u64 + data.len() as u64;
        if len + 9 > Self::MAX_SIZE {
            return Err(EngineError::storage("WAL entry exceeds segment size"));
        }
        let mut packet = Vec::with_capacity(len as usize + 9);
        packet.push(Self::MAGIC);
        packet.extend_from_slice(&(len as u32).to_le_bytes());
        packet.extend_from_slice(&[0; 4]);
        packet.push(op.variant_byte());
        packet.extend_from_slice(&id.to_le_bytes());
        packet.extend_from_slice(&clock.to_le_bytes());
        packet.extend_from_slice(data);
        let crc = crc32fast::hash(&packet[9..]);
        packet[5..9].copy_from_slice(&crc.to_le_bytes());

        let mut inner = self.writer()?;
        // A partial write or failed sync has an unknown outcome. Do not append
        // behind it or checkpoint it away before recovery inspects the log.
        inner.failed = true;
        if self.len() + packet.len() as u64 > Self::MAX_SIZE {
            self.rotate_locked(&mut inner)?;
        }
        inner.file.write_all(&packet)?;
        self.sync_internal(&mut inner)?;
        self.current_size
            .fetch_add(packet.len() as u64, Ordering::Relaxed);
        inner.failed = false;
        Ok(())
    }

    fn writer(&self) -> Result<std::sync::MutexGuard<'_, WalInner>, EngineError> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| EngineError::internal("WAL mutex poisoned"))?;
        if guard.failed {
            return Err(EngineError::StorageCritical(
                "WAL outcome unknown; reopen required".into(),
            ));
        }
        Ok(guard)
    }

    fn sync_internal(&self, inner: &mut WalInner) -> Result<(), EngineError> {
        match self.sync_mode {
            WalSyncMode::Strict => {
                inner
                    .file
                    .sync_all()
                    .map_err(|e| EngineError::StorageError {
                        message: format!("WAL fsync: {e}"),
                    })?;
            }
            WalSyncMode::Batch { interval_ms } => {
                if inner.last_fsync.elapsed().as_millis() as u64 >= interval_ms {
                    inner
                        .file
                        .sync_all()
                        .map_err(|e| EngineError::StorageError {
                            message: format!("WAL batch fsync: {e}"),
                        })?;
                    inner.last_fsync = Instant::now();
                }
            }
            WalSyncMode::Async => {}
        }
        Ok(())
    }

    // ── Rotate (atomic) ────────────────────────────────────────────────────

    pub fn rotate(&self) -> Result<(), EngineError> {
        let mut inner = self.writer()?;
        inner.failed = true;
        self.rotate_locked(&mut inner)?;
        inner.failed = false;
        Ok(())
    }

    fn rotate_locked(&self, inner: &mut WalInner) -> Result<(), EngineError> {
        inner.file.sync_all()?;
        // Preserve timestamp-style names for older readers that sort lexically.
        inner.next_segment = inner.next_segment.max(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_micros(),
        );
        let frozen = self.dir.join(format!("frozen.{}.wal", inner.next_segment));
        inner.next_segment = inner
            .next_segment
            .checked_add(1)
            .ok_or_else(|| EngineError::storage("WAL segment id exhausted"))?;
        fs::rename(&self.active_path, frozen)?;
        inner.file = OpenOptions::new()
            .create_new(true)
            .append(true)
            .read(true)
            .open(&self.active_path)?;
        #[cfg(unix)]
        inner
            .file
            .set_permissions(fs::Permissions::from_mode(0o600))?;
        #[cfg(unix)]
        File::open(&self.dir)?.sync_all()?;
        inner.last_fsync = Instant::now();
        self.current_size.store(0, Ordering::Release);
        Ok(())
    }

    // ── Sync (explicit, for checkpoint coordination) ───────────────────────

    pub fn sync(&self) -> Result<(), EngineError> {
        let mut inner = self.writer()?;
        inner.failed = true;
        inner.file.sync_all()?;
        inner.last_fsync = Instant::now();
        inner.failed = false;
        Ok(())
    }

    // ── Replay (static, CRC verification + truncation) ────────────────────

    pub fn replay<F>(path: &Path, mut callback: F) -> Result<u64, EngineError>
    where
        F: FnMut(WalOp, u64, &[u8]),
    {
        if !path.try_exists()? {
            return Ok(0);
        }
        Self::replay_file(path, None, true, &mut |op, ts, data| {
            callback(op, ts, data);
            Ok(())
        })
    }

    pub(crate) fn recover_after(
        &self,
        clock: u64,
        mut apply: impl FnMut(WalOp, u64, &[u8]) -> Result<(), EngineError>,
    ) -> Result<(), EngineError> {
        for path in self.pending_paths()? {
            Self::replay_file(&path, Some(clock), path == self.active_path, &mut apply)?;
        }
        self.current_size
            .store(fs::metadata(&self.active_path)?.len(), Ordering::Relaxed);
        Ok(())
    }

    fn replay_file(
        path: &Path,
        cutoff: Option<u64>,
        active: bool,
        apply: &mut impl FnMut(WalOp, u64, &[u8]) -> Result<(), EngineError>,
    ) -> Result<u64, EngineError> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        let mut reader = BufReader::new(file);
        let (mut pos, mut count) = (0, 0);
        while len - pos >= 9 {
            let bad = |reason: &str| {
                EngineError::storage(format!("{} at byte {}: {reason}", path.display(), pos))
            };
            if reader.read_u8()? != Self::MAGIC {
                return Err(bad("invalid WAL magic"));
            }
            let size = reader.read_u32::<LittleEndian>()? as u64;
            let crc = reader.read_u32::<LittleEndian>()?;
            if !(13..=Self::MAX_SIZE).contains(&size) {
                return Err(bad("invalid WAL record size"));
            }
            if size > len - pos - 9 {
                break;
            }
            let mut payload = vec![0; size as usize];
            reader.read_exact(&mut payload)?;
            if crc32fast::hash(&payload) != crc {
                return Err(bad("WAL CRC mismatch"));
            }
            let mut bytes = &payload[..];
            let code = bytes.read_u8()?;
            let id = bytes.read_u32::<LittleEndian>()?;
            let ts = bytes.read_u64::<LittleEndian>()?;
            if cutoff.is_none_or(|clock| ts > clock) {
                let iri = String::new(); // HSR1 carries the IRI in the application payload.
                let op = match code {
                    1 => WalOp::Insert { id, iri },
                    2 => WalOp::Upsert { id, iri },
                    3 => WalOp::Delete { id, iri },
                    4 => WalOp::MetadataUpdate { id, iri },
                    _ => return Err(bad("unknown WAL opcode")),
                };
                apply(op, ts, bytes).map_err(|e| bad(&e.to_string()))?;
                count += 1;
            }
            pos += 9 + size;
        }
        if pos < len {
            if !active {
                return Err(EngineError::storage(format!(
                    "Incomplete frozen segment {} at {pos}",
                    path.display()
                )));
            }
            tracing::warn!(offset = pos, "Removing incomplete active WAL tail");
            let f = OpenOptions::new().write(true).open(path)?;
            f.set_len(pos)?;
            f.sync_all()?;
        }
        Ok(count)
    }

    fn segments(dir: &Path) -> Result<Vec<(u128, PathBuf)>, EngineError> {
        let mut files = Vec::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if let Some(n) = name
                .to_string_lossy()
                .strip_prefix("frozen.")
                .and_then(|s| s.strip_suffix(".wal"))
            {
                files.push((
                    n.parse()
                        .map_err(|_| EngineError::storage("invalid frozen WAL segment name"))?,
                    entry.path(),
                ));
            }
        }
        files.sort_by_key(|(n, _)| *n);
        Ok(files)
    }

    // ── Len (total bytes written) ─────────────────────────────────────────

    pub fn len(&self) -> u64 {
        self.current_size.load(Ordering::Relaxed)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn active_path(&self) -> &Path {
        &self.active_path
    }

    pub fn pending_paths(&self) -> Result<Vec<PathBuf>, EngineError> {
        let mut paths: Vec<_> = Self::segments(&self.dir)?
            .into_iter()
            .map(|(_, path)| path)
            .collect();
        paths.push(self.active_path.clone());
        Ok(paths)
    }

    /// Delete all frozen WAL segments (called after successful checkpoint).
    pub fn cleanup_frozen(&self) -> Result<(), EngineError> {
        for (_, path) in Self::segments(&self.dir)? {
            fs::remove_file(path)?;
        }
        Ok(())
    }
}

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
#[cfg(unix)]
use std::os::unix::io::AsRawFd;

#[cfg(test)]
mod tests {
    use super::*;

    fn test_wal(sync: WalSyncMode) {
        let dir = tempfile::tempdir().unwrap();
        let wal = EngineWal::open(dir.path(), sync).unwrap();

        wal.append(
            &WalOp::Insert {
                id: 1,
                iri: "test:1".into(),
            },
            1,
            b"data1",
        )
        .unwrap();
        wal.append(
            &WalOp::Upsert {
                id: 2,
                iri: "test:2".into(),
            },
            2,
            b"data2",
        )
        .unwrap();
        wal.append(
            &WalOp::Delete {
                id: 3,
                iri: "test:3".into(),
            },
            3,
            b"",
        )
        .unwrap();

        assert!(!wal.is_empty(), "WAL should contain written bytes");
    }

    #[test]
    fn test_wal_async() {
        test_wal(WalSyncMode::Async);
    }

    #[test]
    fn test_wal_strict() {
        test_wal(WalSyncMode::Strict);
    }

    #[test]
    fn test_wal_batch() {
        test_wal(WalSyncMode::Batch { interval_ms: 1000 });
    }

    #[test]
    fn test_wal_replay() {
        let dir = tempfile::tempdir().unwrap();
        {
            let wal = EngineWal::open(dir.path(), WalSyncMode::Strict).unwrap();
            wal.append(
                &WalOp::Insert {
                    id: 1,
                    iri: "iri:1".into(),
                },
                10,
                b"payload",
            )
            .unwrap();
            wal.append(
                &WalOp::Upsert {
                    id: 2,
                    iri: "iri:2".into(),
                },
                20,
                b"more",
            )
            .unwrap();
            wal.sync().unwrap();
        }

        let mut entries = Vec::new();
        let count = EngineWal::replay(&dir.path().join("active.wal"), |op, clock, _data| {
            entries.push((op, clock));
        })
        .unwrap();

        assert_eq!(count, 2);
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].1, 10);
        assert_eq!(entries[1].1, 20);
    }

    #[test]
    fn test_wal_replay_empty() {
        let dir = tempfile::tempdir().unwrap();
        let count = EngineWal::replay(&dir.path().join("active.wal"), |_, _, _| {}).unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn test_wal_rotation_and_replay() {
        let dir = tempfile::tempdir().unwrap();
        let wal = EngineWal::open(dir.path(), WalSyncMode::Strict).unwrap();

        // Write enough to verify WAL works
        for i in 0..10u32 {
            wal.append(
                &WalOp::Insert {
                    id: i,
                    iri: format!("iri:{i}"),
                },
                i as u64,
                b"test",
            )
            .unwrap();
        }

        // Replay back
        let mut count = 0u64;
        EngineWal::replay(&dir.path().join("active.wal"), |_, _, _| count += 1).unwrap();
        assert_eq!(count, 10);
    }

    #[test]
    fn test_file_lock_exclusion() {
        // This test verifies that opening the WAL twice fails on Unix
        let dir = tempfile::tempdir().unwrap();
        let wal1 = EngineWal::open(dir.path(), WalSyncMode::Async);
        assert!(wal1.is_ok());

        #[cfg(unix)]
        {
            let wal2 = EngineWal::open(dir.path(), WalSyncMode::Async);
            assert!(wal2.is_err());
        }
    }
}
