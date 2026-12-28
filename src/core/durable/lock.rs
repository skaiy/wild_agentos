//! Exclusive tenant runtime lock and process epoch.
//!
//! docs/30: a process epoch plus an exclusive SQLite/file lock prevents two
//! local processes from owning a tenant runtime. Lock failure is fail-closed.
//! The caller must not retry into a second owner.

use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

use super::DurableError;

#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
#[cfg(unix)]
use std::os::unix::io::AsRawFd;

static PROCESS_EPOCH: OnceLock<String> = OnceLock::new();
static HELD_PATHS: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();

/// Epoch minted once for this process. A restarted process gets a new value.
pub fn process_epoch() -> &'static str {
    PROCESS_EPOCH.get_or_init(|| uuid::Uuid::new_v4().hyphenated().to_string())
}

fn held_paths() -> &'static Mutex<HashSet<PathBuf>> {
    HELD_PATHS.get_or_init(|| Mutex::new(HashSet::new()))
}

/// Exclusive owner of one tenant `durable.lock`. Dropping the guard releases
/// both the in-process slot and the OS file lock.
#[derive(Debug)]
pub struct TenantRuntimeLock {
    path: PathBuf,
    file: File,
    epoch: String,
}

impl TenantRuntimeLock {
    /// Take the tenant lock without waiting. A held lock is an error, not a
    /// retry that could produce two owners.
    pub fn acquire(path: &Path) -> Result<Self, DurableError> {
        {
            let mut held = held_paths()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !held.insert(path.to_path_buf()) {
                return Err(DurableError::TenantLockConflict);
            }
        }
        match Self::lock_file(path) {
            Ok(file) => Ok(Self {
                path: path.to_path_buf(),
                file,
                epoch: process_epoch().to_string(),
            }),
            Err(error) => {
                held_paths()
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(path);
                Err(error)
            }
        }
    }

    fn lock_file(path: &Path) -> Result<File, DurableError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|_| DurableError::Engine {
                message: "failed to create tenant durable directory",
            })?;
        }
        let mut options = OpenOptions::new();
        options.create(true).truncate(false).read(true).write(true);
        #[cfg(unix)]
        options.mode(0o600);
        let mut file = options.open(path).map_err(|_| DurableError::Engine {
            message: "failed to open tenant durable lock",
        })?;
        flock_exclusive_nb(&file)?;
        file.set_len(0).map_err(|_| DurableError::Engine {
            message: "failed to record tenant durable lock epoch",
        })?;
        file.seek(SeekFrom::Start(0))
            .map_err(|_| DurableError::Engine {
                message: "failed to record tenant durable lock epoch",
            })?;
        writeln!(file, "{}", process_epoch()).map_err(|_| DurableError::Engine {
            message: "failed to record tenant durable lock epoch",
        })?;
        file.sync_all().map_err(|_| DurableError::Engine {
            message: "failed to record tenant durable lock epoch",
        })?;
        Ok(file)
    }

    /// Epoch written by the process that currently holds this lock.
    pub fn epoch(&self) -> &str {
        &self.epoch
    }
}

impl Drop for TenantRuntimeLock {
    fn drop(&mut self) {
        flock_unlock(&self.file);
        held_paths()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.path);
    }
}

fn flock_exclusive_nb(file: &File) -> Result<(), DurableError> {
    #[cfg(unix)]
    {
        let ret = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if ret != 0 {
            return Err(DurableError::TenantLockConflict);
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        Err(DurableError::Engine {
            message: "tenant durable file lock requires a unix host",
        })
    }
}

fn flock_unlock(file: &File) {
    #[cfg(unix)]
    {
        let _ = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_UN) };
    }
    #[cfg(not(unix))]
    {
        let _ = file;
    }
}
