//! Atomic JSON catalog files.
//!
//! A missing catalog file is an empty collection. Invalid JSON and every other
//! I/O error are returned to the caller. Callers must not replace the file
//! after that error: the next successful write would destroy the bytes that
//! failed to parse. Writes go through [`write_file_atomically`], so a reader
//! sees the previous file or the new file, never a torn mix, and a serialize
//! failure does not store an empty document.

use std::io::Write;
use std::path::Path;

use serde::de::DeserializeOwned;
use serde::Serialize;

/// Write `bytes` to a new owner-only (0600 on Unix) temporary file next to
/// `path`, flush it, and rename it over `path`. Readers see either the old or
/// the new file, never a partial one. The result keeps the 0600 mode.
///
/// The temporary file gets an unpredictable name (`tempfile`, created with
/// `O_EXCL`), so a leftover from a crashed write (in a container the PID is
/// always 1) can neither make the next save fail nor be removed by it: on
/// error only the file this call created is deleted.
pub fn write_file_atomically(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let dir = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(dir)?;
    let name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "catalog.json".to_string());
    let prefix = format!(".{name}.tmp-");
    let mut builder = tempfile::Builder::new();
    builder.prefix(&prefix);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o600));
    }
    // Dropping `temp` (or the `PersistError` holding it) on any error below
    // removes the temporary file this call created, and nothing else.
    let mut temp = builder.tempfile_in(dir)?;
    temp.write_all(bytes)?;
    temp.as_file().sync_all()?;
    temp.persist(path).map_err(|error| error.error)?;
    // Best effort: persist the rename itself.
    #[cfg(unix)]
    {
        if let Ok(dir) = std::fs::File::open(dir) {
            let _ = dir.sync_all();
        }
    }
    Ok(())
}

/// Missing file → empty `Vec`. Invalid JSON or any other I/O error is returned
/// and the path is left untouched.
pub fn read_json_catalog_or_empty<T: DeserializeOwned>(path: &Path) -> std::io::Result<Vec<T>> {
    match std::fs::read(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(error),
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|error| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
        }),
    }
}

/// Serialize `value` and replace `path` atomically. A serialize failure does
/// not write `"[]"` or any other substitute document.
///
/// `T: ?Sized` so a caller can pass `&[Item]` directly. Inferring `T` as the
/// slice itself would otherwise be rejected as unsized.
pub fn write_json_catalog<T: Serialize + ?Sized>(path: &Path, value: &T) -> std::io::Result<()> {
    let mut bytes = serde_json::to_vec_pretty(value)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string()))?;
    if !bytes.ends_with(b"\n") {
        bytes.push(b'\n');
    }
    write_file_atomically(path, &bytes)
}

/// Run `store` against the already-mutated catalog. Memory stays published
/// only when that write succeeds. On failure `current` is put back to
/// `snapshot`, so memory and the previous file still agree.
///
/// The write runs before any rollback assignment. Callers pass a closure so
/// the shared borrow of `current` ends before it is assigned.
pub fn commit_after_store<T: Clone>(
    current: &mut T,
    snapshot: &T,
    store: impl FnOnce(&T) -> std::io::Result<()>,
) -> std::io::Result<()> {
    match store(current) {
        Ok(()) => Ok(()),
        Err(error) => {
            *current = snapshot.clone();
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    #[test]
    fn invalid_json_is_an_error_and_the_file_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("catalog.json");
        std::fs::write(&path, b"{not-json").unwrap();

        let error = read_json_catalog_or_empty::<Value>(&path).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(std::fs::read(&path).unwrap(), b"{not-json");
    }

    #[test]
    fn missing_catalog_is_empty_and_write_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nested").join("catalog.json");
        let loaded = read_json_catalog_or_empty::<Value>(&path).unwrap();
        assert!(loaded.is_empty());

        write_json_catalog(&path, &vec![json!({"id": "a"})]).unwrap();
        let loaded = read_json_catalog_or_empty::<Value>(&path).unwrap();
        assert_eq!(loaded, vec![json!({"id": "a"})]);
    }

    #[test]
    fn failed_store_restores_the_in_memory_snapshot() {
        let mut current = vec![json!("kept"), json!("new")];
        let snapshot = vec![json!("kept")];
        let error = commit_after_store(&mut current, &snapshot, |_| {
            Err(std::io::Error::other("disk full"))
        })
        .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::Other);
        assert_eq!(current, snapshot);
    }
}
