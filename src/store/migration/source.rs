use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::backup::Backup;
use rusqlite::{Connection, OpenFlags};
use sha2::{Digest, Sha256};

use super::SourceRow;
use crate::store::{create_private_file, StoreError};

pub(super) fn validate_source(path: &Path) -> Result<(), StoreError> {
    if !path.is_absolute() {
        return Err(StoreError::PythonSpool(format!(
            "source database path must be absolute: {}",
            path.display()
        )));
    }
    let metadata = fs::symlink_metadata(path).map_err(|source| StoreError::Filesystem {
        path: path.to_path_buf(),
        source,
    })?;
    if metadata.file_type().is_symlink() || !metadata.is_file() || metadata.nlink() != 1 {
        return Err(StoreError::PythonSpool(format!(
            "source database must be a regular file with one link: {}",
            path.display()
        )));
    }
    Ok(())
}

pub(super) fn backup_database(source_path: &Path, destination: &Path) -> Result<(), StoreError> {
    create_private_file(destination)?;
    let source = Connection::open_with_flags(
        source_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    let mut target = Connection::open(destination)?;
    {
        let backup = Backup::new(&source, &mut target)?;
        backup.run_to_completion(128, Duration::from_millis(5), None)?;
    }
    fs::set_permissions(destination, fs::Permissions::from_mode(0o600)).map_err(|source| {
        StoreError::Filesystem {
            path: destination.to_path_buf(),
            source,
        }
    })?;
    Ok(())
}

pub(super) fn read_source_rows(path: &Path) -> Result<Vec<SourceRow>, StoreError> {
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    let required = [
        "spool_key",
        "tool_name",
        "memory_id",
        "request_body",
        "state",
        "created_at",
        "updated_at",
        "attempt_count",
        "verify_attempts",
    ];
    let mut columns = connection.prepare("PRAGMA table_info(spool_records)")?;
    let found = columns
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<Result<std::collections::BTreeSet<_>, _>>()?;
    if !required.iter().all(|name| found.contains(*name)) {
        return Err(StoreError::PythonSpool(
            "source spool schema is missing required columns".to_string(),
        ));
    }
    let mut statement = connection.prepare(
        "SELECT rowid, spool_key, tool_name, memory_id, request_body, state,
            created_at, updated_at, attempt_count, verify_attempts
         FROM spool_records ORDER BY rowid",
    )?;
    let rows = statement.query_map([], |record| {
        let body: Vec<u8> = record.get(4)?;
        Ok(SourceRow {
            rowid: record.get(0)?,
            spool_key: record.get(1)?,
            tool_name: record.get(2)?,
            memory_id: record.get(3)?,
            request_body: body.clone(),
            state: record.get(5)?,
            created_at_unix_ms: seconds_to_millis(record.get(6)?),
            updated_at_unix_ms: seconds_to_millis(record.get(7)?),
            attempt_count: record.get(8)?,
            verify_attempts: record.get(9)?,
            payload_digest: hex_digest(Sha256::digest(&body).as_slice()),
        })
    })?;
    let rows = rows.collect::<Result<Vec<_>, _>>()?;
    for row in &rows {
        if !matches!(row.state.as_str(), "pending" | "acked" | "dead_letter") {
            return Err(StoreError::PythonSpool(format!(
                "unsupported spool state {}",
                row.state
            )));
        }
    }
    Ok(rows)
}

fn seconds_to_millis(value: f64) -> i64 {
    if !value.is_finite() || value <= 0.0 {
        0
    } else {
        (value * 1_000.0).min(i64::MAX as f64) as i64
    }
}

pub(super) fn row_state_digest(rows: &[SourceRow]) -> String {
    let mut digest = Sha256::new();
    for row in rows {
        for value in [
            row.spool_key.as_str(),
            row.payload_digest.as_str(),
            row.state.as_str(),
        ] {
            digest.update(value.as_bytes());
            digest.update(b"\0");
        }
        digest.update(row.updated_at_unix_ms.to_string().as_bytes());
        digest.update(b"\0");
        digest.update(row.attempt_count.to_string().as_bytes());
        digest.update(b"\0");
        digest.update(row.verify_attempts.to_string().as_bytes());
        digest.update(b"\n");
    }
    hex_digest(digest.finalize().as_slice())
}

pub(super) fn source_identity_digest(path: &Path) -> Result<String, StoreError> {
    let canonical = fs::canonicalize(path).map_err(|source| StoreError::Filesystem {
        path: path.to_path_buf(),
        source,
    })?;
    let metadata = fs::metadata(&canonical).map_err(|source| StoreError::Filesystem {
        path: canonical.clone(),
        source,
    })?;
    let mut digest = Sha256::new();
    digest.update(canonical.as_os_str().as_bytes());
    digest.update(b"\0");
    digest.update(metadata.dev().to_le_bytes());
    digest.update(metadata.ino().to_le_bytes());
    Ok(hex_digest(digest.finalize().as_slice()))
}

fn hex_digest(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub(super) struct TempDatabase(pub(super) PathBuf);

impl TempDatabase {
    pub(super) fn new(path: PathBuf) -> Self {
        Self(path)
    }
}

impl Drop for TempDatabase {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm"] {
            let _ = fs::remove_file(format!("{}{suffix}", self.0.display()));
        }
    }
}
