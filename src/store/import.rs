use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{Cursor, Read};
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};
use std::time::Instant;

use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};
use zip::ZipArchive;

use crate::contract::{NODE_TYPES, RELATIONSHIP_TYPES};
use crate::sync::state::{SnapshotObject, SnapshotResourceStats, VerifiedSnapshot};

use super::{
    canonicalize_json, fs_error, open_connection, schema, search, sha256_hex, sync_directory,
    sync_sqlite_sidecar_modes, verify_connection, Store, StoreError, StoreInner, DATABASE_NAME,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ImportMode {
    Bootstrap,
    Repair,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublicationFault {
    None,
    BeforePublish,
    AfterOldRenamed,
    AfterNewRenamed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ImportLimits {
    pub max_entries: usize,
    pub max_total_uncompressed: u64,
    pub max_entry_uncompressed: u64,
    pub max_compression_ratio: u64,
}

impl Default for ImportLimits {
    fn default() -> Self {
        Self {
            max_entries: 10_000,
            max_total_uncompressed: 4 * 1024 * 1024 * 1024,
            max_entry_uncompressed: 1024 * 1024 * 1024,
            max_compression_ratio: 100,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImportOutcome {
    pub snapshot_digest: String,
    pub snapshot_id: String,
    pub generation: u64,
    pub imported_objects: u64,
    pub imported_relationships: u64,
    pub replayed: bool,
}

struct ValidatedArchive {
    snapshot_digest: String,
    snapshot_id: String,
    checkpoint: Option<String>,
    complete: bool,
    manifest_json: String,
    entry_manifest_json: String,
    total_uncompressed: u64,
    entries: BTreeMap<String, Vec<u8>>,
}

impl Store {
    pub async fn import_archive(
        &self,
        bytes: Vec<u8>,
        remote_identity: &str,
        mode: ImportMode,
        limits: ImportLimits,
        fault: PublicationFault,
    ) -> Result<ImportOutcome, StoreError> {
        let remote_identity = remote_identity.to_string();
        self.run_blocking(move |inner| {
            let archive = validate_archive(bytes, &remote_identity, limits)?;
            match mode {
                ImportMode::Bootstrap => bootstrap_import(&inner, archive, &remote_identity, fault),
                ImportMode::Repair => repair_import(&inner, archive, &remote_identity, fault),
            }
        })
        .await
    }

    pub async fn verified_snapshot_from_archive(
        &self,
        bytes: Vec<u8>,
        remote_identity: &str,
        observed_at_unix_ms: i64,
        limits: ImportLimits,
    ) -> Result<VerifiedSnapshot, StoreError> {
        let remote_identity = remote_identity.to_string();
        self.run_blocking(move |inner| {
            let started = Instant::now();
            let compressed_bytes = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            let archive = validate_archive(bytes, &remote_identity, limits)?;
            let uncompressed_bytes = archive.total_uncompressed;
            let mut snapshot =
                verified_snapshot(&inner, archive, &remote_identity, observed_at_unix_ms)?;
            snapshot.resource_stats = SnapshotResourceStats {
                compressed_bytes,
                uncompressed_bytes,
                parse_duration_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            };
            Ok(snapshot)
        })
        .await
    }
}

#[derive(Clone)]
struct LocalSnapshotObject {
    object_type: String,
    canonical: Value,
    labels: BTreeSet<String>,
    pending_memory_add: bool,
}

fn verified_snapshot(
    inner: &StoreInner,
    mut archive: ValidatedArchive,
    remote_identity: &str,
    observed_at_unix_ms: i64,
) -> Result<VerifiedSnapshot, StoreError> {
    let connection = inner.connection()?;
    let mut aliases = BTreeMap::new();
    {
        let mut statement = connection.prepare(
            "SELECT object_type, remote_id, edge_id
             FROM remote_aliases WHERE remote_identity = ?1",
        )?;
        let rows = statement.query_map([remote_identity], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?;
        for row in rows {
            let (object_type, remote_id, edge_id) = row?;
            aliases.insert((object_type, remote_id), edge_id);
        }
    }
    let mut local = BTreeMap::new();
    {
        let mut statement = connection.prepare(
            "SELECT object.edge_id, object.object_type, object.canonical_json,
                    EXISTS(
                        SELECT 1 FROM outbox
                        JOIN operation_events AS event ON event.event_id = outbox.event_id
                        WHERE outbox.edge_id = object.edge_id
                          AND outbox.state IN ('pending', 'claimed')
                          AND event.operation = 'memory_add'
                    )
             FROM canonical_objects AS object",
        )?;
        let rows = statement.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, bool>(3)?,
            ))
        })?;
        for row in rows {
            let (edge_id, object_type, canonical_json, pending_memory_add) = row?;
            local.insert(
                edge_id,
                LocalSnapshotObject {
                    object_type,
                    canonical: serde_json::from_str(&canonical_json)?,
                    labels: BTreeSet::new(),
                    pending_memory_add,
                },
            );
        }
        let mut statement = connection.prepare("SELECT edge_id, label FROM object_labels")?;
        let rows = statement.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        for row in rows {
            let (edge_id, label) = row?;
            if let Some(object) = local.get_mut(&edge_id) {
                object.labels.insert(label);
            }
        }
    }

    let remote_labels = archive_labels(&archive)?;
    let snapshot_id = archive.snapshot_id.clone();
    let checkpoint = archive.checkpoint.clone();
    let complete = archive.complete;
    let family_jobs = NODE_TYPES
        .into_iter()
        .filter_map(|node_type| {
            let path = format!("nodes/{node_type}.jsonl");
            archive
                .entries
                .remove(&path)
                .map(|body| (node_type, path, body))
        })
        .collect();
    // File entries are not node families, so the loop above never yields them
    // and the merge could not see a rewritten `working_memory.md`: the replica
    // kept whatever the first import wrote. Carry them as WorkingMemory
    // objects. They stay out of `complete_families`, which marks only a family
    // whose absence means deletion.
    let working_memory_jobs: Vec<(String, Vec<u8>)> = archive
        .entries
        .keys()
        .filter(|path| path.starts_with("working_memory"))
        .cloned()
        .collect::<Vec<_>>()
        .into_iter()
        .filter_map(|path| archive.entries.remove(&path).map(|body| (path, body)))
        .collect();
    drop(archive);

    let mut objects = BTreeMap::new();
    for (edge_id, object) in parse_snapshot_families(
        family_jobs,
        &aliases,
        &local,
        &remote_labels,
        remote_identity,
    )? {
        if objects.insert(edge_id.clone(), object).is_some() {
            return invalid(format!("snapshot edge id is duplicated: {edge_id}"));
        }
    }
    for (path, body) in working_memory_jobs {
        let object_type = imported_type(&path);
        let Ok(text) = std::str::from_utf8(&body) else {
            return invalid(format!("{path} is not UTF-8"));
        };
        let edge_id = deterministic_edge_id(remote_identity, object_type, &path);
        // The store's integrity check rejects a remote object that does not
        // name its Space, and a file entry carries none; the export's briefing
        // belongs to the default space.
        let space_id = "default".to_string();
        let canonical = json!({
            "content": text,
            "path": path.clone(),
            "space_id": space_id.clone(),
        });
        let object = SnapshotObject::new(
            edge_id.clone(),
            Some(path),
            space_id,
            object_type,
            canonical,
        )
        .map_err(|error| StoreError::InvalidArchive(error.to_string()))?;
        if objects.insert(edge_id.clone(), object).is_some() {
            return invalid(format!("snapshot edge id is duplicated: {edge_id}"));
        }
    }
    let complete_families = if complete {
        NODE_TYPES.into_iter().map(str::to_string).collect()
    } else {
        BTreeSet::new()
    };
    VerifiedSnapshot::new(
        snapshot_id,
        remote_identity,
        checkpoint,
        complete_families,
        objects,
        observed_at_unix_ms,
    )
    .map_err(|error| StoreError::InvalidArchive(error.to_string()))
}

type SnapshotFamilyJob = (&'static str, String, Vec<u8>);
type RemoteAliases = BTreeMap<(String, String), String>;

fn parse_snapshot_families(
    jobs: Vec<SnapshotFamilyJob>,
    aliases: &RemoteAliases,
    local: &BTreeMap<String, LocalSnapshotObject>,
    remote_labels: &BTreeMap<String, BTreeSet<String>>,
    remote_identity: &str,
) -> Result<Vec<(String, SnapshotObject)>, StoreError> {
    let worker_count = parse_worker_count(jobs.len());
    if worker_count <= 1 {
        return jobs
            .into_iter()
            .map(|(node_type, path, body)| {
                parse_snapshot_family(
                    node_type,
                    &path,
                    &body,
                    aliases,
                    local,
                    remote_labels,
                    remote_identity,
                )
            })
            .collect::<Result<Vec<_>, _>>()
            .map(|families| families.into_iter().flatten().collect());
    }

    let mut buckets = (0..worker_count)
        .map(|_| Vec::new())
        .collect::<Vec<Vec<SnapshotFamilyJob>>>();
    for (index, job) in jobs.into_iter().enumerate() {
        buckets[index % worker_count].push(job);
    }
    std::thread::scope(|scope| {
        let handles = buckets
            .into_iter()
            .map(|bucket| {
                scope.spawn(move || {
                    let mut objects = Vec::new();
                    for (node_type, path, body) in bucket {
                        objects.extend(parse_snapshot_family(
                            node_type,
                            &path,
                            &body,
                            aliases,
                            local,
                            remote_labels,
                            remote_identity,
                        )?);
                    }
                    Ok::<_, StoreError>(objects)
                })
            })
            .collect::<Vec<_>>();
        let mut objects = Vec::new();
        for handle in handles {
            objects.extend(handle.join().map_err(|_| {
                StoreError::Corrupt("snapshot parser worker panicked".to_string())
            })??);
        }
        Ok(objects)
    })
}

fn parse_snapshot_family(
    node_type: &str,
    path: &str,
    body: &[u8],
    aliases: &RemoteAliases,
    local: &BTreeMap<String, LocalSnapshotObject>,
    remote_labels: &BTreeMap<String, BTreeSet<String>>,
    remote_identity: &str,
) -> Result<Vec<(String, SnapshotObject)>, StoreError> {
    let mut objects = Vec::new();
    for value in jsonl_values(path, body)? {
        let remote_id = required_string(&value, "id", path)?.to_string();
        let edge_id = aliases
            .get(&(node_type.to_string(), remote_id.clone()))
            .cloned()
            .or_else(|| {
                local
                    .get(&remote_id)
                    .filter(|object| object.object_type == node_type)
                    .map(|_| remote_id.clone())
            })
            .unwrap_or_else(|| deterministic_edge_id(remote_identity, node_type, &remote_id));
        let properties = value.get("properties").unwrap_or(&value);
        let space_id = properties
            .get("space_id")
            .and_then(Value::as_str)
            .filter(|space_id| !space_id.is_empty())
            .unwrap_or("default")
            .to_string();
        let labels = remote_labels.get(&remote_id).cloned().unwrap_or_default();
        let exact_local = local
            .get(&edge_id)
            .is_some_and(|object| object.canonical == value);
        let mut remote_canonical = value;
        if remote_canonical.get("properties").is_some() {
            remote_canonical["properties"]["space_id"] = json!(space_id);
        } else {
            remote_canonical["space_id"] = json!(space_id);
        }
        if node_type == "Memory" {
            let canonical_labels =
                Value::Array(labels.iter().cloned().map(Value::String).collect());
            if remote_canonical.get("properties").is_some() {
                remote_canonical["properties"]["labels"] = canonical_labels;
            } else {
                remote_canonical["labels"] = canonical_labels;
            }
        }
        let mut canonical = local
            .get(&edge_id)
            .filter(|object| {
                if node_type == "Memory" {
                    memory_semantically_equal(
                        &object.canonical,
                        &object.labels,
                        &remote_canonical,
                        &labels,
                        object.pending_memory_add,
                    )
                } else {
                    node_semantically_equal(node_type, &object.canonical, &remote_canonical)
                }
            })
            .or_else(|| exact_local.then(|| &local[&edge_id]))
            .map_or(remote_canonical, |object| object.canonical.clone());
        // Semantic reuse may select legacy JSON without a Space, including a
        // tombstoned object that has reappeared remotely. Preserve its fields
        // while keeping the final payload consistent with the snapshot Space.
        if canonical.get("properties").is_some() {
            canonical["properties"]["space_id"] = json!(space_id);
        } else {
            canonical["space_id"] = json!(space_id);
        }
        let object = SnapshotObject::new(&edge_id, Some(remote_id), space_id, node_type, canonical)
            .map_err(|error| StoreError::InvalidArchive(error.to_string()))?;
        objects.push((edge_id, object));
    }
    Ok(objects)
}

fn parse_worker_count(job_count: usize) -> usize {
    std::thread::available_parallelism()
        .map_or(1, |parallelism| parallelism.get())
        .min(4)
        .min(job_count)
}

fn archive_labels(
    archive: &ValidatedArchive,
) -> Result<BTreeMap<String, BTreeSet<String>>, StoreError> {
    let mut labels_by_id = BTreeMap::new();
    if let Some(body) = archive.entries.get("nodes/Label.jsonl") {
        for value in jsonl_values("nodes/Label.jsonl", body)? {
            let id = required_string(&value, "id", "nodes/Label.jsonl")?;
            let properties = value.get("properties").unwrap_or(&value);
            let name = properties
                .get("canonical_name")
                .or_else(|| properties.get("name"))
                .or_else(|| properties.get("id"))
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    StoreError::InvalidArchive(format!("Label {id} has no canonical name"))
                })?;
            labels_by_id.insert(id.to_string(), name.to_string());
        }
    }
    let mut result = BTreeMap::<String, BTreeSet<String>>::new();
    if let Some(body) = archive.entries.get("relationships/HAS_LABEL.jsonl") {
        for value in jsonl_values("relationships/HAS_LABEL.jsonl", body)? {
            if value.get("start_label").and_then(Value::as_str) != Some("Memory")
                || value.get("end_label").and_then(Value::as_str) != Some("Label")
            {
                continue;
            }
            let memory_id = required_string(&value, "start_id", "relationships/HAS_LABEL.jsonl")?;
            let label_id = required_string(&value, "end_id", "relationships/HAS_LABEL.jsonl")?;
            let label = labels_by_id.get(label_id).ok_or_else(|| {
                StoreError::InvalidArchive(format!(
                    "HAS_LABEL endpoint is missing: Label/{label_id}"
                ))
            })?;
            result
                .entry(memory_id.to_string())
                .or_default()
                .insert(label.clone());
        }
    }
    Ok(result)
}

fn comparable_labels(labels: &BTreeSet<String>) -> BTreeSet<String> {
    labels.iter().map(|label| label.replace('_', "-")).collect()
}

fn memory_semantically_equal(
    local: &Value,
    local_labels: &BTreeSet<String>,
    remote: &Value,
    remote_labels: &BTreeSet<String>,
    allow_remote_label_expansion: bool,
) -> bool {
    let local_labels = comparable_labels(local_labels);
    let remote_labels = comparable_labels(remote_labels);
    if if allow_remote_label_expansion {
        !local_labels.is_subset(&remote_labels)
    } else {
        local_labels != remote_labels
    } {
        return false;
    }
    let local = local.get("properties").unwrap_or(local);
    let remote = remote.get("properties").unwrap_or(remote);
    [
        "content",
        "event_end",
        "event_start",
        "importance",
        "is_latest",
        "source",
        "space_id",
        "temporal_context",
        "title",
        "unit_type",
    ]
    .into_iter()
    .all(|field| {
        if allow_remote_label_expansion && field == "is_latest" {
            return true;
        }
        let Some(local_value) = local.get(field) else {
            return true;
        };
        let remote_value = remote.get(field).unwrap_or(&Value::Null);
        if field == "importance" {
            return match (local_value.as_f64(), remote_value.as_f64()) {
                (Some(local), Some(remote)) => local == remote,
                _ => false,
            };
        }
        local_value == remote_value
    })
}

fn node_semantically_equal(node_type: &str, local: &Value, remote: &Value) -> bool {
    let fields: &[&str] = match node_type {
        "Entity" => &[
            "aliases",
            "confidence",
            "description",
            "entity_created",
            "entity_ended",
            "entity_type",
            "id",
            "metadata",
            "name",
            "space_id",
            "temporal_confidence",
            "temporal_context",
            "temporal_precision",
        ],
        "Label" => &[
            "canonical_name",
            "color",
            "description",
            "id",
            "metadata",
            "name",
        ],
        "Community" => &[
            "ai_summary",
            "algorithm",
            "community_id",
            "description",
            "id",
            "name",
            "resolution",
            "summary_evidence_fingerprint",
        ],
        "Source" => &[
            "error_message",
            "file_path",
            "id",
            "lifecycle_state",
            "metadata",
            "mime_type",
            "original_name",
            "parsed_path",
            "section_tree",
            "sha256",
            "size_bytes",
            "source_type",
            "source_url",
            "space_id",
            "summary",
            "version",
        ],
        "Thread" => &[
            "id",
            "import_date",
            "metadata",
            "participants",
            "project",
            "source",
            "space_id",
            "summary",
            "thread_id",
            "title",
            "tool_version",
            "workspace",
        ],
        "ThreadIdentity" => &["id", "source", "space_id", "thread_id", "thread_node_id"],
        _ => return local == remote,
    };
    let local = local.get("properties").unwrap_or(local);
    let remote = remote.get("properties").unwrap_or(remote);
    fields
        .iter()
        .all(|field| semantic_field_equal(field, local.get(*field), remote.get(*field)))
}

fn semantic_field_equal(field: &str, local: Option<&Value>, remote: Option<&Value>) -> bool {
    if field == "space_id" {
        return normalized_space_value(local) == normalized_space_value(remote);
    }
    local.unwrap_or(&Value::Null) == remote.unwrap_or(&Value::Null)
}

fn normalized_space_value(value: Option<&Value>) -> &str {
    value
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .unwrap_or("default")
}

fn validate_archive(
    bytes: Vec<u8>,
    remote_identity: &str,
    limits: ImportLimits,
) -> Result<ValidatedArchive, StoreError> {
    if remote_identity.is_empty() {
        return invalid("remote identity is empty");
    }
    let snapshot_digest = sha256_hex(&bytes);
    let mut archive = ZipArchive::new(Cursor::new(bytes))?;
    if archive.len() > limits.max_entries {
        return invalid("archive entry count exceeds limit");
    }
    let mut names = BTreeSet::new();
    let mut entries = BTreeMap::new();
    let mut entry_manifest = BTreeMap::new();
    let mut total = 0_u64;
    let mut manifest_count = 0;
    for index in 0..archive.len() {
        let mut entry = archive.by_index(index)?;
        let name = entry.name().to_string();
        validate_archive_path(&name)?;
        if entry.is_dir() || entry.is_symlink() || !entry.is_file() {
            return invalid(format!("archive entry is not a regular file: {name}"));
        }
        if !names.insert(name.clone()) {
            return invalid(format!("duplicate archive entry: {name}"));
        }
        if name == "manifest.json" {
            manifest_count += 1;
        }
        if entry.size() > limits.max_entry_uncompressed {
            return invalid(format!("archive entry exceeds size limit: {name}"));
        }
        total = total
            .checked_add(entry.size())
            .ok_or_else(|| StoreError::InvalidArchive("archive size overflow".to_string()))?;
        if total > limits.max_total_uncompressed {
            return invalid("archive total size exceeds limit");
        }
        let compressed = entry.compressed_size();
        if entry.size() > 0
            && (compressed == 0 || entry.size() / compressed.max(1) > limits.max_compression_ratio)
        {
            return invalid(format!(
                "archive entry compression ratio exceeds limit: {name}"
            ));
        }
        let mut body = Vec::new();
        entry
            .by_ref()
            .take(limits.max_entry_uncompressed.saturating_add(1))
            .read_to_end(&mut body)
            .map_err(|source| StoreError::Filesystem {
                path: PathBuf::from(&name),
                source,
            })?;
        if body.len() as u64 != entry.size() {
            return invalid(format!("archive entry size changed while reading: {name}"));
        }
        entry_manifest.insert(name.clone(), sha256_hex(&body));
        entries.insert(name, body);
    }
    if manifest_count != 1 {
        return invalid("archive must contain exactly one manifest.json");
    }
    validate_entry_schemas(&entries)?;
    let manifest: Value = serde_json::from_slice(
        entries
            .get("manifest.json")
            .ok_or_else(|| StoreError::InvalidArchive("manifest.json is missing".to_string()))?,
    )?;
    if manifest.get("format").and_then(Value::as_str) != Some("nowledge-mem-export")
        || manifest.get("format_version").and_then(Value::as_u64) != Some(3)
    {
        return invalid("manifest format/version is not export v3");
    }
    let snapshot_id = manifest
        .get("snapshot_id")
        .or_else(|| manifest.get("export_id"))
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            StoreError::InvalidArchive(
                "manifest needs a stable snapshot_id or export_id".to_string(),
            )
        })?
        .to_string();
    let checkpoint = manifest
        .get("checkpoint")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let coverage_complete = has_complete_export_coverage(&manifest, &names);
    let complete = match manifest.get("complete").and_then(Value::as_bool) {
        Some(true) if !coverage_complete => {
            return invalid("manifest claims completeness without every required export family")
        }
        Some(false) => false,
        Some(true) | None => coverage_complete,
    };
    Ok(ValidatedArchive {
        snapshot_digest,
        snapshot_id,
        checkpoint,
        complete,
        manifest_json: serde_json::to_string(&canonicalize_json(manifest))?,
        entry_manifest_json: serde_json::to_string(&entry_manifest)?,
        total_uncompressed: total,
        entries,
    })
}

fn validate_entry_schemas(entries: &BTreeMap<String, Vec<u8>>) -> Result<(), StoreError> {
    let worker_count = parse_worker_count(entries.len());
    if worker_count <= 1 {
        return entries
            .iter()
            .try_for_each(|(name, body)| validate_entry_schema(name, body));
    }

    let mut buckets = (0..worker_count)
        .map(|_| Vec::new())
        .collect::<Vec<Vec<(&str, &[u8])>>>();
    for (index, (name, body)) in entries.iter().enumerate() {
        buckets[index % worker_count].push((name, body));
    }
    std::thread::scope(|scope| {
        let handles = buckets
            .into_iter()
            .map(|bucket| {
                scope.spawn(move || {
                    bucket
                        .into_iter()
                        .try_for_each(|(name, body)| validate_entry_schema(name, body))
                })
            })
            .collect::<Vec<_>>();
        for handle in handles {
            handle.join().map_err(|_| {
                StoreError::Corrupt("archive validator worker panicked".to_string())
            })??;
        }
        Ok(())
    })
}

fn has_complete_export_coverage(manifest: &Value, entries: &BTreeSet<String>) -> bool {
    const INCLUDED: [&str; 14] = [
        "/included/communities",
        "/included/edges",
        "/included/entities",
        "/included/feed_events",
        "/included/labels",
        "/included/memories",
        "/included/messages",
        "/included/settings/agent_profiles",
        "/included/settings/rules",
        "/included/skills",
        "/included/sources",
        "/included/threads",
        "/included/working_memory",
        "/included/working_memory_archive",
    ];
    const REQUIRED_FILES: [&str; 9] = [
        "content_store/content_anchors.jsonl",
        "content_store/content_documents.jsonl",
        "content_store/manifest.json",
        "content_store/source_chunks.jsonl",
        "content_store/source_documents.jsonl",
        "content_store/thread_messages.jsonl",
        "settings/agent_profiles.json",
        "settings/rules.json",
        "working_memory.md",
    ];

    INCLUDED
        .iter()
        .all(|pointer| manifest.pointer(pointer).and_then(Value::as_bool) == Some(true))
        && NODE_TYPES.iter().all(|node_type| {
            entries.contains(&format!("nodes/{node_type}.jsonl"))
                && schema_family_contains(manifest.pointer("/schema_snapshot/nodes"), node_type)
        })
        && RELATIONSHIP_TYPES.iter().all(|relationship_type| {
            entries.contains(&format!("relationships/{relationship_type}.jsonl"))
                && schema_family_contains(
                    manifest.pointer("/schema_snapshot/relationships"),
                    relationship_type,
                )
        })
        && REQUIRED_FILES.iter().all(|path| entries.contains(*path))
}

fn schema_family_contains(schema: Option<&Value>, family: &str) -> bool {
    schema.is_some_and(|schema| {
        schema.get(family).is_some()
            || schema
                .as_array()
                .is_some_and(|families| families.iter().any(|value| value.as_str() == Some(family)))
    })
}

pub(super) fn persisted_snapshot_has_complete_coverage(
    manifest_json: &str,
    entry_manifest_json: &str,
) -> Result<bool, StoreError> {
    let manifest: Value = serde_json::from_str(manifest_json)?;
    if manifest.get("complete").and_then(Value::as_bool) == Some(false) {
        return Ok(false);
    }
    let entry_manifest: BTreeMap<String, String> = serde_json::from_str(entry_manifest_json)?;
    Ok(has_complete_export_coverage(
        &manifest,
        &entry_manifest.into_keys().collect(),
    ))
}

fn validate_archive_path(name: &str) -> Result<(), StoreError> {
    let path = Path::new(name);
    if name.is_empty()
        || path.is_absolute()
        || path
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        return invalid(format!("archive path is not enclosed: {name:?}"));
    }
    Ok(())
}

fn validate_entry_schema(name: &str, body: &[u8]) -> Result<(), StoreError> {
    if body.is_empty() && !name.ends_with(".jsonl") {
        return invalid(format!("archive entry is empty: {name}"));
    }
    if name.ends_with(".json") {
        serde_json::from_slice::<Value>(body)
            .map_err(|error| StoreError::InvalidArchive(format!("{name}: {error}")))?;
    } else if name.ends_with(".jsonl") {
        for (line_number, line) in body.split(|byte| *byte == b'\n').enumerate() {
            if line.is_empty() {
                continue;
            }
            let value: Value = serde_json::from_slice(line).map_err(|error| {
                StoreError::InvalidArchive(format!("{name}:{}: {error}", line_number + 1))
            })?;
            if !value.is_object() {
                return invalid(format!("{name}:{} is not an object", line_number + 1));
            }
        }
    } else if name.ends_with(".md") {
        std::str::from_utf8(body)
            .map_err(|_| StoreError::InvalidArchive(format!("{name} is not UTF-8")))?;
    } else {
        return invalid(format!("archive entry type is not allowed: {name}"));
    }
    Ok(())
}

fn bootstrap_import(
    inner: &StoreInner,
    archive: ValidatedArchive,
    remote_identity: &str,
    fault: PublicationFault,
) -> Result<ImportOutcome, StoreError> {
    let current = inner.connection()?;
    if schema::metadata_i64(&current, "admitted")? != 0
        || schema::metadata_i64(&current, "store_generation")? != 0
    {
        return Err(StoreError::AlreadyAdmitted);
    }
    current.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
    drop(current);

    let staging = inner.root.join(format!("{DATABASE_NAME}.staging"));
    if staging.exists() {
        fs::remove_file(&staging).map_err(|source| fs_error(&staging, source))?;
    }
    super::create_private_file(&staging)?;
    let mut staged = open_connection(&staging)?;
    schema::initialize(&mut staged)?;
    let outcome = {
        let transaction = staged.transaction_with_behavior(TransactionBehavior::Immediate)?;
        schema::set_metadata_i64(
            &transaction,
            "process_generation",
            inner.process_generation as i64,
        )?;
        let outcome = merge_archive(
            &transaction,
            &archive,
            remote_identity,
            inner.process_generation,
        )?;
        schema::set_metadata_i64(&transaction, "admitted", 1)?;
        transaction.commit()?;
        outcome
    };
    verify_connection(&staged)?;
    staged.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
    drop(staged);
    sync_sqlite_sidecar_modes(&staging)?;
    File::open(&staging)
        .and_then(|file| file.sync_all())
        .map_err(|source| fs_error(&staging, source))?;
    if fault == PublicationFault::BeforePublish {
        return Err(StoreError::Injected("before bootstrap publication"));
    }

    let previous = inner.root.join(format!(
        "{DATABASE_NAME}.previous-0-{}",
        uuid::Uuid::new_v4().simple()
    ));
    fs::rename(&inner.database_path, &previous)
        .map_err(|source| fs_error(&inner.database_path, source))?;
    sync_directory(&inner.root)?;
    if fault == PublicationFault::AfterOldRenamed {
        return Err(StoreError::Injected("after old generation rename"));
    }
    fs::rename(&staging, &inner.database_path).map_err(|source| fs_error(&staging, source))?;
    fs::set_permissions(&inner.database_path, fs::Permissions::from_mode(0o600))
        .map_err(|source| fs_error(&inner.database_path, source))?;
    sync_directory(&inner.root)?;
    if fault == PublicationFault::AfterNewRenamed {
        return Err(StoreError::Injected("after new generation rename"));
    }
    Ok(outcome)
}

fn repair_import(
    inner: &StoreInner,
    archive: ValidatedArchive,
    remote_identity: &str,
    fault: PublicationFault,
) -> Result<ImportOutcome, StoreError> {
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    super::require_current_process(&transaction, inner.process_generation)?;
    let outcome = merge_archive(
        &transaction,
        &archive,
        remote_identity,
        inner.process_generation,
    )?;
    if fault != PublicationFault::None {
        return Err(StoreError::Injected("repair import before commit"));
    }
    schema::set_metadata_i64(&transaction, "admitted", 1)?;
    transaction.commit()?;
    Ok(outcome)
}

fn merge_archive(
    transaction: &Transaction<'_>,
    archive: &ValidatedArchive,
    remote_identity: &str,
    process_generation: u64,
) -> Result<ImportOutcome, StoreError> {
    if let Some(generation) = transaction
        .query_row(
            "SELECT imported_generation FROM import_snapshots
             WHERE snapshot_digest = ?1",
            [&archive.snapshot_digest],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
    {
        return Ok(ImportOutcome {
            snapshot_digest: archive.snapshot_digest.clone(),
            snapshot_id: archive.snapshot_id.clone(),
            generation: generation as u64,
            imported_objects: 0,
            imported_relationships: 0,
            replayed: true,
        });
    }
    let generation = schema::metadata_i64(transaction, "store_generation")? + 1;
    let mut imported_objects = 0_u64;
    let mut imported_relationships = 0_u64;

    for (path, body) in &archive.entries {
        if path.starts_with("nodes/") && path.ends_with(".jsonl") {
            for value in jsonl_values(path, body)? {
                let remote_id = required_string(&value, "id", path)?.to_string();
                let object_type = node_type_from_path(path)?.to_string();
                if value
                    .get("type")
                    .and_then(Value::as_str)
                    .is_some_and(|declared| declared != object_type)
                {
                    return invalid(format!("{path} record type does not match file family"));
                }
                imported_objects += import_object(
                    transaction,
                    remote_identity,
                    &remote_id,
                    &object_type,
                    value,
                    generation,
                )?;
            }
        }
    }
    for (path, body) in &archive.entries {
        if path.starts_with("relationships/") && path.ends_with(".jsonl") {
            for value in jsonl_values(path, body)? {
                let relation_type = relationship_type_from_path(path)?.to_string();
                let from_id = required_string(&value, "start_id", path)?.to_string();
                let from_type = required_string(&value, "start_label", path)?.to_string();
                let to_id = required_string(&value, "end_id", path)?.to_string();
                let to_type = required_string(&value, "end_label", path)?.to_string();
                let relation_digest = sha256_hex(
                    serde_json::to_string(&canonicalize_json(value.clone()))?.as_bytes(),
                );
                let remote_id = value
                    .get("id")
                    .or_else(|| value.pointer("/properties/id"))
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| format!("rel_{}", &relation_digest[..32]));
                imported_relationships += import_relationship(
                    transaction,
                    remote_identity,
                    &remote_id,
                    &from_id,
                    &from_type,
                    &to_id,
                    &to_type,
                    &relation_type,
                    value,
                    generation,
                )?;
            }
        }
    }
    for (path, body) in &archive.entries {
        if path == "manifest.json"
            || path.starts_with("nodes/")
            || path.starts_with("relationships/")
        {
            continue;
        }
        if path.ends_with(".jsonl") {
            for (index, value) in jsonl_values(path, body)?.into_iter().enumerate() {
                let remote_id = imported_record_id(path, &value, index);
                imported_objects += import_object(
                    transaction,
                    remote_identity,
                    &format!("{path}:{remote_id}"),
                    imported_type(path),
                    value,
                    generation,
                )?;
            }
        } else {
            let value = if path.ends_with(".json") {
                serde_json::from_slice(body)?
            } else {
                json!({"content": std::str::from_utf8(body).map_err(|_| {
                    StoreError::InvalidArchive(format!("{path} is not UTF-8"))
                })?, "path": path})
            };
            imported_objects += import_object(
                transaction,
                remote_identity,
                path,
                imported_type(path),
                value,
                generation,
            )?;
        }
    }

    transaction.execute(
        "INSERT INTO import_snapshots(
            snapshot_digest, remote_identity, snapshot_id, checkpoint, complete,
            manifest_json, entry_manifest_json, imported_generation, imported_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            archive.snapshot_digest,
            remote_identity,
            archive.snapshot_id,
            archive.checkpoint,
            i64::from(archive.complete),
            archive.manifest_json,
            archive.entry_manifest_json,
            generation,
            process_generation as i64
        ],
    )?;
    schema::set_metadata_i64(transaction, "store_generation", generation)?;
    Ok(ImportOutcome {
        snapshot_digest: archive.snapshot_digest.clone(),
        snapshot_id: archive.snapshot_id.clone(),
        generation: generation as u64,
        imported_objects,
        imported_relationships,
        replayed: false,
    })
}

fn import_object(
    transaction: &Transaction<'_>,
    remote_identity: &str,
    remote_id: &str,
    object_type: &str,
    value: Value,
    generation: i64,
) -> Result<u64, StoreError> {
    let edge_id = deterministic_edge_id(remote_identity, object_type, remote_id);
    let canonical = canonicalize_json(value);
    let canonical_json = serde_json::to_string(&canonical)?;
    let digest = sha256_hex(canonical_json.as_bytes());
    let properties = canonical.get("properties").unwrap_or(&canonical);
    let space_id = properties
        .get("space_id")
        .and_then(Value::as_str)
        .unwrap_or("default");
    let recorded_at = properties
        .get("recorded_at_unix_ms")
        .and_then(Value::as_i64)
        .or_else(|| {
            properties
                .get("recorded_at")
                .or_else(|| properties.get("created_at"))
                .and_then(Value::as_str)
                .and_then(parse_timestamp_millis)
        });
    let event_start = properties.get("event_start").and_then(Value::as_str);
    let object_time = recorded_at.unwrap_or(generation);
    let changed = transaction.execute(
        "INSERT OR IGNORE INTO canonical_objects(
            edge_id, space_id, object_type, canonical_json, canonical_digest,
            origin, generation, recorded_at_unix_ms, event_start,
            created_at_unix_ms, updated_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, ?5, 'remote', ?6, ?7, ?8, ?9, ?9)",
        params![
            edge_id,
            space_id,
            object_type,
            canonical_json,
            digest,
            generation,
            recorded_at,
            event_start,
            object_time
        ],
    )?;
    // `working_memory.md` keeps one stable path while the owner rewrites its
    // content, so INSERT OR IGNORE would pin the first import forever and the
    // edge would answer `read_working_memory` with a stale briefing. Refresh
    // that row in place, restricted to rows the owner supplied: a locally
    // authored WorkingMemory must never be overwritten by a pull, and
    // `generation`/`origin` stay untouched so sync bookkeeping is unaffected.
    if changed == 0 && object_type == "WorkingMemory" {
        transaction.execute(
            "UPDATE canonical_objects
                SET canonical_json = ?2,
                    canonical_digest = ?3,
                    updated_at_unix_ms = CAST(strftime('%s','now') AS INTEGER) * 1000
              WHERE edge_id = ?1
                AND origin = 'remote'
                AND canonical_digest <> ?3",
            params![edge_id, canonical_json, digest],
        )?;
    }
    transaction.execute(
        "INSERT OR IGNORE INTO remote_aliases(
            remote_identity, object_type, remote_id, edge_id, assigned_generation
         ) VALUES(?1, ?2, ?3, ?4, ?5)",
        params![remote_identity, object_type, remote_id, edge_id, generation],
    )?;
    if object_type == "Memory" && changed == 1 {
        let title = properties
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let content = properties
            .get("content")
            .or_else(|| properties.get("text"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        let labels = properties
            .get("labels")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(ToOwned::to_owned)
            .collect::<Vec<_>>();
        for label in &labels {
            transaction.execute(
                "INSERT OR IGNORE INTO object_labels(edge_id, label) VALUES(?1, ?2)",
                params![edge_id, label],
            )?;
        }
        search::upsert_memory_projection(
            transaction,
            &edge_id,
            space_id,
            title,
            content,
            &labels,
            recorded_at.unwrap_or_default(),
            event_start,
        )?;
    }
    Ok(changed as u64)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn import_relationship(
    transaction: &Transaction<'_>,
    remote_identity: &str,
    remote_id: &str,
    from_remote_id: &str,
    from_object_type: &str,
    to_remote_id: &str,
    to_object_type: &str,
    relation_type: &str,
    value: Value,
    generation: i64,
) -> Result<u64, StoreError> {
    let relationship_id = deterministic_edge_id(remote_identity, relation_type, remote_id);
    let from_edge_id = resolve_endpoint(
        transaction,
        remote_identity,
        from_object_type,
        from_remote_id,
    )?;
    if relation_type == "HAS_LABEL" && to_object_type != "Label" {
        return invalid(format!(
            "HAS_LABEL endpoint must be a Label, got {to_object_type}"
        ));
    }
    let to_edge_id = resolve_endpoint(transaction, remote_identity, to_object_type, to_remote_id)?;
    let canonical_json = serde_json::to_string(&canonicalize_json(value))?;
    let digest = sha256_hex(canonical_json.as_bytes());
    let changed = transaction.execute(
        "INSERT OR IGNORE INTO relationships(
            relationship_id, remote_identity, remote_id, from_edge_id, to_edge_id,
            relation_type, canonical_json, canonical_digest, generation
         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            relationship_id,
            remote_identity,
            remote_id,
            from_edge_id,
            to_edge_id,
            relation_type,
            canonical_json,
            digest,
            generation
        ],
    )?;
    if changed == 1 && relation_type == "HAS_LABEL" {
        let label_json: String = transaction.query_row(
            "SELECT canonical_json FROM canonical_objects WHERE edge_id = ?1",
            [&to_edge_id],
            |row| row.get(0),
        )?;
        let label: Value = serde_json::from_str(&label_json)?;
        let properties = label.get("properties").unwrap_or(&label);
        let name = properties
            .get("canonical_name")
            .or_else(|| properties.get("name"))
            .or_else(|| properties.get("id"))
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                StoreError::InvalidArchive(format!(
                    "HAS_LABEL endpoint {to_remote_id} has no label name"
                ))
            })?;
        transaction.execute(
            "INSERT OR IGNORE INTO object_labels(edge_id, label) VALUES(?1, ?2)",
            params![from_edge_id, name],
        )?;
    }
    Ok(changed as u64)
}

fn resolve_endpoint(
    transaction: &Transaction<'_>,
    remote_identity: &str,
    object_type: &str,
    remote_id: &str,
) -> Result<String, StoreError> {
    transaction
        .query_row(
            "SELECT edge_id FROM remote_aliases
             WHERE remote_identity = ?1 AND object_type = ?2 AND remote_id = ?3",
            params![remote_identity, object_type, remote_id],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| {
            StoreError::InvalidArchive(format!(
                "relationship endpoint is missing: {object_type}/{remote_id}"
            ))
        })
}

fn jsonl_values(path: &str, body: &[u8]) -> Result<Vec<Value>, StoreError> {
    body.split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .enumerate()
        .map(|(index, line)| {
            serde_json::from_slice(line).map_err(|error| {
                StoreError::InvalidArchive(format!("{path}:{}: {error}", index + 1))
            })
        })
        .collect()
}

fn required_string<'a>(value: &'a Value, key: &str, path: &str) -> Result<&'a str, StoreError> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| StoreError::InvalidArchive(format!("{path} record lacks {key}")))
}

fn node_type_from_path(path: &str) -> Result<&str, StoreError> {
    path.strip_prefix("nodes/")
        .and_then(|value| value.strip_suffix(".jsonl"))
        .filter(|value| !value.is_empty() && !value.contains('/'))
        .ok_or_else(|| StoreError::InvalidArchive(format!("invalid node path: {path}")))
}

fn relationship_type_from_path(path: &str) -> Result<&str, StoreError> {
    path.strip_prefix("relationships/")
        .and_then(|value| value.strip_suffix(".jsonl"))
        .filter(|value| !value.is_empty() && !value.contains('/'))
        .ok_or_else(|| StoreError::InvalidArchive(format!("invalid relationship path: {path}")))
}

fn imported_record_id(path: &str, value: &Value, index: usize) -> String {
    let keys: &[&str] =
        if path.ends_with("content_documents.jsonl") || path.ends_with("source_documents.jsonl") {
            &["content_doc_id"]
        } else if path.ends_with("source_chunks.jsonl") {
            &["chunk_id"]
        } else if path.ends_with("thread_messages.jsonl") {
            &["content_message_id", "message_id"]
        } else if path.ends_with("content_anchors.jsonl") {
            &["anchor_id"]
        } else if path.starts_with("feed_events/") {
            &["event_id"]
        } else {
            &["id", "event_id"]
        };
    keys.iter()
        .find_map(|key| value.get(*key).and_then(Value::as_str))
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| format!("row-{index}"))
}

fn imported_type(path: &str) -> &'static str {
    if path.starts_with("content_store/source") {
        "SourceContent"
    } else if path.starts_with("content_store/thread") {
        "ThreadMessage"
    } else if path.starts_with("feed_events/") {
        "FeedEvent"
    } else if path.starts_with("working_memory") {
        "WorkingMemory"
    } else if path.starts_with("settings/") {
        "Setting"
    } else if path.starts_with("skills/") {
        "SkillFile"
    } else {
        "ImportedRecord"
    }
}

pub(super) fn deterministic_edge_id(remote_identity: &str, kind: &str, remote_id: &str) -> String {
    let digest = sha256_hex(format!("{remote_identity}\0{kind}\0{remote_id}").as_bytes());
    format!("edge_{}", &digest[..32])
}

pub(crate) fn parse_timestamp_millis(value: &str) -> Option<i64> {
    if value.len() < 10 {
        return None;
    }
    let year = value.get(0..4)?.parse::<i64>().ok()?;
    let month = value.get(5..7)?.parse::<i64>().ok()?;
    let day = value.get(8..10)?.parse::<i64>().ok()?;
    if value.as_bytes().get(4) != Some(&b'-') || value.as_bytes().get(7) != Some(&b'-') {
        return None;
    }
    if !(1..=12).contains(&month) || !(1..=days_in_month(year, month)).contains(&day) {
        return None;
    }
    let (hour, minute, second, milliseconds, offset_seconds) = if value.len() == 10 {
        (0_i64, 0_i64, 0_i64, 0_i64, 0_i64)
    } else {
        if !matches!(value.as_bytes().get(10), Some(b'T' | b' ')) || value.len() < 19 {
            return None;
        }
        let hour = value.get(11..13)?.parse::<i64>().ok()?;
        let minute = value.get(14..16)?.parse::<i64>().ok()?;
        let second = value.get(17..19)?.parse::<i64>().ok()?;
        if value.as_bytes().get(13) != Some(&b':')
            || value.as_bytes().get(16) != Some(&b':')
            || hour > 23
            || minute > 59
            || second > 60
        {
            return None;
        }
        let mut cursor = 19;
        let mut milliseconds = 0_i64;
        if value.as_bytes().get(cursor) == Some(&b'.') {
            cursor += 1;
            let end = value[cursor..]
                .find(|character: char| !character.is_ascii_digit())
                .map(|relative| cursor + relative)
                .unwrap_or(value.len());
            let fraction = value.get(cursor..end)?;
            if fraction.is_empty() {
                return None;
            }
            let normalized = format!("{fraction:0<3}");
            milliseconds = normalized.get(..3)?.parse::<i64>().ok()?;
            cursor = end;
        }
        let offset_seconds = match value.get(cursor..)? {
            "" | "Z" => 0,
            offset
                if offset.len() == 6
                    && matches!(offset.as_bytes().first(), Some(b'+' | b'-'))
                    && offset.as_bytes().get(3) == Some(&b':') =>
            {
                let hours = offset.get(1..3)?.parse::<i64>().ok()?;
                let minutes = offset.get(4..6)?.parse::<i64>().ok()?;
                if hours > 23 || minutes > 59 {
                    return None;
                }
                let seconds = hours * 3_600 + minutes * 60;
                if offset.starts_with('-') {
                    -seconds
                } else {
                    seconds
                }
            }
            _ => return None,
        };
        (hour, minute, second, milliseconds, offset_seconds)
    };
    let adjusted_year = year - i64::from(month <= 2);
    let era = adjusted_year.div_euclid(400);
    let year_of_era = adjusted_year - era * 400;
    let adjusted_month = month + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * adjusted_month + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let days = era * 146_097 + day_of_era - 719_468;
    let local_seconds = days
        .checked_mul(86_400)?
        .checked_add(hour * 3_600 + minute * 60 + second)?;
    local_seconds
        .checked_sub(offset_seconds)?
        .checked_mul(1_000)?
        .checked_add(milliseconds)
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

fn invalid<T>(message: impl Into<String>) -> Result<T, StoreError> {
    Err(StoreError::InvalidArchive(message.into()))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::io::{Cursor, Write};
    use std::sync::Arc;

    use serde_json::json;
    use tempfile::TempDir;
    use zip::write::SimpleFileOptions;
    use zip::{ZipArchive, ZipWriter};

    use super::{
        memory_semantically_equal, node_semantically_equal, parse_timestamp_millis, ImportLimits,
        Store,
    };
    use crate::contract::generate_minimal_export_v3;
    use crate::sync::merge::{Candidate, MergeAction};

    fn archive_with_legacy_label(snapshot_id: &str, label: &serde_json::Value) -> Vec<u8> {
        let mut input =
            ZipArchive::new(Cursor::new(generate_minimal_export_v3().unwrap())).unwrap();
        let mut output = ZipWriter::new(Cursor::new(Vec::new()));
        for index in 0..input.len() {
            let mut entry = input.by_index(index).unwrap();
            let mut body = Vec::new();
            std::io::copy(&mut entry, &mut body).unwrap();
            match entry.name() {
                "manifest.json" => {
                    let mut manifest: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    manifest["export_id"] = json!(snapshot_id);
                    body = serde_json::to_vec(&manifest).unwrap();
                }
                "nodes/Label.jsonl" => body = serde_json::to_vec(label).unwrap(),
                _ => {}
            }
            output
                .start_file(entry.name(), SimpleFileOptions::default())
                .unwrap();
            output.write_all(&body).unwrap();
        }
        output.finish().unwrap().into_inner()
    }

    #[tokio::test]
    async fn legacy_label_resurrection_survives_snapshot_reuse() {
        for nested in [false, true] {
            let temp = TempDir::new().unwrap();
            let store = Store::open(temp.path().join("state")).unwrap();
            let properties = json!({
                "canonical_name": "deploy",
                "name": "deploy",
                "legacy_marker": "preserved"
            });
            let canonical = if nested {
                let mut properties = properties;
                properties["space_id"] = json!("");
                json!({"id": "fixture-label", "properties": properties})
            } else {
                let mut canonical = properties;
                canonical["id"] = json!("fixture-label");
                canonical
            };
            let prior = Candidate::present(canonical.clone());
            {
                let connection = rusqlite::Connection::open(store.database_path()).unwrap();
                connection
                    .execute_batch("PRAGMA foreign_keys = ON")
                    .unwrap();
                connection
                    .execute(
                        "INSERT INTO canonical_objects(
                        edge_id, space_id, object_type, canonical_json, canonical_digest,
                        origin, generation, created_at_unix_ms, updated_at_unix_ms
                     ) VALUES('legacy-label', 'default', 'Label', ?1, ?2, 'remote', 1, 1, 1)",
                        rusqlite::params![
                            serde_json::to_string(&canonical).unwrap(),
                            prior.digest()
                        ],
                    )
                    .unwrap();
                connection
                    .execute(
                        "INSERT INTO remote_aliases VALUES(
                        'fixture-remote', 'Label', 'fixture-label', 'legacy-label', 1)",
                        [],
                    )
                    .unwrap();
                connection
                    .execute(
                        "INSERT INTO tombstones(
                        edge_id, causal_operation_id, deletion_generation, base_digest,
                        base_advanced, retention_until_unix_ms
                     ) VALUES('legacy-label', 'remote-deletion', 1, ?1, 1, 100000)",
                        [prior.digest().unwrap()],
                    )
                    .unwrap();
                let deleted = Candidate::deleted(prior.digest().unwrap());
                connection
                    .execute(
                        "INSERT INTO sync_bases(
                        edge_id, base_digest, snapshot_id, generation, canonical_json, deleted
                     ) VALUES('legacy-label', ?1, 'deleted-snapshot', 1, ?2, 1)",
                        rusqlite::params![
                            deleted.digest().unwrap(),
                            serde_json::to_string(&deleted).unwrap()
                        ],
                    )
                    .unwrap();
            }
            let mut remote = canonical.clone();
            let remote_properties = if nested {
                &mut remote["properties"]
            } else {
                &mut remote
            };
            remote_properties
                .as_object_mut()
                .unwrap()
                .remove("legacy_marker");
            remote_properties["space_id"] = json!("default");

            for (index, snapshot_id) in ["resurrection-first", "resurrection-second"]
                .into_iter()
                .enumerate()
            {
                let now = 10 + index as i64;
                let snapshot = store
                    .verified_snapshot_from_archive(
                        archive_with_legacy_label(snapshot_id, &remote),
                        "fixture-remote",
                        now,
                        ImportLimits::default(),
                    )
                    .await
                    .unwrap();
                let plan = store.begin_sync_run(Arc::new(snapshot), now).await.unwrap();
                let decision = plan
                    .decisions
                    .iter()
                    .find(|d| d.edge_id == "legacy-label")
                    .unwrap();
                assert_eq!(decision.action, MergeAction::ApplyRemote);
                assert_eq!(decision.stable, index == 1);
                let applied = store.apply_remote_decisions(&plan, now).await.unwrap();
                assert_eq!(applied > 0, index == 1);
            }
            let restored = store
                .read_object("default", "legacy-label")
                .await
                .unwrap()
                .unwrap();
            let restored_properties = restored
                .canonical
                .get("properties")
                .unwrap_or(&restored.canonical);
            assert_eq!(restored_properties["space_id"], "default");
            assert_eq!(restored_properties["legacy_marker"], "preserved");
            store.verify_integrity().await.unwrap();
        }
    }

    #[test]
    fn imported_rfc3339_timestamps_normalize_to_utc_milliseconds() {
        assert_eq!(
            parse_timestamp_millis("2000-01-01T08:00:00+08:00"),
            Some(946_684_800_000)
        );
        assert_eq!(
            parse_timestamp_millis("2000-01-01T00:00:00.123Z"),
            Some(946_684_800_123)
        );
        assert_eq!(parse_timestamp_millis("2000-13-01T00:00:00Z"), None);
    }

    #[test]
    fn pending_memory_add_accepts_remote_label_expansion_only() {
        let local = json!({"content": "same", "space_id": "default"});
        let remote = local.clone();
        let local_labels = BTreeSet::from(["local".to_string()]);
        let expanded = BTreeSet::from(["local".to_string(), "remote-derived".to_string()]);
        assert!(memory_semantically_equal(
            &local,
            &local_labels,
            &remote,
            &expanded,
            true,
        ));
        assert!(!memory_semantically_equal(
            &local,
            &local_labels,
            &remote,
            &expanded,
            false,
        ));
        assert!(!memory_semantically_equal(
            &local,
            &expanded,
            &remote,
            &local_labels,
            true,
        ));
    }

    #[test]
    fn memory_labels_accept_upstream_separator_canonicalization() {
        let memory = json!({"content": "same", "space_id": "default"});
        let local_labels = BTreeSet::from(["stream_engine".to_string()]);
        let remote_labels = BTreeSet::from(["stream-engine".to_string()]);

        assert!(memory_semantically_equal(
            &memory,
            &local_labels,
            &memory,
            &remote_labels,
            false,
        ));

        let expanded = BTreeSet::from(["stream-engine".to_string(), "remote-derived".to_string()]);
        assert!(memory_semantically_equal(
            &memory,
            &local_labels,
            &memory,
            &expanded,
            true,
        ));
        assert!(!memory_semantically_equal(
            &memory,
            &local_labels,
            &memory,
            &expanded,
            false,
        ));

        let different = BTreeSet::from(["streaming-engine".to_string()]);
        assert!(!memory_semantically_equal(
            &memory,
            &local_labels,
            &memory,
            &different,
            false,
        ));
    }

    #[test]
    fn pending_memory_add_accepts_equivalent_numeric_importance() {
        let local = json!({"content": "same", "importance": 1, "space_id": "default"});
        let remote = json!({"content": "same", "importance": 1.0, "space_id": "default"});
        assert!(memory_semantically_equal(
            &local,
            &BTreeSet::new(),
            &remote,
            &BTreeSet::new(),
            true,
        ));

        let changed = json!({"content": "same", "importance": 0.9, "space_id": "default"});
        assert!(!memory_semantically_equal(
            &local,
            &BTreeSet::new(),
            &changed,
            &BTreeSet::new(),
            true,
        ));
    }

    #[test]
    fn entity_comparison_ignores_derived_graph_metrics_but_not_core_fields() {
        let local = json!({
            "id": "entity-a",
            "name": "Entity A",
            "entity_type": "CONCEPT",
            "space_id": "",
            "pagerank_score": 0.1,
            "updated_at": "2026-01-01T00:00:00Z"
        });
        let remote = json!({
            "id": "entity-a",
            "name": "Entity A",
            "entity_type": "CONCEPT",
            "space_id": "default",
            "pagerank_score": 0.9,
            "updated_at": "2026-10-09T00:00:00Z"
        });
        assert!(node_semantically_equal("Entity", &local, &remote));
        let mut changed = remote;
        changed["name"] = json!("Entity B");
        assert!(!node_semantically_equal("Entity", &local, &changed));
    }
}
