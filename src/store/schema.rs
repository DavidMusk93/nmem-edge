use rusqlite::{Connection, OptionalExtension, TransactionBehavior};

use super::StoreError;

pub(crate) const SCHEMA_VERSION: i64 = 6;

pub(crate) fn initialize(connection: &mut Connection) -> Result<(), StoreError> {
    let version: i64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version == SCHEMA_VERSION {
        return ensure_conflict_review_schema(connection);
    }
    if version == 1 {
        migrate_v1_to_v2(connection)?;
        migrate_v2_to_v3(connection)?;
        migrate_v3_to_v4(connection)?;
        migrate_v4_to_v5(connection)?;
        migrate_v5_to_v6(connection)?;
        return ensure_conflict_review_schema(connection);
    }
    if version == 2 {
        migrate_v2_to_v3(connection)?;
        migrate_v3_to_v4(connection)?;
        migrate_v4_to_v5(connection)?;
        migrate_v5_to_v6(connection)?;
        return ensure_conflict_review_schema(connection);
    }
    if version == 3 {
        migrate_v3_to_v4(connection)?;
        migrate_v4_to_v5(connection)?;
        migrate_v5_to_v6(connection)?;
        return ensure_conflict_review_schema(connection);
    }
    if version == 4 {
        migrate_v4_to_v5(connection)?;
        migrate_v5_to_v6(connection)?;
        return ensure_conflict_review_schema(connection);
    }
    if version == 5 {
        migrate_v5_to_v6(connection)?;
        return ensure_conflict_review_schema(connection);
    }
    if version != 0 {
        return Err(StoreError::UnsupportedSchema {
            found: version,
            expected: SCHEMA_VERSION,
        });
    }
    let existing: i64 = connection.query_row(
        "SELECT COUNT(*) FROM sqlite_master
         WHERE type IN ('table', 'view') AND name NOT LIKE 'sqlite_%'",
        [],
        |row| row.get(0),
    )?;
    if existing != 0 {
        return Err(StoreError::Corrupt(
            "unversioned database contains application objects".to_string(),
        ));
    }

    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    transaction.execute_batch(
        "
        CREATE TABLE store_metadata (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        ) STRICT;
        INSERT INTO store_metadata(key, value) VALUES
            ('store_generation', '0'),
            ('process_generation', '0'),
            ('admitted', '0'),
            ('production_write_generation', '0'),
            ('production_ownership_started', '0'),
            ('production_start_generation', '0'),
            ('remote_converged_generation', '0'),
            ('remote_converged_at_unix_ms', '0');

        CREATE TABLE canonical_objects (
            edge_id TEXT PRIMARY KEY,
            space_id TEXT NOT NULL,
            object_type TEXT NOT NULL,
            canonical_json TEXT NOT NULL,
            canonical_digest TEXT NOT NULL CHECK(length(canonical_digest) = 64),
            origin TEXT NOT NULL CHECK(origin IN ('local', 'remote')),
            generation INTEGER NOT NULL CHECK(generation >= 0),
            recorded_at_unix_ms INTEGER,
            event_start TEXT,
            created_at_unix_ms INTEGER NOT NULL,
            updated_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        CREATE INDEX canonical_objects_space_type_idx
            ON canonical_objects(space_id, object_type, recorded_at_unix_ms);

        CREATE TABLE remote_aliases (
            remote_identity TEXT NOT NULL,
            object_type TEXT NOT NULL,
            remote_id TEXT NOT NULL,
            edge_id TEXT NOT NULL REFERENCES canonical_objects(edge_id),
            assigned_generation INTEGER NOT NULL,
            PRIMARY KEY(remote_identity, object_type, remote_id),
            UNIQUE(remote_identity, edge_id)
        ) STRICT;

        CREATE TABLE relationships (
            relationship_id TEXT PRIMARY KEY,
            remote_identity TEXT NOT NULL,
            remote_id TEXT,
            from_edge_id TEXT NOT NULL,
            to_edge_id TEXT NOT NULL,
            relation_type TEXT NOT NULL,
            canonical_json TEXT NOT NULL,
            canonical_digest TEXT NOT NULL CHECK(length(canonical_digest) = 64),
            generation INTEGER NOT NULL
        ) STRICT;

        CREATE TABLE source_artifacts (
            edge_id TEXT PRIMARY KEY REFERENCES canonical_objects(edge_id),
            source_kind TEXT NOT NULL,
            content_digest TEXT,
            lifecycle_state TEXT
        ) STRICT;
        CREATE TABLE thread_messages (
            edge_id TEXT PRIMARY KEY REFERENCES canonical_objects(edge_id),
            thread_id TEXT NOT NULL,
            ordinal INTEGER,
            content TEXT
        ) STRICT;
        CREATE TABLE working_memory (
            edge_id TEXT PRIMARY KEY REFERENCES canonical_objects(edge_id),
            archive_path TEXT,
            content TEXT NOT NULL
        ) STRICT;
        CREATE TABLE lifecycle_state (
            edge_id TEXT PRIMARY KEY REFERENCES canonical_objects(edge_id),
            state TEXT NOT NULL,
            state_json TEXT NOT NULL
        ) STRICT;

        CREATE TABLE operations (
            operation_id TEXT PRIMARY KEY,
            receipt_id TEXT NOT NULL UNIQUE,
            operation TEXT NOT NULL,
            principal_id TEXT NOT NULL,
            space_id TEXT NOT NULL,
            input_digest TEXT NOT NULL CHECK(length(input_digest) = 64),
            state TEXT NOT NULL CHECK(state IN ('pending', 'running', 'completed', 'failed', 'cancelled')),
            checkpoint_json TEXT,
            result_json TEXT,
            error_json TEXT,
            cancel_requested INTEGER NOT NULL DEFAULT 0 CHECK(cancel_requested IN (0, 1)),
            recovery_state TEXT NOT NULL DEFAULT 'ready',
            created_at_unix_ms INTEGER NOT NULL,
            updated_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        CREATE INDEX operations_space_state_idx
            ON operations(space_id, state, updated_at_unix_ms);

        CREATE TABLE object_labels (
            edge_id TEXT NOT NULL REFERENCES canonical_objects(edge_id) ON DELETE CASCADE,
            label TEXT NOT NULL,
            PRIMARY KEY(edge_id, label)
        ) STRICT;

        CREATE TABLE operation_events (
            event_id TEXT PRIMARY KEY,
            receipt_id TEXT NOT NULL UNIQUE,
            operation TEXT NOT NULL,
            edge_id TEXT NOT NULL REFERENCES canonical_objects(edge_id),
            generation INTEGER NOT NULL,
            event_json TEXT NOT NULL,
            occurred_at_unix_ms INTEGER NOT NULL
        ) STRICT;

        CREATE TABLE receipts (
            receipt_id TEXT PRIMARY KEY,
            operation TEXT NOT NULL,
            payload_digest TEXT NOT NULL CHECK(length(payload_digest) = 64),
            result_json TEXT NOT NULL,
            edge_id TEXT NOT NULL REFERENCES canonical_objects(edge_id),
            event_id TEXT NOT NULL UNIQUE REFERENCES operation_events(event_id),
            committed_at_unix_ms INTEGER NOT NULL
        ) STRICT;

        CREATE TABLE outbox (
            outbox_id TEXT PRIMARY KEY,
            operation_key TEXT NOT NULL UNIQUE,
            edge_id TEXT NOT NULL REFERENCES canonical_objects(edge_id),
            event_id TEXT NOT NULL UNIQUE REFERENCES operation_events(event_id),
            state TEXT NOT NULL CHECK(state IN ('pending', 'claimed', 'applied', 'cancelled')),
            claimed_process_generation INTEGER,
            result_digest TEXT,
            payload_json TEXT NOT NULL DEFAULT '{}',
            created_at_unix_ms INTEGER NOT NULL,
            updated_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        CREATE INDEX outbox_state_created_idx ON outbox(state, created_at_unix_ms);

        CREATE TABLE tombstones (
            edge_id TEXT PRIMARY KEY REFERENCES canonical_objects(edge_id),
            causal_operation_id TEXT NOT NULL,
            deletion_generation INTEGER NOT NULL,
            base_digest TEXT NOT NULL CHECK(length(base_digest) = 64),
            first_absence_snapshot TEXT,
            second_absence_snapshot TEXT,
            base_advanced INTEGER NOT NULL DEFAULT 0 CHECK(base_advanced IN (0, 1)),
            retention_until_unix_ms INTEGER NOT NULL
        ) STRICT;

        CREATE TABLE sync_bases (
            edge_id TEXT PRIMARY KEY REFERENCES canonical_objects(edge_id),
            base_digest TEXT NOT NULL CHECK(length(base_digest) = 64),
            snapshot_id TEXT NOT NULL,
            generation INTEGER NOT NULL,
            canonical_json TEXT,
            deleted INTEGER NOT NULL DEFAULT 0 CHECK(deleted IN (0, 1))
        ) STRICT;
        CREATE TABLE conflicts (
            conflict_id TEXT PRIMARY KEY,
            edge_id TEXT NOT NULL REFERENCES canonical_objects(edge_id),
            conflict_generation INTEGER NOT NULL,
            base_digest TEXT,
            state TEXT NOT NULL,
            created_at_unix_ms INTEGER NOT NULL,
            snapshot_id TEXT NOT NULL,
            selected_side TEXT CHECK(selected_side IN ('local', 'remote')),
            UNIQUE(edge_id, conflict_generation)
        ) STRICT;
        CREATE TABLE conflict_candidates (
            conflict_id TEXT NOT NULL REFERENCES conflicts(conflict_id),
            side TEXT NOT NULL CHECK(side IN ('base', 'local', 'remote')),
            canonical_digest TEXT NOT NULL CHECK(length(canonical_digest) = 64),
            canonical_json TEXT NOT NULL,
            PRIMARY KEY(conflict_id, side)
        ) STRICT;
        CREATE TABLE sync_runs (
            run_id TEXT PRIMARY KEY,
            remote_identity TEXT NOT NULL,
            snapshot_id TEXT,
            snapshot_digest TEXT,
            checkpoint TEXT,
            state TEXT NOT NULL,
            fencing_generation INTEGER NOT NULL,
            created_at_unix_ms INTEGER NOT NULL,
            updated_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        CREATE TABLE sync_run_transitions (
            transition_id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL REFERENCES sync_runs(run_id),
            state TEXT NOT NULL,
            detail_digest TEXT,
            occurred_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        CREATE TABLE remote_snapshots (
            remote_identity TEXT NOT NULL,
            snapshot_id TEXT NOT NULL,
            snapshot_digest TEXT NOT NULL CHECK(length(snapshot_digest) = 64),
            checkpoint TEXT,
            complete_families_json TEXT NOT NULL,
            observed_at_unix_ms INTEGER NOT NULL,
            PRIMARY KEY(remote_identity, snapshot_id)
        ) STRICT;
        CREATE TABLE remote_snapshot_objects (
            remote_identity TEXT NOT NULL,
            snapshot_id TEXT NOT NULL,
            edge_id TEXT NOT NULL,
            remote_id TEXT,
            space_id TEXT NOT NULL,
            object_type TEXT NOT NULL,
            canonical_json TEXT NOT NULL,
            canonical_digest TEXT NOT NULL CHECK(length(canonical_digest) = 64),
            PRIMARY KEY(remote_identity, snapshot_id, edge_id),
            FOREIGN KEY(remote_identity, snapshot_id)
                REFERENCES remote_snapshots(remote_identity, snapshot_id)
                ON DELETE CASCADE
        ) STRICT;
        CREATE TABLE sync_decisions (
            decision_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES sync_runs(run_id),
            edge_id TEXT NOT NULL,
            object_type TEXT NOT NULL,
            action TEXT NOT NULL,
            base_json TEXT NOT NULL,
            local_json TEXT NOT NULL,
            remote_json TEXT NOT NULL,
            state TEXT NOT NULL,
            created_at_unix_ms INTEGER NOT NULL,
            UNIQUE(run_id, edge_id)
        ) STRICT;
        CREATE INDEX sync_decisions_edge_idx
            ON sync_decisions(edge_id, created_at_unix_ms);
        CREATE TABLE sync_attempts (
            attempt_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES sync_runs(run_id),
            outbox_id TEXT NOT NULL UNIQUE REFERENCES outbox(outbox_id),
            edge_id TEXT NOT NULL REFERENCES canonical_objects(edge_id),
            operation TEXT NOT NULL,
            operation_key TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            space_id TEXT NOT NULL,
            object_type TEXT NOT NULL,
            policy_mode TEXT NOT NULL,
            expected_json TEXT NOT NULL,
            state TEXT NOT NULL,
            fencing_generation INTEGER NOT NULL,
            effect_token TEXT,
            checkpoint TEXT,
            first_observation_snapshot TEXT,
            second_observation_snapshot TEXT,
            created_at_unix_ms INTEGER NOT NULL,
            updated_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        CREATE INDEX sync_attempts_state_idx
            ON sync_attempts(state, created_at_unix_ms);
        CREATE TABLE sync_transitions (
            transition_id INTEGER PRIMARY KEY AUTOINCREMENT,
            attempt_id TEXT NOT NULL REFERENCES sync_attempts(attempt_id),
            state TEXT NOT NULL,
            detail_digest TEXT,
            occurred_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        CREATE TABLE import_snapshots (
            snapshot_digest TEXT PRIMARY KEY,
            remote_identity TEXT NOT NULL,
            snapshot_id TEXT NOT NULL,
            checkpoint TEXT,
            complete INTEGER NOT NULL CHECK(complete IN (0, 1)),
            manifest_json TEXT NOT NULL,
            entry_manifest_json TEXT NOT NULL,
            imported_generation INTEGER NOT NULL,
            imported_at_unix_ms INTEGER NOT NULL
        ) STRICT;

        CREATE VIRTUAL TABLE object_search USING fts5(
            edge_id UNINDEXED,
            space_id UNINDEXED,
            title,
            content,
            labels,
            recorded_at_unix_ms UNINDEXED,
            event_start UNINDEXED,
            tokenize = 'unicode61'
        );

        PRAGMA user_version = 3;
        ",
    )?;
    transaction.commit()?;
    migrate_v3_to_v4(connection)?;
    migrate_v4_to_v5(connection)?;
    migrate_v5_to_v6(connection)?;
    ensure_conflict_review_schema(connection)
}

fn migrate_v1_to_v2(connection: &mut Connection) -> Result<(), StoreError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    transaction.execute_batch(
        "
        CREATE TABLE operations (
            operation_id TEXT PRIMARY KEY,
            receipt_id TEXT NOT NULL UNIQUE,
            operation TEXT NOT NULL,
            principal_id TEXT NOT NULL,
            space_id TEXT NOT NULL,
            input_digest TEXT NOT NULL CHECK(length(input_digest) = 64),
            state TEXT NOT NULL CHECK(state IN ('pending', 'running', 'completed', 'failed', 'cancelled')),
            checkpoint_json TEXT,
            result_json TEXT,
            error_json TEXT,
            cancel_requested INTEGER NOT NULL DEFAULT 0 CHECK(cancel_requested IN (0, 1)),
            recovery_state TEXT NOT NULL DEFAULT 'ready',
            created_at_unix_ms INTEGER NOT NULL,
            updated_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        CREATE INDEX operations_space_state_idx
            ON operations(space_id, state, updated_at_unix_ms);
        ALTER TABLE outbox ADD COLUMN payload_json TEXT NOT NULL DEFAULT '{}';
        PRAGMA user_version = 2;
        ",
    )?;
    transaction.commit()?;
    Ok(())
}

fn migrate_v2_to_v3(connection: &mut Connection) -> Result<(), StoreError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    transaction.execute_batch(
        "
        ALTER TABLE sync_bases ADD COLUMN canonical_json TEXT;
        ALTER TABLE sync_bases ADD COLUMN deleted INTEGER NOT NULL DEFAULT 0 CHECK(deleted IN (0, 1));
        ALTER TABLE conflicts ADD COLUMN snapshot_id TEXT NOT NULL DEFAULT '';
        ALTER TABLE conflicts ADD COLUMN selected_side TEXT CHECK(selected_side IN ('local', 'remote'));
        ALTER TABLE sync_runs ADD COLUMN snapshot_digest TEXT;
        ALTER TABLE sync_runs ADD COLUMN checkpoint TEXT;

        CREATE TABLE sync_run_transitions (
            transition_id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL REFERENCES sync_runs(run_id),
            state TEXT NOT NULL,
            detail_digest TEXT,
            occurred_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        CREATE TABLE remote_snapshots (
            remote_identity TEXT NOT NULL,
            snapshot_id TEXT NOT NULL,
            snapshot_digest TEXT NOT NULL CHECK(length(snapshot_digest) = 64),
            checkpoint TEXT,
            complete_families_json TEXT NOT NULL,
            observed_at_unix_ms INTEGER NOT NULL,
            PRIMARY KEY(remote_identity, snapshot_id)
        ) STRICT;
        CREATE TABLE remote_snapshot_objects (
            remote_identity TEXT NOT NULL,
            snapshot_id TEXT NOT NULL,
            edge_id TEXT NOT NULL,
            remote_id TEXT,
            space_id TEXT NOT NULL,
            object_type TEXT NOT NULL,
            canonical_json TEXT NOT NULL,
            canonical_digest TEXT NOT NULL CHECK(length(canonical_digest) = 64),
            PRIMARY KEY(remote_identity, snapshot_id, edge_id),
            FOREIGN KEY(remote_identity, snapshot_id)
                REFERENCES remote_snapshots(remote_identity, snapshot_id)
                ON DELETE CASCADE
        ) STRICT;
        CREATE TABLE sync_decisions (
            decision_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES sync_runs(run_id),
            edge_id TEXT NOT NULL,
            object_type TEXT NOT NULL,
            action TEXT NOT NULL,
            base_json TEXT NOT NULL,
            local_json TEXT NOT NULL,
            remote_json TEXT NOT NULL,
            state TEXT NOT NULL,
            created_at_unix_ms INTEGER NOT NULL,
            UNIQUE(run_id, edge_id)
        ) STRICT;
        CREATE INDEX sync_decisions_edge_idx ON sync_decisions(edge_id, created_at_unix_ms);
        CREATE TABLE sync_attempts (
            attempt_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES sync_runs(run_id),
            outbox_id TEXT NOT NULL UNIQUE REFERENCES outbox(outbox_id),
            edge_id TEXT NOT NULL REFERENCES canonical_objects(edge_id),
            operation TEXT NOT NULL,
            operation_key TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            space_id TEXT NOT NULL,
            object_type TEXT NOT NULL,
            policy_mode TEXT NOT NULL,
            expected_json TEXT NOT NULL,
            state TEXT NOT NULL,
            fencing_generation INTEGER NOT NULL,
            effect_token TEXT,
            checkpoint TEXT,
            first_observation_snapshot TEXT,
            second_observation_snapshot TEXT,
            created_at_unix_ms INTEGER NOT NULL,
            updated_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        CREATE INDEX sync_attempts_state_idx ON sync_attempts(state, created_at_unix_ms);
        CREATE TABLE sync_transitions (
            transition_id INTEGER PRIMARY KEY AUTOINCREMENT,
            attempt_id TEXT NOT NULL REFERENCES sync_attempts(attempt_id),
            state TEXT NOT NULL,
            detail_digest TEXT,
            occurred_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        PRAGMA user_version = 3;
        ",
    )?;
    transaction.commit()?;
    Ok(())
}

pub(crate) fn metadata_i64(connection: &Connection, key: &str) -> Result<i64, StoreError> {
    let value: Option<String> = connection
        .query_row(
            "SELECT value FROM store_metadata WHERE key = ?1",
            [key],
            |row| row.get(0),
        )
        .optional()?;
    value
        .ok_or_else(|| StoreError::Corrupt(format!("missing metadata key {key}")))?
        .parse()
        .map_err(|_| StoreError::Corrupt(format!("invalid integer metadata key {key}")))
}

pub(crate) fn set_metadata_text(
    connection: &Connection,
    key: &str,
    value: &str,
) -> Result<(), StoreError> {
    let changed = connection.execute(
        "UPDATE store_metadata SET value = ?2 WHERE key = ?1",
        rusqlite::params![key, value],
    )?;
    if changed == 0 {
        connection.execute(
            "INSERT INTO store_metadata(key, value) VALUES(?1, ?2)",
            rusqlite::params![key, value],
        )?;
    }
    Ok(())
}

pub(crate) fn set_metadata_i64(
    connection: &Connection,
    key: &str,
    value: i64,
) -> Result<(), StoreError> {
    let changed = connection.execute(
        "UPDATE store_metadata SET value = ?2 WHERE key = ?1",
        rusqlite::params![key, value.to_string()],
    )?;
    if changed != 1 {
        return Err(StoreError::Corrupt(format!("missing metadata key {key}")));
    }
    Ok(())
}

fn migrate_v3_to_v4(connection: &mut Connection) -> Result<(), StoreError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    transaction.execute_batch(
        "
        INSERT OR IGNORE INTO store_metadata(key, value) VALUES
            ('production_write_generation', '0'),
            ('production_ownership_started', '0'),
            ('production_start_generation', '0'),
            ('remote_converged_generation', '0'),
            ('remote_converged_at_unix_ms', '0');
        CREATE TABLE IF NOT EXISTS python_spool_imports (
            source_spool_key TEXT PRIMARY KEY,
            receipt_id TEXT NOT NULL UNIQUE,
            tool_name TEXT NOT NULL,
            memory_id TEXT,
            payload_digest TEXT NOT NULL CHECK(length(payload_digest) = 64),
            request_body BLOB NOT NULL,
            state TEXT NOT NULL CHECK(state IN ('pending', 'acked', 'dead_letter')),
            source_rowid INTEGER NOT NULL,
            source_created_at_unix_ms INTEGER NOT NULL,
            source_updated_at_unix_ms INTEGER NOT NULL,
            attempt_count INTEGER NOT NULL,
            verify_attempts INTEGER NOT NULL,
            materialization_state TEXT NOT NULL
                CHECK(materialization_state IN ('pending', 'materialized', 'blocked')),
            imported_at_unix_ms INTEGER NOT NULL,
            updated_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        CREATE TABLE IF NOT EXISTS python_spool_conflicts (
            conflict_id TEXT PRIMARY KEY,
            source_spool_key TEXT NOT NULL REFERENCES python_spool_imports(source_spool_key),
            existing_payload_digest TEXT NOT NULL,
            observed_payload_digest TEXT NOT NULL,
            existing_state TEXT NOT NULL,
            observed_state TEXT NOT NULL,
            observed_at_unix_ms INTEGER NOT NULL,
            UNIQUE(source_spool_key, observed_payload_digest, observed_state)
        ) STRICT;
        CREATE TABLE IF NOT EXISTS python_spool_import_runs (
            run_id TEXT PRIMARY KEY,
            pass TEXT NOT NULL CHECK(pass IN ('initial', 'final')),
            remote_identity TEXT NOT NULL,
            source_identity_digest TEXT NOT NULL CHECK(length(source_identity_digest) = 64),
            source_high_water INTEGER NOT NULL,
            source_rows INTEGER NOT NULL,
            row_state_digest TEXT NOT NULL CHECK(length(row_state_digest) = 64),
            imported INTEGER NOT NULL,
            updated INTEGER NOT NULL,
            duplicates INTEGER NOT NULL,
            conflicts INTEGER NOT NULL,
            completed_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        CREATE TABLE IF NOT EXISTS activation_authority (
            target TEXT PRIMARY KEY,
            source_identity_digest TEXT NOT NULL CHECK(length(source_identity_digest) = 64),
            source_high_water INTEGER NOT NULL,
            row_state_digest TEXT NOT NULL CHECK(length(row_state_digest) = 64),
            remote_writes_enabled INTEGER NOT NULL CHECK(remote_writes_enabled IN (0, 1)),
            remote_identity TEXT,
            authorized_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        CREATE TABLE IF NOT EXISTS operator_audit (
            audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
            action TEXT NOT NULL,
            target TEXT NOT NULL,
            allowed INTEGER NOT NULL CHECK(allowed IN (0, 1)),
            detail_digest TEXT NOT NULL CHECK(length(detail_digest) = 64),
            occurred_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        PRAGMA user_version = 4;
        ",
    )?;
    transaction.commit()?;
    Ok(())
}

fn migrate_v4_to_v5(connection: &mut Connection) -> Result<(), StoreError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    transaction.execute_batch(
        "
        CREATE TABLE mcp_session_capsules (
            session_id TEXT PRIMARY KEY,
            protocol_version TEXT NOT NULL,
            principal_id TEXT NOT NULL,
            space_id TEXT NOT NULL,
            agent_id TEXT NOT NULL,
            source_app TEXT NOT NULL,
            context_binding_allowed INTEGER NOT NULL
                CHECK(context_binding_allowed IN (0, 1)),
            agent_id_bound INTEGER NOT NULL CHECK(agent_id_bound IN (0, 1)),
            source_app_bound INTEGER NOT NULL CHECK(source_app_bound IN (0, 1)),
            initialized_at_unix_ms INTEGER NOT NULL,
            updated_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        CREATE INDEX mcp_session_capsules_updated_idx
            ON mcp_session_capsules(updated_at_unix_ms, session_id);
        PRAGMA user_version = 5;
        ",
    )?;
    transaction.commit()?;
    Ok(())
}

fn migrate_v5_to_v6(connection: &mut Connection) -> Result<(), StoreError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    transaction.execute_batch(
        "
        CREATE TABLE memory_classifications (
            memory_id TEXT PRIMARY KEY REFERENCES canonical_objects(edge_id) ON DELETE CASCADE,
            status TEXT NOT NULL
                CHECK(status IN (
                    'pending', 'running', 'suggested', 'retryable',
                    'confirmed', 'failed', 'cancelled'
                )),
            generation INTEGER NOT NULL DEFAULT 1 CHECK(generation > 0),
            fallback_unit_type TEXT NOT NULL,
            suggested_unit_type TEXT,
            provider TEXT,
            source_digest TEXT NOT NULL CHECK(length(source_digest) = 64),
            suggestions_json TEXT NOT NULL DEFAULT
                '{\"candidate_evidence\":[],\"candidate_memory_ids\":[],\"duplicate_memory_ids\":[],\"evolution\":[]}',
            attempt_count INTEGER NOT NULL DEFAULT 0 CHECK(attempt_count >= 0),
            next_attempt_at_unix_ms INTEGER NOT NULL DEFAULT 0,
            lease_until_unix_ms INTEGER NOT NULL DEFAULT 0,
            last_error_class TEXT,
            created_at_unix_ms INTEGER NOT NULL,
            updated_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        CREATE INDEX memory_classifications_due_idx
            ON memory_classifications(status, next_attempt_at_unix_ms, updated_at_unix_ms);
        PRAGMA user_version = 6;
        ",
    )?;
    transaction.commit()?;
    Ok(())
}

fn ensure_conflict_review_schema(connection: &mut Connection) -> Result<(), StoreError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    transaction.execute_batch(
        "
        CREATE TABLE IF NOT EXISTS conflict_resolution_previews (
            preview_id TEXT PRIMARY KEY,
            target TEXT NOT NULL,
            conflict_id TEXT NOT NULL REFERENCES conflicts(conflict_id),
            conflict_generation INTEGER NOT NULL CHECK(conflict_generation > 0),
            base_digest TEXT CHECK(base_digest IS NULL OR length(base_digest) = 64),
            selected_side TEXT NOT NULL CHECK(selected_side IN ('local', 'remote')),
            proposed_result_digest TEXT NOT NULL CHECK(length(proposed_result_digest) = 64),
            semantic_diff_digest TEXT NOT NULL CHECK(length(semantic_diff_digest) = 64),
            preview_digest TEXT NOT NULL CHECK(length(preview_digest) = 64),
            created_at_unix_ms INTEGER NOT NULL
        ) STRICT;
        CREATE INDEX IF NOT EXISTS conflict_resolution_previews_conflict_idx
            ON conflict_resolution_previews(conflict_id, conflict_generation);
        CREATE TABLE IF NOT EXISTS cache_owner_state (
            remote_identity TEXT PRIMARY KEY,
            last_full_attempt_unix_ms INTEGER,
            last_delta_applied_unix_ms INTEGER,
            delta_applied_total INTEGER NOT NULL DEFAULT 0
        ) STRICT;
        INSERT OR IGNORE INTO store_metadata(key, value)
            VALUES('cache_repair_generation', '0');
        CREATE TABLE IF NOT EXISTS cache_read_repairs (
            remote_identity TEXT NOT NULL,
            space_id TEXT NOT NULL,
            memory_id TEXT NOT NULL,
            generation INTEGER NOT NULL CHECK(generation > 0),
            priority INTEGER NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            due_at_unix_ms INTEGER NOT NULL,
            PRIMARY KEY(remote_identity, space_id, memory_id)
        ) STRICT;
        CREATE INDEX IF NOT EXISTS cache_read_repairs_due_idx
            ON cache_read_repairs(remote_identity, priority, due_at_unix_ms);
        CREATE TABLE IF NOT EXISTS cache_discovery (
            remote_identity TEXT NOT NULL,
            space_id TEXT NOT NULL,
            lane TEXT NOT NULL,
            generation INTEGER NOT NULL CHECK(generation > 0),
            checkpoint_json TEXT NOT NULL,
            PRIMARY KEY(remote_identity, space_id, lane)
        ) STRICT;
        CREATE UNIQUE INDEX IF NOT EXISTS remote_snapshots_identity_digest_idx
            ON remote_snapshots(remote_identity, snapshot_id, snapshot_digest);
        CREATE TABLE IF NOT EXISTS conflict_resolution_receipts (
            receipt_id TEXT PRIMARY KEY,
            preview_id TEXT NOT NULL UNIQUE
                REFERENCES conflict_resolution_previews(preview_id),
            conflict_id TEXT NOT NULL REFERENCES conflicts(conflict_id),
            conflict_generation INTEGER NOT NULL CHECK(conflict_generation > 0),
            base_digest TEXT CHECK(base_digest IS NULL OR length(base_digest) = 64),
            selected_side TEXT NOT NULL CHECK(selected_side IN ('local', 'remote')),
            proposed_result_digest TEXT NOT NULL CHECK(length(proposed_result_digest) = 64),
            remote_identity TEXT,
            snapshot_id TEXT,
            snapshot_digest TEXT CHECK(snapshot_digest IS NULL OR length(snapshot_digest) = 64),
            outcome TEXT NOT NULL CHECK(outcome IN ('pending_remote', 'resolved', 'stale')),
            result_conflict_id TEXT,
            result_conflict_generation INTEGER,
            receipt_digest TEXT NOT NULL CHECK(length(receipt_digest) = 64),
            applied_at_unix_ms INTEGER NOT NULL,
            CHECK(
                (remote_identity IS NULL AND snapshot_id IS NULL AND snapshot_digest IS NULL)
                OR (remote_identity IS NOT NULL AND snapshot_id IS NOT NULL AND snapshot_digest IS NOT NULL)
            ),
            FOREIGN KEY(remote_identity, snapshot_id, snapshot_digest)
                REFERENCES remote_snapshots(remote_identity, snapshot_id, snapshot_digest)
        ) STRICT;
        CREATE TRIGGER IF NOT EXISTS conflict_resolution_previews_immutable
        BEFORE UPDATE ON conflict_resolution_previews
        BEGIN
            SELECT RAISE(ABORT, 'conflict resolution previews are immutable');
        END;
        CREATE TRIGGER IF NOT EXISTS conflict_resolution_receipts_immutable
        BEFORE UPDATE ON conflict_resolution_receipts
        BEGIN
            SELECT RAISE(ABORT, 'conflict resolution receipts are immutable');
        END;
        CREATE TRIGGER IF NOT EXISTS conflict_resolution_previews_no_delete
        BEFORE DELETE ON conflict_resolution_previews
        BEGIN
            SELECT RAISE(ABORT, 'conflict resolution previews are append-only');
        END;
        CREATE TRIGGER IF NOT EXISTS conflict_resolution_receipts_no_delete
        BEFORE DELETE ON conflict_resolution_receipts
        BEGIN
            SELECT RAISE(ABORT, 'conflict resolution receipts are append-only');
        END;
        ",
    )?;
    transaction.commit()?;
    Ok(())
}
