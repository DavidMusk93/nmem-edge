use rusqlite::{params, OptionalExtension, TransactionBehavior};

use crate::sync::RemoteWriteAuthority;

use super::{require_current_process, schema, sha256_hex, Store, StoreError};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ActivationAttestation {
    pub target: String,
    pub remote_identity: String,
    pub source_identity_digest: String,
    pub source_high_water: i64,
    pub row_state_digest: String,
    pub source_current: bool,
    pub remote_writes_enabled: bool,
    pub now_unix_ms: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RollbackState {
    pub production_write_generation: u64,
    pub production_start_generation: u64,
    pub remote_converged_generation: u64,
    pub remote_converged_at_unix_ms: i64,
    pub pending_outbox: u64,
    pub uncertain_attempts: u64,
    pub unresolved_conflicts: u64,
}

impl Store {
    pub(crate) async fn authorize_activation(
        &self,
        attestation: ActivationAttestation,
    ) -> Result<bool, StoreError> {
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let latest: Option<(String, String, i64, String, i64)> = transaction
                .query_row(
                    "SELECT remote_identity, source_identity_digest,
                        source_high_water, row_state_digest, conflicts
                     FROM python_spool_import_runs
                     WHERE pass = 'final'
                     ORDER BY completed_at_unix_ms DESC, rowid DESC LIMIT 1",
                    [],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                        ))
                    },
                )
                .optional()?;
            let unresolved_imports = count(
                &transaction,
                "SELECT COUNT(*) FROM python_spool_imports
                 WHERE materialization_state = 'blocked'",
            )?;
            let spool_conflicts =
                count(&transaction, "SELECT COUNT(*) FROM python_spool_conflicts")?;
            let matches = latest.is_some_and(
                |(remote_identity, source_identity, high_water, row_digest, conflicts)| {
                    remote_identity == attestation.remote_identity
                        && source_identity == attestation.source_identity_digest
                        && high_water == attestation.source_high_water
                        && row_digest == attestation.row_state_digest
                        && conflicts == 0
                },
            );
            let allowed = matches
                && attestation.source_current
                && unresolved_imports == 0
                && spool_conflicts == 0;
            let detail = format!(
                "source={};high_water={};rows={};remote={};source_current={};remote_writes={};allowed={}",
                attestation.source_identity_digest,
                attestation.source_high_water,
                attestation.row_state_digest,
                attestation.remote_identity,
                attestation.source_current,
                attestation.remote_writes_enabled,
                allowed,
            );
            transaction.execute(
                "INSERT INTO operator_audit(
                    action, target, allowed, detail_digest, occurred_at_unix_ms
                 ) VALUES('authorize_activation', ?1, ?2, ?3, ?4)",
                params![
                    attestation.target,
                    i64::from(allowed),
                    sha256_hex(detail.as_bytes()),
                    attestation.now_unix_ms,
                ],
            )?;
            if allowed {
                transaction.execute(
                    "INSERT INTO activation_authority(
                        target, source_identity_digest, source_high_water,
                        row_state_digest, remote_writes_enabled, remote_identity,
                        authorized_at_unix_ms
                     ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)
                     ON CONFLICT(target) DO UPDATE SET
                        source_identity_digest = excluded.source_identity_digest,
                        source_high_water = excluded.source_high_water,
                        row_state_digest = excluded.row_state_digest,
                        remote_writes_enabled = excluded.remote_writes_enabled,
                        remote_identity = excluded.remote_identity,
                        authorized_at_unix_ms = excluded.authorized_at_unix_ms",
                    params![
                        attestation.target,
                        attestation.source_identity_digest,
                        attestation.source_high_water,
                        attestation.row_state_digest,
                        i64::from(attestation.remote_writes_enabled),
                        attestation.remote_identity,
                        attestation.now_unix_ms,
                    ],
                )?;
            }
            transaction.commit()?;
            Ok(allowed)
        })
        .await
    }

    pub async fn rollback_state(&self) -> Result<RollbackState, StoreError> {
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            Ok(RollbackState {
                production_write_generation: metadata_u64(
                    &connection,
                    "production_write_generation",
                )?,
                production_start_generation: metadata_u64(
                    &connection,
                    "production_start_generation",
                )?,
                remote_converged_generation: metadata_u64(
                    &connection,
                    "remote_converged_generation",
                )?,
                remote_converged_at_unix_ms: schema::metadata_i64(
                    &connection,
                    "remote_converged_at_unix_ms",
                )?,
                pending_outbox: count(
                    &connection,
                    "SELECT COUNT(*) FROM outbox WHERE state IN ('pending', 'claimed')",
                )?,
                uncertain_attempts: count(
                    &connection,
                    "SELECT COUNT(*) FROM sync_attempts
                     WHERE state NOT IN ('verified', 'cancelled')",
                )?,
                unresolved_conflicts: count(
                    &connection,
                    "SELECT COUNT(*) FROM conflicts
	                     WHERE state IN ('open', 'resolution_pending')",
                )?,
            })
        })
        .await
    }

    pub(crate) async fn authorize_remote_writes(
        &self,
        target: &str,
        remote_identity: &str,
        now_unix_ms: i64,
    ) -> Result<bool, StoreError> {
        let target = target.to_string();
        let remote_identity = remote_identity.to_string();
        self.run_blocking_write(move |inner| {
            if !inner.production_owner {
                return Err(StoreError::Activation(
                    "remote-write authorization requires production ownership".to_string(),
                ));
            }
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let existing: Option<String> = transaction
                .query_row(
                    "SELECT remote_identity FROM activation_authority
                     WHERE target = ?1",
                    [&target],
                    |row| row.get(0),
                )
                .optional()?;
            let allowed = existing.as_deref() == Some(remote_identity.as_str())
                && schema::metadata_i64(&transaction, "production_ownership_started")? == 1;
            let detail = format!(
                "remote={};production_owner={};allowed={}",
                remote_identity, inner.production_owner, allowed
            );
            transaction.execute(
                "INSERT INTO operator_audit(
                    action, target, allowed, detail_digest, occurred_at_unix_ms
                 ) VALUES('authorize_remote_writes', ?1, ?2, ?3, ?4)",
                params![
                    target,
                    i64::from(allowed),
                    sha256_hex(detail.as_bytes()),
                    now_unix_ms
                ],
            )?;
            if allowed {
                transaction.execute(
                    "UPDATE activation_authority
                     SET remote_writes_enabled = 1,
                         authorized_at_unix_ms = ?2
                     WHERE target = ?1 AND remote_identity = ?3",
                    params![target, now_unix_ms, remote_identity],
                )?;
            }
            transaction.commit()?;
            Ok(allowed)
        })
        .await
    }

    /// Authorizes remote writes from configuration for the gateway/cache role.
    ///
    /// The edge is the local gateway: pushing its own writes upstream is normal
    /// operation, not a production takeover, so the authority is recorded from the
    /// configured remote identity instead of requiring the audited spool
    /// attestation used by the production cutover.
    pub async fn authorize_configured_remote_writes(
        &self,
        target: &str,
        remote_identity: &str,
        now_unix_ms: i64,
    ) -> Result<(), StoreError> {
        let target = target.to_string();
        let remote_identity = remote_identity.to_string();
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            require_current_process(&transaction, inner.process_generation)?;
            let digest = sha256_hex(format!("configured:{remote_identity}").as_bytes());
            let detail = format!("configured;remote={remote_identity};remote_writes=true");
            transaction.execute(
                "INSERT INTO operator_audit(
                    action, target, allowed, detail_digest, occurred_at_unix_ms
                 ) VALUES('authorize_configured_remote_writes', ?1, 1, ?2, ?3)",
                params![target, sha256_hex(detail.as_bytes()), now_unix_ms],
            )?;
            transaction.execute(
                "INSERT INTO activation_authority(
                    target, source_identity_digest, source_high_water,
                    row_state_digest, remote_writes_enabled, remote_identity,
                    authorized_at_unix_ms
                 ) VALUES(?1, ?2, 0, ?2, 1, ?3, ?4)
                 ON CONFLICT(target) DO UPDATE SET
                    remote_writes_enabled = 1,
                    remote_identity = excluded.remote_identity,
                    authorized_at_unix_ms = excluded.authorized_at_unix_ms",
                params![target, digest, remote_identity, now_unix_ms],
            )?;
            transaction.commit()?;
            Ok(())
        })
        .await
    }

    pub async fn remote_write_authority(
        &self,
        target: &str,
        remote_identity: &str,
    ) -> Result<RemoteWriteAuthority, StoreError> {
        let target = target.to_string();
        let remote_identity = remote_identity.to_string();
        self.run_blocking(move |inner| {
            // The edge is a gateway/cache as well as (optionally) the local
            // production owner, so owning the local endpoint is not what
            // authorizes upstream writes; a recorded authority bound to this
            // remote identity is. Both the audited cutover path and the
            // config-driven gateway path leave an operator_audit trail.
            require_activation_authority(
                &inner.connection()?,
                &target,
                true,
                Some(&remote_identity),
            )?;
            Ok(RemoteWriteAuthority::trusted(
                remote_identity,
                inner.database_path.clone(),
                inner.process_generation,
            ))
        })
        .await
    }

    pub(crate) async fn record_verified_convergence(
        &self,
        snapshot_id: &str,
        now_unix_ms: i64,
    ) -> Result<bool, StoreError> {
        if snapshot_id.trim().is_empty() {
            return Err(StoreError::Corrupt(
                "verified convergence requires a snapshot id".to_string(),
            ));
        }
        let snapshot_id = snapshot_id.to_string();
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let pending = count(
                &transaction,
                "SELECT COUNT(*) FROM outbox WHERE state IN ('pending', 'claimed')",
            )?;
            let uncertain = count(
                &transaction,
                "SELECT COUNT(*) FROM sync_attempts
                 WHERE state NOT IN ('verified', 'cancelled')",
            )?;
            let conflicts = count(
                &transaction,
                "SELECT COUNT(*) FROM conflicts
	                 WHERE state IN ('open', 'resolution_pending')",
            )?;
            let snapshot_exists: i64 = transaction.query_row(
                "SELECT COUNT(*) FROM remote_snapshots WHERE snapshot_id = ?1",
                [&snapshot_id],
                |row| row.get(0),
            )?;
            let production_start =
                schema::metadata_i64(&transaction, "production_start_generation")?;
            let production_write =
                schema::metadata_i64(&transaction, "production_write_generation")?;
            let generation = schema::metadata_i64(&transaction, "store_generation")?;
            let remote_converged_generation =
                schema::metadata_i64(&transaction, "remote_converged_generation")?;
            let unverified_production_writes: i64 = transaction.query_row(
                "SELECT COUNT(*)
                 FROM outbox
                 JOIN operation_events AS event ON event.event_id = outbox.event_id
                 WHERE event.generation > ?1 AND event.generation <= ?2
                   AND (
                     outbox.state <> 'applied'
                     OR NOT EXISTS(
                       SELECT 1 FROM sync_attempts AS attempt
                       WHERE attempt.outbox_id = outbox.outbox_id
                         AND attempt.state = 'verified'
                         AND attempt.second_observation_snapshot IS NOT NULL
                     )
                   )",
                params![production_start, production_write],
                |row| row.get(0),
            )?;
            if pending != 0
                || uncertain != 0
                || conflicts != 0
                || snapshot_exists != 1
                || (unverified_production_writes != 0 && remote_converged_generation < generation)
            {
                return Ok(false);
            }
            schema::set_metadata_i64(&transaction, "remote_converged_generation", generation)?;
            schema::set_metadata_i64(&transaction, "remote_converged_at_unix_ms", now_unix_ms)?;
            transaction.commit()?;
            Ok(true)
        })
        .await
    }

    pub(crate) async fn record_operator_decision(
        &self,
        action: &str,
        target: &str,
        allowed: bool,
        detail: &str,
        now_unix_ms: i64,
    ) -> Result<(), StoreError> {
        let action = action.to_string();
        let target = target.to_string();
        let detail_digest = sha256_hex(detail.as_bytes());
        self.run_blocking(move |inner| {
            inner.connection()?.execute(
                "INSERT INTO operator_audit(
                    action, target, allowed, detail_digest, occurred_at_unix_ms
                 ) VALUES(?1, ?2, ?3, ?4, ?5)",
                params![
                    action,
                    target,
                    i64::from(allowed),
                    detail_digest,
                    now_unix_ms
                ],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn operator_audit_count(&self) -> Result<u64, StoreError> {
        self.run_blocking(move |inner| {
            count(&inner.connection()?, "SELECT COUNT(*) FROM operator_audit")
        })
        .await
    }
}

pub(super) fn require_activation_authority(
    connection: &rusqlite::Connection,
    target: &str,
    remote_writes_enabled: bool,
    remote_identity: Option<&str>,
) -> Result<(), StoreError> {
    let authority: Option<(i64, Option<String>)> = connection
        .query_row(
            "SELECT remote_writes_enabled, remote_identity
             FROM activation_authority WHERE target = ?1",
            [target],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let authority_allows_runtime = authority.as_ref().is_some_and(|row| {
        (!remote_writes_enabled || row.0 == 1) && row.1.as_deref() == remote_identity
    });
    if !authority_allows_runtime {
        return Err(StoreError::Activation(format!(
            "no matching audited authority for {target}"
        )));
    }
    Ok(())
}

fn metadata_u64(connection: &rusqlite::Connection, key: &str) -> Result<u64, StoreError> {
    let value = schema::metadata_i64(connection, key)?;
    u64::try_from(value).map_err(|_| StoreError::Corrupt(format!("negative metadata key {key}")))
}

fn count(connection: &rusqlite::Connection, sql: &str) -> Result<u64, StoreError> {
    let value: i64 = connection.query_row(sql, [], |row| row.get(0))?;
    u64::try_from(value).map_err(|_| StoreError::Corrupt("negative count".to_string()))
}
