use std::fmt;
use std::io::{self, Cursor};
use std::ops::RangeBounds;
use std::sync::{Arc, Mutex};

use futures_util::Stream;
use openraft::{
    self,
    entry::{RaftEntry, RaftPayload},
    storage::{
        EntryResponder, IOFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder,
        RaftStateMachine,
    },
    type_config::alias,
    OptionalSend, Snapshot, StoredMembership,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

use crate::types::{RaftRequest, RaftResponse};

openraft::declare_raft_types!(
    pub TypeConfig: D = RaftRequest, R = RaftResponse
);

type C = TypeConfig;
type E = alias::EntryOf<C>;
type LE = alias::LogIdOf<C>;
type VO = alias::VoteOf<C>;
type SO = alias::SnapshotOf<C>;
type Smo = alias::SnapshotMetaOf<C>;
type Sdo = alias::SnapshotDataOf<C>;
type StoredM = alias::StoredMembershipOf<C>;
type SnapshotPersister = Arc<dyn Fn(&str, &[u8]) -> anyhow::Result<()> + Send + Sync + 'static>;
type SnapshotPublisher = Arc<dyn Fn(&str) -> anyhow::Result<()> + Send + Sync + 'static>;
type BeforeCommitHook = Arc<dyn Fn() -> anyhow::Result<()> + Send + Sync + 'static>;
const MAX_SNAPSHOT_BYTES: usize = 64 * 1024 * 1024;
pub const JOIN_CREDENTIAL_CONSUME_OPERATION: &str = "consume_join_credential";
pub const AUTHORIZE_NODE_IDENTITY_OPERATION: &str = "authorize_node_identity";
pub const ACTIVATE_NODE_IDENTITY_OPERATION: &str = "activate_node_identity";
pub const REVOKE_NODE_IDENTITY_OPERATION: &str = "revoke_node_identity";
pub const RECORD_NODE_CERTIFICATE_OPERATION: &str = "record_node_certificate";
pub const BEGIN_NODE_ADMISSION_OPERATION: &str = "begin_node_admission";
pub const COMPLETE_NODE_ADMISSION_OPERATION: &str = "complete_node_admission";
pub const ABORT_NODE_ADMISSION_OPERATION: &str = "abort_node_admission";
pub const AUTHORIZE_ADMISSION_ISSUER_OPERATION: &str = "authorize_admission_issuer";
pub const REVOKE_ADMISSION_ISSUER_OPERATION: &str = "revoke_admission_issuer";
pub const CONSUME_ADMISSION_PROOF_OPERATION: &str = "consume_admission_proof";
pub const REVOKE_ADMISSION_PROOF_OPERATION: &str = "revoke_admission_proof";
pub const ATOMIC_ADMIT_AUTHORIZE_OPERATION: &str = "atomic_admit_authorize";
pub const ATOMIC_ADMIT_COMPLETE_OPERATION: &str = "atomic_admit_complete";
pub const BEGIN_NODE_REMOVAL_OPERATION: &str = "begin_node_removal";
pub const REVOKE_CURRENT_NODE_IDENTITIES_OPERATION: &str = "revoke_current_node_identities";
pub const COMPLETE_NODE_REMOVAL_OPERATION: &str = "complete_node_removal";
pub const INTERNAL_RAFT_OPERATIONS: [&str; 17] = [
    JOIN_CREDENTIAL_CONSUME_OPERATION,
    AUTHORIZE_NODE_IDENTITY_OPERATION,
    ACTIVATE_NODE_IDENTITY_OPERATION,
    REVOKE_NODE_IDENTITY_OPERATION,
    RECORD_NODE_CERTIFICATE_OPERATION,
    BEGIN_NODE_ADMISSION_OPERATION,
    COMPLETE_NODE_ADMISSION_OPERATION,
    ABORT_NODE_ADMISSION_OPERATION,
    AUTHORIZE_ADMISSION_ISSUER_OPERATION,
    REVOKE_ADMISSION_ISSUER_OPERATION,
    CONSUME_ADMISSION_PROOF_OPERATION,
    REVOKE_ADMISSION_PROOF_OPERATION,
    ATOMIC_ADMIT_AUTHORIZE_OPERATION,
    ATOMIC_ADMIT_COMPLETE_OPERATION,
    BEGIN_NODE_REMOVAL_OPERATION,
    REVOKE_CURRENT_NODE_IDENTITIES_OPERATION,
    COMPLETE_NODE_REMOVAL_OPERATION,
];

/// Replicated identity state. `public_key_sha256` is the canonical lowercase
/// hex SHA-256 of DER SubjectPublicKeyInfo; this layer never stores private keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeIdentityState {
    pub node_id: u64,
    pub generation: u64,
    pub public_key_sha256: String,
    pub state: String,
    pub certificate_pem: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeIdentityTransition {
    pub generation: u64,
    pub public_key_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeIdentityCertificate {
    pub generation: u64,
    pub public_key_sha256: String,
    pub cert_pem: String,
}

pub fn node_identity_request(
    node_id: u64,
    operation: &str,
    generation: u64,
    public_key_sha256: &str,
) -> anyhow::Result<RaftRequest> {
    anyhow::ensure!(node_id > 0, "node identity ID must be positive");
    anyhow::ensure!(
        generation > 0 && generation <= i64::MAX as u64,
        "node identity generation must be within the SQLite signed integer range"
    );
    anyhow::ensure!(
        public_key_sha256.len() == 64 && public_key_sha256.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid public key fingerprint"
    );
    anyhow::ensure!(
        matches!(
            operation,
            AUTHORIZE_NODE_IDENTITY_OPERATION
                | ACTIVATE_NODE_IDENTITY_OPERATION
                | REVOKE_NODE_IDENTITY_OPERATION
        ),
        "invalid node identity transition"
    );
    Ok(RaftRequest {
        service_id: node_id.to_string(),
        operation: operation.to_owned(),
        payload: serde_json::to_vec(&NodeIdentityTransition {
            generation,
            public_key_sha256: public_key_sha256.to_ascii_lowercase(),
        })?,
    })
}

pub fn node_identity_certificate_request(
    node_id: u64,
    generation: u64,
    public_key_sha256: &str,
    cert_pem: &str,
) -> anyhow::Result<RaftRequest> {
    anyhow::ensure!(
        node_id > 1 && generation > 0 && generation <= i64::MAX as u64,
        "invalid node identity or generation"
    );
    anyhow::ensure!(
        public_key_sha256.len() == 64 && public_key_sha256.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid public key fingerprint"
    );
    crate::certs::validate_issued_node_certificate(
        cert_pem,
        node_id,
        generation,
        public_key_sha256,
    )?;
    Ok(RaftRequest {
        service_id: node_id.to_string(),
        operation: RECORD_NODE_CERTIFICATE_OPERATION.to_owned(),
        payload: serde_json::to_vec(&NodeIdentityCertificate {
            generation,
            public_key_sha256: public_key_sha256.to_ascii_lowercase(),
            cert_pem: cert_pem.to_owned(),
        })?,
    })
}

pub fn node_removal_request(node_id: u64, operation: &str) -> anyhow::Result<RaftRequest> {
    anyhow::ensure!(node_id > 0, "node removal ID must be positive");
    anyhow::ensure!(
        matches!(
            operation,
            BEGIN_NODE_REMOVAL_OPERATION
                | REVOKE_CURRENT_NODE_IDENTITIES_OPERATION
                | COMPLETE_NODE_REMOVAL_OPERATION
        ),
        "invalid node removal operation"
    );
    Ok(RaftRequest {
        service_id: node_id.to_string(),
        operation: operation.to_owned(),
        payload: Vec::new(),
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeAdmissionBarrier {
    pub generation: u64,
    pub address: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeAdmissionState {
    pub node_id: u64,
    pub generation: u64,
    pub address: String,
    pub state: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionProofRecord {
    pub operation: String,
    pub issuer_node_id: u64,
    pub target_node_id: u64,
    pub generation: u64,
    pub csr_sha256: String,
    pub address: String,
    pub expires_at_unix: u64,
    pub recorded_at_unix: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedAdmissionProof {
    pub proof_nonce: String,
    pub operation: String,
    pub issuer_node_id: u64,
    pub issuer_generation: u64,
    pub issuer_public_key_sha256: String,
    pub target_node_id: u64,
    pub generation: u64,
    pub approved_fingerprint: String,
    pub csr_sha256: String,
    pub address: String,
    pub expires_at_unix: u64,
    pub status: String,
    pub phase: String,
    pub result_certificate_pem: Option<String>,
    pub recorded_at_unix: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AtomicAdmissionCommand {
    pub proof_nonce: String,
    pub issuer_node_id: u64,
    pub issuer_generation: u64,
    pub issuer_public_key_sha256: String,
    pub target_node_id: u64,
    pub generation: u64,
    pub approved_fingerprint: String,
    pub csr_sha256: String,
    pub address: String,
    pub certificate_pem: Option<String>,
    pub expires_at_unix: u64,
    pub leader_received_at_unix: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionAuditEvent {
    pub log_index: u64,
    pub event_type: String,
    pub issuer_node_id: u64,
    pub target_node_id: u64,
    pub generation: u64,
    pub proof_nonce: String,
    pub detail: String,
    pub recorded_at_unix: u64,
}

pub fn node_admission_barrier_request(
    node_id: u64,
    operation: &str,
    generation: u64,
    address: &str,
) -> anyhow::Result<RaftRequest> {
    anyhow::ensure!(
        node_id > 1 && generation > 0 && generation <= i64::MAX as u64,
        "invalid node admission target or generation"
    );
    anyhow::ensure!(
        matches!(
            operation,
            BEGIN_NODE_ADMISSION_OPERATION
                | COMPLETE_NODE_ADMISSION_OPERATION
                | ABORT_NODE_ADMISSION_OPERATION
        ),
        "invalid node admission barrier operation"
    );
    anyhow::ensure!(
        !address.trim().is_empty(),
        "node admission address must not be empty"
    );
    Ok(RaftRequest {
        service_id: node_id.to_string(),
        operation: operation.to_owned(),
        payload: serde_json::to_vec(&NodeAdmissionBarrier {
            generation,
            address: address.to_owned(),
        })?,
    })
}

pub fn admission_issuer_request(node_id: u64, operation: &str) -> anyhow::Result<RaftRequest> {
    anyhow::ensure!(node_id > 0, "admission issuer node ID must be positive");
    anyhow::ensure!(
        matches!(
            operation,
            AUTHORIZE_ADMISSION_ISSUER_OPERATION | REVOKE_ADMISSION_ISSUER_OPERATION
        ),
        "invalid admission issuer operation"
    );
    Ok(RaftRequest {
        service_id: node_id.to_string(),
        operation: operation.to_owned(),
        payload: Vec::new(),
    })
}

pub fn admission_proof_request(
    nonce: &str,
    operation: &str,
    record: &AdmissionProofRecord,
) -> anyhow::Result<RaftRequest> {
    anyhow::ensure!(
        matches!(
            operation,
            CONSUME_ADMISSION_PROOF_OPERATION | REVOKE_ADMISSION_PROOF_OPERATION
        ),
        "invalid admission proof operation"
    );
    anyhow::ensure!(
        nonce.len() >= 16 && nonce.len() <= 128 && nonce.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid admission proof nonce"
    );
    anyhow::ensure!(
        record.target_node_id > 1 && record.generation > 0 && record.generation <= i64::MAX as u64,
        "invalid admission proof target identity"
    );
    Ok(RaftRequest {
        service_id: nonce.to_owned(),
        operation: operation.to_owned(),
        payload: serde_json::to_vec(record)?,
    })
}

pub fn atomic_admission_request(
    operation: &str,
    cmd: &AtomicAdmissionCommand,
) -> anyhow::Result<RaftRequest> {
    anyhow::ensure!(
        matches!(
            operation,
            ATOMIC_ADMIT_AUTHORIZE_OPERATION | ATOMIC_ADMIT_COMPLETE_OPERATION
        ),
        "invalid atomic admission operation"
    );
    anyhow::ensure!(
        cmd.proof_nonce.len() >= 16
            && cmd.proof_nonce.len() <= 128
            && cmd.proof_nonce.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid admission proof nonce"
    );
    anyhow::ensure!(
        cmd.target_node_id > 1
            && cmd.generation > 0
            && cmd.generation <= i64::MAX as u64
            && !cmd.address.trim().is_empty(),
        "invalid atomic admission target or address"
    );
    anyhow::ensure!(
        cmd.approved_fingerprint.len() == 64
            && cmd
                .approved_fingerprint
                .bytes()
                .all(|b| b.is_ascii_hexdigit())
            && cmd.csr_sha256.len() == 64
            && cmd.csr_sha256.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid atomic admission SHA-256 bindings"
    );
    if cmd.issuer_node_id == 0 {
        anyhow::ensure!(
            cmd.issuer_generation == 0 && cmd.issuer_public_key_sha256.is_empty(),
            "local administrative admission issuer cannot carry peer key metadata"
        );
    } else {
        anyhow::ensure!(
            cmd.issuer_generation > 0
                && cmd.issuer_generation <= i64::MAX as u64
                && cmd.issuer_public_key_sha256.len() == 64
                && cmd
                    .issuer_public_key_sha256
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit()),
            "forwarded admission issuer must bind active generation and public key fingerprint"
        );
    }
    let normalized = AtomicAdmissionCommand {
        proof_nonce: cmd.proof_nonce.to_ascii_lowercase(),
        issuer_node_id: cmd.issuer_node_id,
        issuer_generation: cmd.issuer_generation,
        issuer_public_key_sha256: cmd.issuer_public_key_sha256.to_ascii_lowercase(),
        target_node_id: cmd.target_node_id,
        generation: cmd.generation,
        approved_fingerprint: cmd.approved_fingerprint.to_ascii_lowercase(),
        csr_sha256: cmd.csr_sha256.to_ascii_lowercase(),
        address: cmd.address.clone(),
        certificate_pem: cmd.certificate_pem.clone(),
        expires_at_unix: cmd.expires_at_unix,
        leader_received_at_unix: cmd.leader_received_at_unix,
    };
    match operation {
        ATOMIC_ADMIT_AUTHORIZE_OPERATION => {
            anyhow::ensure!(
                normalized.certificate_pem.is_none(),
                "atomic admit_authorize must not carry a leaf certificate"
            );
        }
        ATOMIC_ADMIT_COMPLETE_OPERATION => {
            let cert_pem = normalized
                .certificate_pem
                .as_deref()
                .ok_or_else(|| anyhow::anyhow!("atomic admit_complete requires certificate_pem"))?;
            crate::certs::validate_issued_node_certificate_for_address(
                cert_pem,
                normalized.target_node_id,
                normalized.generation,
                &normalized.approved_fingerprint,
                &normalized.address,
            )?;
        }
        _ => unreachable!(),
    }
    Ok(RaftRequest {
        service_id: normalized.proof_nonce.clone(),
        operation: operation.to_owned(),
        payload: serde_json::to_vec(&normalized)?,
    })
}

fn is_node_removal_op(operation: &str) -> bool {
    matches!(
        operation,
        BEGIN_NODE_REMOVAL_OPERATION
            | REVOKE_CURRENT_NODE_IDENTITIES_OPERATION
            | COMPLETE_NODE_REMOVAL_OPERATION
    )
}

fn is_node_admission_barrier_op(operation: &str) -> bool {
    matches!(
        operation,
        BEGIN_NODE_ADMISSION_OPERATION
            | COMPLETE_NODE_ADMISSION_OPERATION
            | ABORT_NODE_ADMISSION_OPERATION
    )
}

fn is_node_identity_or_removal_op(operation: &str) -> bool {
    matches!(
        operation,
        AUTHORIZE_NODE_IDENTITY_OPERATION
            | ACTIVATE_NODE_IDENTITY_OPERATION
            | REVOKE_NODE_IDENTITY_OPERATION
            | RECORD_NODE_CERTIFICATE_OPERATION
            | AUTHORIZE_ADMISSION_ISSUER_OPERATION
            | REVOKE_ADMISSION_ISSUER_OPERATION
            | CONSUME_ADMISSION_PROOF_OPERATION
            | REVOKE_ADMISSION_PROOF_OPERATION
            | ATOMIC_ADMIT_AUTHORIZE_OPERATION
            | ATOMIC_ADMIT_COMPLETE_OPERATION
    ) || is_node_removal_op(operation)
        || is_node_admission_barrier_op(operation)
}

fn is_node_removing_tx(tx: &rusqlite::Transaction<'_>, node_id: i64) -> anyhow::Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM raft_node_removals WHERE node_id=?1)",
        [node_id],
        |row| row.get(0),
    )?)
}

fn is_node_admitting_tx(tx: &rusqlite::Transaction<'_>, node_id: i64) -> anyhow::Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM raft_node_admissions WHERE node_id=?1)",
        [node_id],
        |row| row.get(0),
    )?)
}

#[expect(
    clippy::too_many_arguments,
    reason = "these explicit values map one-to-one to the audited admission-audit row columns"
)]
fn insert_admission_audit_tx(
    tx: &rusqlite::Transaction<'_>,
    log_index: i64,
    event_type: &str,
    issuer_node_id: i64,
    target_node_id: i64,
    generation: i64,
    proof_nonce: &str,
    detail: &str,
    recorded_at_unix: i64,
) -> anyhow::Result<()> {
    tx.execute(
        "INSERT INTO raft_admission_audit(log_index,event_type,issuer_node_id,target_node_id,generation,proof_nonce,detail,recorded_at_unix)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
        params![
            log_index,
            event_type,
            issuer_node_id,
            target_node_id,
            generation,
            proof_nonce,
            detail,
            recorded_at_unix
        ],
    )?;
    Ok(())
}

fn validate_identity_transition(transition: &NodeIdentityTransition) -> anyhow::Result<()> {
    anyhow::ensure!(
        transition.generation > 0 && transition.generation <= i64::MAX as u64,
        "node identity generation must be within the SQLite signed integer range"
    );
    anyhow::ensure!(
        transition.public_key_sha256.len() == 64
            && transition
                .public_key_sha256
                .bytes()
                .all(|b| b.is_ascii_hexdigit()),
        "invalid public key fingerprint"
    );
    Ok(())
}

fn verify_atomic_emitter_tx(
    tx: &rusqlite::Transaction<'_>,
    issuer_i64: i64,
    issuer_gen_i64: i64,
    issuer_pk: &str,
) -> anyhow::Result<bool> {
    if issuer_i64 == 0 {
        return Ok(issuer_gen_i64 == 0 && issuer_pk.is_empty());
    }
    if issuer_i64 < 0
        || issuer_gen_i64 <= 0
        || issuer_pk.len() != 64
        || !issuer_pk.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Ok(false);
    }
    if is_node_removing_tx(tx, issuer_i64)? {
        return Ok(false);
    }
    let is_issuer: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM raft_admission_issuers WHERE node_id=?1)",
        [issuer_i64],
        |r| r.get(0),
    )?;
    if !is_issuer {
        return Ok(false);
    }
    let active_issuer: Option<(String, String)> = tx
        .query_row(
            "SELECT public_key_sha256, state FROM raft_node_identities WHERE node_id=?1 AND generation=?2",
            params![issuer_i64, issuer_gen_i64],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    Ok(matches!(
        active_issuer.as_ref(),
        Some((pk, state)) if pk == issuer_pk && state == "active"
    ))
}

fn apply_identity_transition_tx(
    tx: &rusqlite::Transaction<'_>,
    request: &RaftRequest,
) -> anyhow::Result<bool> {
    // Identity requests are user supplied Raft commands. Expected policy
    // conflicts are deterministic rejections, not storage failures: the log
    // entry must still be committed/applied so later commands can progress.
    match request.operation.as_str() {
        ATOMIC_ADMIT_AUTHORIZE_OPERATION | ATOMIC_ADMIT_COMPLETE_OPERATION => {
            let Ok(cmd) = serde_json::from_slice::<AtomicAdmissionCommand>(&request.payload) else {
                return Ok(false);
            };
            let nonce = cmd.proof_nonce.to_ascii_lowercase();
            if request.service_id.to_ascii_lowercase() != nonce
                || nonce.len() < 16
                || nonce.len() > 128
                || !nonce.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Ok(false);
            }
            let Ok(issuer_i64) = i64::try_from(cmd.issuer_node_id) else {
                return Ok(false);
            };
            let Ok(issuer_gen_i64) = i64::try_from(cmd.issuer_generation) else {
                return Ok(false);
            };
            let Ok(target_i64) = i64::try_from(cmd.target_node_id) else {
                return Ok(false);
            };
            let Ok(gen_i64) = i64::try_from(cmd.generation) else {
                return Ok(false);
            };
            let Ok(exp_i64) = i64::try_from(cmd.expires_at_unix) else {
                return Ok(false);
            };
            let Ok(rec_i64) = i64::try_from(cmd.leader_received_at_unix) else {
                return Ok(false);
            };
            if target_i64 <= 1 || gen_i64 <= 0 || exp_i64 <= 0 || cmd.address.trim().is_empty() {
                return Ok(false);
            }
            let approved_fp = cmd.approved_fingerprint.to_ascii_lowercase();
            let csr_sha = cmd.csr_sha256.to_ascii_lowercase();
            let issuer_pk = cmd.issuer_public_key_sha256.to_ascii_lowercase();
            if approved_fp.len() != 64
                || !approved_fp.bytes().all(|b| b.is_ascii_hexdigit())
                || csr_sha.len() != 64
                || !csr_sha.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Ok(false);
            }
            let is_complete = request.operation == ATOMIC_ADMIT_COMPLETE_OPERATION;
            if is_complete {
                let Some(cert_pem) = cmd.certificate_pem.as_deref() else {
                    return Ok(false);
                };
                if crate::certs::validate_issued_node_certificate_for_address(
                    cert_pem,
                    cmd.target_node_id,
                    cmd.generation,
                    &approved_fp,
                    &cmd.address,
                )
                .is_err()
                {
                    return Ok(false);
                }
            } else if cmd.certificate_pem.is_some() {
                return Ok(false);
            }

            if cmd.leader_received_at_unix > cmd.expires_at_unix {
                insert_admission_audit_tx(
                    tx,
                    0,
                    "proof_rejected",
                    issuer_i64,
                    target_i64,
                    gen_i64,
                    &nonce,
                    "expired",
                    rec_i64,
                )?;
                return Ok(false);
            }
            if !verify_atomic_emitter_tx(tx, issuer_i64, issuer_gen_i64, &issuer_pk)? {
                insert_admission_audit_tx(
                    tx,
                    0,
                    "proof_rejected",
                    issuer_i64,
                    target_i64,
                    gen_i64,
                    &nonce,
                    "issuer_fenced",
                    rec_i64,
                )?;
                return Ok(false);
            }

            type ExistingProofRow = (
                String,
                i64,
                i64,
                String,
                i64,
                i64,
                String,
                String,
                String,
                i64,
                String,
                String,
                Option<String>,
            );
            let existing_proof: Option<ExistingProofRow> = tx
                .query_row(
                    "SELECT operation,issuer_node_id,issuer_generation,issuer_public_key_sha256,target_node_id,generation,approved_fingerprint,csr_sha256,address,expires_at_unix,status,phase,result_certificate_pem
                     FROM raft_admission_proofs WHERE proof_nonce=?1",
                    [&nonce],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                            r.get(6)?,
                            r.get(7)?,
                            r.get(8)?,
                            r.get(9)?,
                            r.get(10)?,
                            r.get(11)?,
                            r.get(12)?,
                        ))
                    },
                )
                .optional()?;

            if let Some((
                ex_op,
                ex_issuer,
                ex_issuer_gen,
                ex_issuer_pk,
                ex_target,
                ex_gen,
                ex_fp,
                ex_csr,
                ex_addr,
                ex_exp,
                ex_status,
                ex_phase,
                ex_cert,
            )) = existing_proof
            {
                if ex_status == "revoked" || ex_phase == "revoked" {
                    insert_admission_audit_tx(
                        tx,
                        0,
                        "proof_rejected",
                        issuer_i64,
                        target_i64,
                        gen_i64,
                        &nonce,
                        "revoked",
                        rec_i64,
                    )?;
                    return Ok(false);
                }
                let expected_phase = if is_complete {
                    "activated"
                } else {
                    "authorized"
                };
                if ex_phase != expected_phase {
                    insert_admission_audit_tx(
                        tx,
                        0,
                        "proof_rejected",
                        issuer_i64,
                        target_i64,
                        gen_i64,
                        &nonce,
                        "already_completed",
                        rec_i64,
                    )?;
                    return Ok(false);
                }
                let params_match = ex_op == request.operation
                    && ex_issuer == issuer_i64
                    && ex_issuer_gen == issuer_gen_i64
                    && ex_issuer_pk == issuer_pk
                    && ex_target == target_i64
                    && ex_gen == gen_i64
                    && ex_fp == approved_fp
                    && ex_csr == csr_sha
                    && ex_addr == cmd.address
                    && ex_exp == exp_i64
                    && (!is_complete || ex_cert.as_deref() == cmd.certificate_pem.as_deref());
                if !params_match {
                    insert_admission_audit_tx(
                        tx,
                        0,
                        "proof_rejected",
                        issuer_i64,
                        target_i64,
                        gen_i64,
                        &nonce,
                        "divergent_retry",
                        rec_i64,
                    )?;
                    return Ok(false);
                }
                if is_node_removing_tx(tx, target_i64)? {
                    return Ok(false);
                }
                let consumed: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM raft_consumed_join_credentials WHERE node_id=?1)",
                    [target_i64],
                    |r| r.get(0),
                )?;
                if consumed {
                    return Ok(false);
                }
                let expected_identity_state = if is_complete { "active" } else { "authorized" };
                let id_ok: bool = tx
                    .query_row(
                        "SELECT public_key_sha256, state FROM raft_node_identities WHERE node_id=?1 AND generation=?2",
                        params![target_i64, gen_i64],
                        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                    )
                    .optional()?
                    .is_some_and(|(pk, st)| pk == approved_fp && st == expected_identity_state);
                if !id_ok {
                    return Ok(false);
                }
                let barrier_row: Option<(i64, String)> = tx
                    .query_row(
                        "SELECT generation, address FROM raft_node_admissions WHERE node_id=?1",
                        [target_i64],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?;
                if !is_complete {
                    if !matches!(barrier_row.as_ref(), Some((g, a)) if *g == gen_i64 && a == &cmd.address)
                    {
                        return Ok(false);
                    }
                } else if let Some((g, a)) = barrier_row {
                    if g != gen_i64 || a != cmd.address {
                        return Ok(false);
                    }
                }
                return Ok(true);
            }

            // Fresh proof consumption + atomic transition. Validate every policy precondition
            // before any mutation so failures never leave an orphaned admission barrier.
            if is_node_removing_tx(tx, target_i64)? {
                return Ok(false);
            }
            let consumed: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM raft_consumed_join_credentials WHERE node_id=?1)",
                [target_i64],
                |r| r.get(0),
            )?;
            if consumed {
                return Ok(false);
            }
            let max_generation: Option<i64> = tx.query_row(
                "SELECT MAX(generation) FROM raft_node_identities WHERE node_id=?1",
                [target_i64],
                |r| r.get(0),
            )?;
            let existing_identity: Option<(String, String, Option<String>)> = tx
                .query_row(
                    "SELECT public_key_sha256, state, certificate_pem FROM raft_node_identities WHERE node_id=?1 AND generation=?2",
                    params![target_i64, gen_i64],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            let existing_barrier: Option<(i64, String)> = tx
                .query_row(
                    "SELECT generation, address FROM raft_node_admissions WHERE node_id=?1",
                    [target_i64],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;

            if !is_complete {
                if let Some((cur_gen, cur_addr)) = &existing_barrier {
                    if *cur_gen != gen_i64 || cur_addr != &cmd.address {
                        insert_admission_audit_tx(
                            tx,
                            0,
                            "proof_rejected",
                            issuer_i64,
                            target_i64,
                            gen_i64,
                            &nonce,
                            "admission_barrier_conflict",
                            rec_i64,
                        )?;
                        return Ok(false);
                    }
                }
                let result_cert_for_authorize = if let Some((pk, state, cert)) = existing_identity {
                    if pk != approved_fp || state != "authorized" || max_generation != Some(gen_i64)
                    {
                        insert_admission_audit_tx(
                            tx,
                            0,
                            "proof_rejected",
                            issuer_i64,
                            target_i64,
                            gen_i64,
                            &nonce,
                            "target_identity_conflict",
                            rec_i64,
                        )?;
                        return Ok(false);
                    }
                    cert
                } else {
                    if !max_generation.is_none_or(|max| gen_i64 > max) {
                        return Ok(false);
                    }
                    tx.execute(
                        "UPDATE raft_node_identities SET state='revoked' WHERE node_id=?1 AND generation<?2 AND state='authorized'",
                        params![target_i64, gen_i64],
                    )?;
                    tx.execute(
                        "INSERT INTO raft_node_identities(node_id,generation,public_key_sha256,state) VALUES (?1,?2,?3,'authorized')",
                        params![target_i64, gen_i64, approved_fp],
                    )?;
                    None
                };
                if existing_barrier.is_none() {
                    tx.execute(
                        "INSERT INTO raft_node_admissions(node_id,generation,address,state) VALUES (?1,?2,?3,'admitting')",
                        params![target_i64, gen_i64, cmd.address],
                    )?;
                }
                tx.execute(
                    "INSERT INTO raft_admission_proofs(proof_nonce,operation,issuer_node_id,issuer_generation,issuer_public_key_sha256,target_node_id,generation,approved_fingerprint,csr_sha256,address,expires_at_unix,status,phase,result_certificate_pem,recorded_at_unix)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,'used','authorized',?12,?13)",
                    params![
                        nonce,
                        request.operation,
                        issuer_i64,
                        issuer_gen_i64,
                        issuer_pk,
                        target_i64,
                        gen_i64,
                        approved_fp,
                        csr_sha,
                        cmd.address,
                        exp_i64,
                        result_cert_for_authorize,
                        rec_i64
                    ],
                )?;
                insert_admission_audit_tx(
                    tx,
                    0,
                    crate::certs::ADMISSION_OP_AUTHORIZE,
                    issuer_i64,
                    target_i64,
                    gen_i64,
                    &nonce,
                    &cmd.address,
                    rec_i64,
                )?;
                return Ok(true);
            } else {
                // Fresh ATOMIC_ADMIT_COMPLETE_OPERATION: requires active barrier & matching non-revoked generation.
                let Some((cur_gen, cur_addr)) = &existing_barrier else {
                    insert_admission_audit_tx(
                        tx,
                        0,
                        "proof_rejected",
                        issuer_i64,
                        target_i64,
                        gen_i64,
                        &nonce,
                        "missing_admission_barrier",
                        rec_i64,
                    )?;
                    return Ok(false);
                };
                if *cur_gen != gen_i64 || cur_addr != &cmd.address {
                    insert_admission_audit_tx(
                        tx,
                        0,
                        "proof_rejected",
                        issuer_i64,
                        target_i64,
                        gen_i64,
                        &nonce,
                        "admission_barrier_conflict",
                        rec_i64,
                    )?;
                    return Ok(false);
                }
                let Some((pk, state, stored_cert)) = existing_identity else {
                    return Ok(false);
                };
                if pk != approved_fp || state == "revoked" || max_generation != Some(gen_i64) {
                    insert_admission_audit_tx(
                        tx,
                        0,
                        "proof_rejected",
                        issuer_i64,
                        target_i64,
                        gen_i64,
                        &nonce,
                        "target_identity_conflict",
                        rec_i64,
                    )?;
                    return Ok(false);
                }
                let cert_pem = cmd.certificate_pem.as_deref().unwrap_or_default();
                if let Some(existing_cert) = stored_cert.as_deref() {
                    if existing_cert != cert_pem {
                        insert_admission_audit_tx(
                            tx,
                            0,
                            "proof_rejected",
                            issuer_i64,
                            target_i64,
                            gen_i64,
                            &nonce,
                            "divergent_certificate",
                            rec_i64,
                        )?;
                        return Ok(false);
                    }
                }
                let other_active: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM raft_node_identities WHERE node_id=?1 AND generation<>?2 AND state='active')",
                    params![target_i64, gen_i64],
                    |r| r.get(0),
                )?;
                if other_active {
                    return Ok(false);
                }

                tx.execute(
                    "UPDATE raft_node_identities SET certificate_pem=?3, state='active' WHERE node_id=?1 AND generation=?2 AND state != 'revoked'",
                    params![target_i64, gen_i64, cert_pem],
                )?;
                // Close any earlier admit_authorize proofs for this (node_id, generation) once activation commits.
                tx.execute(
                    "UPDATE raft_admission_proofs SET phase='completed' WHERE target_node_id=?1 AND generation=?2 AND operation=?3 AND status='used' AND phase='authorized'",
                    params![target_i64, gen_i64, ATOMIC_ADMIT_AUTHORIZE_OPERATION],
                )?;
                tx.execute(
                    "INSERT INTO raft_admission_proofs(proof_nonce,operation,issuer_node_id,issuer_generation,issuer_public_key_sha256,target_node_id,generation,approved_fingerprint,csr_sha256,address,expires_at_unix,status,phase,result_certificate_pem,recorded_at_unix)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,'used','activated',?12,?13)",
                    params![
                        nonce,
                        request.operation,
                        issuer_i64,
                        issuer_gen_i64,
                        issuer_pk,
                        target_i64,
                        gen_i64,
                        approved_fp,
                        csr_sha,
                        cmd.address,
                        exp_i64,
                        cert_pem,
                        rec_i64
                    ],
                )?;
                insert_admission_audit_tx(
                    tx,
                    0,
                    crate::certs::ADMISSION_OP_COMPLETE,
                    issuer_i64,
                    target_i64,
                    gen_i64,
                    &nonce,
                    &cmd.address,
                    rec_i64,
                )?;
                return Ok(true);
            }
        }
        CONSUME_ADMISSION_PROOF_OPERATION | REVOKE_ADMISSION_PROOF_OPERATION => {
            let Ok(record) = serde_json::from_slice::<AdmissionProofRecord>(&request.payload)
            else {
                return Ok(false);
            };
            let nonce = request.service_id.as_str();
            if nonce.len() < 16
                || nonce.len() > 128
                || !nonce.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Ok(false);
            }
            let Ok(issuer_i64) = i64::try_from(record.issuer_node_id) else {
                return Ok(false);
            };
            let Ok(target_i64) = i64::try_from(record.target_node_id) else {
                return Ok(false);
            };
            let Ok(gen_i64) = i64::try_from(record.generation) else {
                return Ok(false);
            };
            let Ok(exp_i64) = i64::try_from(record.expires_at_unix) else {
                return Ok(false);
            };
            let Ok(rec_i64) = i64::try_from(record.recorded_at_unix) else {
                return Ok(false);
            };
            if target_i64 <= 1 || gen_i64 <= 0 || exp_i64 <= 0 {
                return Ok(false);
            }
            let existing: Option<String> = tx
                .query_row(
                    "SELECT status FROM raft_admission_proofs WHERE proof_nonce=?1",
                    [nonce],
                    |r| r.get(0),
                )
                .optional()?;
            if request.operation == CONSUME_ADMISSION_PROOF_OPERATION {
                if record.recorded_at_unix > record.expires_at_unix || existing.is_some() {
                    insert_admission_audit_tx(
                        tx,
                        0,
                        "proof_rejected",
                        issuer_i64,
                        target_i64,
                        gen_i64,
                        nonce,
                        existing.as_deref().unwrap_or("expired"),
                        rec_i64,
                    )?;
                    return Ok(false);
                }
                tx.execute(
                    "INSERT INTO raft_admission_proofs(proof_nonce,operation,issuer_node_id,issuer_generation,issuer_public_key_sha256,target_node_id,generation,approved_fingerprint,csr_sha256,address,expires_at_unix,status,phase,result_certificate_pem,recorded_at_unix)
                     VALUES (?1,?2,?3,0,'',?4,?5,'',?6,?7,?8,'used','used',NULL,?9)",
                    params![
                        nonce,
                        record.operation,
                        issuer_i64,
                        target_i64,
                        gen_i64,
                        record.csr_sha256,
                        record.address,
                        exp_i64,
                        rec_i64
                    ],
                )?;
                insert_admission_audit_tx(
                    tx,
                    0,
                    &record.operation,
                    issuer_i64,
                    target_i64,
                    gen_i64,
                    nonce,
                    &record.address,
                    rec_i64,
                )?;
                return Ok(true);
            } else {
                match existing.as_deref() {
                    Some("used") => return Ok(false),
                    Some("revoked") => return Ok(true),
                    _ => {
                        tx.execute(
                            "INSERT INTO raft_admission_proofs(proof_nonce,operation,issuer_node_id,issuer_generation,issuer_public_key_sha256,target_node_id,generation,approved_fingerprint,csr_sha256,address,expires_at_unix,status,phase,result_certificate_pem,recorded_at_unix)
                             VALUES (?1,?2,?3,0,'',?4,?5,'',?6,?7,?8,'revoked','revoked',NULL,?9)",
                            params![
                                nonce,
                                record.operation,
                                issuer_i64,
                                target_i64,
                                gen_i64,
                                record.csr_sha256,
                                record.address,
                                exp_i64,
                                rec_i64
                            ],
                        )?;
                        insert_admission_audit_tx(
                            tx,
                            0,
                            "proof_revoked",
                            issuer_i64,
                            target_i64,
                            gen_i64,
                            nonce,
                            &record.address,
                            rec_i64,
                        )?;
                        return Ok(true);
                    }
                }
            }
        }
        _ => {}
    }

    let Ok(node_id) = request.service_id.parse::<i64>() else {
        return Ok(false);
    };
    if node_id <= 0 {
        return Ok(false);
    }
    match request.operation.as_str() {
        AUTHORIZE_ADMISSION_ISSUER_OPERATION => {
            if is_node_removing_tx(tx, node_id)? {
                return Ok(false);
            }
            let has_non_revoked: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM raft_node_identities WHERE node_id=?1 AND state IN ('authorized','active'))",
                [node_id],
                |r| r.get(0),
            )?;
            if !has_non_revoked {
                return Ok(false);
            }
            tx.execute(
                "INSERT OR IGNORE INTO raft_admission_issuers(node_id) VALUES (?1)",
                [node_id],
            )?;
            insert_admission_audit_tx(tx, 0, "issuer_authorized", node_id, node_id, 0, "", "", 0)?;
            return Ok(true);
        }
        REVOKE_ADMISSION_ISSUER_OPERATION => {
            tx.execute(
                "DELETE FROM raft_admission_issuers WHERE node_id=?1",
                [node_id],
            )?;
            insert_admission_audit_tx(tx, 0, "issuer_revoked", node_id, node_id, 0, "", "", 0)?;
            return Ok(true);
        }
        BEGIN_NODE_ADMISSION_OPERATION => {
            if node_id <= 1 || is_node_removing_tx(tx, node_id)? {
                return Ok(false);
            }
            let Ok(barrier) = serde_json::from_slice::<NodeAdmissionBarrier>(&request.payload)
            else {
                return Ok(false);
            };
            let Ok(gen_i64) = i64::try_from(barrier.generation) else {
                return Ok(false);
            };
            if gen_i64 <= 0 || barrier.address.trim().is_empty() {
                return Ok(false);
            }
            let consumed: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM raft_consumed_join_credentials WHERE node_id=?1)",
                [node_id],
                |r| r.get(0),
            )?;
            if consumed {
                return Ok(false);
            }
            let max_generation: Option<i64> = tx.query_row(
                "SELECT MAX(generation) FROM raft_node_identities WHERE node_id=?1",
                [node_id],
                |r| r.get(0),
            )?;
            if max_generation.is_some_and(|max| max > gen_i64) {
                return Ok(false);
            }
            let revoked_same_gen: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM raft_node_identities WHERE node_id=?1 AND generation=?2 AND state='revoked')",
                params![node_id, gen_i64],
                |r| r.get(0),
            )?;
            if revoked_same_gen {
                return Ok(false);
            }
            let existing: Option<(i64, String)> = tx
                .query_row(
                    "SELECT generation, address FROM raft_node_admissions WHERE node_id=?1",
                    [node_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            if let Some((cur_gen, cur_addr)) = existing {
                return Ok(cur_gen == gen_i64 && cur_addr == barrier.address);
            }
            tx.execute(
                "INSERT INTO raft_node_admissions(node_id,generation,address,state) VALUES (?1,?2,?3,'admitting')",
                params![node_id, gen_i64, barrier.address],
            )?;
            return Ok(true);
        }
        COMPLETE_NODE_ADMISSION_OPERATION => {
            if node_id <= 1 {
                return Ok(false);
            }
            let Ok(barrier) = serde_json::from_slice::<NodeAdmissionBarrier>(&request.payload)
            else {
                return Ok(false);
            };
            let Ok(gen_i64) = i64::try_from(barrier.generation) else {
                return Ok(false);
            };
            let existing: Option<(i64, String)> = tx
                .query_row(
                    "SELECT generation, address FROM raft_node_admissions WHERE node_id=?1",
                    [node_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            if let Some((cur_gen, cur_addr)) = existing {
                if cur_gen != gen_i64 || cur_addr != barrier.address {
                    return Ok(false);
                }
                tx.execute(
                    "DELETE FROM raft_node_admissions WHERE node_id=?1",
                    [node_id],
                )?;
            }
            tx.execute(
                "UPDATE raft_admission_proofs SET phase='completed' WHERE target_node_id=?1 AND generation=?2 AND status='used' AND phase IN ('authorized','activated')",
                params![node_id, gen_i64],
            )?;
            return Ok(true);
        }
        ABORT_NODE_ADMISSION_OPERATION => {
            if node_id <= 1 {
                return Ok(false);
            }
            let Ok(barrier) = serde_json::from_slice::<NodeAdmissionBarrier>(&request.payload)
            else {
                return Ok(false);
            };
            let Ok(gen_i64) = i64::try_from(barrier.generation) else {
                return Ok(false);
            };
            let existing: Option<i64> = tx
                .query_row(
                    "SELECT generation FROM raft_node_admissions WHERE node_id=?1",
                    [node_id],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(cur_gen) = existing {
                if cur_gen != gen_i64 {
                    return Ok(false);
                }
                tx.execute(
                    "DELETE FROM raft_node_admissions WHERE node_id=?1",
                    [node_id],
                )?;
            }
            tx.execute(
                "UPDATE raft_node_identities SET state='revoked' WHERE node_id=?1 AND generation<=?2 AND state != 'revoked'",
                params![node_id, gen_i64],
            )?;
            tx.execute(
                "UPDATE raft_admission_proofs SET status='revoked', phase='revoked' WHERE target_node_id=?1 AND generation<=?2 AND phase != 'completed'",
                params![node_id, gen_i64],
            )?;
            tx.execute(
                "DELETE FROM raft_admission_issuers WHERE node_id=?1",
                [node_id],
            )?;
            insert_admission_audit_tx(
                tx,
                0,
                "admission_aborted",
                0,
                node_id,
                gen_i64,
                "",
                &barrier.address,
                0,
            )?;
            return Ok(true);
        }
        BEGIN_NODE_REMOVAL_OPERATION => {
            if is_node_admitting_tx(tx, node_id)? {
                return Ok(false);
            }
            tx.execute(
                "INSERT OR IGNORE INTO raft_node_removals(node_id, state) VALUES (?1, 'removing')",
                [node_id],
            )?;
            if node_id == 1 {
                tx.execute(
                    "UPDATE raft_sm_state SET founder_bootstrap_completed=1 WHERE id=1",
                    [],
                )?;
            }
            return Ok(true);
        }
        REVOKE_CURRENT_NODE_IDENTITIES_OPERATION => {
            if is_node_admitting_tx(tx, node_id)? {
                return Ok(false);
            }
            tx.execute(
                "INSERT OR IGNORE INTO raft_node_removals(node_id, state) VALUES (?1, 'removing')",
                [node_id],
            )?;
            tx.execute(
                "UPDATE raft_node_identities SET state='revoked' WHERE node_id=?1 AND state != 'revoked'",
                [node_id],
            )?;
            tx.execute(
                "UPDATE raft_admission_proofs SET status='revoked', phase='revoked' WHERE target_node_id=?1 AND phase != 'completed'",
                [node_id],
            )?;
            tx.execute(
                "DELETE FROM raft_admission_issuers WHERE node_id=?1",
                [node_id],
            )?;
            if node_id == 1 {
                tx.execute(
                    "UPDATE raft_sm_state SET founder_bootstrap_completed=1 WHERE id=1",
                    [],
                )?;
            }
            return Ok(true);
        }
        COMPLETE_NODE_REMOVAL_OPERATION => {
            let has_unrevoked: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM raft_node_identities WHERE node_id=?1 AND state != 'revoked')",
                [node_id],
                |r| r.get(0),
            )?;
            if has_unrevoked {
                return Ok(false);
            }
            tx.execute("DELETE FROM raft_node_removals WHERE node_id=?1", [node_id])?;
            tx.execute(
                "DELETE FROM raft_admission_issuers WHERE node_id=?1",
                [node_id],
            )?;
            return Ok(true);
        }
        _ => {}
    }
    if request.operation == RECORD_NODE_CERTIFICATE_OPERATION {
        if is_node_removing_tx(tx, node_id)? {
            return Ok(false);
        }
        let Ok(cert) = serde_json::from_slice::<NodeIdentityCertificate>(&request.payload) else {
            return Ok(false);
        };
        if cert.generation == 0
            || cert.generation > i64::MAX as u64
            || cert.public_key_sha256.len() != 64
            || !cert
                .public_key_sha256
                .bytes()
                .all(|b| b.is_ascii_hexdigit())
        {
            return Ok(false);
        }
        if crate::certs::validate_issued_node_certificate(
            &cert.cert_pem,
            node_id as u64,
            cert.generation,
            &cert.public_key_sha256,
        )
        .is_err()
        {
            return Ok(false);
        }
        let generation = i64::try_from(cert.generation)?;
        let admitting_gen: Option<i64> = tx
            .query_row(
                "SELECT generation FROM raft_node_admissions WHERE node_id=?1",
                [node_id],
                |r| r.get(0),
            )
            .optional()?;
        if admitting_gen.is_some_and(|g| g != generation) {
            return Ok(false);
        }
        let fingerprint = cert.public_key_sha256.to_ascii_lowercase();
        let existing: Option<(String, String, Option<String>)> = tx.query_row(
            "SELECT public_key_sha256,state,certificate_pem FROM raft_node_identities WHERE node_id=?1 AND generation=?2",
            params![node_id,generation], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
        ).optional()?;
        let Some((key, state, stored_cert)) = existing else {
            return Ok(false);
        };
        if key != fingerprint || state == "revoked" {
            return Ok(false);
        }
        if let Some(stored) = stored_cert {
            return Ok(stored == cert.cert_pem);
        }
        tx.execute(
            "UPDATE raft_node_identities SET certificate_pem=?3 WHERE node_id=?1 AND generation=?2",
            params![node_id, generation, cert.cert_pem],
        )?;
        return Ok(true);
    }
    if !matches!(
        request.operation.as_str(),
        AUTHORIZE_NODE_IDENTITY_OPERATION
            | ACTIVATE_NODE_IDENTITY_OPERATION
            | REVOKE_NODE_IDENTITY_OPERATION
    ) {
        return Ok(false);
    }
    let Ok(change) = serde_json::from_slice::<NodeIdentityTransition>(&request.payload) else {
        return Ok(false);
    };
    if change.generation == 0
        || change.generation > i64::MAX as u64
        || change.public_key_sha256.len() != 64
        || !change
            .public_key_sha256
            .bytes()
            .all(|b| b.is_ascii_hexdigit())
    {
        return Ok(false);
    }
    let generation = i64::try_from(change.generation)?;
    let fingerprint = change.public_key_sha256.to_ascii_lowercase();
    let existing: Option<(String, String)> = tx.query_row(
        "SELECT public_key_sha256, state FROM raft_node_identities WHERE node_id=?1 AND generation=?2",
        params![node_id, generation], |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()?;
    let max_generation: Option<i64> = tx.query_row(
        "SELECT MAX(generation) FROM raft_node_identities WHERE node_id=?1",
        [node_id],
        |r| r.get(0),
    )?;
    match request.operation.as_str() {
        AUTHORIZE_NODE_IDENTITY_OPERATION => {
            if is_node_removing_tx(tx, node_id)? {
                return Ok(false);
            }
            let admitting_gen: Option<i64> = tx
                .query_row(
                    "SELECT generation FROM raft_node_admissions WHERE node_id=?1",
                    [node_id],
                    |r| r.get(0),
                )
                .optional()?;
            if admitting_gen.is_some_and(|g| g != generation) {
                return Ok(false);
            }
            if let Some((key, state)) = existing {
                return Ok(key == fingerprint && state == "authorized");
            }
            if !max_generation.is_none_or(|max| generation > max) {
                return Ok(false);
            }
            // Advancing the generation permanently tombstones all older
            // pending identities; a later rollback cannot activate them.
            tx.execute("UPDATE raft_node_identities SET state='revoked' WHERE node_id=?1 AND generation<?2 AND state='authorized'", params![node_id,generation])?;
            tx.execute("INSERT INTO raft_node_identities(node_id,generation,public_key_sha256,state) VALUES (?1,?2,?3,'authorized')", params![node_id,generation,fingerprint])?;
            Ok(true)
        }
        ACTIVATE_NODE_IDENTITY_OPERATION => {
            if is_node_removing_tx(tx, node_id)? {
                return Ok(false);
            }
            let admitting_gen: Option<i64> = tx
                .query_row(
                    "SELECT generation FROM raft_node_admissions WHERE node_id=?1",
                    [node_id],
                    |r| r.get(0),
                )
                .optional()?;
            if admitting_gen.is_some_and(|g| g != generation) {
                return Ok(false);
            }
            let Some((key, state)) = existing else {
                return Ok(false);
            };
            if key != fingerprint || max_generation != Some(generation) {
                return Ok(false);
            }
            let other_active: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM raft_node_identities WHERE node_id=?1 AND generation<>?2 AND state='active')",
                params![node_id,generation], |r| r.get(0),
            )?;
            if other_active {
                return Ok(false);
            }
            match state.as_str() {
                "authorized" => {
                    tx.execute("UPDATE raft_node_identities SET state='active' WHERE node_id=?1 AND generation=?2", params![node_id,generation])?;
                    if node_id == 1 {
                        tx.execute(
                            "UPDATE raft_sm_state SET founder_bootstrap_completed=1 WHERE id=1",
                            [],
                        )?;
                    }
                    Ok(true)
                }
                "active" => {
                    if node_id == 1 {
                        tx.execute(
                            "UPDATE raft_sm_state SET founder_bootstrap_completed=1 WHERE id=1",
                            [],
                        )?;
                    }
                    Ok(true)
                }
                _ => Ok(false),
            }
        }
        REVOKE_NODE_IDENTITY_OPERATION => {
            if let Some((key, state)) = existing {
                if key != fingerprint {
                    return Ok(false);
                }
                if state != "revoked" {
                    tx.execute("UPDATE raft_node_identities SET state='revoked' WHERE node_id=?1 AND generation=?2", params![node_id,generation])?;
                }
                tx.execute(
                    "UPDATE raft_admission_proofs SET status='revoked', phase='revoked' WHERE target_node_id=?1 AND generation=?2 AND phase != 'completed'",
                    params![node_id, generation],
                )?;
                if node_id == 1 {
                    tx.execute(
                        "UPDATE raft_sm_state SET founder_bootstrap_completed=1 WHERE id=1",
                        [],
                    )?;
                }
                Ok(true)
            } else {
                // A tombstone may precede credential consumption or authorization.
                if !max_generation.is_none_or(|max| generation > max) {
                    return Ok(false);
                }
                tx.execute("INSERT INTO raft_node_identities(node_id,generation,public_key_sha256,state) VALUES (?1,?2,?3,'revoked')", params![node_id,generation,fingerprint])?;
                if node_id == 1 {
                    tx.execute(
                        "UPDATE raft_sm_state SET founder_bootstrap_completed=1 WHERE id=1",
                        [],
                    )?;
                }
                Ok(true)
            }
        }
        _ => Ok(false),
    }
}

#[derive(Default)]
struct ProjectionBuilder {
    services: std::collections::BTreeMap<String, (u64, RaftRequest)>,
    singleton: std::collections::BTreeMap<(String, String), (u64, RaftRequest)>,
    placements: Option<(u64, RaftRequest)>,
    revoked_overlay_peers: std::collections::HashSet<u64>,
    node_identities: Vec<(u64, RaftRequest)>,
    admission_barriers: std::collections::BTreeMap<u64, (u64, RaftRequest)>,
    admission_issuers: std::collections::BTreeMap<u64, (u64, RaftRequest)>,
    admission_proofs: std::collections::BTreeMap<String, (u64, RaftRequest)>,
}

impl ProjectionBuilder {
    fn push(&mut self, index: u64, request: RaftRequest) -> anyhow::Result<()> {
        let mut request = request;
        match request.operation.as_str() {
            "upsert_service" => {
                self.services
                    .insert(request.service_id.clone(), (index, request));
            }
            "upsert_stack" => {
                let services: Vec<serde_json::Value> = serde_json::from_slice(&request.payload)?;
                for spec in services {
                    let Some(id) = spec.get("id").and_then(serde_json::Value::as_str) else {
                        anyhow::bail!("stack snapshot contains a service without an id");
                    };
                    self.services.insert(
                        id.to_owned(),
                        (
                            index,
                            RaftRequest {
                                service_id: id.to_owned(),
                                operation: "upsert_service".to_string(),
                                payload: serde_json::to_vec(&spec)?,
                            },
                        ),
                    );
                }
            }
            "delete_service" => {
                self.services.remove(&request.service_id);
            }
            "delete_stack" => {
                let payload: serde_json::Value = serde_json::from_slice(&request.payload)?;
                let stack = payload
                    .get("stack_name")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| anyhow::anyhow!("delete_stack payload missing stack_name"))?;
                let mut remove = Vec::new();
                for (id, (_, upsert)) in &self.services {
                    let spec: serde_json::Value = serde_json::from_slice(&upsert.payload)?;
                    if spec
                        .get("labels")
                        .and_then(|v| v.get("sparrow.stack"))
                        .and_then(serde_json::Value::as_str)
                        == Some(stack)
                    {
                        remove.push(id.clone());
                    }
                }
                for id in remove {
                    self.services.remove(&id);
                }
            }
            "scale" => {
                let scale: serde_json::Value = serde_json::from_slice(&request.payload)?;
                let replicas = scale
                    .get("replicas")
                    .and_then(serde_json::Value::as_u64)
                    .ok_or_else(|| anyhow::anyhow!("scale payload missing replicas"))?;
                if let Some((_, upsert)) = self.services.get_mut(&request.service_id) {
                    let mut spec: serde_json::Value = serde_json::from_slice(&upsert.payload)?;
                    spec["desired_replicas"] = serde_json::Value::from(replicas);
                    upsert.payload = serde_json::to_vec(&spec)?;
                }
            }
            "set_placements" => self.placements = Some((index, request)),
            "set_secret" => {
                self.singleton.insert(
                    ("secret".to_string(), request.service_id.clone()),
                    (index, request),
                );
            }
            "delete_secret" => {
                self.singleton
                    .remove(&("secret".to_string(), request.service_id.clone()));
            }
            "set_autoscale" => {
                self.singleton.insert(
                    ("autoscale".to_string(), request.service_id.clone()),
                    (index, request),
                );
            }
            "delete_autoscale" => {
                self.singleton
                    .remove(&("autoscale".to_string(), request.service_id.clone()));
            }
            "save_proxy_route" | "delete_proxy_route" => {
                let payload: serde_json::Value = serde_json::from_slice(&request.payload)?;
                let domain = payload
                    .get("domain")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| anyhow::anyhow!("proxy route payload missing domain"))?
                    .to_owned();
                let key = ("proxy".to_string(), domain.clone());
                if request.operation == "delete_proxy_route" {
                    self.singleton.remove(&key);
                } else {
                    self.singleton.insert(key, (index, request));
                }
            }
            "upsert_overlay_peer" | "restore_overlay_peer" => {
                let payload: serde_json::Value = serde_json::from_slice(&request.payload)?;
                let node_id = payload
                    .get("node_id")
                    .and_then(serde_json::Value::as_u64)
                    .ok_or_else(|| anyhow::anyhow!("overlay peer payload missing node_id"))?;
                let is_restore = request.operation == "restore_overlay_peer";
                if is_restore {
                    self.revoked_overlay_peers.remove(&node_id);
                } else if self.revoked_overlay_peers.contains(&node_id) {
                    // A registration ordered after revocation may be ignored by
                    // the applier, so it must not replace the tombstone here.
                    return Ok(());
                }
                let operation = if is_restore {
                    "restore_overlay_peer"
                } else {
                    "upsert_overlay_peer"
                };
                request.operation = operation.to_string();
                self.singleton.insert(
                    ("overlay".to_string(), node_id.to_string()),
                    (index, request),
                );
            }
            "delete_overlay_peer" => {
                let node_id = request
                    .service_id
                    .parse::<u64>()
                    .map_err(|_| anyhow::anyhow!("invalid overlay revocation node id"))?;
                self.revoked_overlay_peers.insert(node_id);
                self.singleton.insert(
                    ("overlay".to_string(), node_id.to_string()),
                    (index, request),
                );
            }
            JOIN_CREDENTIAL_CONSUME_OPERATION => {
                anyhow::ensure!(
                    request
                        .service_id
                        .parse::<u64>()
                        .is_ok_and(|node_id| node_id > 1),
                    "invalid join credential node ID"
                );
                self.singleton.insert(
                    ("join-credential".to_string(), request.service_id.clone()),
                    (index, request),
                );
            }
            AUTHORIZE_NODE_IDENTITY_OPERATION
            | ACTIVATE_NODE_IDENTITY_OPERATION
            | REVOKE_NODE_IDENTITY_OPERATION
            | RECORD_NODE_CERTIFICATE_OPERATION
            | AUTHORIZE_ADMISSION_ISSUER_OPERATION
            | REVOKE_ADMISSION_ISSUER_OPERATION
            | BEGIN_NODE_ADMISSION_OPERATION
            | COMPLETE_NODE_ADMISSION_OPERATION
            | ABORT_NODE_ADMISSION_OPERATION
            | CONSUME_ADMISSION_PROOF_OPERATION
            | REVOKE_ADMISSION_PROOF_OPERATION
            | ATOMIC_ADMIT_AUTHORIZE_OPERATION
            | ATOMIC_ADMIT_COMPLETE_OPERATION
            | BEGIN_NODE_REMOVAL_OPERATION
            | REVOKE_CURRENT_NODE_IDENTITIES_OPERATION
            | COMPLETE_NODE_REMOVAL_OPERATION => match request.operation.as_str() {
                ATOMIC_ADMIT_AUTHORIZE_OPERATION | ATOMIC_ADMIT_COMPLETE_OPERATION => {
                    let cmd: AtomicAdmissionCommand = serde_json::from_slice(&request.payload)?;
                    anyhow::ensure!(
                        request.service_id.eq_ignore_ascii_case(&cmd.proof_nonce)
                            && cmd.target_node_id > 1
                            && cmd.generation > 0
                            && !cmd.address.trim().is_empty(),
                        "invalid atomic admission command in projection"
                    );
                    self.node_identities.push((index, request));
                }
                CONSUME_ADMISSION_PROOF_OPERATION | REVOKE_ADMISSION_PROOF_OPERATION => {
                    anyhow::ensure!(
                        request.service_id.len() >= 16
                            && request.service_id.len() <= 128
                            && request.service_id.bytes().all(|b| b.is_ascii_hexdigit()),
                        "invalid admission proof nonce in projection"
                    );
                    let _record: AdmissionProofRecord = serde_json::from_slice(&request.payload)?;
                    self.admission_proofs
                        .insert(request.service_id.clone(), (index, request));
                }
                AUTHORIZE_ADMISSION_ISSUER_OPERATION | REVOKE_ADMISSION_ISSUER_OPERATION => {
                    let node_id = request.service_id.parse::<u64>()?;
                    anyhow::ensure!(node_id > 0, "invalid admission issuer node ID");
                    self.node_identities.push((index, request));
                }
                BEGIN_NODE_ADMISSION_OPERATION
                | COMPLETE_NODE_ADMISSION_OPERATION
                | ABORT_NODE_ADMISSION_OPERATION => {
                    let node_id = request.service_id.parse::<u64>()?;
                    anyhow::ensure!(node_id > 1, "invalid admission barrier node ID");
                    let barrier: NodeAdmissionBarrier = serde_json::from_slice(&request.payload)?;
                    anyhow::ensure!(
                        barrier.generation > 0 && !barrier.address.trim().is_empty(),
                        "invalid admission barrier payload"
                    );
                    match request.operation.as_str() {
                        BEGIN_NODE_ADMISSION_OPERATION => {
                            self.admission_barriers.insert(node_id, (index, request));
                        }
                        COMPLETE_NODE_ADMISSION_OPERATION => {
                            self.admission_barriers.remove(&node_id);
                            self.node_identities.push((index, request));
                        }
                        ABORT_NODE_ADMISSION_OPERATION => {
                            self.admission_barriers.remove(&node_id);
                            self.node_identities.push((index, request));
                        }
                        _ => unreachable!(),
                    }
                }
                _ => {
                    let node_id = request.service_id.parse::<u64>()?;
                    anyhow::ensure!(node_id > 0, "invalid node identity ID");
                    if request.operation == RECORD_NODE_CERTIFICATE_OPERATION {
                        anyhow::ensure!(
                            node_id > 1,
                            "invalid non-founder certificate node identity ID"
                        );
                        let record: NodeIdentityCertificate =
                            serde_json::from_slice(&request.payload)?;
                        crate::certs::validate_issued_node_certificate(
                            &record.cert_pem,
                            node_id,
                            record.generation,
                            &record.public_key_sha256,
                        )?;
                    } else if !is_node_removal_op(&request.operation) {
                        let transition: NodeIdentityTransition =
                            serde_json::from_slice(&request.payload)?;
                        validate_identity_transition(&transition)?;
                    }
                    self.node_identities.push((index, request));
                }
            },
            other => {
                anyhow::bail!("unsupported snapshot projection operation: {other}");
            }
        }
        Ok(())
    }

    fn clear_completed_membership_barriers(&mut self, member_node_ids: &[u64]) {
        for node_id in member_node_ids {
            self.admission_barriers.remove(node_id);
        }
    }

    fn finish(self) -> Vec<(u64, RaftRequest)> {
        let mut entries = self.services.into_values().collect::<Vec<_>>();
        entries.extend(self.singleton.into_values());
        entries.extend(self.placements);
        entries.extend(self.node_identities);
        entries.extend(self.admission_barriers.into_values());
        entries.extend(self.admission_issuers.into_values());
        entries.extend(self.admission_proofs.into_values());
        entries.sort_by_key(|(index, _)| *index);
        entries
    }
}

struct LogStoreInner {
    conn: Connection,
    entries: Vec<E>,
    last_purged: Option<LE>,
    committed: Option<LE>,
    _inode_lease: Arc<sparrow_core::secure_fs::SqliteInodeLease>,
}

#[derive(Clone)]
pub struct StoredRaftLog {
    inner: Arc<Mutex<LogStoreInner>>,
}

impl StoredRaftLog {
    pub(crate) fn weak_lease(&self) -> std::sync::Weak<sparrow_core::secure_fs::SqliteInodeLease> {
        Arc::downgrade(&self.inner.lock().unwrap()._inode_lease)
    }

    pub fn new(path: &str) -> anyhow::Result<Self> {
        let db_path = std::path::Path::new(path);
        let secured = sparrow_core::secure_fs::open_secured_sqlite_connection(db_path, |conn| {
            conn.execute_batch(
                "PRAGMA journal_mode=WAL;
                 PRAGMA synchronous=FULL;
                 CREATE TABLE IF NOT EXISTS raft_hard_state (
                     id INTEGER PRIMARY KEY CHECK (id = 1),
                     term INTEGER NOT NULL DEFAULT 0,
                     node_id INTEGER NOT NULL DEFAULT 0,
                     committed INTEGER NOT NULL DEFAULT 0
                 );
                 INSERT OR IGNORE INTO raft_hard_state (id, term, node_id, committed) VALUES (1, 0, 0, 0);
                 CREATE TABLE IF NOT EXISTS raft_committed (
                     id INTEGER PRIMARY KEY CHECK (id = 1),
                     log_index INTEGER
                 );
                 INSERT OR IGNORE INTO raft_committed (id, log_index) VALUES (1, NULL);
                 CREATE TABLE IF NOT EXISTS raft_log_entries (
                     log_index INTEGER PRIMARY KEY,
                     entry_json TEXT NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS raft_log_meta (
                     id INTEGER PRIMARY KEY CHECK (id = 1),
                     last_purged_json TEXT,
                     committed_json TEXT
                 );
                 INSERT OR IGNORE INTO raft_log_meta (id, last_purged_json, committed_json) VALUES (1, NULL, NULL);",
            )?;
            Ok(())
        })?;
        let conn = secured.conn;
        let inode_lease = Arc::new(secured.lease);

        let (last_purged_json, committed_json): (Option<String>, Option<String>) = conn.query_row(
            "SELECT last_purged_json, committed_json FROM raft_log_meta WHERE id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let last_purged: Option<LE> = last_purged_json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|error| anyhow::anyhow!("corrupted Raft last_purged metadata: {error}"))?;
        let committed_from_meta: Option<LE> = committed_json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|error| anyhow::anyhow!("corrupted Raft committed metadata: {error}"))?;
        let legacy_committed_index: Option<i64> = conn.query_row(
            "SELECT log_index FROM raft_committed WHERE id = 1",
            [],
            |row| row.get(0),
        )?;

        let mut entries: Vec<E> = Vec::new();
        {
            let mut stmt = conn.prepare(
                "SELECT log_index, entry_json FROM raft_log_entries ORDER BY log_index ASC",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })?;
            for row in rows {
                let (raw_index, entry_json) = row?;
                let row_index = u64::try_from(raw_index).map_err(|_| {
                    anyhow::anyhow!("negative Raft log index {raw_index} in storage")
                })?;
                let entry: E = serde_json::from_str(&entry_json).map_err(|error| {
                    anyhow::anyhow!("corrupted Raft log entry at index {row_index}: {error}")
                })?;
                anyhow::ensure!(
                    entry.index() == row_index,
                    "Raft log entry index mismatch: row has {row_index}, payload has {}",
                    entry.index()
                );
                if let Some(prev) = entries.last() {
                    anyhow::ensure!(
                        entry.index() == prev.index() + 1,
                        "non-contiguous Raft log: expected index {}, found {}",
                        prev.index() + 1,
                        entry.index()
                    );
                } else if let Some(purged) = last_purged {
                    anyhow::ensure!(
                        entry.index() == purged.index + 1,
                        "Raft log does not immediately follow last_purged index {}: first entry is {}",
                        purged.index,
                        entry.index()
                    );
                }
                entries.push(entry);
            }
        }

        let committed = Self::validate_recovered_committed(
            committed_from_meta,
            legacy_committed_index,
            last_purged,
            &entries,
        )?;

        Ok(Self {
            inner: Arc::new(Mutex::new(LogStoreInner {
                conn,
                entries,
                last_purged,
                committed,
                _inode_lease: inode_lease,
            })),
        })
    }

    fn validate_recovered_committed(
        committed_from_meta: Option<LE>,
        legacy_committed_index: Option<i64>,
        last_purged: Option<LE>,
        entries: &[E],
    ) -> anyhow::Result<Option<LE>> {
        let max_log_index = entries
            .last()
            .map(|e| e.index())
            .or_else(|| last_purged.map(|p| p.index));

        if let Some(committed) = committed_from_meta {
            let Some(max_idx) = max_log_index else {
                anyhow::bail!(
                    "persisted Raft committed index {} has no recovered log entries or purge marker; refusing to start with empty log",
                    committed.index
                );
            };
            anyhow::ensure!(
                committed.index <= max_idx,
                "persisted Raft committed index {} exceeds recovered log tail {max_idx}; refusing to start with truncated log",
                committed.index
            );
            if let Some(first) = entries.first() {
                if committed.index >= first.index() {
                    let offset = (committed.index - first.index()) as usize;
                    let entry_id = entries[offset].log_id();
                    anyhow::ensure!(
                        entry_id == committed,
                        "persisted Raft committed log_id {committed:?} does not match stored entry {entry_id:?}"
                    );
                } else if let Some(purged) = last_purged {
                    if committed.index == purged.index {
                        anyhow::ensure!(
                            committed == purged,
                            "persisted Raft committed log_id {committed:?} does not match last_purged {purged:?}"
                        );
                    }
                }
            } else if let Some(purged) = last_purged {
                if committed.index == purged.index {
                    anyhow::ensure!(
                        committed == purged,
                        "persisted Raft committed log_id {committed:?} does not match last_purged {purged:?}"
                    );
                }
            }
            return Ok(Some(committed));
        }

        if let Some(raw_legacy_idx) = legacy_committed_index {
            let legacy_idx = u64::try_from(raw_legacy_idx).map_err(|_| {
                anyhow::anyhow!("negative legacy Raft committed index {raw_legacy_idx}")
            })?;
            if let Some(first) = entries.first() {
                if legacy_idx >= first.index()
                    && (legacy_idx - first.index()) < entries.len() as u64
                {
                    let log_id = entries[(legacy_idx - first.index()) as usize].log_id();
                    return Ok(Some(log_id));
                }
            }
            if let Some(purged) = last_purged {
                if legacy_idx == purged.index {
                    return Ok(Some(purged));
                }
            }
            anyhow::bail!(
                "legacy or truncated Raft log DB: committed index {legacy_idx} has no persisted log entries; refusing to start with empty log"
            );
        }

        Ok(None)
    }

    fn lock_inner(&self) -> Result<std::sync::MutexGuard<'_, LogStoreInner>, io::Error> {
        self.inner
            .lock()
            .map_err(|_| io::Error::other("Raft log store lock poisoned"))
    }

    fn append_entries_durable(&self, batch: Vec<E>) -> Result<(), io::Error> {
        if batch.is_empty() {
            return Ok(());
        }

        for pair in batch.windows(2) {
            if pair[1].index() != pair[0].index() + 1 {
                return Err(io::Error::other(format!(
                    "non-contiguous Raft append batch: {} followed by {}",
                    pair[0].index(),
                    pair[1].index()
                )));
            }
        }

        let mut inner = self.lock_inner()?;
        // Skip any leading entries that are already persisted with the exact same LogId.
        let mut batch = batch;
        if let Some(first_existing) = inner.entries.first() {
            let base = first_existing.index();
            let mut skip = 0usize;
            for entry in &batch {
                let idx = entry.index();
                if idx < base {
                    break;
                }
                let offset = (idx - base) as usize;
                if let Some(existing) = inner.entries.get(offset) {
                    if existing.log_id() == entry.log_id() {
                        skip += 1;
                        continue;
                    }
                }
                break;
            }
            if skip > 0 {
                batch.drain(0..skip);
                if batch.is_empty() {
                    return Ok(());
                }
            }
        }
        let first_idx = batch[0].index();

        if let Some(purged) = inner.last_purged {
            if first_idx <= purged.index {
                return Err(io::Error::other(format!(
                    "cannot append Raft entry at index {first_idx} <= last_purged {}",
                    purged.index
                )));
            }
        }
        if let Some(committed) = inner.committed {
            if first_idx <= committed.index {
                return Err(io::Error::other(format!(
                    "cannot overwrite committed Raft entry at index {first_idx} <= committed {}",
                    committed.index
                )));
            }
        }

        let overlap = if let Some(last) = inner.entries.last() {
            let expected_next = last.index() + 1;
            if first_idx > expected_next {
                return Err(io::Error::other(format!(
                    "gap in Raft log append: expected index {expected_next}, got {first_idx}"
                )));
            }
            first_idx <= last.index()
        } else {
            if let Some(purged) = inner.last_purged {
                if first_idx != purged.index + 1 {
                    return Err(io::Error::other(format!(
                        "gap after purged Raft log: expected index {}, got {first_idx}",
                        purged.index + 1
                    )));
                }
            }
            false
        };

        let serialized: Vec<(i64, String)> = batch
            .iter()
            .map(|entry| {
                let idx = i64::try_from(entry.index()).map_err(io::Error::other)?;
                let json = serde_json::to_string(entry).map_err(io::Error::other)?;
                Ok((idx, json))
            })
            .collect::<Result<_, io::Error>>()?;

        {
            let tx = inner.conn.transaction().map_err(io::Error::other)?;
            if overlap {
                let cut = i64::try_from(first_idx).map_err(io::Error::other)?;
                tx.execute("DELETE FROM raft_log_entries WHERE log_index >= ?1", [cut])
                    .map_err(io::Error::other)?;
            }
            {
                let mut stmt = tx
                    .prepare("INSERT INTO raft_log_entries (log_index, entry_json) VALUES (?1, ?2)")
                    .map_err(io::Error::other)?;
                for (idx, json) in &serialized {
                    stmt.execute(params![idx, json]).map_err(io::Error::other)?;
                }
            }
            tx.commit().map_err(io::Error::other)?;
        }

        if overlap {
            inner.entries.retain(|entry| entry.index() < first_idx);
        }
        inner.entries.extend(batch);
        Ok(())
    }
}

impl RaftLogReader<C> for StoredRaftLog {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + fmt::Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<E>, io::Error> {
        let inner = self.lock_inner()?;
        let entries = &inner.entries;
        let Some(first) = entries.first() else {
            return Ok(Vec::new());
        };
        let base = first.index();
        let len = entries.len() as u64;

        let raw_start = match range.start_bound() {
            std::ops::Bound::Included(s) => *s,
            std::ops::Bound::Excluded(s) => s.saturating_add(1),
            std::ops::Bound::Unbounded => base,
        };
        let raw_end = match range.end_bound() {
            std::ops::Bound::Included(e) => e.saturating_add(1),
            std::ops::Bound::Excluded(e) => *e,
            std::ops::Bound::Unbounded => base + len,
        };
        if raw_end <= raw_start || raw_end <= base {
            return Ok(Vec::new());
        }
        let start = raw_start.saturating_sub(base) as usize;
        let end = (raw_end.saturating_sub(base) as usize).min(entries.len());
        if start >= end || start >= entries.len() {
            return Ok(Vec::new());
        }
        Ok(entries[start..end].to_vec())
    }

    async fn read_vote(&mut self) -> Result<Option<VO>, io::Error> {
        let inner = self.lock_inner()?;
        let mut stmt = inner
            .conn
            .prepare("SELECT term, node_id, committed FROM raft_hard_state WHERE id = 1")
            .map_err(io::Error::other)?;

        let result: Result<(i64, i64, i32), _> =
            stmt.query_row([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)));

        match result {
            Ok((term, node_id, committed)) => {
                let term = u64::try_from(term).map_err(io::Error::other)?;
                let node_id = u64::try_from(node_id).map_err(io::Error::other)?;
                if committed != 0 {
                    Ok(Some(VO::new_committed(term, node_id)))
                } else {
                    Ok(Some(VO::new(term, node_id)))
                }
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(io::Error::other(e)),
        }
    }
}

impl RaftLogStorage<C> for StoredRaftLog {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<C>, io::Error> {
        let inner = self.lock_inner()?;
        let last_purged_log_id = inner.last_purged;
        let last_log_id = inner
            .entries
            .last()
            .map(|e| e.log_id())
            .or(last_purged_log_id);

        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VO) -> Result<(), io::Error> {
        let inner = self.lock_inner()?;
        let term = i64::try_from(vote.leader_id().term).map_err(io::Error::other)?;
        let node_id = i64::try_from(vote.leader_id().node_id).map_err(io::Error::other)?;
        let committed: i32 = if vote.is_committed() { 1 } else { 0 };
        inner
            .conn
            .execute(
                "UPDATE raft_hard_state SET term = ?1, node_id = ?2, committed = ?3 WHERE id = 1",
                params![term, node_id, committed],
            )
            .map_err(io::Error::other)?;
        Ok(())
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = E> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let batch: Vec<E> = entries.into_iter().collect();
        self.append_entries_durable(batch)?;
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LE>) -> Result<(), io::Error> {
        let mut inner = self.lock_inner()?;
        if let Some(committed) = inner.committed {
            let truncated_below_committed = match last_log_id {
                Some(lid) => lid.index < committed.index,
                None => true,
            };
            if truncated_below_committed {
                return Err(io::Error::other(format!(
                    "refusing to truncate Raft log below committed index {}",
                    committed.index
                )));
            }
        }

        {
            let tx = inner.conn.transaction().map_err(io::Error::other)?;
            match last_log_id {
                Some(ref lid) => {
                    let idx = i64::try_from(lid.index).map_err(io::Error::other)?;
                    tx.execute("DELETE FROM raft_log_entries WHERE log_index > ?1", [idx])
                        .map_err(io::Error::other)?;
                }
                None => {
                    tx.execute("DELETE FROM raft_log_entries", [])
                        .map_err(io::Error::other)?;
                }
            }
            tx.commit().map_err(io::Error::other)?;
        }

        match last_log_id {
            Some(ref lid) => inner.entries.retain(|entry| entry.index() <= lid.index),
            None => inner.entries.clear(),
        }
        Ok(())
    }

    async fn purge(&mut self, log_id: LE) -> Result<(), io::Error> {
        let mut inner = self.lock_inner()?;
        if let Some(existing) = inner.last_purged {
            if log_id.index < existing.index {
                return Err(io::Error::other(format!(
                    "cannot regress Raft last_purged from {} to {}",
                    existing.index, log_id.index
                )));
            }
        }
        let purge_idx = i64::try_from(log_id.index).map_err(io::Error::other)?;
        let purged_json = serde_json::to_string(&log_id).map_err(io::Error::other)?;

        {
            let tx = inner.conn.transaction().map_err(io::Error::other)?;
            tx.execute(
                "DELETE FROM raft_log_entries WHERE log_index <= ?1",
                [purge_idx],
            )
            .map_err(io::Error::other)?;
            tx.execute(
                "UPDATE raft_log_meta SET last_purged_json = ?1 WHERE id = 1",
                [&purged_json],
            )
            .map_err(io::Error::other)?;
            tx.commit().map_err(io::Error::other)?;
        }

        inner.entries.retain(|entry| entry.index() > log_id.index);
        inner.last_purged = Some(log_id);
        Ok(())
    }

    async fn save_committed(&mut self, committed: Option<LE>) -> Result<(), io::Error> {
        let mut inner = self.lock_inner()?;
        let committed_json = committed
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(io::Error::other)?;
        let idx = committed
            .map(|lid| i64::try_from(lid.index))
            .transpose()
            .map_err(io::Error::other)?;

        {
            let tx = inner.conn.transaction().map_err(io::Error::other)?;
            tx.execute(
                "UPDATE raft_log_meta SET committed_json = ?1 WHERE id = 1",
                params![committed_json],
            )
            .map_err(io::Error::other)?;
            tx.execute(
                "UPDATE raft_committed SET log_index = ?1 WHERE id = 1",
                params![idx],
            )
            .map_err(io::Error::other)?;
            tx.commit().map_err(io::Error::other)?;
        }

        inner.committed = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LE>, io::Error> {
        let inner = self.lock_inner()?;
        Ok(inner.committed)
    }
}

const SM_SCHEMA_SQL: &str = "
    CREATE TABLE IF NOT EXISTS raft_sm_state (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        last_applied_term INTEGER,
        last_applied_idx INTEGER,
        last_applied_leader_node_id INTEGER,
        last_membership_json TEXT,
        founder_bootstrap_completed INTEGER NOT NULL DEFAULT 0,
        active_snapshot_sha256 TEXT
    );
    INSERT OR IGNORE INTO raft_sm_state (id) VALUES (1);
    CREATE TABLE IF NOT EXISTS raft_applied_commands (
        log_index INTEGER PRIMARY KEY,
        request_json TEXT NOT NULL,
        business_result INTEGER NOT NULL DEFAULT 1
    );
    CREATE TABLE IF NOT EXISTS raft_consumed_join_credentials (
        node_id INTEGER PRIMARY KEY,
        log_index INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS raft_node_identities (
        node_id INTEGER NOT NULL,
        generation INTEGER NOT NULL,
        public_key_sha256 TEXT NOT NULL,
        certificate_pem TEXT,
        state TEXT NOT NULL CHECK (state IN ('authorized','active','revoked')),
        PRIMARY KEY(node_id, generation)
    );
    CREATE TABLE IF NOT EXISTS raft_node_removals (
        node_id INTEGER PRIMARY KEY,
        state TEXT NOT NULL CHECK (state IN ('removing'))
    );
    CREATE TABLE IF NOT EXISTS raft_node_admissions (
        node_id INTEGER PRIMARY KEY,
        generation INTEGER NOT NULL,
        address TEXT NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('admitting'))
    );
    CREATE TABLE IF NOT EXISTS raft_admission_issuers (
        node_id INTEGER PRIMARY KEY
    );
    CREATE TABLE IF NOT EXISTS raft_admission_proofs (
        proof_nonce TEXT PRIMARY KEY,
        operation TEXT NOT NULL,
        issuer_node_id INTEGER NOT NULL,
        issuer_generation INTEGER NOT NULL DEFAULT 0,
        issuer_public_key_sha256 TEXT NOT NULL DEFAULT '',
        target_node_id INTEGER NOT NULL,
        generation INTEGER NOT NULL,
        approved_fingerprint TEXT NOT NULL DEFAULT '',
        csr_sha256 TEXT NOT NULL,
        address TEXT NOT NULL,
        expires_at_unix INTEGER NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('used','revoked')),
        phase TEXT NOT NULL DEFAULT 'used' CHECK (phase IN ('used','authorized','activated','completed','revoked')),
        result_certificate_pem TEXT,
        recorded_at_unix INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS raft_admission_audit (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        log_index INTEGER NOT NULL,
        event_type TEXT NOT NULL,
        issuer_node_id INTEGER NOT NULL,
        target_node_id INTEGER NOT NULL,
        generation INTEGER NOT NULL,
        proof_nonce TEXT NOT NULL,
        detail TEXT NOT NULL,
        recorded_at_unix INTEGER NOT NULL
    );";

fn clear_completed_membership_admissions_tx(
    tx: &rusqlite::Transaction<'_>,
    membership: &StoredM,
) -> anyhow::Result<()> {
    for (node_id, _) in membership.membership().nodes() {
        if let Ok(nid) = i64::try_from(*node_id) {
            tx.execute("DELETE FROM raft_node_admissions WHERE node_id=?1", [nid])?;
        }
    }
    Ok(())
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

fn apply_snapshot_projection_into_tx(
    tx: &rusqlite::Transaction<'_>,
    payload: &PersistedSnapshot,
    meta: &Smo,
    snapshot_sha256: Option<&str>,
    replace_cursor_and_compact: bool,
) -> anyhow::Result<()> {
    let checkpoint_index = meta.last_log_id.map(|id| id.index).unwrap_or(0);
    let checkpoint_i64 = i64::try_from(checkpoint_index)?;
    let membership_json = serde_json::to_string(&meta.last_membership)?;
    let bootstrap_flag = match payload.state.founder_bootstrap_phase {
        FounderBootstrapPhase::Pending => 0i64,
        FounderBootstrapPhase::Completed => 1i64,
    };

    tx.execute("DELETE FROM raft_node_identities", [])?;
    tx.execute("DELETE FROM raft_node_removals", [])?;
    tx.execute("DELETE FROM raft_node_admissions", [])?;
    tx.execute("DELETE FROM raft_admission_issuers", [])?;
    tx.execute("DELETE FROM raft_admission_proofs", [])?;
    if replace_cursor_and_compact {
        tx.execute("DELETE FROM raft_consumed_join_credentials", [])?;
    } else {
        tx.execute(
            "DELETE FROM raft_consumed_join_credentials WHERE log_index <= ?1",
            [checkpoint_i64],
        )?;
    }
    tx.execute(
        "UPDATE raft_sm_state SET founder_bootstrap_completed=?1 WHERE id=1",
        [bootstrap_flag],
    )?;

    for (index, request) in &payload.state.projection_requests {
        if is_node_identity_or_removal_op(&request.operation) {
            let applied = apply_identity_transition_tx(tx, request)?;
            anyhow::ensure!(
                applied,
                "snapshot projection contains rejected identity transition at index {index}"
            );
        }
        if request.operation == JOIN_CREDENTIAL_CONSUME_OPERATION {
            let node_id = request.service_id.parse::<i64>()?;
            anyhow::ensure!(
                node_id > 1,
                "snapshot projection contains invalid consumed join credential node ID"
            );
            tx.execute(
                "INSERT INTO raft_consumed_join_credentials(node_id, log_index) VALUES (?1, ?2)",
                params![node_id, i64::try_from((*index).min(checkpoint_index))?],
            )?;
        }
    }

    if let Some(sha256) = snapshot_sha256 {
        tx.execute(
            "UPDATE raft_sm_state SET active_snapshot_sha256=?1 WHERE id=1",
            [sha256],
        )?;
    }
    clear_completed_membership_admissions_tx(tx, &meta.last_membership)?;

    if replace_cursor_and_compact {
        if let Some(log_id) = meta.last_log_id {
            tx.execute(
                "UPDATE raft_sm_state SET last_applied_term=?1,last_applied_idx=?2,last_applied_leader_node_id=?3,last_membership_json=?4 WHERE id=1",
                params![
                    i64::try_from(log_id.committed_leader_id().term)?,
                    i64::try_from(log_id.index)?,
                    i64::try_from(log_id.committed_leader_id().node_id)?,
                    membership_json
                ],
            )?;
            tx.execute(
                "DELETE FROM raft_applied_commands WHERE log_index <= ?1",
                [i64::try_from(log_id.index)?],
            )?;
        } else {
            tx.execute(
                "UPDATE raft_sm_state SET last_applied_term=NULL,last_applied_idx=NULL,last_applied_leader_node_id=NULL,last_membership_json=?1 WHERE id=1",
                [membership_json],
            )?;
            tx.execute("DELETE FROM raft_applied_commands", [])?;
        }
    }

    Ok(())
}

fn validate_snapshot_semantically(payload: &PersistedSnapshot, meta: &Smo) -> anyhow::Result<()> {
    anyhow::ensure!(
        snapshot_metadata_matches(&payload.meta, meta),
        "snapshot payload metadata does not match Raft snapshot metadata"
    );
    match meta.last_log_id {
        Some(log_id) => {
            anyhow::ensure!(
                payload.state.last_applied_index == log_id.index
                    && payload.state.last_applied_term == log_id.committed_leader_id().term
                    && payload.state.last_applied_leader_node_id
                        == log_id.committed_leader_id().node_id,
                "snapshot state cursor does not match snapshot metadata"
            );
        }
        None => {
            anyhow::ensure!(
                payload.state.last_applied_index == 0
                    && payload.state.last_applied_term == 0
                    && payload.state.last_applied_leader_node_id == 0
                    && payload.state.projection_requests.is_empty(),
                "empty snapshot metadata cannot carry applied cursor or projection state"
            );
        }
    }
    let mut mem = Connection::open_in_memory()?;
    mem.execute_batch(SM_SCHEMA_SQL)?;
    let tx = mem.transaction()?;
    apply_snapshot_projection_into_tx(&tx, payload, meta, None, true)?;
    tx.rollback()?;
    let checkpoint_index = meta.last_log_id.map(|id| id.index).unwrap_or(0);
    let app_projection = payload
        .state
        .projection_requests
        .iter()
        .filter(|(_, request)| !INTERNAL_RAFT_OPERATIONS.contains(&request.operation.as_str()))
        .map(|(index, request)| {
            (
                *index,
                sparrow_core::state::ProjectionRequest {
                    service_id: request.service_id.clone(),
                    operation: request.operation.clone(),
                    payload: request.payload.clone(),
                },
            )
        })
        .collect::<Vec<_>>();
    let consumer_probe = sparrow_core::state::StateStore::new(":memory:")?;
    consumer_probe.restore_raft_projection(checkpoint_index, &app_projection)?;
    Ok(())
}

enum DiskSnapshotRecovery {
    None {
        remove_stale_next: bool,
    },
    UseCurrent {
        bytes: Vec<u8>,
        payload: PersistedSnapshot,
        sha256: String,
        remove_stale_next: bool,
    },
    PromoteNext {
        bytes: Vec<u8>,
        payload: PersistedSnapshot,
        sha256: String,
    },
}

struct PreflightState {
    db_exists: bool,
    empty_db_file: bool,
    add_membership_column: bool,
    add_bootstrap_column: bool,
    add_result_column: bool,
    add_certificate_column: bool,
    add_active_snapshot_column: bool,
    recovery: DiskSnapshotRecovery,
}

fn read_snapshot_file_readonly(path: &std::path::Path) -> anyhow::Result<Option<Vec<u8>>> {
    use std::io::Read;
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(anyhow::anyhow!(
                "inspect Raft snapshot {}: {error}",
                path.display()
            ))
        }
    };
    anyhow::ensure!(
        !meta.file_type().is_symlink() && meta.file_type().is_file(),
        "refusing non-regular Raft snapshot file {}",
        path.display()
    );
    let mut file = std::fs::File::open(path)?;
    let mut data = Vec::new();
    file.by_ref()
        .take((MAX_SNAPSHOT_BYTES + 1) as u64)
        .read_to_end(&mut data)?;
    anyhow::ensure!(
        data.len() <= MAX_SNAPSHOT_BYTES,
        "Raft snapshot exceeds 64 MiB safety limit"
    );
    Ok(Some(data))
}

fn sqlite_sidecar_exists(db_path: &std::path::Path, suffix: &str) -> anyhow::Result<bool> {
    let mut os = db_path.as_os_str().to_os_string();
    os.push(suffix);
    let sidecar = std::path::PathBuf::from(os);
    match std::fs::symlink_metadata(&sidecar) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(anyhow::anyhow!(
            "inspect SQLite sidecar {}: {error}",
            sidecar.display()
        )),
    }
}

fn sqlite_immutable_uri(db_path: &std::path::Path) -> anyhow::Result<String> {
    let abs = if db_path.is_absolute() {
        db_path.to_path_buf()
    } else {
        std::env::current_dir()?.join(db_path)
    };
    let raw = abs
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("non-UTF-8 SQLite path {}", abs.display()))?;
    let normalized = raw.replace('\\', "/");
    let mut encoded = String::with_capacity(normalized.len() + 24);
    encoded.push_str("file:");
    if normalized.starts_with('/') {
        encoded.push_str("//");
    } else {
        encoded.push_str("///");
    }
    for ch in normalized.chars() {
        match ch {
            '%' => encoded.push_str("%25"),
            '?' => encoded.push_str("%3F"),
            '#' => encoded.push_str("%23"),
            _ => encoded.push(ch),
        }
    }
    encoded.push_str("?immutable=1");
    Ok(encoded)
}

struct TempInspectDir(std::path::PathBuf);

impl Drop for TempInspectDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct ReadonlyInspectDb {
    conn: Connection,
    _temp_dir: Option<TempInspectDir>,
}

impl std::ops::Deref for ReadonlyInspectDb {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        &self.conn
    }
}

static PREFLIGHT_INSPECT_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn open_sqlite_readonly_no_side_effects(
    db_path: &std::path::Path,
) -> anyhow::Result<ReadonlyInspectDb> {
    use rusqlite::OpenFlags;
    let wal_exists = sqlite_sidecar_exists(db_path, "-wal")?;
    let journal_exists = sqlite_sidecar_exists(db_path, "-journal")?;
    let shm_exists = sqlite_sidecar_exists(db_path, "-shm")?;
    if !wal_exists && !journal_exists && !shm_exists {
        let uri = sqlite_immutable_uri(db_path)?;
        let conn = Connection::open_with_flags(
            uri,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
        )?;
        return Ok(ReadonlyInspectDb {
            conn,
            _temp_dir: None,
        });
    }

    // Isolate inspection when WAL or rollback sidecars exist so SQLite never
    // creates/modifies `-shm`, `-wal`, or file permissions in the source dir.
    let seq = PREFLIGHT_INSPECT_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(io::Error::other)?
        .as_nanos();
    let inspect_dir = std::env::temp_dir().join(format!(
        "sparrow-sm-inspect-{}-{nonce}-{seq}",
        std::process::id()
    ));
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&inspect_dir)?;
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir(&inspect_dir)?;
    }
    let temp_guard = TempInspectDir(inspect_dir.clone());

    let copy_single_link_readonly =
        |src: &std::path::Path, dst: &std::path::Path| -> anyhow::Result<()> {
            let mut src_file = sparrow_core::secure_fs::open_regular_single_link_readonly(src)?;
            let mut dst_file = sparrow_core::secure_fs::create_private_file_new(dst)?;
            std::io::copy(&mut src_file, &mut dst_file)?;
            Ok(())
        };

    let db_name = db_path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| {
            anyhow::anyhow!("invalid Raft state-machine DB path {}", db_path.display())
        })?;
    let temp_db = inspect_dir.join(db_name);
    copy_single_link_readonly(db_path, &temp_db)?;

    for suffix in ["-wal", "-journal", "-shm"] {
        let mut src_os = db_path.as_os_str().to_os_string();
        src_os.push(suffix);
        let src_sidecar = std::path::PathBuf::from(src_os);
        let mut dst_os = temp_db.as_os_str().to_os_string();
        dst_os.push(suffix);
        let dst_sidecar = std::path::PathBuf::from(dst_os);
        match copy_single_link_readonly(&src_sidecar, &dst_sidecar) {
            Ok(()) => {}
            Err(error)
                if error.chain().any(|cause| {
                    cause
                        .downcast_ref::<io::Error>()
                        .is_some_and(|e| e.kind() == io::ErrorKind::NotFound)
                }) => {}
            Err(error) => {
                return Err(anyhow::anyhow!(
                    "inspect SQLite sidecar {}: {error}",
                    src_sidecar.display()
                ));
            }
        }
    }

    let conn = Connection::open(&temp_db)?;
    Ok(ReadonlyInspectDb {
        conn,
        _temp_dir: Some(temp_guard),
    })
}

fn table_columns_readonly(
    conn: &Connection,
    table: &str,
) -> anyhow::Result<std::collections::HashSet<String>> {
    let mut stmt = conn.prepare(&format!("SELECT name FROM pragma_table_info('{table}')"))?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
    let mut cols = std::collections::HashSet::new();
    for col in rows {
        cols.insert(col?);
    }
    Ok(cols)
}

fn preflight_existing_state_machine(
    db_path: &std::path::Path,
    snapshot_dir: &std::path::Path,
) -> anyhow::Result<PreflightState> {
    let (bin_bytes, next_bytes) = match std::fs::symlink_metadata(snapshot_dir) {
        Ok(meta) => {
            anyhow::ensure!(
                !meta.file_type().is_symlink() && meta.is_dir(),
                "snapshot directory {} is not a regular directory",
                snapshot_dir.display()
            );
            (
                read_snapshot_file_readonly(&snapshot_dir.join("snapshot.bin"))?,
                read_snapshot_file_readonly(&snapshot_dir.join("snapshot.next.bin"))?,
            )
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => (None, None),
        Err(error) => {
            return Err(anyhow::anyhow!(
                "inspect Raft snapshot directory {}: {error}",
                snapshot_dir.display()
            ));
        }
    };

    let mut db_exists = false;
    let mut empty_db_file = false;
    let mut add_membership_column = false;
    let mut add_bootstrap_column = false;
    let mut add_result_column = false;
    let mut add_certificate_column = false;
    let mut add_active_snapshot_column = false;
    let mut active_sha: Option<String> = None;

    match std::fs::symlink_metadata(db_path) {
        Ok(meta) => {
            anyhow::ensure!(
                !meta.file_type().is_symlink() && meta.file_type().is_file(),
                "refusing non-regular Raft state-machine DB {}",
                db_path.display()
            );
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                anyhow::ensure!(
                    meta.nlink() <= 1,
                    "refusing hardlinked Raft state-machine DB {} (nlink={})",
                    db_path.display(),
                    meta.nlink()
                );
            }
            db_exists = true;
            if meta.len() == 0 {
                empty_db_file = true;
            } else {
                let conn = open_sqlite_readonly_no_side_effects(db_path)?;
                let mut tables = std::collections::HashSet::new();
                {
                    let mut stmt =
                        conn.prepare("SELECT name FROM sqlite_master WHERE type='table'")?;
                    let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
                    for name in rows {
                        tables.insert(name?);
                    }
                }
                if tables.is_empty() {
                    empty_db_file = true;
                } else {
                    let has_sm_state = tables.contains("raft_sm_state");
                    let has_applied = tables.contains("raft_applied_commands");
                    let has_identities = tables.contains("raft_node_identities");
                    let has_removals = tables.contains("raft_node_removals");
                    let has_consumed = tables.contains("raft_consumed_join_credentials");
                    anyhow::ensure!(
                        has_sm_state && has_applied && has_identities && has_removals && has_consumed,
                        "unsupported legacy Raft state-machine schema without replicated identity/membership state; offline migration is required"
                    );

                    let sm_cols = table_columns_readonly(&conn, "raft_sm_state")?;
                    anyhow::ensure!(
                        sm_cols.contains("last_membership_json") && sm_cols.contains("founder_bootstrap_completed"),
                        "unsupported legacy Raft state-machine schema in raft_sm_state; offline migration is required"
                    );
                    add_active_snapshot_column = !sm_cols.contains("active_snapshot_sha256");

                    let applied_cols = table_columns_readonly(&conn, "raft_applied_commands")?;
                    if !applied_cols.contains("business_result") {
                        let historical_rows: i64 = conn.query_row(
                            "SELECT COUNT(*) FROM raft_applied_commands",
                            [],
                            |row| row.get(0),
                        )?;
                        anyhow::ensure!(
                            historical_rows == 0,
                            "legacy Raft replay journal in raft_applied_commands lacks business_result and contains {historical_rows} historical rows; refusing ambiguous DEFAULT 1 assumption"
                        );
                        add_result_column = true;
                    }

                    let id_cols = table_columns_readonly(&conn, "raft_node_identities")?;
                    add_certificate_column = !id_cols.contains("certificate_pem");

                    if tables.contains("raft_admission_proofs") {
                        let proof_cols = table_columns_readonly(&conn, "raft_admission_proofs")?;
                        anyhow::ensure!(
                            proof_cols.contains("issuer_generation")
                                && proof_cols.contains("issuer_public_key_sha256")
                                && proof_cols.contains("approved_fingerprint")
                                && proof_cols.contains("phase")
                                && proof_cols.contains("result_certificate_pem"),
                            "unsupported legacy Raft state-machine schema in raft_admission_proofs; offline reset or compatible state is required"
                        );
                    }

                    if !add_active_snapshot_column {
                        active_sha = conn
                            .query_row(
                                "SELECT active_snapshot_sha256 FROM raft_sm_state WHERE id=1",
                                [],
                                |row| row.get::<_, Option<String>>(0),
                            )
                            .optional()?
                            .flatten();
                    }
                }
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            add_membership_column = false;
            add_bootstrap_column = false;
        }
        Err(error) => {
            return Err(anyhow::anyhow!(
                "inspect Raft state-machine DB {}: {error}",
                db_path.display()
            ));
        }
    }

    let snap_path = snapshot_dir.join("snapshot.bin");
    let next_path = snapshot_dir.join("snapshot.next.bin");
    let recovery = if let Some(expected_sha) = active_sha {
        let next_matches = next_bytes
            .as_deref()
            .is_some_and(|b| !b.is_empty() && sha256_hex(b) == expected_sha);
        if next_matches {
            let next = next_bytes.expect("checked staged snapshot presence");
            let payload = decode_snapshot(&next)?;
            validate_snapshot_semantically(&payload, &payload.meta)?;
            DiskSnapshotRecovery::PromoteNext {
                bytes: next,
                payload,
                sha256: expected_sha,
            }
        } else if let Some(bin) = bin_bytes {
            if bin.is_empty() {
                anyhow::bail!(
                    "snapshot {} is empty; refusing to start with lost projection state",
                    snap_path.display()
                );
            }
            let payload = decode_snapshot(&bin)?;
            validate_snapshot_semantically(&payload, &payload.meta)?;
            let bin_sha = sha256_hex(&bin);
            anyhow::ensure!(
                bin_sha == expected_sha,
                "committed Raft snapshot {} does not match {} (found {})",
                expected_sha,
                snap_path.display(),
                bin_sha
            );
            DiskSnapshotRecovery::UseCurrent {
                bytes: bin,
                payload,
                sha256: bin_sha,
                remove_stale_next: next_bytes.is_some(),
            }
        } else {
            anyhow::bail!(
                "committed Raft snapshot {expected_sha} is missing from {} and {}",
                snap_path.display(),
                next_path.display()
            );
        }
    } else if let Some(bin) = bin_bytes {
        if bin.is_empty() {
            anyhow::bail!(
                "snapshot {} is empty; refusing to start with lost projection state",
                snap_path.display()
            );
        }
        let payload = decode_snapshot(&bin)?;
        validate_snapshot_semantically(&payload, &payload.meta)?;
        let bin_sha = sha256_hex(&bin);
        DiskSnapshotRecovery::UseCurrent {
            bytes: bin,
            payload,
            sha256: bin_sha,
            remove_stale_next: next_bytes.is_some(),
        }
    } else {
        DiskSnapshotRecovery::None {
            remove_stale_next: next_bytes.is_some(),
        }
    };

    Ok(PreflightState {
        db_exists,
        empty_db_file,
        add_membership_column,
        add_bootstrap_column,
        add_result_column,
        add_certificate_column,
        add_active_snapshot_column,
        recovery,
    })
}

#[derive(Clone)]
pub struct StoredStateMachine {
    #[allow(dead_code)]
    db: Arc<Mutex<Connection>>,
    /// Serializes apply/install/get-snapshot with snapshot construction so its
    /// log cursor, membership, projection checkpoint, and bytes form one cut.
    snapshot_gate: Arc<tokio::sync::Mutex<()>>,
    last_applied: Arc<Mutex<Option<LE>>>,
    last_membership: Arc<Mutex<StoredM>>,
    snapshot_meta: Arc<Mutex<Option<Smo>>>,
    snapshot_data: Arc<Mutex<Option<Sdo>>>,
    projection_checkpoint: Arc<Mutex<Vec<(u64, RaftRequest)>>>,
    projection_checkpoint_index: Arc<Mutex<u64>>,
    snapshot_dir: String,
    install_stage_persister: SnapshotPersister,
    install_publish_persister: SnapshotPublisher,
    install_before_commit: BeforeCommitHook,
    install_post_commit_checkpoint: BeforeCommitHook,
    /// Subscriber queue for applied [`RaftRequest`]s.
    /// The leader's local applier drains this and mirrors each committed
    /// write into its own `StateStore`, closing the Raft→SQLite loop.
    /// Followers apply the same way via their own queue.
    applied_tx: tokio::sync::broadcast::Sender<RaftRequest>,
    _inode_lease: Arc<sparrow_core::secure_fs::SqliteInodeLease>,
}

fn founder_bootstrap_pin_allowed_in_db(
    db: &rusqlite::Connection,
    pin: Option<&crate::certs::TlsNodeIdentity>,
) -> anyhow::Result<bool> {
    let Some(pin) = pin else { return Ok(false) };
    if pin.node_id != 1 {
        return Ok(false);
    }
    let completed: i64 = db.query_row(
        "SELECT founder_bootstrap_completed FROM raft_sm_state WHERE id=1",
        [],
        |row| row.get(0),
    )?;
    if completed != 0 {
        return Ok(false);
    }
    let has_active_or_revoked_founder: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM raft_node_identities WHERE node_id=1 AND state IN ('active','revoked'))",
        [],
        |row| row.get(0),
    )?;
    if has_active_or_revoked_founder {
        return Ok(false);
    }
    let founder_removing: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM raft_node_removals WHERE node_id=1)",
        [],
        |row| row.get(0),
    )?;
    if founder_removing {
        return Ok(false);
    }
    let has_other_identities: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM raft_node_identities WHERE node_id > 1)",
        [],
        |row| row.get(0),
    )?;
    if has_other_identities {
        return Ok(false);
    }
    let pending_founder: Option<(i64, String)> = db.query_row(
        "SELECT generation, public_key_sha256 FROM raft_node_identities WHERE node_id=1 AND state='authorized' ORDER BY generation DESC LIMIT 1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional()?;
    Ok(match pending_founder {
        Some((generation, fingerprint)) => {
            u64::try_from(generation).is_ok_and(|g| g == pin.generation)
                && fingerprint.eq_ignore_ascii_case(&pin.public_key_sha256)
        }
        None => true,
    })
}

fn leader_bootstrap_pin_allowed_in_db(
    db: &rusqlite::Connection,
    pin: Option<&crate::certs::TlsNodeIdentity>,
) -> anyhow::Result<bool> {
    let Some(pin) = pin else { return Ok(false) };
    if pin.node_id <= 1 || pin.generation == 0 || pin.generation > i64::MAX as u64 {
        return Ok(false);
    }
    let node_id = i64::try_from(pin.node_id)?;
    let has_active_or_revoked: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM raft_node_identities WHERE node_id=?1 AND state IN ('active','revoked'))",
        [node_id],
        |row| row.get(0),
    )?;
    if has_active_or_revoked {
        return Ok(false);
    }
    let removing: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM raft_node_removals WHERE node_id=?1)",
        [node_id],
        |row| row.get(0),
    )?;
    if removing {
        return Ok(false);
    }
    let newer_generation: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM raft_node_identities WHERE node_id=?1 AND generation > ?2)",
        params![node_id, i64::try_from(pin.generation)?],
        |row| row.get(0),
    )?;
    if newer_generation {
        return Ok(false);
    }
    let pending_leader: Option<(i64, String)> = db.query_row(
        "SELECT generation, public_key_sha256 FROM raft_node_identities WHERE node_id=?1 AND state='authorized' ORDER BY generation DESC LIMIT 1",
        [node_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional()?;
    Ok(match pending_leader {
        Some((generation, fingerprint)) => {
            u64::try_from(generation).is_ok_and(|g| g == pin.generation)
                && fingerprint.eq_ignore_ascii_case(&pin.public_key_sha256)
        }
        None => true,
    })
}

impl StoredStateMachine {
    pub(crate) fn weak_lease(&self) -> std::sync::Weak<sparrow_core::secure_fs::SqliteInodeLease> {
        Arc::downgrade(&self._inode_lease)
    }

    pub fn has_applied_entries(&self) -> bool {
        self.last_applied.lock().unwrap().is_some()
    }

    pub fn new(path: &str, snapshot_dir: &str) -> anyhow::Result<Self> {
        let db_path = std::path::Path::new(path);
        let snap_dir_path = std::path::Path::new(snapshot_dir);
        let preflight = preflight_existing_state_machine(db_path, snap_dir_path)?;

        sparrow_core::secure_fs::ensure_private_directory(snap_dir_path)?;

        let recovered_snapshot: Option<(SO, PersistedSnapshot, String)> = match preflight.recovery {
            DiskSnapshotRecovery::PromoteNext {
                bytes,
                payload,
                sha256,
            } => {
                promote_staged_snapshot(snapshot_dir)?;
                sparrow_core::secure_fs::secure_existing_file(&snap_dir_path.join("snapshot.bin"))?;
                let snap = Snapshot {
                    meta: payload.meta.clone(),
                    snapshot: Cursor::new(bytes),
                };
                Some((snap, payload, sha256))
            }
            DiskSnapshotRecovery::UseCurrent {
                bytes,
                payload,
                sha256,
                remove_stale_next,
            } => {
                if remove_stale_next {
                    remove_staged_snapshot(snapshot_dir)?;
                }
                sparrow_core::secure_fs::secure_existing_file(&snap_dir_path.join("snapshot.bin"))?;
                let snap = Snapshot {
                    meta: payload.meta.clone(),
                    snapshot: Cursor::new(bytes),
                };
                Some((snap, payload, sha256))
            }
            DiskSnapshotRecovery::None { remove_stale_next } => {
                if remove_stale_next {
                    remove_staged_snapshot(snapshot_dir)?;
                }
                None
            }
        };

        let secured = sparrow_core::secure_fs::open_secured_sqlite_connection(db_path, |conn| {
            conn.execute_batch("PRAGMA journal_mode=WAL;")?;
            conn.execute_batch(SM_SCHEMA_SQL)?;
            if preflight.db_exists && !preflight.empty_db_file {
                if preflight.add_membership_column {
                    conn.execute(
                        "ALTER TABLE raft_sm_state ADD COLUMN last_membership_json TEXT",
                        [],
                    )?;
                }
                if preflight.add_bootstrap_column {
                    conn.execute(
                        "ALTER TABLE raft_sm_state ADD COLUMN founder_bootstrap_completed INTEGER NOT NULL DEFAULT 0",
                        [],
                    )?;
                }
                if preflight.add_active_snapshot_column {
                    conn.execute(
                        "ALTER TABLE raft_sm_state ADD COLUMN active_snapshot_sha256 TEXT",
                        [],
                    )?;
                }
                if preflight.add_result_column {
                    conn.execute(
                        "ALTER TABLE raft_applied_commands ADD COLUMN business_result INTEGER NOT NULL DEFAULT 1",
                        [],
                    )?;
                }
                if preflight.add_certificate_column {
                    conn.execute(
                        "ALTER TABLE raft_node_identities ADD COLUMN certificate_pem TEXT",
                        [],
                    )?;
                }
            }
            Ok(())
        })?;
        let mut conn = secured.conn;
        let inode_lease = Arc::new(secured.lease);

        let (snapshot, recovered, recovered_sha) = match recovered_snapshot {
            Some((snap, payload, sha)) => (Some(snap), Some(payload), Some(sha)),
            None => (None, None, None),
        };
        if let (Some(payload), Some(sha)) = (&recovered, recovered_sha.as_deref()) {
            let tx = conn.transaction()?;
            apply_snapshot_projection_into_tx(&tx, payload, &payload.meta, Some(sha), false)?;
            tx.commit()?;
        }

        // Rebuild identity state from the committed snapshot plus every
        // post-snapshot accepted replay record (or the full journal before the
        // first snapshot). Deterministic rejected commands (`business_result=0`)
        // remain in the journal only as applied-cursor records and must never
        // mutate security state.
        {
            let checkpoint = recovered
                .as_ref()
                .and_then(|p| p.meta.last_log_id.map(|id| id.index))
                .unwrap_or(0);
            let tx = conn.unchecked_transaction()?;
            let mut requests = Vec::new();
            {
                let mut stmt = tx.prepare("SELECT log_index,request_json FROM raft_applied_commands WHERE log_index>?1 AND business_result!=0 ORDER BY log_index")?;
                let rows = stmt.query_map([i64::try_from(checkpoint)?], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                })?;
                for row in rows {
                    requests.push(row?);
                }
            }
            if recovered.is_none() {
                tx.execute("DELETE FROM raft_node_identities", [])?;
                tx.execute("DELETE FROM raft_node_removals", [])?;
                tx.execute("DELETE FROM raft_node_admissions", [])?;
                tx.execute("DELETE FROM raft_admission_issuers", [])?;
                tx.execute("DELETE FROM raft_admission_proofs", [])?;
                tx.execute("DELETE FROM raft_consumed_join_credentials", [])?;
                tx.execute(
                    "UPDATE raft_sm_state SET founder_bootstrap_completed=0 WHERE id=1",
                    [],
                )?;
            }
            for (log_index, json) in requests {
                let request: RaftRequest = serde_json::from_str(&json)?;
                if is_node_identity_or_removal_op(&request.operation) {
                    let _ = apply_identity_transition_tx(&tx, &request)?;
                } else if request.operation == JOIN_CREDENTIAL_CONSUME_OPERATION {
                    let node_id = request.service_id.parse::<i64>()?;
                    if node_id > 1 {
                        tx.execute(
                            "INSERT OR IGNORE INTO raft_consumed_join_credentials(node_id, log_index) VALUES (?1, ?2)",
                            params![node_id, log_index],
                        )?;
                    }
                }
            }
            tx.commit()?;
        }

        let stored_cursor: Option<LE> = conn.query_row(
            "SELECT last_applied_term,last_applied_idx,last_applied_leader_node_id FROM raft_sm_state WHERE id=1",
            [], |row| {
                let term: Option<i64> = row.get(0)?;
                let index: Option<i64> = row.get(1)?;
                let node_id: Option<i64> = row.get(2)?;
                match (term,index,node_id) {
                    (Some(term),Some(index),Some(node)) => Ok(Some(LE::new(*VO::new(term as u64,node as u64).leader_id(),index as u64))),
                    (None,None,None) => Ok(None),
                    _ => Err(rusqlite::Error::InvalidQuery),
                }
            },
        )?;
        let snapshot_cursor = recovered
            .as_ref()
            .and_then(|payload| payload.meta.last_log_id);
        let use_db_cursor = stored_cursor
            .is_some_and(|db| snapshot_cursor.is_none_or(|snap| db.index >= snap.index));
        let recovered_cursor = if use_db_cursor {
            stored_cursor
        } else {
            snapshot_cursor
        };
        let stored_membership_json: Option<String> = conn.query_row(
            "SELECT last_membership_json FROM raft_sm_state WHERE id=1",
            [],
            |row| row.get(0),
        )?;
        let stored_membership = stored_membership_json
            .as_deref()
            .map(serde_json::from_str::<StoredM>)
            .transpose()?;
        // Cursor and membership have independent log IDs: normal commands can
        // advance the cursor without changing configuration. Prefer whichever
        // membership is newer, even if an older database cursor outruns the
        // snapshot cursor due to databases written before atomic installation.
        let snapshot_membership = recovered.as_ref().map(|p| p.meta.last_membership.clone());
        let db_membership_index = stored_membership
            .as_ref()
            .and_then(|m| m.log_id().as_ref().map(|id| id.index))
            .unwrap_or(0);
        let snapshot_membership_index = snapshot_membership
            .as_ref()
            .and_then(|m| m.log_id().as_ref().map(|id| id.index))
            .unwrap_or(0);
        let recovered_membership = match (stored_membership, snapshot_membership) {
            (Some(db), Some(_snapshot)) if db_membership_index >= snapshot_membership_index => db,
            (_, Some(snapshot)) => snapshot,
            (Some(db), None) => db,
            (None, None) => StoredM::default(),
        };

        Ok(Self {
            db: Arc::new(Mutex::new(conn)),
            snapshot_gate: Arc::new(tokio::sync::Mutex::new(())),
            last_applied: Arc::new(Mutex::new(recovered_cursor)),
            last_membership: Arc::new(Mutex::new(recovered_membership)),
            snapshot_meta: Arc::new(Mutex::new(snapshot.as_ref().map(|s| s.meta.clone()))),
            snapshot_data: Arc::new(Mutex::new(
                snapshot.map(|s| Cursor::new(s.snapshot.into_inner())),
            )),
            projection_checkpoint: Arc::new(Mutex::new(
                recovered
                    .as_ref()
                    .map(|payload| payload.state.projection_requests.clone())
                    .unwrap_or_default(),
            )),
            projection_checkpoint_index: Arc::new(Mutex::new(
                recovered
                    .and_then(|payload| payload.meta.last_log_id.map(|id| id.index))
                    .unwrap_or(0),
            )),
            snapshot_dir: snapshot_dir.to_string(),
            install_stage_persister: Arc::new(stage_snapshot_atomically),
            install_publish_persister: Arc::new(promote_staged_snapshot),
            install_before_commit: Arc::new(|| Ok(())),
            install_post_commit_checkpoint: Arc::new(|| Ok(())),
            applied_tx: tokio::sync::broadcast::channel(256).0,
            _inode_lease: inode_lease,
        })
    }

    /// Subscribe to applied [`RaftRequest`]s in commit order.
    /// Used by the local applier loop that mirrors Raft into `StateStore`.
    pub fn subscribe_applied(&self) -> tokio::sync::broadcast::Receiver<RaftRequest> {
        self.applied_tx.subscribe()
    }
    /// Read committed commands after a projection cursor. The broadcast is
    /// intentionally only a wake-up signal; this journal is the recovery source.
    pub async fn applied_requests_after(
        &self,
        index: u64,
        limit: usize,
    ) -> anyhow::Result<Vec<(u64, RaftRequest)>> {
        // The checkpoint decision and the SQL journal page must observe one
        // side of snapshot publication/compaction. Holding this gate through
        // the query prevents an old checkpoint from being paired with a
        // journal from which that checkpoint's preceding commands were cut.
        let _snapshot_guard = self.snapshot_gate.lock().await;
        anyhow::ensure!(
            limit > 0 && limit <= 4096,
            "journal page size must be in 1..=4096"
        );
        let checkpoint = self
            .projection_checkpoint
            .lock()
            .map_err(|_| anyhow::anyhow!("projection checkpoint lock poisoned"))?;
        let checkpoint_end = *self
            .projection_checkpoint_index
            .lock()
            .map_err(|_| anyhow::anyhow!("projection checkpoint cursor lock poisoned"))?;
        if index < checkpoint_end {
            let payload = serde_json::to_vec(&*checkpoint)?;
            return Ok(vec![(
                checkpoint_end,
                RaftRequest {
                    service_id: "__snapshot__".to_string(),
                    operation: "restore_projection".to_string(),
                    payload,
                },
            )]);
        }
        let mut result = Vec::new();
        drop(checkpoint);
        let remaining = limit.saturating_sub(result.len());
        if remaining == 0 {
            return Ok(result);
        }
        let index = i64::try_from(index)?;
        let checkpoint_end = i64::try_from(checkpoint_end)?;
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        let mut stmt = db.prepare(
            "SELECT log_index, request_json FROM raft_applied_commands WHERE log_index > ?1 AND log_index > ?2 AND business_result != 0 ORDER BY log_index LIMIT ?3",
        )?;
        let rows = stmt.query_map(params![index, checkpoint_end, remaining as i64], |row| {
            let log_index: i64 = row.get(0)?;
            let request_json: String = row.get(1)?;
            Ok((log_index, request_json))
        })?;
        for row in rows {
            let (log_index, request_json) = row?;
            result.push((
                u64::try_from(log_index)?,
                serde_json::from_str(&request_json)?,
            ));
        }
        result.sort_by_key(|(log_index, _)| *log_index);
        result.dedup_by_key(|(log_index, _)| *log_index);
        result.truncate(limit);
        Ok(result)
    }

    pub fn has_consumed_join_credential(&self, node_id: u64) -> anyhow::Result<bool> {
        let node_id = i64::try_from(node_id)?;
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        Ok(db.query_row(
            "SELECT EXISTS(SELECT 1 FROM raft_consumed_join_credentials WHERE node_id = ?1)",
            [node_id],
            |row| row.get(0),
        )?)
    }

    /// Returns the durable identity record for a node generation. Revoked
    /// records are retained as tombstones and must not be treated as active.
    pub fn node_identity(
        &self,
        node_id: u64,
        generation: u64,
    ) -> anyhow::Result<Option<NodeIdentityState>> {
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        Ok(db.query_row(
            "SELECT public_key_sha256,state,certificate_pem FROM raft_node_identities WHERE node_id=?1 AND generation=?2",
            params![i64::try_from(node_id)?, i64::try_from(generation)?],
            |r| Ok(NodeIdentityState { node_id, generation, public_key_sha256: r.get(0)?, state: r.get(1)?, certificate_pem: r.get(2)? }),
        ).optional()?)
    }

    pub fn active_node_identity(&self, node_id: u64) -> anyhow::Result<Option<NodeIdentityState>> {
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        Ok(db.query_row(
            "SELECT generation,public_key_sha256,state,certificate_pem FROM raft_node_identities WHERE node_id=?1 AND state='active' ORDER BY generation DESC LIMIT 1",
            [i64::try_from(node_id)?],
            |row| Ok(NodeIdentityState { node_id, generation: row.get::<_, i64>(0)? as u64, public_key_sha256: row.get(1)?, state: row.get(2)?, certificate_pem: row.get(3)? }),
        ).optional()?)
    }

    /// Select an active peer identity or a still-valid bootstrap pin from one
    /// serialized view of the identity database. Applying a Raft entry cannot
    /// land between the active-identity lookup and the pin fallback check.
    pub fn bootstrap_peer_identity(
        &self,
        node_id: u64,
        pin: Option<&crate::certs::TlsNodeIdentity>,
        founder_pin: bool,
    ) -> anyhow::Result<crate::certs::TlsNodeIdentity> {
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        let active = db
            .query_row(
                "SELECT generation,public_key_sha256 FROM raft_node_identities WHERE node_id=?1 AND state='active' ORDER BY generation DESC LIMIT 1",
                [i64::try_from(node_id)?],
                |row| Ok(crate::certs::TlsNodeIdentity {
                    node_id,
                    generation: row.get::<_, i64>(0)? as u64,
                    public_key_sha256: row.get(1)?,
                }),
            )
            .optional()?;
        if let Some(active) = active {
            return Ok(active);
        }

        let pin = pin.ok_or_else(|| {
            anyhow::anyhow!("Raft peer {node_id} has no active TLS identity or bootstrap pin")
        })?;
        anyhow::ensure!(
            pin.node_id == node_id,
            "bootstrap pin targets a different Raft peer"
        );
        let allowed = if founder_pin {
            founder_bootstrap_pin_allowed_in_db(&db, Some(pin))?
        } else {
            leader_bootstrap_pin_allowed_in_db(&db, Some(pin))?
        };
        anyhow::ensure!(allowed, "bootstrap pin is no longer valid after activation, revocation, or cluster-state change");
        Ok(pin.clone())
    }

    pub fn is_node_removal_pending(&self, node_id: u64) -> anyhow::Result<bool> {
        let node_id = i64::try_from(node_id)?;
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        Ok(db.query_row(
            "SELECT EXISTS(SELECT 1 FROM raft_node_removals WHERE node_id = ?1)",
            [node_id],
            |row| row.get(0),
        )?)
    }

    pub fn is_node_admission_pending(&self, node_id: u64) -> anyhow::Result<bool> {
        let node_id = i64::try_from(node_id)?;
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        Ok(db.query_row(
            "SELECT EXISTS(SELECT 1 FROM raft_node_admissions WHERE node_id = ?1)",
            [node_id],
            |row| row.get(0),
        )?)
    }

    pub fn pending_node_admission(
        &self,
        node_id: u64,
    ) -> anyhow::Result<Option<NodeAdmissionState>> {
        let node_id_i64 = i64::try_from(node_id)?;
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        Ok(db
            .query_row(
                "SELECT generation,address,state FROM raft_node_admissions WHERE node_id=?1",
                [node_id_i64],
                |row| {
                    Ok(NodeAdmissionState {
                        node_id,
                        generation: row.get::<_, i64>(0)? as u64,
                        address: row.get(1)?,
                        state: row.get(2)?,
                    })
                },
            )
            .optional()?)
    }

    pub fn is_admission_issuer(&self, node_id: u64) -> anyhow::Result<bool> {
        let node_id = i64::try_from(node_id)?;
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        Ok(db.query_row(
            "SELECT EXISTS(SELECT 1 FROM raft_admission_issuers WHERE node_id=?1)",
            [node_id],
            |row| row.get(0),
        )?)
    }

    pub fn has_admission_proof_record(&self, nonce: &str) -> anyhow::Result<bool> {
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        Ok(db.query_row(
            "SELECT EXISTS(SELECT 1 FROM raft_admission_proofs WHERE proof_nonce=?1)",
            [nonce],
            |row| row.get(0),
        )?)
    }

    pub fn admission_proof_record(
        &self,
        nonce: &str,
    ) -> anyhow::Result<Option<PersistedAdmissionProof>> {
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        Ok(db
            .query_row(
                "SELECT proof_nonce,operation,issuer_node_id,issuer_generation,issuer_public_key_sha256,target_node_id,generation,approved_fingerprint,csr_sha256,address,expires_at_unix,status,phase,result_certificate_pem,recorded_at_unix
                 FROM raft_admission_proofs WHERE proof_nonce=?1",
                [nonce],
                |r| {
                    Ok(PersistedAdmissionProof {
                        proof_nonce: r.get(0)?,
                        operation: r.get(1)?,
                        issuer_node_id: r.get::<_, i64>(2)? as u64,
                        issuer_generation: r.get::<_, i64>(3)? as u64,
                        issuer_public_key_sha256: r.get(4)?,
                        target_node_id: r.get::<_, i64>(5)? as u64,
                        generation: r.get::<_, i64>(6)? as u64,
                        approved_fingerprint: r.get(7)?,
                        csr_sha256: r.get(8)?,
                        address: r.get(9)?,
                        expires_at_unix: r.get::<_, i64>(10)? as u64,
                        status: r.get(11)?,
                        phase: r.get(12)?,
                        result_certificate_pem: r.get(13)?,
                        recorded_at_unix: r.get::<_, i64>(14)? as u64,
                    })
                },
            )
            .optional()?)
    }

    pub fn completed_admission_proof_for_target(
        &self,
        target_node_id: u64,
        generation: u64,
    ) -> anyhow::Result<Option<PersistedAdmissionProof>> {
        let target_i64 = i64::try_from(target_node_id)?;
        let gen_i64 = i64::try_from(generation)?;
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        Ok(db
            .query_row(
                "SELECT proof_nonce,operation,issuer_node_id,issuer_generation,issuer_public_key_sha256,target_node_id,generation,approved_fingerprint,csr_sha256,address,expires_at_unix,status,phase,result_certificate_pem,recorded_at_unix
                 FROM raft_admission_proofs
                 WHERE target_node_id=?1 AND generation=?2 AND operation=?3 AND status='used' AND phase IN ('activated','completed')
                 ORDER BY recorded_at_unix DESC LIMIT 1",
                params![target_i64, gen_i64, ATOMIC_ADMIT_COMPLETE_OPERATION],
                |r| {
                    Ok(PersistedAdmissionProof {
                        proof_nonce: r.get(0)?,
                        operation: r.get(1)?,
                        issuer_node_id: r.get::<_, i64>(2)? as u64,
                        issuer_generation: r.get::<_, i64>(3)? as u64,
                        issuer_public_key_sha256: r.get(4)?,
                        target_node_id: r.get::<_, i64>(5)? as u64,
                        generation: r.get::<_, i64>(6)? as u64,
                        approved_fingerprint: r.get(7)?,
                        csr_sha256: r.get(8)?,
                        address: r.get(9)?,
                        expires_at_unix: r.get::<_, i64>(10)? as u64,
                        status: r.get(11)?,
                        phase: r.get(12)?,
                        result_certificate_pem: r.get(13)?,
                        recorded_at_unix: r.get::<_, i64>(14)? as u64,
                    })
                },
            )
            .optional()?)
    }

    pub fn admission_audit_events(
        &self,
        target_node_id: Option<u64>,
    ) -> anyhow::Result<Vec<AdmissionAuditEvent>> {
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        let mut events = Vec::new();
        if let Some(target) = target_node_id {
            let target_i64 = i64::try_from(target)?;
            let mut stmt = db.prepare(
                "SELECT log_index,event_type,issuer_node_id,target_node_id,generation,proof_nonce,detail,recorded_at_unix
                 FROM raft_admission_audit WHERE target_node_id=?1 ORDER BY seq",
            )?;
            let rows = stmt.query_map([target_i64], |r| {
                Ok(AdmissionAuditEvent {
                    log_index: r.get::<_, i64>(0)? as u64,
                    event_type: r.get(1)?,
                    issuer_node_id: r.get::<_, i64>(2)? as u64,
                    target_node_id: r.get::<_, i64>(3)? as u64,
                    generation: r.get::<_, i64>(4)? as u64,
                    proof_nonce: r.get(5)?,
                    detail: r.get(6)?,
                    recorded_at_unix: r.get::<_, i64>(7)? as u64,
                })
            })?;
            for row in rows {
                events.push(row?);
            }
        } else {
            let mut stmt = db.prepare(
                "SELECT log_index,event_type,issuer_node_id,target_node_id,generation,proof_nonce,detail,recorded_at_unix
                 FROM raft_admission_audit ORDER BY seq",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok(AdmissionAuditEvent {
                    log_index: r.get::<_, i64>(0)? as u64,
                    event_type: r.get(1)?,
                    issuer_node_id: r.get::<_, i64>(2)? as u64,
                    target_node_id: r.get::<_, i64>(3)? as u64,
                    generation: r.get::<_, i64>(4)? as u64,
                    proof_nonce: r.get(5)?,
                    detail: r.get(6)?,
                    recorded_at_unix: r.get::<_, i64>(7)? as u64,
                })
            })?;
            for row in rows {
                events.push(row?);
            }
        }
        Ok(events)
    }

    /// Pin fallback is permitted only during explicit empty/fragmented founder
    /// bootstrap: before founder 1's active identity is applied, with no
    /// founder tombstone or removal, no non-founder identities, and any pending
    /// founder authorization matching the exact pin.
    pub fn is_founder_bootstrap_pin_allowed(
        &self,
        pin: Option<&crate::certs::TlsNodeIdentity>,
    ) -> anyhow::Result<bool> {
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        founder_bootstrap_pin_allowed_in_db(&db, pin)
    }

    /// Pin fallback for a non-founder bootstrap leader (`node_id > 1`) remains
    /// valid even across older snapshots taken before `pin.node_id` existed, and
    /// closes permanently once `pin.node_id` has been activated, tombstoned,
    /// superseded by a higher generation, or marked for removal in local state.
    pub fn is_leader_bootstrap_pin_allowed(
        &self,
        pin: Option<&crate::certs::TlsNodeIdentity>,
    ) -> anyhow::Result<bool> {
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        leader_bootstrap_pin_allowed_in_db(&db, pin)
    }

    pub fn latest_node_identity(&self, node_id: u64) -> anyhow::Result<Option<NodeIdentityState>> {
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        Ok(db.query_row(
            "SELECT generation,public_key_sha256,state,certificate_pem FROM raft_node_identities WHERE node_id=?1 ORDER BY generation DESC LIMIT 1",
            [i64::try_from(node_id)?],
            |row| Ok(NodeIdentityState { node_id, generation: row.get::<_, i64>(0)? as u64, public_key_sha256: row.get(1)?, state: row.get(2)?, certificate_pem: row.get(3)? }),
        ).optional()?)
    }

    #[cfg(test)]
    fn persist_applied_request(&self, index: u64, request: &RaftRequest) -> anyhow::Result<bool> {
        self.persist_applied_request_at(None, index, request)
    }

    fn persist_applied_request_at(
        &self,
        log_id: Option<LE>,
        index: u64,
        request: &RaftRequest,
    ) -> anyhow::Result<bool> {
        let index = i64::try_from(index)?;
        let request_json = serde_json::to_string(request)?;
        let mut db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        let tx = db.transaction()?;
        let existing: Option<(String, bool)> = tx
            .query_row(
                "SELECT request_json,business_result FROM raft_applied_commands WHERE log_index=?1",
                [index],
                |row| Ok((row.get(0)?, row.get::<_, i64>(1)? != 0)),
            )
            .optional()?;
        let replayed = existing.is_some();
        let mut result = if let Some((existing_json, result)) = existing {
            anyhow::ensure!(
                existing_json == request_json,
                "conflicting applied Raft command at index {index}"
            );
            result
        } else if is_node_identity_or_removal_op(&request.operation) {
            apply_identity_transition_tx(&tx, request)?
        } else {
            true
        };
        if request.operation == JOIN_CREDENTIAL_CONSUME_OPERATION && !replayed {
            if let Ok(node_id) = request.service_id.parse::<i64>() {
                if node_id > 1 && !is_node_removing_tx(&tx, node_id)? {
                    // The command and the one-time marker are committed together.
                    result = tx.execute("INSERT OR IGNORE INTO raft_consumed_join_credentials(node_id,log_index) VALUES (?1,?2)",params![node_id,index])? == 1;
                } else {
                    result = false;
                }
            } else {
                result = false;
            }
        }
        tx.execute("INSERT OR IGNORE INTO raft_applied_commands(log_index,request_json,business_result) VALUES (?1,?2,?3)",params![index,request_json,i64::from(result)])?;
        if let Some(log_id) = log_id {
            tx.execute(
                "UPDATE raft_sm_state SET last_applied_term=?1,last_applied_idx=?2,last_applied_leader_node_id=?3 WHERE id=1 AND (last_applied_idx IS NULL OR last_applied_idx<=?2)",
                params![i64::try_from(log_id.committed_leader_id().term)?,index,i64::try_from(log_id.committed_leader_id().node_id)?],
            )?;
        }
        tx.commit()?;
        Ok(result)
    }

    fn persist_applied_cursor(
        &self,
        log_id: LE,
        membership: Option<&StoredM>,
    ) -> anyhow::Result<()> {
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("Raft state-machine DB lock poisoned"))?;
        let tx = db.unchecked_transaction()?;
        let membership_json = membership.map(serde_json::to_string).transpose()?;
        tx.execute(
            "UPDATE raft_sm_state SET last_applied_term=?1,last_applied_idx=?2,last_applied_leader_node_id=?3,last_membership_json=COALESCE(?4,last_membership_json) WHERE id=1",
            params![i64::try_from(log_id.committed_leader_id().term)?,i64::try_from(log_id.index)?,i64::try_from(log_id.committed_leader_id().node_id)?,membership_json],
        )?;
        if let Some(membership) = membership {
            clear_completed_membership_admissions_tx(&tx, membership)?;
        }
        tx.commit()?;
        Ok(())
    }
}

const SNAPSHOT_FORMAT_VERSION: u32 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FounderBootstrapPhase {
    Pending,
    Completed,
}

#[derive(Serialize, Deserialize)]
pub struct SnapshotState {
    pub format_version: u32,
    pub last_applied_term: u64,
    pub last_applied_index: u64,
    pub last_applied_leader_node_id: u64,
    pub membership_term: u64,
    pub membership_node_ids: Vec<u64>,
    pub founder_bootstrap_phase: FounderBootstrapPhase,
    /// Materialized projection commands (latest effective accepted state only),
    /// including overlay revocation tombstones. This is bounded by current
    /// cluster state rather than lifetime command history.
    pub projection_requests: Vec<(u64, RaftRequest)>,
}

#[derive(Serialize, Deserialize)]
struct PersistedSnapshot {
    format_version: u32,
    meta: Smo,
    state: SnapshotState,
}

pub struct SnapshotBuilder {
    pub db: Arc<Mutex<Connection>>,
    pub last_applied: Arc<Mutex<Option<LE>>>,
    pub last_membership: Arc<Mutex<StoredM>>,
    snapshot_dir: String,
    projection_checkpoint: Arc<Mutex<Vec<(u64, RaftRequest)>>>,
    projection_checkpoint_index: Arc<Mutex<u64>>,
    snapshot_gate: Arc<tokio::sync::Mutex<()>>,
    snapshot_meta: Arc<Mutex<Option<Smo>>>,
    snapshot_data: Arc<Mutex<Option<Sdo>>>,
    snapshot_persister: SnapshotPersister,
    publish_persister: SnapshotPublisher,
    before_sqlite_commit: BeforeCommitHook,
    post_commit_checkpoint: BeforeCommitHook,
}

fn decode_snapshot(data: &[u8]) -> anyhow::Result<PersistedSnapshot> {
    anyhow::ensure!(
        data.len() <= MAX_SNAPSHOT_BYTES,
        "Raft snapshot exceeds 64 MiB safety limit"
    );
    let payload: PersistedSnapshot = bincode::deserialize(data)
        .map_err(|error| anyhow::anyhow!("invalid or legacy Raft snapshot: {error}"))?;
    anyhow::ensure!(
        payload.format_version == SNAPSHOT_FORMAT_VERSION,
        "unsupported Raft snapshot format {}",
        payload.format_version
    );
    anyhow::ensure!(
        payload.state.format_version == SNAPSHOT_FORMAT_VERSION,
        "unsupported projection snapshot format {}",
        payload.state.format_version
    );
    let mut previous = 0;
    for (index, _) in &payload.state.projection_requests {
        anyhow::ensure!(
            *index > previous,
            "snapshot projection journal is not strictly ordered"
        );
        previous = *index;
    }
    let snapshot_index = payload.meta.last_log_id.map(|id| id.index).unwrap_or(0);
    anyhow::ensure!(
        previous <= snapshot_index,
        "snapshot projection contains entries beyond its Raft cursor"
    );
    Ok(payload)
}

fn snapshot_metadata_matches(payload: &Smo, raft_meta: &Smo) -> bool {
    bincode::serialize(payload).ok() == bincode::serialize(raft_meta).ok()
}

fn stage_snapshot_atomically(snapshot_dir: &str, bytes: &[u8]) -> anyhow::Result<()> {
    persist_snapshot_atomically_with(snapshot_dir, bytes, |file, payload| {
        use std::io::Write;
        file.write_all(payload)
    })
}

fn persist_snapshot_atomically_with(
    snapshot_dir: &str,
    bytes: &[u8],
    write_payload: impl FnOnce(&mut std::fs::File, &[u8]) -> io::Result<()>,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        bytes.len() <= MAX_SNAPSHOT_BYTES,
        "Raft snapshot exceeds 64 MiB safety limit; journal was not compacted"
    );
    let dir = std::path::Path::new(snapshot_dir);
    sparrow_core::secure_fs::ensure_private_directory(dir)?;
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(io::Error::other)?
        .as_nanos();
    let temp = dir.join(format!("snapshot.bin.tmp-{}-{nonce}", std::process::id()));
    let next_path = dir.join("snapshot.next.bin");
    match std::fs::symlink_metadata(&next_path) {
        Ok(_) => sparrow_core::secure_fs::secure_existing_file(&next_path)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(anyhow::anyhow!("inspect staged Raft snapshot: {error}")),
    }
    let mut file = sparrow_core::secure_fs::create_private_file_new(&temp)?;
    let write_result = write_payload(&mut file, bytes).and_then(|()| file.sync_all());
    if let Err(error) = write_result {
        drop(file);
        let _ = std::fs::remove_file(&temp);
        return Err(error.into());
    }
    drop(file);
    std::fs::rename(&temp, &next_path)?;
    #[cfg(unix)]
    std::fs::File::open(dir)?.sync_all()?;
    Ok(())
}

fn promote_staged_snapshot(snapshot_dir: &str) -> anyhow::Result<()> {
    let dir = std::path::Path::new(snapshot_dir);
    let next_path = dir.join("snapshot.next.bin");
    match std::fs::symlink_metadata(&next_path) {
        Ok(_) => sparrow_core::secure_fs::secure_existing_file(&next_path)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(anyhow::anyhow!("inspect staged Raft snapshot: {error}")),
    }
    let final_path = dir.join("snapshot.bin");
    match std::fs::symlink_metadata(&final_path) {
        Ok(_) => sparrow_core::secure_fs::secure_existing_file(&final_path)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(anyhow::anyhow!("inspect existing Raft snapshot: {error}")),
    }
    std::fs::rename(&next_path, &final_path)?;
    #[cfg(unix)]
    std::fs::File::open(dir)?.sync_all()?;
    Ok(())
}

fn remove_staged_snapshot(snapshot_dir: &str) -> anyhow::Result<()> {
    let next_path = std::path::Path::new(snapshot_dir).join("snapshot.next.bin");
    match std::fs::symlink_metadata(&next_path) {
        Ok(meta) => {
            anyhow::ensure!(
                !meta.file_type().is_symlink() && meta.file_type().is_file(),
                "refusing non-regular staged Raft snapshot {}",
                next_path.display()
            );
            std::fs::remove_file(&next_path)?;
            #[cfg(unix)]
            std::fs::File::open(snapshot_dir)?.sync_all()?;
            Ok(())
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(anyhow::anyhow!("inspect staged Raft snapshot: {error}")),
    }
}

impl SnapshotBuilder {
    #[expect(
        clippy::too_many_arguments,
        reason = "the snapshot builder owns these independent shared Raft state handles"
    )]
    pub fn new(
        db: Arc<Mutex<Connection>>,
        last_applied: Arc<Mutex<Option<LE>>>,
        last_membership: Arc<Mutex<StoredM>>,
        projection_checkpoint: Arc<Mutex<Vec<(u64, RaftRequest)>>>,
        projection_checkpoint_index: Arc<Mutex<u64>>,
        snapshot_gate: Arc<tokio::sync::Mutex<()>>,
        snapshot_meta: Arc<Mutex<Option<Smo>>>,
        snapshot_data: Arc<Mutex<Option<Sdo>>>,
        snapshot_dir: &str,
    ) -> Self {
        Self {
            db,
            last_applied,
            last_membership,
            snapshot_dir: snapshot_dir.to_string(),
            projection_checkpoint,
            projection_checkpoint_index,
            snapshot_gate,
            snapshot_meta,
            snapshot_data,
            snapshot_persister: Arc::new(stage_snapshot_atomically),
            publish_persister: Arc::new(promote_staged_snapshot),
            before_sqlite_commit: Arc::new(|| Ok(())),
            post_commit_checkpoint: Arc::new(|| Ok(())),
        }
    }
}

impl RaftSnapshotBuilder<C> for SnapshotBuilder {
    async fn build_snapshot(&mut self) -> Result<SO, io::Error> {
        let snapshot_gate = self.snapshot_gate.clone();
        let _snapshot_guard = snapshot_gate.lock_owned().await;
        self.build_snapshot_under_gate().await
    }
}

impl SnapshotBuilder {
    /// Build and publish a snapshot while the caller owns `snapshot_gate`.
    /// Kept separate so the replay/compaction regression can place barriers
    /// inside the same critical section without introducing timing sleeps.
    async fn build_snapshot_under_gate(&mut self) -> Result<SO, io::Error> {
        let la = *self.last_applied.lock().unwrap();
        let membership = self.last_membership.lock().unwrap().clone();

        let mut members = Vec::new();
        for config in membership.get_joint_config() {
            for nid in config.iter() {
                members.push(*nid);
            }
        }

        let last_applied = la.unwrap_or_else(|| LE::new(*VO::new(0, 0).leader_id(), 0));

        let last_index = last_applied.index;
        let checkpoint_index = *self
            .projection_checkpoint_index
            .lock()
            .map_err(|_| io::Error::other("projection checkpoint cursor lock poisoned"))?;
        let checkpoint = self
            .projection_checkpoint
            .lock()
            .map_err(|_| io::Error::other("projection checkpoint lock poisoned"))?
            .clone();
        let mut projection = ProjectionBuilder::default();
        for (index, request) in checkpoint {
            projection.push(index, request).map_err(io::Error::other)?;
        }
        let founder_bootstrap_phase = {
            let db = self
                .db
                .lock()
                .map_err(|_| io::Error::other("Raft state-machine DB lock poisoned"))?;
            let completed: i64 = db
                .query_row(
                    "SELECT founder_bootstrap_completed FROM raft_sm_state WHERE id=1",
                    [],
                    |row| row.get(0),
                )
                .map_err(io::Error::other)?;
            if completed != 0 {
                FounderBootstrapPhase::Completed
            } else {
                FounderBootstrapPhase::Pending
            }
        };
        let mut cursor = checkpoint_index;
        loop {
            let db = self
                .db
                .lock()
                .map_err(|_| io::Error::other("Raft state-machine DB lock poisoned"))?;
            let mut stmt = db
                .prepare("SELECT log_index, request_json, business_result FROM raft_applied_commands WHERE log_index > ?1 ORDER BY log_index LIMIT 256")
                .map_err(io::Error::other)?;
            let rows = stmt
                .query_map([i64::try_from(cursor).map_err(io::Error::other)?], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)? != 0,
                    ))
                })
                .map_err(io::Error::other)?;
            let mut page = Vec::new();
            for row in rows {
                let (idx, json, accepted) = row.map_err(io::Error::other)?;
                page.push((
                    u64::try_from(idx).map_err(io::Error::other)?,
                    serde_json::from_str::<RaftRequest>(&json).map_err(io::Error::other)?,
                    accepted,
                ));
            }
            drop(stmt);
            drop(db);
            if page.is_empty() {
                break;
            }
            cursor = page.last().map(|(idx, _, _)| *idx).unwrap_or(cursor);
            for (idx, request, accepted) in
                page.into_iter().filter(|(idx, _, _)| *idx <= last_index)
            {
                if !accepted {
                    continue;
                }
                projection.push(idx, request).map_err(io::Error::other)?;
            }
            if cursor >= last_index {
                break;
            }
        }
        projection.clear_completed_membership_barriers(&members);
        let projection_requests = projection.finish();

        let state = SnapshotState {
            format_version: SNAPSHOT_FORMAT_VERSION,
            last_applied_term: last_applied.committed_leader_id().term,
            last_applied_index: last_applied.index,
            last_applied_leader_node_id: last_applied.committed_leader_id().node_id,
            membership_term: last_applied.committed_leader_id().term,
            membership_node_ids: members,
            founder_bootstrap_phase,
            projection_requests,
        };

        let snapshot_id = format!(
            "{}-{}-{}",
            last_applied.committed_leader_id().term,
            last_applied.index,
            last_applied.committed_leader_id().node_id
        );

        let meta = openraft::SnapshotMeta {
            snapshot_id,
            last_log_id: la,
            last_membership: membership,
        };

        let payload = PersistedSnapshot {
            format_version: SNAPSHOT_FORMAT_VERSION,
            meta: meta.clone(),
            state,
        };
        let encoded_size = bincode::serialized_size(&payload).map_err(io::Error::other)?;
        if encoded_size > MAX_SNAPSHOT_BYTES as u64 {
            return Err(io::Error::other(
                "materialized Raft snapshot exceeds 64 MiB safety limit; journal was not compacted",
            ));
        }
        let data = bincode::serialize(&payload).map_err(io::Error::other)?;
        let decoded = decode_snapshot(&data).map_err(io::Error::other)?;
        validate_snapshot_semantically(&decoded, &meta).map_err(io::Error::other)?;
        let snapshot_sha256 = sha256_hex(&data);

        // Phase 1: Stage candidate snapshot without touching `snapshot.bin`.
        (self.snapshot_persister)(&self.snapshot_dir, &data).map_err(io::Error::other)?;

        // Phase 2: Commit active snapshot hash + journal compaction in SQLite.
        // If anything fails before commit, roll back SQLite and discard `.next.bin`
        // so the previous `snapshot.bin` and replay journal remain intact.
        let last_index_i64 = i64::try_from(last_index).map_err(io::Error::other)?;
        {
            let mut db = self
                .db
                .lock()
                .map_err(|_| io::Error::other("Raft state-machine DB lock poisoned"))?;
            let commit_result: anyhow::Result<()> = (|| {
                let tx = db.transaction()?;
                tx.execute(
                    "UPDATE raft_sm_state SET active_snapshot_sha256=?1 WHERE id=1",
                    [snapshot_sha256.as_str()],
                )?;
                tx.execute(
                    "DELETE FROM raft_applied_commands WHERE log_index <= ?1",
                    [last_index_i64],
                )?;
                (self.before_sqlite_commit)()?;
                tx.commit()?;
                Ok(())
            })();
            if let Err(error) = commit_result {
                let _ = remove_staged_snapshot(&self.snapshot_dir);
                return Err(io::Error::other(error));
            }
        }

        // SQLite committed the compacted cut; keep in-memory checkpoint aligned
        // with SQLite immediately under `snapshot_gate`.
        *self
            .projection_checkpoint
            .lock()
            .map_err(|_| io::Error::other("projection checkpoint lock poisoned"))? =
            decoded.state.projection_requests;
        *self
            .projection_checkpoint_index
            .lock()
            .map_err(|_| io::Error::other("projection checkpoint cursor lock poisoned"))? =
            last_index;

        // Checkpoint WAL AFTER commit without deleting `snapshot.next.bin` on
        // failure: SQLite already points `active_snapshot_sha256` to `.next.bin`,
        // so preserving `.next.bin` lets restart promote and recover forward.
        (self.post_commit_checkpoint)().map_err(io::Error::other)?;
        {
            let db = self
                .db
                .lock()
                .map_err(|_| io::Error::other("Raft state-machine DB lock poisoned"))?;
            db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
                .map_err(io::Error::other)?;
        }

        // Phase 3: Promote `snapshot.next.bin` -> `snapshot.bin`. If this fails
        // after SQLite committed, keep `.next.bin` intact so startup recovers forward.
        (self.publish_persister)(&self.snapshot_dir).map_err(io::Error::other)?;

        *self.snapshot_meta.lock().unwrap() = Some(meta.clone());
        *self.snapshot_data.lock().unwrap() = Some(Cursor::new(data.clone()));

        Ok(Snapshot {
            meta,
            snapshot: Cursor::new(data),
        })
    }
}

impl RaftStateMachine<C> for StoredStateMachine {
    type SnapshotBuilder = SnapshotBuilder;

    async fn applied_state(&mut self) -> Result<(Option<LE>, StoredM), io::Error> {
        let _snapshot_guard = self.snapshot_gate.lock().await;
        let la = *self.last_applied.lock().unwrap();
        let mem = self.last_membership.lock().unwrap().clone();
        Ok((la, mem))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<(), io::Error>
    where
        I: Stream<Item = Result<EntryResponder<C>, io::Error>> + Unpin + OptionalSend,
    {
        use futures_util::StreamExt;

        let _snapshot_guard = self.snapshot_gate.lock().await;
        tokio::pin!(entries);
        while let Some(result) = entries.next().await {
            let (entry, responder) = result?;
            let log_id = entry.log_id();
            let mut normal_response = None;
            // Persist identity effects, the command outcome, and the applied
            // cursor atomically. This lets OpenRaft restart before the first
            // snapshot without replaying a final registry state as if it were
            // the initial state.
            if let openraft::EntryPayload::Normal(req) = &entry.payload {
                normal_response = Some(
                    self.persist_applied_request_at(Some(log_id), log_id.index, req)
                        .map_err(io::Error::other)?,
                );
            } else if let Some(membership) = entry.get_membership() {
                let stored = StoredMembership::new(Some(log_id), membership);
                self.persist_applied_cursor(log_id, Some(&stored))
                    .map_err(io::Error::other)?;
            } else {
                self.persist_applied_cursor(log_id, None)
                    .map_err(io::Error::other)?;
            }

            if let Some(membership) = entry.get_membership() {
                let mut mem = self.last_membership.lock().unwrap();
                *mem = StoredMembership::new(Some(log_id), membership);
            }

            *self.last_applied.lock().unwrap() = Some(log_id);

            // Every replica must mirror every committed command. The
            // responder exists only on the node handling the client request.
            match &entry.payload {
                openraft::EntryPayload::Normal(req) => {
                    let _ = self.applied_tx.send(req.clone());
                    if let Some(responder) = responder {
                        let success = normal_response.unwrap_or(true);
                        responder.send(RaftResponse {
                            success,
                            data: Vec::new(),
                            error: (!success).then(|| {
                                "Raft command rejected by deterministic state-machine policy"
                                    .to_string()
                            }),
                        });
                    }
                }
                other => {
                    if let Some(responder) = responder {
                        responder.send(RaftResponse {
                            success: false,
                            data: Vec::new(),
                            error: Some(format!("unexpected entry payload: {other:?}")),
                        });
                    }
                }
            }
        }
        Ok(())
    }

    async fn begin_receiving_snapshot(&mut self) -> Result<Sdo, io::Error> {
        Ok(Cursor::new(Vec::new()))
    }

    async fn install_snapshot(&mut self, meta: &Smo, snapshot: Sdo) -> Result<(), io::Error> {
        let _snapshot_guard = self.snapshot_gate.lock().await;
        let data: Vec<u8> = snapshot.into_inner();
        let payload = decode_snapshot(&data).map_err(io::Error::other)?;
        validate_snapshot_semantically(&payload, meta).map_err(io::Error::other)?;
        let snapshot_sha256 = sha256_hex(&data);

        // Phase 1: Stage candidate snapshot into `snapshot.next.bin` while
        // leaving any existing `snapshot.bin` untouched.
        (self.install_stage_persister)(&self.snapshot_dir, &data).map_err(io::Error::other)?;

        // Phase 2: Commit snapshot cut and `active_snapshot_sha256` atomically.
        // If anything fails before commit, roll back and clean `.next.bin`.
        {
            let mut db = self
                .db
                .lock()
                .map_err(|_| io::Error::other("Raft state-machine DB lock poisoned"))?;
            let commit_result: anyhow::Result<()> = (|| {
                let tx = db.transaction()?;
                apply_snapshot_projection_into_tx(
                    &tx,
                    &payload,
                    meta,
                    Some(snapshot_sha256.as_str()),
                    true,
                )?;
                (self.install_before_commit)()?;
                tx.commit()?;
                Ok(())
            })();
            if let Err(error) = commit_result {
                let _ = remove_staged_snapshot(&self.snapshot_dir);
                return Err(io::Error::other(error));
            }
        }

        // SQLite committed the snapshot cut; update in-memory state-machine
        // cursor, membership, and projection checkpoint immediately.
        *self
            .projection_checkpoint
            .lock()
            .map_err(|_| io::Error::other("projection checkpoint lock poisoned"))? =
            payload.state.projection_requests;
        *self
            .projection_checkpoint_index
            .lock()
            .map_err(|_| io::Error::other("projection checkpoint cursor lock poisoned"))? =
            meta.last_log_id.map(|id| id.index).unwrap_or(0);
        *self.last_applied.lock().unwrap() = meta.last_log_id;
        *self.last_membership.lock().unwrap() = meta.last_membership.clone();

        // Checkpoint WAL AFTER commit without deleting `snapshot.next.bin` on
        // failure so restart promotes `.next.bin` and recovers forward cleanly.
        (self.install_post_commit_checkpoint)().map_err(io::Error::other)?;
        {
            let db = self
                .db
                .lock()
                .map_err(|_| io::Error::other("Raft state-machine DB lock poisoned"))?;
            db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
                .map_err(io::Error::other)?;
        }

        // Phase 3: Promote `snapshot.next.bin` -> `snapshot.bin`. Keep `.next.bin`
        // intact on publish error so restart recovers forward cleanly.
        (self.install_publish_persister)(&self.snapshot_dir).map_err(io::Error::other)?;

        *self.snapshot_meta.lock().unwrap() = Some(meta.clone());
        *self.snapshot_data.lock().unwrap() = Some(Cursor::new(data));
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<SO>, io::Error> {
        let _snapshot_guard = self.snapshot_gate.lock().await;
        let meta = self.snapshot_meta.lock().unwrap().clone();
        let data = self.snapshot_data.lock().unwrap().clone();
        match (meta, data) {
            (Some(meta), Some(data)) => {
                let snap = Snapshot {
                    meta,
                    snapshot: data,
                };
                Ok(Some(snap))
            }
            _ => Ok(None),
        }
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        SnapshotBuilder::new(
            self.db.clone(),
            self.last_applied.clone(),
            self.last_membership.clone(),
            self.projection_checkpoint.clone(),
            self.projection_checkpoint_index.clone(),
            self.snapshot_gate.clone(),
            self.snapshot_meta.clone(),
            self.snapshot_data.clone(),
            &self.snapshot_dir,
        )
    }
}

#[cfg(test)]
mod applied_journal_tests {
    use super::*;

    #[test]
    fn projection_compaction_keeps_latest_state_and_overlay_tombstones_only() {
        let mut projection = ProjectionBuilder::default();
        for replicas in 1..=2_000u64 {
            projection
                .push(
                    replicas,
                    RaftRequest {
                        service_id: "svc-1".into(),
                        operation: "upsert_service".into(),
                        payload: serde_json::to_vec(&serde_json::json!({
                            "id": "svc-1",
                            "name": "web",
                            "image": "nginx",
                            "desired_replicas": replicas,
                            "labels": {}
                        }))
                        .unwrap(),
                    },
                )
                .unwrap();
        }
        projection
            .push(
                2_001,
                RaftRequest {
                    service_id: "7".into(),
                    operation: "delete_overlay_peer".into(),
                    payload: Vec::new(),
                },
            )
            .unwrap();
        let materialized = projection.finish();
        assert_eq!(materialized.len(), 2);
        let service: serde_json::Value =
            serde_json::from_slice(&materialized[0].1.payload).unwrap();
        assert_eq!(service["desired_replicas"], 2_000);
        assert_eq!(materialized[1].1.operation, "delete_overlay_peer");
        assert_eq!(materialized[1].1.service_id, "7");
        assert!(bincode::serialized_size(&materialized).unwrap() < 2_000);
    }

    #[test]
    fn projection_compaction_removes_deleted_services_and_restores_peers_explicitly() {
        let mut projection = ProjectionBuilder::default();
        let spec = serde_json::json!({
            "id": "svc-1", "name": "web", "image": "nginx",
            "desired_replicas": 1,
            "labels": {"sparrow.stack": "demo"}
        });
        projection
            .push(
                1,
                RaftRequest {
                    service_id: "svc-1".into(),
                    operation: "upsert_service".into(),
                    payload: serde_json::to_vec(&spec).unwrap(),
                },
            )
            .unwrap();
        projection
            .push(
                2,
                RaftRequest {
                    service_id: "".into(),
                    operation: "delete_stack".into(),
                    payload: br#"{"stack_name":"demo"}"#.to_vec(),
                },
            )
            .unwrap();
        projection
            .push(
                3,
                RaftRequest {
                    service_id: "4".into(),
                    operation: "delete_overlay_peer".into(),
                    payload: Vec::new(),
                },
            )
            .unwrap();
        projection
            .push(
                4,
                RaftRequest {
                    service_id: "4".into(),
                    operation: "restore_overlay_peer".into(),
                    payload: br#"{"node_id":4,"public_key":"key","endpoint":"host:51820"}"#
                        .to_vec(),
                },
            )
            .unwrap();
        let final_state = projection.finish();
        assert_eq!(final_state.len(), 1);
        assert_eq!(final_state[0].1.operation, "restore_overlay_peer");
    }

    #[test]
    fn late_overlay_registration_cannot_replace_revocation_tombstone() {
        let peer = RaftRequest {
            service_id: "4".into(),
            operation: "upsert_overlay_peer".into(),
            payload: br#"{"node_id":4,"public_key":"key","endpoint":"host:51820"}"#.to_vec(),
        };
        let revoke = RaftRequest {
            service_id: "4".into(),
            operation: "delete_overlay_peer".into(),
            payload: Vec::new(),
        };
        let restore = RaftRequest {
            service_id: "4".into(),
            operation: "restore_overlay_peer".into(),
            payload: peer.payload.clone(),
        };

        let mut revoked = ProjectionBuilder::default();
        revoked.push(1, revoke.clone()).unwrap();
        revoked.push(2, peer.clone()).unwrap();
        let state = revoked.finish();
        assert_eq!(state.len(), 1);
        assert_eq!(state[0].1.operation, "delete_overlay_peer");

        let mut restored = ProjectionBuilder::default();
        restored.push(1, revoke).unwrap();
        restored.push(2, peer.clone()).unwrap();
        restored.push(3, restore).unwrap();
        restored.push(4, peer).unwrap();
        let state = restored.finish();
        assert_eq!(state.len(), 1);
        assert_eq!(state[0].1.operation, "upsert_overlay_peer");
    }

    #[tokio::test]
    async fn applied_request_journal_survives_reopen_and_replays_after_cursor() {
        let dir = std::env::temp_dir().join(format!(
            "sparrow-raft-journal-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("raft-sm.db");
        let snapshots = dir.join("snapshots");
        let request = RaftRequest {
            service_id: "node-2".into(),
            operation: "delete_overlay_peer".into(),
            payload: Vec::new(),
        };
        {
            let state =
                StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
            state.persist_applied_request(41, &request).unwrap();
            state
                .persist_applied_request(
                    42,
                    &RaftRequest {
                        service_id: "node-3".into(),
                        operation: "upsert_overlay_peer".into(),
                        payload: b"{}".to_vec(),
                    },
                )
                .unwrap();
            assert_eq!(state.applied_requests_after(41, 10).await.unwrap().len(), 1);
            assert_eq!(state.applied_requests_after(0, 1).await.unwrap().len(), 1);
            assert!(state.applied_requests_after(0, 0).await.is_err());
        }
        let reopened =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let replay = reopened.applied_requests_after(0, 10).await.unwrap();
        assert_eq!(replay.len(), 2);
        assert_eq!(replay[0].0, 41);
        assert_eq!(replay[0].1.operation, request.operation);
        assert_eq!(replay[0].1.service_id, request.service_id);
        assert_eq!(
            reopened.applied_requests_after(41, 10).await.unwrap().len(),
            1
        );
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn snapshot_checkpoint_compacts_only_after_durable_write_and_restores_projection() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("raft-sm.db");
        let snapshots = dir.path().join("snapshots");
        let mut state =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let mut first_spec = sparrow_core::ServiceSpec::new("web", "nginx");
        first_spec.id = "svc-1".into();
        first_spec.desired_replicas = 1;
        let first = RaftRequest {
            service_id: "svc-1".into(),
            operation: "upsert_service".into(),
            payload: serde_json::to_vec(&first_spec).unwrap(),
        };
        let second = RaftRequest {
            service_id: "svc-1".into(),
            operation: "scale".into(),
            payload: br#"{"replicas":3}"#.to_vec(),
        };
        state.persist_applied_request(1, &first).unwrap();
        state.persist_applied_request(2, &second).unwrap();

        let applied = Arc::new(Mutex::new(Some(LE::new(*VO::new(3, 1).leader_id(), 2))));
        let membership = Arc::new(Mutex::new(StoredM::default()));
        let mut builder = SnapshotBuilder::new(
            state.db.clone(),
            applied,
            membership,
            state.projection_checkpoint.clone(),
            state.projection_checkpoint_index.clone(),
            state.snapshot_gate.clone(),
            state.snapshot_meta.clone(),
            state.snapshot_data.clone(),
            snapshots.to_str().unwrap(),
        );
        let snapshot = builder.build_snapshot().await.unwrap();
        let published = state
            .get_current_snapshot()
            .await
            .unwrap()
            .expect("newly built snapshot must be available before purge");
        assert_eq!(published.meta, snapshot.meta);
        assert_eq!(
            published.snapshot.into_inner(),
            snapshot.snapshot.clone().into_inner()
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&snapshots).unwrap().permissions().mode() & 0o777,
                0o700
            );
            assert_eq!(
                std::fs::metadata(snapshots.join("snapshot.bin"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
        let restore = state.applied_requests_after(0, 1).await.unwrap();
        assert_eq!(restore.len(), 1);
        assert_eq!(restore[0].0, 2);
        assert_eq!(restore[0].1.operation, "restore_projection");
        let compacted: Vec<(u64, RaftRequest)> =
            serde_json::from_slice(&restore[0].1.payload).unwrap();
        assert_eq!(compacted.len(), 1);
        assert_eq!(compacted[0].1.operation, "upsert_service");
        let spec: serde_json::Value = serde_json::from_slice(&compacted[0].1.payload).unwrap();
        assert_eq!(spec["desired_replicas"], 3);
        let remaining: i64 = state
            .db
            .lock()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM raft_applied_commands", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(
            remaining, 0,
            "journal rows compact after the atomic snapshot write"
        );

        let source_path = snapshots.join("snapshot.bin");
        let source_bytes = std::fs::read(&source_path).unwrap();
        drop(state);
        let reopened =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let replay = reopened.applied_requests_after(0, 10).await.unwrap();
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].0, 2);
        assert_eq!(replay[0].1.operation, "restore_projection");

        let target_db = dir.path().join("target.db");
        let target_snapshots = dir.path().join("target-snapshots");
        let mut target = StoredStateMachine::new(
            target_db.to_str().unwrap(),
            target_snapshots.to_str().unwrap(),
        )
        .unwrap();
        let mut altered_meta = snapshot.meta.clone();
        altered_meta.snapshot_id.push_str("-tampered");
        assert!(target
            .install_snapshot(&altered_meta, Cursor::new(source_bytes.clone()))
            .await
            .is_err());
        assert!(target
            .applied_requests_after(0, 10)
            .await
            .unwrap()
            .is_empty());
        target
            .install_snapshot(&snapshot.meta, Cursor::new(source_bytes))
            .await
            .unwrap();
        let installed_replay = target.applied_requests_after(0, 10).await.unwrap();
        assert_eq!(installed_replay.len(), 1);
        assert_eq!(installed_replay[0].0, 2);
        assert_eq!(installed_replay[0].1.operation, "restore_projection");
        let persisted_target = std::fs::read(target_snapshots.join("snapshot.bin")).unwrap();
        assert_eq!(
            decode_snapshot(&persisted_target)
                .unwrap()
                .state
                .last_applied_index,
            2
        );
    }

    #[tokio::test]
    async fn replay_checkpoint_page_is_atomic_with_snapshot_compaction_and_restart() {
        use tokio::sync::Barrier;

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("raft-sm.db");
        let snapshots = dir.path().join("snapshots");
        let state =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();

        // The admission consume operation belongs to Raft state, not the
        // application StateStore projection. It must still be carried by the
        // snapshot so a fresh Raft state machine can reconstruct it.
        let consumed_join = RaftRequest {
            service_id: "2".into(),
            operation: JOIN_CREDENTIAL_CONSUME_OPERATION.into(),
            payload: Vec::new(),
        };
        state.persist_applied_request(50, &consumed_join).unwrap();
        assert!(state.has_consumed_join_credential(2).unwrap());

        for index in 51..=100u64 {
            let mut spec = sparrow_core::ServiceSpec::new("web", "nginx");
            spec.id = "svc-1".into();
            spec.desired_replicas = index as u32;
            let request = RaftRequest {
                service_id: "svc-1".into(),
                operation: "upsert_service".into(),
                payload: serde_json::to_vec(&spec).unwrap(),
            };
            state.persist_applied_request(index, &request).unwrap();
        }

        let last_applied = Arc::new(Mutex::new(Some(LE::new(*VO::new(1, 1).leader_id(), 100))));
        let membership = Arc::new(Mutex::new(StoredM::default()));
        let mut builder = SnapshotBuilder::new(
            state.db.clone(),
            last_applied,
            membership,
            state.projection_checkpoint.clone(),
            state.projection_checkpoint_index.clone(),
            state.snapshot_gate.clone(),
            state.snapshot_meta.clone(),
            state.snapshot_data.clone(),
            snapshots.to_str().unwrap(),
        );

        // Hold the exact apply/snapshot boundary as a snapshot builder would.
        // The replay caller starts while the old cursor (50) is in flight and
        // must wait rather than pair it with a journal compacted through 100.
        let gate = state.snapshot_gate.clone().lock_owned().await;
        let barrier = Arc::new(Barrier::new(2));
        let (attempting_tx, attempting_rx) = tokio::sync::oneshot::channel();
        let replay_state = state.clone();
        let replay_barrier = barrier.clone();
        let mut replay = tokio::spawn(async move {
            replay_barrier.wait().await;
            let _ = attempting_tx.send(());
            replay_state.applied_requests_after(50, 10).await
        });
        barrier.wait().await;
        attempting_rx.await.unwrap();
        tokio::task::yield_now().await;
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut replay)
                .await
                .is_err(),
            "replay must wait for the snapshot/compaction boundary"
        );

        let snapshot = builder.build_snapshot_under_gate().await.unwrap();
        assert_eq!(snapshot.meta.last_log_id.unwrap().index, 100);
        let post_snapshot = RaftRequest {
            service_id: "svc-after-snapshot".into(),
            operation: "scale".into(),
            payload: br#"{"replicas":7}"#.to_vec(),
        };
        state.persist_applied_request(101, &post_snapshot).unwrap();
        drop(gate);

        let restore_page = tokio::time::timeout(std::time::Duration::from_secs(1), replay)
            .await
            .expect("replay deadlocked on the snapshot gate")
            .unwrap()
            .unwrap();
        assert_eq!(restore_page.len(), 1);
        assert_eq!(restore_page[0].0, 100);
        assert_eq!(restore_page[0].1.operation, "restore_projection");
        let projected: Vec<(u64, RaftRequest)> =
            serde_json::from_slice(&restore_page[0].1.payload).unwrap();
        assert!(projected.iter().any(|(_, request)| {
            request.operation == JOIN_CREDENTIAL_CONSUME_OPERATION && request.service_id == "2"
        }));
        let service = projected
            .iter()
            .find(|(_, request)| request.operation == "upsert_service")
            .expect("snapshot restore must contain the service projection");
        let service_payload: serde_json::Value =
            serde_json::from_slice(&service.1.payload).unwrap();
        assert_eq!(service_payload["desired_replicas"], 100);

        let next_page = state.applied_requests_after(100, 10).await.unwrap();
        assert_eq!(next_page, vec![(101, post_snapshot.clone())]);

        // Simulate recovery from the durable snapshot as the source of truth
        // for internal Raft state, even if the auxiliary consume index needs
        // rebuilding on process start.
        state
            .db
            .lock()
            .unwrap()
            .execute(
                "DELETE FROM raft_consumed_join_credentials WHERE node_id = 2",
                [],
            )
            .unwrap();
        drop(builder);
        drop(state);

        let reopened =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        assert!(reopened.has_consumed_join_credential(2).unwrap());
        let recovered_restore = reopened.applied_requests_after(50, 10).await.unwrap();
        assert_eq!(recovered_restore[0].0, 100);
        assert_eq!(recovered_restore[0].1.operation, "restore_projection");
        let recovered_next = reopened.applied_requests_after(100, 10).await.unwrap();
        assert_eq!(recovered_next, vec![(101, post_snapshot)]);
    }

    #[tokio::test]
    async fn snapshot_cursor_and_membership_share_one_apply_boundary() {
        use std::collections::{BTreeMap, BTreeSet};

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("raft-sm.db");
        let snapshots = dir.path().join("snapshots");
        let state =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let cursor = Arc::new(Mutex::new(Some(LE::new(*VO::new(1, 1).leader_id(), 1))));
        let membership = Arc::new(Mutex::new(StoredM::default()));
        let new_cursor = LE::new(*VO::new(2, 1).leader_id(), 2);
        let new_membership = StoredM::new(
            Some(new_cursor),
            openraft::Membership::new(
                vec![BTreeSet::from([1, 2])],
                BTreeMap::from([
                    (
                        1,
                        openraft::BasicNode {
                            addr: "node-1:7444".into(),
                        },
                    ),
                    (
                        2,
                        openraft::BasicNode {
                            addr: "node-2:7444".into(),
                        },
                    ),
                ]),
            )
            .unwrap(),
        );
        let mut builder = SnapshotBuilder::new(
            state.db.clone(),
            cursor.clone(),
            membership.clone(),
            state.projection_checkpoint.clone(),
            state.projection_checkpoint_index.clone(),
            state.snapshot_gate.clone(),
            state.snapshot_meta.clone(),
            state.snapshot_data.clone(),
            snapshots.to_str().unwrap(),
        );

        // Hold the apply boundary between cursor and membership updates. A
        // concurrent builder must wait, then observe both updates together.
        let gate = state.snapshot_gate.clone().lock_owned().await;
        *cursor.lock().unwrap() = Some(new_cursor);
        let (cursor_written_tx, cursor_written_rx) = tokio::sync::oneshot::channel();
        let (continue_tx, continue_rx) = tokio::sync::oneshot::channel();
        let writer_membership = membership.clone();
        let writer = tokio::spawn(async move {
            let _gate = gate;
            cursor_written_tx.send(()).unwrap();
            continue_rx.await.unwrap();
            *writer_membership.lock().unwrap() = new_membership;
        });
        cursor_written_rx.await.unwrap();
        let build = tokio::spawn(async move { builder.build_snapshot().await });
        tokio::task::yield_now().await;
        continue_tx.send(()).unwrap();
        writer.await.unwrap();
        let snapshot = build.await.unwrap().unwrap();
        assert_eq!(snapshot.meta.last_log_id, Some(new_cursor));
        assert_eq!(snapshot.meta.last_membership.log_id(), &Some(new_cursor));
        let snapshot_bytes = snapshot.snapshot.into_inner();
        let decoded = decode_snapshot(&snapshot_bytes).unwrap();
        assert_eq!(decoded.state.last_applied_index, new_cursor.index);
        assert_eq!(decoded.state.membership_node_ids, vec![1, 2]);
    }

    #[tokio::test]
    async fn installed_snapshot_membership_survives_later_command_and_restart() {
        use std::collections::{BTreeMap, BTreeSet};

        let dir = tempfile::tempdir().unwrap();
        let source_db = dir.path().join("source-sm.db");
        let source_snapshots = dir.path().join("source-snapshots");
        let source = StoredStateMachine::new(
            source_db.to_str().unwrap(),
            source_snapshots.to_str().unwrap(),
        )
        .unwrap();
        let snapshot_cursor = LE::new(*VO::new(2, 1).leader_id(), 2);
        let membership = StoredM::new(
            Some(snapshot_cursor),
            openraft::Membership::new(
                vec![BTreeSet::from([1, 2])],
                BTreeMap::from([
                    (
                        1,
                        openraft::BasicNode {
                            addr: "node-1:7444".into(),
                        },
                    ),
                    (
                        2,
                        openraft::BasicNode {
                            addr: "node-2:7444".into(),
                        },
                    ),
                ]),
            )
            .unwrap(),
        );
        *source.last_applied.lock().unwrap() = Some(snapshot_cursor);
        *source.last_membership.lock().unwrap() = membership;
        let mut builder = SnapshotBuilder::new(
            source.db.clone(),
            source.last_applied.clone(),
            source.last_membership.clone(),
            source.projection_checkpoint.clone(),
            source.projection_checkpoint_index.clone(),
            source.snapshot_gate.clone(),
            source.snapshot_meta.clone(),
            source.snapshot_data.clone(),
            source_snapshots.to_str().unwrap(),
        );
        let built = builder.build_snapshot().await.unwrap();
        assert_eq!(built.meta.last_membership.log_id(), &Some(snapshot_cursor));
        let snapshot_bytes = built.snapshot.into_inner();

        let target_db = dir.path().join("target-sm.db");
        let target_snapshots = dir.path().join("target-snapshots");
        let mut target = StoredStateMachine::new(
            target_db.to_str().unwrap(),
            target_snapshots.to_str().unwrap(),
        )
        .unwrap();
        target
            .install_snapshot(&built.meta, Cursor::new(snapshot_bytes))
            .await
            .unwrap();
        let after_install = target.applied_state().await.unwrap();
        assert_eq!(after_install.0, Some(snapshot_cursor));
        assert_eq!(after_install.1, built.meta.last_membership);

        let later_cursor = LE::new(*VO::new(2, 1).leader_id(), 3);
        let later_command = RaftRequest {
            service_id: "svc-after-snapshot".into(),
            operation: "scale".into(),
            payload: br#"{"replicas":3}"#.to_vec(),
        };
        assert!(target
            .persist_applied_request_at(Some(later_cursor), later_cursor.index, &later_command)
            .unwrap());
        target.persist_applied_cursor(later_cursor, None).unwrap();
        *target.last_applied.lock().unwrap() = Some(later_cursor);
        drop(target);

        let mut reopened = StoredStateMachine::new(
            target_db.to_str().unwrap(),
            target_snapshots.to_str().unwrap(),
        )
        .unwrap();
        let recovered = reopened.applied_state().await.unwrap();
        assert_eq!(recovered.0, Some(later_cursor));
        assert_eq!(recovered.1.log_id(), &Some(snapshot_cursor));
        assert_eq!(
            recovered.1.nodes().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![1, 2]
        );
    }

    #[tokio::test]
    async fn failed_snapshot_write_does_not_compact_the_replay_journal() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("raft-sm.db");
        let snapshots_dir = dir.path().join("snapshots");
        let state = StoredStateMachine::new(
            db.to_str().unwrap(),
            dir.path().join("normal").to_str().unwrap(),
        )
        .unwrap();
        let req = RaftRequest {
            // Use a valid ID so projection reduction succeeds and the test
            // reaches snapshot persistence instead of failing while parsing.
            service_id: "2".into(),
            operation: "delete_overlay_peer".into(),
            payload: Vec::new(),
        };
        state.persist_applied_request(1, &req).unwrap();
        let applied = Arc::new(Mutex::new(Some(LE::new(*VO::new(1, 1).leader_id(), 1))));
        let mut builder = SnapshotBuilder::new(
            state.db.clone(),
            applied,
            Arc::new(Mutex::new(StoredM::default())),
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(Mutex::new(0)),
            state.snapshot_gate.clone(),
            state.snapshot_meta.clone(),
            state.snapshot_data.clone(),
            snapshots_dir.to_str().unwrap(),
        );
        let write_started = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let write_started_by_persister = write_started.clone();
        builder.snapshot_persister = Arc::new(move |snapshot_dir, bytes| {
            persist_snapshot_atomically_with(snapshot_dir, bytes, |file, _| {
                use std::io::Write;
                write_started_by_persister.store(true, std::sync::atomic::Ordering::SeqCst);
                file.write_all(b"partial snapshot")?;
                Err(io::Error::other("injected snapshot write failure"))
            })
        });
        let error = builder.build_snapshot().await.unwrap_err();
        assert!(write_started.load(std::sync::atomic::Ordering::SeqCst));
        assert!(format!("{error:#}").contains("injected snapshot write failure"));
        assert!(!snapshots_dir.join("snapshot.bin").exists());
        assert_eq!(std::fs::read_dir(&snapshots_dir).unwrap().count(), 0);
        assert!(builder.snapshot_meta.lock().unwrap().is_none());
        assert!(builder.snapshot_data.lock().unwrap().is_none());
        assert_eq!(*state.projection_checkpoint_index.lock().unwrap(), 0);
        assert_eq!(
            state.applied_requests_after(0, 10).await.unwrap(),
            vec![(1, req.clone())]
        );
        drop(builder);
        drop(state);
        let reopened = StoredStateMachine::new(
            db.to_str().unwrap(),
            dir.path().join("normal").to_str().unwrap(),
        )
        .unwrap();
        assert_eq!(*reopened.projection_checkpoint_index.lock().unwrap(), 0);
        assert_eq!(
            reopened.applied_requests_after(0, 10).await.unwrap(),
            vec![(1, req)]
        );
    }

    #[test]
    fn legacy_snapshot_without_projection_fails_closed_on_upgrade() {
        #[derive(Serialize)]
        struct LegacySnapshotState {
            last_applied_term: u64,
            last_applied_index: u64,
            last_applied_leader_node_id: u64,
            membership_term: u64,
            membership_node_ids: Vec<u64>,
        }

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("raft-sm.db");
        let snapshots = dir.path().join("snapshots");
        std::fs::create_dir_all(&snapshots).unwrap();
        #[cfg(unix)]
        std::fs::set_permissions(
            &snapshots,
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .unwrap();
        let old = LegacySnapshotState {
            last_applied_term: 3,
            last_applied_index: 41,
            last_applied_leader_node_id: 1,
            membership_term: 3,
            membership_node_ids: vec![1, 2],
        };
        let legacy_path = snapshots.join("snapshot.bin");
        let legacy_bytes = bincode::serialize(&old).unwrap();
        std::fs::write(&legacy_path, &legacy_bytes).unwrap();
        let error = match StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap())
        {
            Ok(_) => panic!("legacy snapshot without projection must be rejected"),
            Err(error) => error,
        };
        assert!(format!("{error:#}").contains("legacy Raft snapshot"));
        assert_eq!(
            std::fs::read(legacy_path).unwrap(),
            legacy_bytes,
            "unsupported legacy data is preserved for an offline migration"
        );
    }

    fn sample_entry(term: u64, node_id: u64, index: u64, op: &str) -> E {
        openraft::Entry {
            log_id: LE::new(*VO::new(term, node_id).leader_id(), index),
            payload: openraft::EntryPayload::Normal(RaftRequest {
                service_id: format!("svc-{index}"),
                operation: op.to_string(),
                payload: b"{}".to_vec(),
            }),
        }
    }

    #[tokio::test]
    async fn raft_log_persists_entries_vote_committed_truncate_and_purge_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("raft-log.db");
        let db_str = db.to_str().unwrap();

        let e1 = sample_entry(1, 1, 1, "upsert_service");
        let e2 = sample_entry(1, 1, 2, "scale");
        let e3 = sample_entry(1, 1, 3, "delete_service");
        let e4 = sample_entry(2, 1, 4, "upsert_overlay_peer");

        {
            let mut log = StoredRaftLog::new(db_str).unwrap();
            log.save_vote(&VO::new_committed(2, 1)).await.unwrap();
            log.append_entries_durable(vec![e1.clone(), e2.clone(), e3.clone()])
                .unwrap();
            log.save_committed(Some(e2.log_id())).await.unwrap();
            log.truncate_after(Some(e2.log_id())).await.unwrap();
            log.append_entries_durable(vec![sample_entry(2, 1, 3, "upsert_service"), e4.clone()])
                .unwrap();
            log.save_committed(Some(e4.log_id())).await.unwrap();
        }

        let mut reopened = StoredRaftLog::new(db_str).unwrap();
        assert_eq!(
            reopened.read_vote().await.unwrap(),
            Some(VO::new_committed(2, 1))
        );
        assert_eq!(reopened.read_committed().await.unwrap(), Some(e4.log_id()));
        let state = reopened.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id, None);
        assert_eq!(state.last_log_id, Some(e4.log_id()));
        let entries = reopened.try_get_log_entries(1..=4).await.unwrap();
        assert_eq!(entries.len(), 4);
        assert_eq!(entries[2].log_id().committed_leader_id().term, 2);
        assert_eq!(entries[3].log_id(), e4.log_id());

        // Purge everything through index 4 and confirm get_log_state + reopen stay consistent.
        reopened.purge(e4.log_id()).await.unwrap();
        drop(reopened);

        let mut after_purge = StoredRaftLog::new(db_str).unwrap();
        let purged_state = after_purge.get_log_state().await.unwrap();
        assert_eq!(purged_state.last_purged_log_id, Some(e4.log_id()));
        assert_eq!(purged_state.last_log_id, Some(e4.log_id()));
        assert_eq!(
            after_purge.read_committed().await.unwrap(),
            Some(e4.log_id())
        );
        assert!(after_purge
            .try_get_log_entries(1..=4)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn raft_vote_integer_bounds_fail_closed_and_roundtrip_sqlite_maximum() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("raft-vote-bounds.db");
        let mut log = StoredRaftLog::new(db.to_str().unwrap()).unwrap();

        log.save_vote(&VO::new_committed(i64::MAX as u64, i64::MAX as u64))
            .await
            .unwrap();
        assert_eq!(
            log.read_vote().await.unwrap(),
            Some(VO::new_committed(i64::MAX as u64, i64::MAX as u64))
        );
        assert!(log
            .save_vote(&VO::new((i64::MAX as u64) + 1, 1))
            .await
            .is_err());

        {
            let inner = log.lock_inner().unwrap();
            inner
                .conn
                .execute("UPDATE raft_hard_state SET term = -1 WHERE id = 1", [])
                .unwrap();
        }
        assert!(log.read_vote().await.is_err());
    }

    #[tokio::test]
    async fn raft_log_fails_closed_on_corrupted_entry_gap_or_legacy_committed_without_entries() {
        let dir = tempfile::tempdir().unwrap();

        // 1. Legacy DB with committed index > 0 and no persisted log entries must fail closed.
        let legacy_db = dir.path().join("legacy-raft-log.db");
        {
            let log = StoredRaftLog::new(legacy_db.to_str().unwrap()).unwrap();
            let inner = log.lock_inner().unwrap();
            inner
                .conn
                .execute("UPDATE raft_committed SET log_index = 6 WHERE id = 1", [])
                .unwrap();
        }
        let err = StoredRaftLog::new(legacy_db.to_str().unwrap())
            .err()
            .expect("legacy committed log without entries must be rejected");
        assert!(format!("{err:#}").contains("no persisted log entries"));

        // 2. Corrupted JSON entry must fail closed.
        let corrupt_db = dir.path().join("corrupt-raft-log.db");
        {
            let log = StoredRaftLog::new(corrupt_db.to_str().unwrap()).unwrap();
            let inner = log.lock_inner().unwrap();
            inner
                .conn
                .execute(
                    "INSERT INTO raft_log_entries (log_index, entry_json) VALUES (1, '{not-json')",
                    [],
                )
                .unwrap();
        }
        let err = StoredRaftLog::new(corrupt_db.to_str().unwrap())
            .err()
            .expect("corrupted entry must be rejected");
        assert!(format!("{err:#}").contains("corrupted Raft log entry"));

        // 3. Gap in persisted log indices must fail closed.
        let gap_db = dir.path().join("gap-raft-log.db");
        {
            let log = StoredRaftLog::new(gap_db.to_str().unwrap()).unwrap();
            let e1 = serde_json::to_string(&sample_entry(1, 1, 1, "scale")).unwrap();
            let e3 = serde_json::to_string(&sample_entry(1, 1, 3, "scale")).unwrap();
            let inner = log.lock_inner().unwrap();
            inner
                .conn
                .execute(
                    "INSERT INTO raft_log_entries (log_index, entry_json) VALUES (1, ?1), (3, ?2)",
                    params![e1, e3],
                )
                .unwrap();
        }
        let err = StoredRaftLog::new(gap_db.to_str().unwrap())
            .err()
            .expect("non-contiguous log must be rejected");
        assert!(format!("{err:#}").contains("non-contiguous Raft log"));
    }

    #[tokio::test]
    async fn raft_log_persistence_failure_preserves_in_memory_and_on_disk_state() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("ro-raft-log.db");
        let db_str = db.to_str().unwrap();

        let mut log = StoredRaftLog::new(db_str).unwrap();
        let e1 = sample_entry(1, 1, 1, "upsert_service");
        let e2 = sample_entry(1, 1, 2, "scale");
        log.append_entries_durable(vec![e1.clone()]).unwrap();
        log.save_committed(Some(e1.log_id())).await.unwrap();

        // Refusing truncate below committed protects durability invariants.
        assert!(log.truncate_after(None).await.is_err());

        // Simulate a write/persistence failure (read-only SQLite connection).
        {
            let inner = log.lock_inner().unwrap();
            inner.conn.execute_batch("PRAGMA query_only = ON;").unwrap();
        }
        assert!(log.append_entries_durable(vec![e2.clone()]).is_err());
        assert!(log.save_vote(&VO::new_committed(5, 1)).await.is_err());
        assert!(log.purge(e1.log_id()).await.is_err());

        // In-memory state must not have advanced on failed persistence.
        let state = log.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id, Some(e1.log_id()));
        assert_eq!(state.last_purged_log_id, None);
        assert_eq!(log.try_get_log_entries(1..=2).await.unwrap().len(), 1);
    }

    #[test]
    fn join_credentials_are_consumed_once_and_survive_state_machine_restart() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("raft-sm.db");
        let snapshots = dir.path().join("snapshots");
        let state =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        assert!(!state.has_consumed_join_credential(2).unwrap());
        let consume = RaftRequest {
            service_id: "2".into(),
            operation: JOIN_CREDENTIAL_CONSUME_OPERATION.into(),
            payload: Vec::new(),
        };
        assert!(state.persist_applied_request(7, &consume).unwrap());
        assert!(state.has_consumed_join_credential(2).unwrap());
        assert!(!state.persist_applied_request(8, &consume).unwrap());
        drop(state);

        let reopened =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        assert!(reopened.has_consumed_join_credential(2).unwrap());
        assert!(!reopened.persist_applied_request(9, &consume).unwrap());
    }

    #[test]
    fn node_identity_transitions_are_conditional_idempotent_and_revocable() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("identity.db");
        let snapshots = dir.path().join("snapshots");
        let state =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let key = "a".repeat(64);
        let auth = node_identity_request(4, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &key).unwrap();
        state.persist_applied_request(10, &auth).unwrap();
        state.persist_applied_request(11, &auth).unwrap(); // replay after lost response
        assert_eq!(
            state.node_identity(4, 1).unwrap().unwrap().state,
            "authorized"
        );
        let conflict =
            node_identity_request(4, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &"b".repeat(64))
                .unwrap();
        assert!(!state.persist_applied_request(12, &conflict).unwrap());
        let activate = node_identity_request(4, ACTIVATE_NODE_IDENTITY_OPERATION, 1, &key).unwrap();
        state.persist_applied_request(13, &activate).unwrap();
        state.persist_applied_request(14, &activate).unwrap();
        assert_eq!(state.node_identity(4, 1).unwrap().unwrap().state, "active");
        let revoke = node_identity_request(4, REVOKE_NODE_IDENTITY_OPERATION, 1, &key).unwrap();
        let next = node_identity_request(4, AUTHORIZE_NODE_IDENTITY_OPERATION, 2, &"c".repeat(64))
            .unwrap();
        state.persist_applied_request(15, &next).unwrap();
        let activate_next =
            node_identity_request(4, ACTIVATE_NODE_IDENTITY_OPERATION, 2, &"c".repeat(64)).unwrap();
        assert!(
            !state.persist_applied_request(16, &activate_next).unwrap(),
            "rotation cannot overlap an active generation"
        );
        state.persist_applied_request(17, &revoke).unwrap();
        assert_eq!(state.node_identity(4, 1).unwrap().unwrap().state, "revoked");
        assert!(!state.persist_applied_request(18, &activate).unwrap());
        state.persist_applied_request(19, &activate_next).unwrap();
        let stale = node_identity_request(4, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &key).unwrap();
        assert!(!state.persist_applied_request(20, &stale).unwrap());
        assert_eq!(state.node_identity(4, 1).unwrap().unwrap().state, "revoked");
        assert_eq!(state.node_identity(4, 2).unwrap().unwrap().state, "active");

        let gen1 = "1".repeat(64);
        let gen2 = "2".repeat(64);
        assert!(state
            .persist_applied_request(
                21,
                &node_identity_request(34, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &gen1).unwrap()
            )
            .unwrap());
        assert!(state
            .persist_applied_request(
                22,
                &node_identity_request(34, AUTHORIZE_NODE_IDENTITY_OPERATION, 2, &gen2).unwrap()
            )
            .unwrap());
        assert_eq!(
            state.node_identity(34, 1).unwrap().unwrap().state,
            "revoked",
            "generation advance tombstones older pending authorization"
        );
        assert!(state
            .persist_applied_request(
                23,
                &node_identity_request(34, REVOKE_NODE_IDENTITY_OPERATION, 2, &gen2).unwrap()
            )
            .unwrap());
        assert!(
            !state
                .persist_applied_request(
                    24,
                    &node_identity_request(34, ACTIVATE_NODE_IDENTITY_OPERATION, 1, &gen1).unwrap()
                )
                .unwrap(),
            "a revoked newer generation must never permit old-generation activation"
        );
    }

    #[tokio::test]
    async fn business_rejections_advance_durable_cursor_and_replay_before_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("identity-before-snapshot.db");
        let snapshots = dir.path().join("identity-before-snapshot-dir");
        let key = "a".repeat(64);
        let wrong_key = "b".repeat(64);
        let state =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let leader = *VO::new(3, 1).leader_id();
        let auth = node_identity_request(33, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &key).unwrap();
        let conflict =
            node_identity_request(33, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &wrong_key).unwrap();
        let activate =
            node_identity_request(33, ACTIVATE_NODE_IDENTITY_OPERATION, 1, &key).unwrap();

        assert!(state
            .persist_applied_request_at(Some(LE::new(leader, 1)), 1, &auth)
            .unwrap());
        assert!(!state
            .persist_applied_request_at(Some(LE::new(leader, 2)), 2, &conflict)
            .unwrap());
        assert!(state
            .persist_applied_request_at(Some(LE::new(leader, 3)), 3, &activate)
            .unwrap());
        assert!(
            !snapshots.join("snapshot.bin").exists(),
            "test must exercise the pre-first-snapshot path"
        );
        drop(state); // Simulate process loss after SQLite commit but before reply/in-memory completion.

        let mut reopened =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let (cursor, _) = reopened.applied_state().await.unwrap();
        assert_eq!(cursor, Some(LE::new(leader, 3)));
        assert_eq!(
            reopened.node_identity(33, 1).unwrap().unwrap().state,
            "active"
        );
        let later = RaftRequest {
            service_id: "svc-after-conflict".into(),
            operation: "scale".into(),
            payload: br#"{"replicas":2}"#.to_vec(),
        };
        assert!(reopened
            .persist_applied_request_at(Some(LE::new(leader, 4)), 4, &later)
            .unwrap());
        drop(reopened);
        let mut reopened =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let (cursor, _) = reopened.applied_state().await.unwrap();
        assert_eq!(cursor, Some(LE::new(leader, 4)));
    }

    #[test]
    fn tombstone_before_authorization_blocks_that_generation() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("identity-pre-revoke.db");
        let snapshots = dir.path().join("snapshots-pre-revoke");
        let state =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let key = "f".repeat(64);
        let revoke = node_identity_request(9, REVOKE_NODE_IDENTITY_OPERATION, 1, &key).unwrap();
        state.persist_applied_request(1, &revoke).unwrap();
        assert_eq!(state.node_identity(9, 1).unwrap().unwrap().state, "revoked");
        let auth = node_identity_request(9, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &key).unwrap();
        assert!(!state.persist_applied_request(2, &auth).unwrap());
        assert_eq!(state.node_identity(9, 1).unwrap().unwrap().state, "revoked");
    }

    #[test]
    fn concurrent_identity_authorization_has_one_durable_winner() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("identity-race.db");
        let snapshots = dir.path().join("snapshots-race");
        let state =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let a = state.clone();
        let b = state.clone();
        let req_a = node_identity_request(5, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &"a".repeat(64))
            .unwrap();
        let req_b = node_identity_request(5, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &"b".repeat(64))
            .unwrap();
        let t1 = std::thread::spawn(move || a.persist_applied_request(1, &req_a));
        let t2 = std::thread::spawn(move || b.persist_applied_request(2, &req_b));
        let outcomes = [t1.join().unwrap().unwrap(), t2.join().unwrap().unwrap()];
        assert_eq!(outcomes.into_iter().filter(|ok| *ok).count(), 1);
        assert!(matches!(
            state.node_identity(5, 1).unwrap().unwrap().state.as_str(),
            "authorized"
        ));
    }

    #[test]
    fn identity_tombstone_survives_projection_compaction_restore_and_restart() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("identity-snapshot.db");
        let snapshots = dir.path().join("snapshots-identity");
        let state =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let key = "d".repeat(64);
        for (index, operation) in [
            (1, AUTHORIZE_NODE_IDENTITY_OPERATION),
            (2, ACTIVATE_NODE_IDENTITY_OPERATION),
            (3, REVOKE_NODE_IDENTITY_OPERATION),
        ] {
            let req = node_identity_request(6, operation, 1, &key).unwrap();
            state.persist_applied_request(index, &req).unwrap();
        }
        let mut projection = ProjectionBuilder::default();
        for (index, operation) in [
            (1, AUTHORIZE_NODE_IDENTITY_OPERATION),
            (2, ACTIVATE_NODE_IDENTITY_OPERATION),
            (3, REVOKE_NODE_IDENTITY_OPERATION),
        ] {
            projection
                .push(index, node_identity_request(6, operation, 1, &key).unwrap())
                .unwrap();
        }
        let snapshot_projection = projection.finish();
        assert_eq!(
            snapshot_projection.len(),
            3,
            "identity transitions must remain in compacted snapshot state"
        );
        drop(state);
        // No snapshot exists: reopening must preserve the durable cursor and
        // rebuild identity state from the pre-snapshot applied journal.
        let reopened =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        assert_eq!(
            reopened.node_identity(6, 1).unwrap().unwrap().state,
            "revoked"
        );
        assert!(!reopened
            .persist_applied_request(
                4,
                &node_identity_request(6, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &key).unwrap()
            )
            .unwrap());
    }

    #[tokio::test]
    async fn raft_snapshot_file_reconstructs_identity_tombstone_after_compaction_and_restart() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("raft-sm-identity-snapshot.db");
        let snapshots = dir.path().join("snapshots-identity-real");
        let state =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let prepared = crate::certs::prepare_node_csr(11, "node-11.example:7444").unwrap();
        let (ca_pem, ca_key_pem, _, _) = crate::certs::generate_ca("test").unwrap();
        let issued = crate::certs::issue_node_certificate_from_csr(
            &prepared.csr_pem,
            11,
            1,
            "node-11.example:7444",
            &prepared.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        state
            .persist_applied_request(
                1,
                &node_identity_request(
                    11,
                    AUTHORIZE_NODE_IDENTITY_OPERATION,
                    1,
                    &prepared.public_key_sha256,
                )
                .unwrap(),
            )
            .unwrap();
        state
            .persist_applied_request(
                2,
                &node_identity_certificate_request(
                    11,
                    1,
                    &prepared.public_key_sha256,
                    &issued.cert_pem,
                )
                .unwrap(),
            )
            .unwrap();
        state
            .persist_applied_request(
                3,
                &node_identity_request(
                    11,
                    ACTIVATE_NODE_IDENTITY_OPERATION,
                    1,
                    &prepared.public_key_sha256,
                )
                .unwrap(),
            )
            .unwrap();
        state
            .persist_applied_request(
                4,
                &node_identity_request(
                    11,
                    REVOKE_NODE_IDENTITY_OPERATION,
                    1,
                    &prepared.public_key_sha256,
                )
                .unwrap(),
            )
            .unwrap();
        let last_applied = Arc::new(Mutex::new(Some(LE::new(*VO::new(2, 1).leader_id(), 4))));
        let membership = Arc::new(Mutex::new(StoredM::default()));
        let mut builder = SnapshotBuilder::new(
            state.db.clone(),
            last_applied,
            membership,
            state.projection_checkpoint.clone(),
            state.projection_checkpoint_index.clone(),
            state.snapshot_gate.clone(),
            state.snapshot_meta.clone(),
            state.snapshot_data.clone(),
            snapshots.to_str().unwrap(),
        );
        let snapshot = builder.build_snapshot().await.unwrap();
        let decoded = decode_snapshot(&snapshot.snapshot.into_inner()).unwrap();
        assert!(decoded
            .state
            .projection_requests
            .iter()
            .any(|(_, req)| req.operation == REVOKE_NODE_IDENTITY_OPERATION));
        assert!(decoded
            .state
            .projection_requests
            .iter()
            .any(|(_, req)| req.operation == RECORD_NODE_CERTIFICATE_OPERATION));
        drop(builder);
        drop(state);
        let reopened =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let restored = reopened.node_identity(11, 1).unwrap().unwrap();
        assert_eq!(restored.state, "revoked");
        assert_eq!(
            restored.certificate_pem.as_deref(),
            Some(issued.cert_pem.as_str())
        );
        assert!(!reopened
            .persist_applied_request(
                5,
                &node_identity_request(
                    11,
                    AUTHORIZE_NODE_IDENTITY_OPERATION,
                    1,
                    &prepared.public_key_sha256
                )
                .unwrap()
            )
            .unwrap());
    }

    #[test]
    fn issued_certificate_is_bound_to_authorized_identity_and_retry_survives_restart() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("identity-certificate.db");
        let snapshots = dir.path().join("snapshots-identity-certificate");
        let state =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let prepared = crate::certs::prepare_node_csr(12, "node-12.example:7444").unwrap();
        let (ca_pem, ca_key_pem, _, _) = crate::certs::generate_ca("test").unwrap();
        let issued = crate::certs::issue_node_certificate_from_csr(
            &prepared.csr_pem,
            12,
            1,
            "node-12.example:7444",
            &prepared.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let authorization = node_identity_request(
            12,
            AUTHORIZE_NODE_IDENTITY_OPERATION,
            1,
            &prepared.public_key_sha256,
        )
        .unwrap();
        state.persist_applied_request(1, &authorization).unwrap();
        let certificate =
            node_identity_certificate_request(12, 1, &prepared.public_key_sha256, &issued.cert_pem)
                .unwrap();
        state.persist_applied_request(2, &certificate).unwrap();
        state.persist_applied_request(3, &certificate).unwrap(); // lost response/retry
        let record = state.node_identity(12, 1).unwrap().unwrap();
        assert_eq!(
            record.certificate_pem.as_deref(),
            Some(issued.cert_pem.as_str())
        );
        state
            .persist_applied_request(
                4,
                &node_identity_request(
                    12,
                    ACTIVATE_NODE_IDENTITY_OPERATION,
                    1,
                    &prepared.public_key_sha256,
                )
                .unwrap(),
            )
            .unwrap();
        state
            .persist_applied_request(
                5,
                &node_identity_request(
                    12,
                    REVOKE_NODE_IDENTITY_OPERATION,
                    1,
                    &prepared.public_key_sha256,
                )
                .unwrap(),
            )
            .unwrap();
        drop(state);
        let reopened =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let record = reopened.node_identity(12, 1).unwrap().unwrap();
        assert_eq!(record.state, "revoked");
        assert_eq!(
            record.certificate_pem.as_deref(),
            Some(issued.cert_pem.as_str())
        );
        assert!(
            !reopened.persist_applied_request(6, &certificate).unwrap(),
            "revoked identity must reject late certificate retries"
        );
    }

    #[test]
    fn identity_transition_failure_rolls_back_command_and_state() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("identity-failure.db");
        let snapshots = dir.path().join("snapshots-failure");
        let state =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        state
            .db
            .lock()
            .unwrap()
            .execute_batch("PRAGMA query_only=ON")
            .unwrap();
        let req = node_identity_request(8, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &"e".repeat(64))
            .unwrap();
        assert!(state.persist_applied_request(1, &req).is_err());
        assert!(state.node_identity(8, 1).unwrap().is_none());
    }

    #[tokio::test]
    async fn fragmented_founder_bootstrap_snapshot_and_permanent_pin_cutover() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("founder-frag.db");
        let snapshots = dir.path().join("snapshots-founder-frag");
        let state =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let founder_key = "1".repeat(64);
        let wrong_key = "2".repeat(64);
        let pin = crate::certs::TlsNodeIdentity {
            node_id: 1,
            generation: 1,
            public_key_sha256: founder_key.clone(),
        };
        let wrong_pin = crate::certs::TlsNodeIdentity {
            node_id: 1,
            generation: 1,
            public_key_sha256: wrong_key,
        };
        assert!(state.is_founder_bootstrap_pin_allowed(Some(&pin)).unwrap());

        let leader = *VO::new(1, 1).leader_id();
        // Fragment 1: AUTHORIZE(1) lands before ACTIVATE(1).
        state
            .persist_applied_request_at(
                Some(LE::new(leader, 1)),
                1,
                &node_identity_request(1, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &founder_key)
                    .unwrap(),
            )
            .unwrap();
        assert!(!state
            .applied_requests_after(0, 10)
            .await
            .unwrap()
            .is_empty());
        drop(state);
        let state =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        assert!(state.has_applied_entries());
        assert!(state.active_node_identity(1).unwrap().is_none());
        assert!(state.is_founder_bootstrap_pin_allowed(Some(&pin)).unwrap());
        assert!(!state
            .is_founder_bootstrap_pin_allowed(Some(&wrong_pin))
            .unwrap());

        // Snapshot + restore of partial founder state preserves founder authorization
        // (regression guard for ProjectionBuilder::push supporting node_id == 1).
        let last_applied = Arc::new(Mutex::new(Some(LE::new(leader, 1))));
        let membership = Arc::new(Mutex::new(StoredM::default()));
        let mut builder = SnapshotBuilder::new(
            state.db.clone(),
            last_applied,
            membership,
            state.projection_checkpoint.clone(),
            state.projection_checkpoint_index.clone(),
            state.snapshot_gate.clone(),
            state.snapshot_meta.clone(),
            state.snapshot_data.clone(),
            snapshots.to_str().unwrap(),
        );
        let built = builder.build_snapshot().await.unwrap();
        drop(builder);

        let dir2 = tempfile::tempdir().unwrap();
        let mut replica = StoredStateMachine::new(
            dir2.path().join("replica.db").to_str().unwrap(),
            dir2.path().join("replica-snaps").to_str().unwrap(),
        )
        .unwrap();
        replica
            .install_snapshot(&built.meta, built.snapshot)
            .await
            .unwrap();
        drop(replica);
        let replica = StoredStateMachine::new(
            dir2.path().join("replica.db").to_str().unwrap(),
            dir2.path().join("replica-snaps").to_str().unwrap(),
        )
        .unwrap();
        assert!(replica.has_applied_entries());
        assert!(replica
            .is_founder_bootstrap_pin_allowed(Some(&pin))
            .unwrap());
        assert!(!replica
            .is_founder_bootstrap_pin_allowed(Some(&wrong_pin))
            .unwrap());

        // ACTIVATE(1) permanently disables bootstrap pin fallback, even if
        // founder 1 is later tombstoned and active_node_identity(1) is None.
        assert!(replica
            .persist_applied_request_at(
                Some(LE::new(leader, 2)),
                2,
                &node_identity_request(1, ACTIVATE_NODE_IDENTITY_OPERATION, 1, &founder_key)
                    .unwrap(),
            )
            .unwrap());
        assert!(!replica
            .is_founder_bootstrap_pin_allowed(Some(&pin))
            .unwrap());
        assert!(replica
            .persist_applied_request_at(
                Some(LE::new(leader, 3)),
                3,
                &node_identity_request(1, REVOKE_NODE_IDENTITY_OPERATION, 1, &founder_key).unwrap(),
            )
            .unwrap());
        assert!(replica.active_node_identity(1).unwrap().is_none());
        assert!(!replica
            .is_founder_bootstrap_pin_allowed(Some(&pin))
            .unwrap());
        drop(replica);
        let replica_reopened = StoredStateMachine::new(
            dir2.path().join("replica.db").to_str().unwrap(),
            dir2.path().join("replica-snaps").to_str().unwrap(),
        )
        .unwrap();
        assert!(!replica_reopened
            .is_founder_bootstrap_pin_allowed(Some(&pin))
            .unwrap());

        // Direct tombstone on founder 1 before activation also locks bootstrap pin out.
        let dir3 = tempfile::tempdir().unwrap();
        let pre_revoked = StoredStateMachine::new(
            dir3.path().join("pre.db").to_str().unwrap(),
            dir3.path().join("pre-snaps").to_str().unwrap(),
        )
        .unwrap();
        assert!(pre_revoked
            .persist_applied_request(
                1,
                &node_identity_request(1, REVOKE_NODE_IDENTITY_OPERATION, 1, &founder_key).unwrap(),
            )
            .unwrap());
        assert!(!pre_revoked
            .is_founder_bootstrap_pin_allowed(Some(&pin))
            .unwrap());
    }

    #[tokio::test]
    async fn removal_barrier_blocks_rotation_and_join_consume_and_survives_snapshot_restart() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("removal-barrier.db");
        let snapshots = dir.path().join("snapshots-removal-barrier");
        let state =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let key1 = "a".repeat(64);
        let key2 = "b".repeat(64);
        let key3 = "c".repeat(64);
        let prepared = crate::certs::prepare_node_csr(2, "node-2.example:7444").unwrap();
        let (ca_pem, ca_key_pem, _, _) = crate::certs::generate_ca("removal-sm-test").unwrap();
        let issued = crate::certs::issue_node_certificate_from_csr(
            &prepared.csr_pem,
            2,
            2,
            "node-2.example:7444",
            &prepared.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();

        assert!(state
            .persist_applied_request(
                1,
                &node_identity_request(2, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &key1).unwrap()
            )
            .unwrap());
        assert!(state
            .persist_applied_request(
                2,
                &node_identity_request(2, ACTIVATE_NODE_IDENTITY_OPERATION, 1, &key1).unwrap()
            )
            .unwrap());
        assert!(state
            .persist_applied_request(
                3,
                &node_identity_request(
                    2,
                    AUTHORIZE_NODE_IDENTITY_OPERATION,
                    2,
                    &prepared.public_key_sha256
                )
                .unwrap()
            )
            .unwrap());

        assert!(state
            .persist_applied_request(
                4,
                &node_removal_request(2, BEGIN_NODE_REMOVAL_OPERATION).unwrap()
            )
            .unwrap());
        assert!(state.is_node_removal_pending(2).unwrap());

        assert!(!state
            .persist_applied_request(
                5,
                &node_identity_request(2, AUTHORIZE_NODE_IDENTITY_OPERATION, 3, &key3).unwrap()
            )
            .unwrap());
        assert!(!state
            .persist_applied_request(
                6,
                &node_identity_certificate_request(
                    2,
                    2,
                    &prepared.public_key_sha256,
                    &issued.cert_pem
                )
                .unwrap()
            )
            .unwrap());
        assert!(!state
            .persist_applied_request(
                7,
                &node_identity_request(
                    2,
                    ACTIVATE_NODE_IDENTITY_OPERATION,
                    2,
                    &prepared.public_key_sha256
                )
                .unwrap()
            )
            .unwrap());
        assert!(!state
            .persist_applied_request(
                8,
                &RaftRequest {
                    service_id: "2".into(),
                    operation: JOIN_CREDENTIAL_CONSUME_OPERATION.into(),
                    payload: Vec::new(),
                }
            )
            .unwrap());
        assert!(!state
            .persist_applied_request(
                9,
                &node_removal_request(2, COMPLETE_NODE_REMOVAL_OPERATION).unwrap()
            )
            .unwrap());

        let last_applied = Arc::new(Mutex::new(Some(LE::new(*VO::new(2, 1).leader_id(), 9))));
        let membership = Arc::new(Mutex::new(StoredM::default()));
        let mut builder = SnapshotBuilder::new(
            state.db.clone(),
            last_applied,
            membership,
            state.projection_checkpoint.clone(),
            state.projection_checkpoint_index.clone(),
            state.snapshot_gate.clone(),
            state.snapshot_meta.clone(),
            state.snapshot_data.clone(),
            snapshots.to_str().unwrap(),
        );
        let built = builder.build_snapshot().await.unwrap();
        drop(builder);

        let dir2 = tempfile::tempdir().unwrap();
        let mut restored = StoredStateMachine::new(
            dir2.path().join("restored.db").to_str().unwrap(),
            dir2.path().join("restored-snaps").to_str().unwrap(),
        )
        .unwrap();
        restored
            .install_snapshot(&built.meta, built.snapshot)
            .await
            .unwrap();
        drop(restored);
        let restored = StoredStateMachine::new(
            dir2.path().join("restored.db").to_str().unwrap(),
            dir2.path().join("restored-snaps").to_str().unwrap(),
        )
        .unwrap();
        assert!(restored.is_node_removal_pending(2).unwrap());
        assert!(
            !restored.has_consumed_join_credential(2).unwrap(),
            "rejected join credential consume must never be projected by snapshot"
        );
        assert!(!restored
            .persist_applied_request(
                10,
                &node_identity_request(2, AUTHORIZE_NODE_IDENTITY_OPERATION, 3, &key2).unwrap()
            )
            .unwrap());

        assert!(restored
            .persist_applied_request(
                11,
                &node_removal_request(2, REVOKE_CURRENT_NODE_IDENTITIES_OPERATION).unwrap()
            )
            .unwrap());
        assert_eq!(
            restored.node_identity(2, 1).unwrap().unwrap().state,
            "revoked"
        );
        assert_eq!(
            restored.node_identity(2, 2).unwrap().unwrap().state,
            "revoked"
        );
        assert!(restored
            .persist_applied_request(
                12,
                &node_removal_request(2, COMPLETE_NODE_REMOVAL_OPERATION).unwrap()
            )
            .unwrap());
        assert!(!restored.is_node_removal_pending(2).unwrap());
    }

    #[tokio::test]
    async fn rejected_security_and_invalid_identity_commands_do_not_block_snapshot_or_leak_effects()
    {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("rejected-snap.db");
        let snapshots = dir.path().join("snaps-rejected");
        let state =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let leader = *VO::new(2, 1).leader_id();
        let key2 = "2".repeat(64);
        let key_bad = "f".repeat(64);

        assert!(state
            .persist_applied_request_at(
                Some(LE::new(leader, 1)),
                1,
                &node_identity_request(2, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &key2).unwrap()
            )
            .unwrap());
        assert!(state
            .persist_applied_request_at(
                Some(LE::new(leader, 2)),
                2,
                &node_removal_request(3, BEGIN_NODE_REMOVAL_OPERATION).unwrap()
            )
            .unwrap());
        // Rejected during removal: must NOT leak into snapshot.
        assert!(!state
            .persist_applied_request_at(
                Some(LE::new(leader, 3)),
                3,
                &RaftRequest {
                    service_id: "3".into(),
                    operation: JOIN_CREDENTIAL_CONSUME_OPERATION.into(),
                    payload: Vec::new(),
                }
            )
            .unwrap());
        // Out-of-range generation deterministically rejected: must NOT block compaction.
        let malformed = RaftRequest {
            service_id: "2".into(),
            operation: AUTHORIZE_NODE_IDENTITY_OPERATION.into(),
            payload: serde_json::to_vec(&NodeIdentityTransition {
                generation: u64::MAX,
                public_key_sha256: key_bad,
            })
            .unwrap(),
        };
        assert!(!state
            .persist_applied_request_at(Some(LE::new(leader, 4)), 4, &malformed)
            .unwrap());
        assert!(state
            .persist_applied_request_at(
                Some(LE::new(leader, 5)),
                5,
                &node_identity_request(2, ACTIVATE_NODE_IDENTITY_OPERATION, 1, &key2).unwrap()
            )
            .unwrap());
        assert!(state
            .persist_applied_request_at(
                Some(LE::new(leader, 6)),
                6,
                &node_removal_request(3, COMPLETE_NODE_REMOVAL_OPERATION).unwrap()
            )
            .unwrap());

        let last_applied = Arc::new(Mutex::new(Some(LE::new(leader, 6))));
        let membership = Arc::new(Mutex::new(StoredM::default()));
        let mut builder = SnapshotBuilder::new(
            state.db.clone(),
            last_applied,
            membership,
            state.projection_checkpoint.clone(),
            state.projection_checkpoint_index.clone(),
            state.snapshot_gate.clone(),
            state.snapshot_meta.clone(),
            state.snapshot_data.clone(),
            snapshots.to_str().unwrap(),
        );
        let built = builder.build_snapshot().await.unwrap();
        let bytes = built.snapshot.clone().into_inner();
        let decoded = decode_snapshot(&bytes).unwrap();
        assert!(
            !decoded
                .state
                .projection_requests
                .iter()
                .any(|(_, req)| req.operation == JOIN_CREDENTIAL_CONSUME_OPERATION),
            "rejected join credential consume must be excluded from snapshot projection"
        );
        assert_eq!(
            decoded.state.founder_bootstrap_phase,
            FounderBootstrapPhase::Pending
        );
        drop(builder);

        let dir2 = tempfile::tempdir().unwrap();
        let mut replica = StoredStateMachine::new(
            dir2.path().join("replica.db").to_str().unwrap(),
            dir2.path().join("replica-snaps").to_str().unwrap(),
        )
        .unwrap();
        replica
            .install_snapshot(&built.meta, built.snapshot)
            .await
            .unwrap();
        drop(replica);
        let replica = StoredStateMachine::new(
            dir2.path().join("replica.db").to_str().unwrap(),
            dir2.path().join("replica-snaps").to_str().unwrap(),
        )
        .unwrap();
        assert!(!replica.has_consumed_join_credential(3).unwrap());
        assert_eq!(
            replica.node_identity(2, 1).unwrap().unwrap().state,
            "active"
        );
        assert!(replica
            .persist_applied_request_at(
                Some(LE::new(leader, 7)),
                7,
                &RaftRequest {
                    service_id: "3".into(),
                    operation: JOIN_CREDENTIAL_CONSUME_OPERATION.into(),
                    payload: Vec::new(),
                }
            )
            .unwrap());
        assert!(replica.has_consumed_join_credential(3).unwrap());
    }

    #[tokio::test]
    async fn snapshot_preserves_explicit_bootstrap_phase_despite_multi_member_membership() {
        use std::collections::BTreeSet;
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("boot-phase.db");
        let snapshots = dir.path().join("snaps-boot-phase");
        let state =
            StoredStateMachine::new(db.to_str().unwrap(), snapshots.to_str().unwrap()).unwrap();
        let leader = *VO::new(1, 1).leader_id();
        let fp1 = "1".repeat(64);
        let pin1 = crate::certs::TlsNodeIdentity {
            node_id: 1,
            generation: 1,
            public_key_sha256: fp1.clone(),
        };

        assert!(state
            .persist_applied_request_at(
                Some(LE::new(leader, 1)),
                1,
                &node_identity_request(1, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &fp1).unwrap(),
            )
            .unwrap());

        let two_members = openraft::Membership::new_with_defaults(vec![BTreeSet::from([1, 2])], []);
        let stored_m = StoredMembership::new(Some(LE::new(leader, 2)), two_members);
        let last_applied = Arc::new(Mutex::new(Some(LE::new(leader, 2))));
        let membership = Arc::new(Mutex::new(stored_m));
        let mut builder = SnapshotBuilder::new(
            state.db.clone(),
            last_applied.clone(),
            membership.clone(),
            state.projection_checkpoint.clone(),
            state.projection_checkpoint_index.clone(),
            state.snapshot_gate.clone(),
            state.snapshot_meta.clone(),
            state.snapshot_data.clone(),
            snapshots.to_str().unwrap(),
        );
        let built = builder.build_snapshot().await.unwrap();
        let decoded = decode_snapshot(&built.snapshot.clone().into_inner()).unwrap();
        assert_eq!(
            decoded.state.founder_bootstrap_phase,
            FounderBootstrapPhase::Pending
        );
        drop(builder);

        let dir2 = tempfile::tempdir().unwrap();
        let mut replica = StoredStateMachine::new(
            dir2.path().join("replica.db").to_str().unwrap(),
            dir2.path().join("replica-snaps").to_str().unwrap(),
        )
        .unwrap();
        replica
            .install_snapshot(&built.meta, built.snapshot)
            .await
            .unwrap();
        drop(replica);
        let replica = StoredStateMachine::new(
            dir2.path().join("replica.db").to_str().unwrap(),
            dir2.path().join("replica-snaps").to_str().unwrap(),
        )
        .unwrap();
        assert!(
            replica
                .is_founder_bootstrap_pin_allowed(Some(&pin1))
                .unwrap(),
            "explicit Pending phase must survive snapshot install + restart even with >1 members"
        );

        assert!(replica
            .persist_applied_request_at(
                Some(LE::new(leader, 3)),
                3,
                &node_identity_request(1, ACTIVATE_NODE_IDENTITY_OPERATION, 1, &fp1).unwrap(),
            )
            .unwrap());
        assert!(replica
            .persist_applied_request_at(
                Some(LE::new(leader, 4)),
                4,
                &node_identity_request(1, REVOKE_NODE_IDENTITY_OPERATION, 1, &fp1).unwrap(),
            )
            .unwrap());
        assert!(!replica
            .is_founder_bootstrap_pin_allowed(Some(&pin1))
            .unwrap());

        let last_applied2 = Arc::new(Mutex::new(Some(LE::new(leader, 4))));
        let mut builder2 = SnapshotBuilder::new(
            replica.db.clone(),
            last_applied2,
            membership,
            replica.projection_checkpoint.clone(),
            replica.projection_checkpoint_index.clone(),
            replica.snapshot_gate.clone(),
            replica.snapshot_meta.clone(),
            replica.snapshot_data.clone(),
            dir2.path().join("replica-snaps").to_str().unwrap(),
        );
        let built2 = builder2.build_snapshot().await.unwrap();
        let decoded2 = decode_snapshot(&built2.snapshot.clone().into_inner()).unwrap();
        assert_eq!(
            decoded2.state.founder_bootstrap_phase,
            FounderBootstrapPhase::Completed
        );
        drop(builder2);

        let dir3 = tempfile::tempdir().unwrap();
        let mut replica2 = StoredStateMachine::new(
            dir3.path().join("r2.db").to_str().unwrap(),
            dir3.path().join("r2-snaps").to_str().unwrap(),
        )
        .unwrap();
        replica2
            .install_snapshot(&built2.meta, built2.snapshot)
            .await
            .unwrap();
        drop(replica2);
        let replica2 = StoredStateMachine::new(
            dir3.path().join("r2.db").to_str().unwrap(),
            dir3.path().join("r2-snaps").to_str().unwrap(),
        )
        .unwrap();
        assert!(
            !replica2.is_founder_bootstrap_pin_allowed(Some(&pin1)).unwrap(),
            "explicit Completed phase must remain closed after founder tombstone snapshot + restart"
        );
    }

    #[tokio::test]
    async fn leader_bootstrap_pin_survives_old_snapshot_and_closes_on_activation_or_tombstone() {
        use std::collections::BTreeSet;
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("sm.db");
        let snaps = dir.path().join("snaps");
        let sm = StoredStateMachine::new(db.to_str().unwrap(), snaps.to_str().unwrap()).unwrap();
        let fp1 = "1".repeat(64);
        let fp2 = "2".repeat(64);
        let pin2 = crate::certs::TlsNodeIdentity {
            node_id: 2,
            generation: 1,
            public_key_sha256: fp2.clone(),
        };
        let mismatched = crate::certs::TlsNodeIdentity {
            node_id: 2,
            generation: 2,
            public_key_sha256: fp2.clone(),
        };

        assert!(sm.is_leader_bootstrap_pin_allowed(Some(&pin2)).unwrap());

        // Build an older snapshot BEFORE node 2 existed (founder 1 only).
        let leader1 = *VO::new(1, 1).leader_id();
        assert!(sm
            .persist_applied_request_at(
                Some(LE::new(leader1, 1)),
                1,
                &node_identity_request(1, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &fp1).unwrap(),
            )
            .unwrap());
        assert!(sm
            .persist_applied_request_at(
                Some(LE::new(leader1, 2)),
                2,
                &node_identity_request(1, ACTIVATE_NODE_IDENTITY_OPERATION, 1, &fp1).unwrap(),
            )
            .unwrap());
        let old_mem = StoredMembership::new(
            Some(LE::new(leader1, 2)),
            openraft::Membership::new_with_defaults(vec![BTreeSet::from([1])], []),
        );
        let mut old_builder = SnapshotBuilder::new(
            sm.db.clone(),
            Arc::new(Mutex::new(Some(LE::new(leader1, 2)))),
            Arc::new(Mutex::new(old_mem)),
            sm.projection_checkpoint.clone(),
            sm.projection_checkpoint_index.clone(),
            sm.snapshot_gate.clone(),
            sm.snapshot_meta.clone(),
            sm.snapshot_data.clone(),
            snaps.to_str().unwrap(),
        );
        let older_snapshot = old_builder.build_snapshot().await.unwrap();
        drop(old_builder);

        // Install that older snapshot onto a fresh joiner holding `pin2` and restart.
        let join_dir = tempfile::tempdir().unwrap();
        let join_db = join_dir.path().join("join-sm.db");
        let join_snaps = join_dir.path().join("join-snaps");
        let mut join_sm =
            StoredStateMachine::new(join_db.to_str().unwrap(), join_snaps.to_str().unwrap())
                .unwrap();
        join_sm
            .install_snapshot(&older_snapshot.meta, older_snapshot.snapshot)
            .await
            .unwrap();
        drop(join_sm);

        let join_restarted =
            StoredStateMachine::new(join_db.to_str().unwrap(), join_snaps.to_str().unwrap())
                .unwrap();
        assert!(
            join_restarted.is_leader_bootstrap_pin_allowed(Some(&pin2)).unwrap(),
            "leader pin must remain valid after installing a snapshot taken before leader 2 existed"
        );

        // Authorizing matching `(2, 1, fp2)` keeps pin valid; mismatched generation closes it.
        assert!(join_restarted
            .persist_applied_request(
                3,
                &node_identity_request(2, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &fp2).unwrap()
            )
            .unwrap());
        assert!(join_restarted
            .is_leader_bootstrap_pin_allowed(Some(&pin2))
            .unwrap());
        assert!(!join_restarted
            .is_leader_bootstrap_pin_allowed(Some(&mismatched))
            .unwrap());

        // Activating `(2, 1, fp2)` permanently closes bootstrap pin.
        assert!(join_restarted
            .persist_applied_request(
                4,
                &node_identity_request(2, ACTIVATE_NODE_IDENTITY_OPERATION, 1, &fp2).unwrap()
            )
            .unwrap());
        assert!(!join_restarted
            .is_leader_bootstrap_pin_allowed(Some(&pin2))
            .unwrap());

        // Tombstone before activation also closes leader pin across snapshot + restart.
        let tomb_dir = tempfile::tempdir().unwrap();
        let tomb_sm = StoredStateMachine::new(
            tomb_dir.path().join("t.db").to_str().unwrap(),
            tomb_dir.path().join("s").to_str().unwrap(),
        )
        .unwrap();
        assert!(tomb_sm
            .persist_applied_request(
                1,
                &node_identity_request(2, REVOKE_NODE_IDENTITY_OPERATION, 1, &fp2).unwrap()
            )
            .unwrap());
        assert!(!tomb_sm
            .is_leader_bootstrap_pin_allowed(Some(&pin2))
            .unwrap());
    }

    #[tokio::test]
    async fn bootstrap_identity_selection_is_coherent_across_founder_activation_and_revocation() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("sm.db");
        let snaps = dir.path().join("snaps");
        let sm = StoredStateMachine::new(db.to_str().unwrap(), snaps.to_str().unwrap()).unwrap();
        let fingerprint = "a".repeat(64);
        let pin = crate::certs::TlsNodeIdentity {
            node_id: 1,
            generation: 1,
            public_key_sha256: fingerprint.clone(),
        };
        let leader = *VO::new(1, 1).leader_id();

        assert_eq!(
            sm.bootstrap_peer_identity(1, Some(&pin), true).unwrap(),
            pin
        );
        assert!(sm
            .persist_applied_request(
                1,
                &node_identity_request(1, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &fingerprint)
                    .unwrap(),
            )
            .unwrap());

        // Deterministically place activation between the two reads made by the
        // old implementation: first active identity is absent, then the pin
        // is no longer allowed. The split decision failed despite a usable
        // active identity now being present.
        let active_before_transition = sm.active_node_identity(1).unwrap();
        assert!(active_before_transition.is_none());
        assert!(sm.is_founder_bootstrap_pin_allowed(Some(&pin)).unwrap());
        assert!(sm
            .persist_applied_request_at(
                Some(LE::new(leader, 2)),
                2,
                &node_identity_request(1, ACTIVATE_NODE_IDENTITY_OPERATION, 1, &fingerprint)
                    .unwrap(),
            )
            .unwrap());
        assert!(!sm.is_founder_bootstrap_pin_allowed(Some(&pin)).unwrap());

        let selected = sm.bootstrap_peer_identity(1, Some(&pin), true).unwrap();
        assert_eq!(
            selected, pin,
            "the atomic selection must return the newly active identity"
        );

        assert!(sm
            .persist_applied_request_at(
                Some(LE::new(leader, 3)),
                3,
                &node_identity_request(1, REVOKE_NODE_IDENTITY_OPERATION, 1, &fingerprint).unwrap(),
            )
            .unwrap());
        assert!(
            sm.bootstrap_peer_identity(1, Some(&pin), true).is_err(),
            "a revoked identity must not be reauthorized through the bootstrap pin"
        );
    }

    #[tokio::test]
    async fn install_snapshot_rejects_semantically_invalid_snapshot_preserving_prior_state_and_restart(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let src_db = dir.path().join("src.db");
        let src_snaps = dir.path().join("src-snaps");
        let rep_db = dir.path().join("rep.db");
        let rep_snaps = dir.path().join("rep-snaps");
        let source =
            StoredStateMachine::new(src_db.to_str().unwrap(), src_snaps.to_str().unwrap()).unwrap();
        let mut replica =
            StoredStateMachine::new(rep_db.to_str().unwrap(), rep_snaps.to_str().unwrap()).unwrap();

        let leader = *VO::new(1, 1).leader_id();
        let key2_g1 = "2".repeat(64);
        let key2_g2 = "3".repeat(64);
        assert!(source
            .persist_applied_request_at(
                Some(LE::new(leader, 1)),
                1,
                &node_identity_request(2, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &key2_g1).unwrap(),
            )
            .unwrap());
        assert!(source
            .persist_applied_request_at(
                Some(LE::new(leader, 2)),
                2,
                &node_identity_request(2, ACTIVATE_NODE_IDENTITY_OPERATION, 1, &key2_g1).unwrap(),
            )
            .unwrap());
        assert!(source
            .persist_applied_request_at(
                Some(LE::new(leader, 3)),
                3,
                &RaftRequest {
                    service_id: "3".into(),
                    operation: JOIN_CREDENTIAL_CONSUME_OPERATION.into(),
                    payload: Vec::new(),
                },
            )
            .unwrap());

        let mut builder = SnapshotBuilder::new(
            source.db.clone(),
            Arc::new(Mutex::new(Some(LE::new(leader, 3)))),
            Arc::new(Mutex::new(StoredM::default())),
            source.projection_checkpoint.clone(),
            source.projection_checkpoint_index.clone(),
            source.snapshot_gate.clone(),
            source.snapshot_meta.clone(),
            source.snapshot_data.clone(),
            src_snaps.to_str().unwrap(),
        );
        let valid_snap = builder.build_snapshot().await.unwrap();
        let valid_bytes = valid_snap.snapshot.clone().into_inner();
        let valid_payload = decode_snapshot(&valid_bytes).unwrap();
        drop(builder);

        replica
            .install_snapshot(&valid_snap.meta, Cursor::new(valid_bytes.clone()))
            .await
            .unwrap();
        // Apply an additional valid post-snapshot command on replica.
        assert!(replica
            .persist_applied_request_at(
                Some(LE::new(leader, 4)),
                4,
                &node_identity_request(2, AUTHORIZE_NODE_IDENTITY_OPERATION, 2, &key2_g2).unwrap(),
            )
            .unwrap());

        let prior_snap_path = rep_snaps.join("snapshot.bin");
        let prior_bytes = std::fs::read(&prior_snap_path).unwrap();
        let prior_sha = sha256_hex(&prior_bytes);

        // 1. Rejected identity transition (cannot activate nonexistent gen 99).
        let mut bad_transition = decode_snapshot(&valid_bytes).unwrap();
        bad_transition.state.projection_requests.push((
            4,
            node_identity_request(2, ACTIVATE_NODE_IDENTITY_OPERATION, 99, &key2_g2).unwrap(),
        ));
        bad_transition.meta.last_log_id = Some(LE::new(leader, 4));
        bad_transition.meta.snapshot_id = "1-4-1".into();
        bad_transition.state.last_applied_index = 4;
        let bad_transition_bytes = bincode::serialize(&bad_transition).unwrap();
        assert!(replica
            .install_snapshot(&bad_transition.meta, Cursor::new(bad_transition_bytes))
            .await
            .is_err());

        // 2. Invalid consumed join credential (node_id=1 founder).
        let mut bad_cred = decode_snapshot(&valid_bytes).unwrap();
        bad_cred.state.projection_requests.push((
            4,
            RaftRequest {
                service_id: "1".into(),
                operation: JOIN_CREDENTIAL_CONSUME_OPERATION.into(),
                payload: Vec::new(),
            },
        ));
        bad_cred.meta.last_log_id = Some(LE::new(leader, 4));
        bad_cred.meta.snapshot_id = "1-4-1-cred".into();
        bad_cred.state.last_applied_index = 4;
        let bad_cred_bytes = bincode::serialize(&bad_cred).unwrap();
        assert!(replica
            .install_snapshot(&bad_cred.meta, Cursor::new(bad_cred_bytes))
            .await
            .is_err());

        // 3. Duplicate join credential consumption for the same node_id.
        let mut dup_cred = decode_snapshot(&valid_bytes).unwrap();
        dup_cred.state.projection_requests.push((
            4,
            RaftRequest {
                service_id: "3".into(),
                operation: JOIN_CREDENTIAL_CONSUME_OPERATION.into(),
                payload: Vec::new(),
            },
        ));
        dup_cred.meta.last_log_id = Some(LE::new(leader, 4));
        dup_cred.meta.snapshot_id = "1-4-1-dup".into();
        dup_cred.state.last_applied_index = 4;
        let dup_cred_bytes = bincode::serialize(&dup_cred).unwrap();
        assert!(replica
            .install_snapshot(&dup_cred.meta, Cursor::new(dup_cred_bytes))
            .await
            .is_err());

        // 4. Cursor mismatch between `meta.last_log_id` and `state.last_applied_index`.
        let mut bad_cursor = decode_snapshot(&valid_bytes).unwrap();
        bad_cursor.state.last_applied_index = 99;
        let bad_cursor_bytes = bincode::serialize(&bad_cursor).unwrap();
        assert!(replica
            .install_snapshot(&bad_cursor.meta, Cursor::new(bad_cursor_bytes))
            .await
            .is_err());

        // Prior snapshot file, DB identities, journal, and post-snapshot command remain untouched.
        assert_eq!(
            sha256_hex(&std::fs::read(&prior_snap_path).unwrap()),
            prior_sha
        );
        assert!(!rep_snaps.join("snapshot.next.bin").exists());
        assert_eq!(
            replica.node_identity(2, 1).unwrap().unwrap().state,
            "active"
        );
        assert_eq!(
            replica.node_identity(2, 2).unwrap().unwrap().state,
            "authorized"
        );
        assert!(replica.has_consumed_join_credential(3).unwrap());
        assert_eq!(replica.node_identity(2, 99).unwrap(), None);
        assert_eq!(
            replica.applied_requests_after(3, 10).await.unwrap().len(),
            1
        );
        assert_eq!(
            replica.applied_state().await.unwrap().0,
            Some(LE::new(leader, 3))
        );

        drop(replica);
        let mut restarted =
            StoredStateMachine::new(rep_db.to_str().unwrap(), rep_snaps.to_str().unwrap()).unwrap();
        assert_eq!(
            restarted.applied_state().await.unwrap().0,
            Some(LE::new(leader, 4))
        );
        assert_eq!(
            restarted.node_identity(2, 1).unwrap().unwrap().state,
            "active"
        );
        assert_eq!(
            restarted.node_identity(2, 2).unwrap().unwrap().state,
            "authorized"
        );
        assert!(restarted.has_consumed_join_credential(3).unwrap());
        assert_eq!(
            restarted
                .snapshot_meta
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .snapshot_id,
            valid_payload.meta.snapshot_id
        );
    }

    #[tokio::test]
    async fn install_and_build_snapshot_injected_failure_boundaries_recover_cleanly_on_restart() {
        let dir = tempfile::tempdir().unwrap();
        let src_db = dir.path().join("src.db");
        let src_snaps = dir.path().join("src-snaps");
        let source =
            StoredStateMachine::new(src_db.to_str().unwrap(), src_snaps.to_str().unwrap()).unwrap();
        let leader = *VO::new(1, 1).leader_id();
        let k1 = "4".repeat(64);
        let k2 = "5".repeat(64);

        assert!(source
            .persist_applied_request_at(
                Some(LE::new(leader, 1)),
                1,
                &node_identity_request(2, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &k1).unwrap(),
            )
            .unwrap());

        let mut builder1 = SnapshotBuilder::new(
            source.db.clone(),
            Arc::new(Mutex::new(Some(LE::new(leader, 1)))),
            Arc::new(Mutex::new(StoredM::default())),
            source.projection_checkpoint.clone(),
            source.projection_checkpoint_index.clone(),
            source.snapshot_gate.clone(),
            source.snapshot_meta.clone(),
            source.snapshot_data.clone(),
            src_snaps.to_str().unwrap(),
        );
        let snap1 = builder1.build_snapshot().await.unwrap();
        let snap1_sha = sha256_hex(&std::fs::read(src_snaps.join("snapshot.bin")).unwrap());
        drop(builder1);

        // Apply index 2, then inject pre-commit SQLite failure in build_snapshot.
        assert!(source
            .persist_applied_request_at(
                Some(LE::new(leader, 2)),
                2,
                &node_identity_request(2, ACTIVATE_NODE_IDENTITY_OPERATION, 1, &k1).unwrap(),
            )
            .unwrap());
        let mut builder_precommit_fail = SnapshotBuilder::new(
            source.db.clone(),
            Arc::new(Mutex::new(Some(LE::new(leader, 2)))),
            Arc::new(Mutex::new(StoredM::default())),
            source.projection_checkpoint.clone(),
            source.projection_checkpoint_index.clone(),
            source.snapshot_gate.clone(),
            source.snapshot_meta.clone(),
            source.snapshot_data.clone(),
            src_snaps.to_str().unwrap(),
        );
        builder_precommit_fail.before_sqlite_commit =
            Arc::new(|| anyhow::bail!("injected pre-commit DB error"));
        assert!(builder_precommit_fail.build_snapshot().await.is_err());
        drop(builder_precommit_fail);
        assert_eq!(
            sha256_hex(&std::fs::read(src_snaps.join("snapshot.bin")).unwrap()),
            snap1_sha
        );
        assert!(!src_snaps.join("snapshot.next.bin").exists());
        assert_eq!(source.applied_requests_after(1, 10).await.unwrap().len(), 1);

        // Inject publish failure AFTER SQLite commit in build_snapshot -> restart recovers forward.
        let mut builder_publish_fail = SnapshotBuilder::new(
            source.db.clone(),
            Arc::new(Mutex::new(Some(LE::new(leader, 2)))),
            Arc::new(Mutex::new(StoredM::default())),
            source.projection_checkpoint.clone(),
            source.projection_checkpoint_index.clone(),
            source.snapshot_gate.clone(),
            source.snapshot_meta.clone(),
            source.snapshot_data.clone(),
            src_snaps.to_str().unwrap(),
        );
        builder_publish_fail.publish_persister =
            Arc::new(|_| anyhow::bail!("injected build publish error"));
        assert!(builder_publish_fail.build_snapshot().await.is_err());
        drop(builder_publish_fail);
        assert!(src_snaps.join("snapshot.next.bin").exists());
        assert_eq!(
            sha256_hex(&std::fs::read(src_snaps.join("snapshot.bin")).unwrap()),
            snap1_sha
        );
        drop(source);

        let mut recovered_source =
            StoredStateMachine::new(src_db.to_str().unwrap(), src_snaps.to_str().unwrap()).unwrap();
        assert!(!src_snaps.join("snapshot.next.bin").exists());
        let recovered_snap2 = recovered_source
            .get_current_snapshot()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recovered_snap2.meta.last_log_id, Some(LE::new(leader, 2)));
        assert_eq!(
            recovered_source.node_identity(2, 1).unwrap().unwrap().state,
            "active"
        );

        // Now build a 3rd snapshot to test install_snapshot failure boundaries on a replica.
        assert!(recovered_source
            .persist_applied_request_at(
                Some(LE::new(leader, 3)),
                3,
                &node_identity_request(3, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &k2).unwrap(),
            )
            .unwrap());
        let mut builder3 = SnapshotBuilder::new(
            recovered_source.db.clone(),
            Arc::new(Mutex::new(Some(LE::new(leader, 3)))),
            Arc::new(Mutex::new(StoredM::default())),
            recovered_source.projection_checkpoint.clone(),
            recovered_source.projection_checkpoint_index.clone(),
            recovered_source.snapshot_gate.clone(),
            recovered_source.snapshot_meta.clone(),
            recovered_source.snapshot_data.clone(),
            src_snaps.to_str().unwrap(),
        );
        let snap3 = builder3.build_snapshot().await.unwrap();
        drop(builder3);

        let rep_db = dir.path().join("rep.db");
        let rep_snaps = dir.path().join("rep-snaps");
        let mut replica =
            StoredStateMachine::new(rep_db.to_str().unwrap(), rep_snaps.to_str().unwrap()).unwrap();
        replica
            .install_snapshot(
                &snap1.meta,
                Cursor::new(snap1.snapshot.clone().into_inner()),
            )
            .await
            .unwrap();
        let rep_snap1_sha = sha256_hex(&std::fs::read(rep_snaps.join("snapshot.bin")).unwrap());

        // Replica Boundary A: stage write failure preserves snap1.
        replica.install_stage_persister =
            Arc::new(|_, _| anyhow::bail!("injected install stage failure"));
        assert!(replica
            .install_snapshot(
                &snap3.meta,
                Cursor::new(snap3.snapshot.clone().into_inner())
            )
            .await
            .is_err());
        assert_eq!(
            sha256_hex(&std::fs::read(rep_snaps.join("snapshot.bin")).unwrap()),
            rep_snap1_sha
        );
        assert_eq!(replica.node_identity(3, 1).unwrap(), None);

        // Replica Boundary B: SQLite pre-commit failure rolls back tx, cleans `.next.bin`, preserves snap1.
        replica.install_stage_persister = Arc::new(stage_snapshot_atomically);
        replica.install_before_commit =
            Arc::new(|| anyhow::bail!("injected install pre-commit failure"));
        assert!(replica
            .install_snapshot(
                &snap3.meta,
                Cursor::new(snap3.snapshot.clone().into_inner())
            )
            .await
            .is_err());
        assert_eq!(
            sha256_hex(&std::fs::read(rep_snaps.join("snapshot.bin")).unwrap()),
            rep_snap1_sha
        );
        assert!(!rep_snaps.join("snapshot.next.bin").exists());
        assert_eq!(replica.node_identity(3, 1).unwrap(), None);
        assert_eq!(
            replica.node_identity(2, 1).unwrap().unwrap().state,
            "authorized"
        );

        // Replica Boundary C: publish failure AFTER SQLite commit leaves `.next.bin` for forward recovery on restart.
        replica.install_before_commit = Arc::new(|| Ok(()));
        replica.install_publish_persister =
            Arc::new(|_| anyhow::bail!("injected install publish failure"));
        assert!(replica
            .install_snapshot(
                &snap3.meta,
                Cursor::new(snap3.snapshot.clone().into_inner())
            )
            .await
            .is_err());
        assert!(rep_snaps.join("snapshot.next.bin").exists());
        assert_eq!(
            sha256_hex(&std::fs::read(rep_snaps.join("snapshot.bin")).unwrap()),
            rep_snap1_sha
        );
        drop(replica);

        let mut replica_restarted =
            StoredStateMachine::new(rep_db.to_str().unwrap(), rep_snaps.to_str().unwrap()).unwrap();
        assert!(!rep_snaps.join("snapshot.next.bin").exists());
        let rep_cur = replica_restarted
            .get_current_snapshot()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rep_cur.meta.last_log_id, Some(LE::new(leader, 3)));
        assert_eq!(
            replica_restarted
                .node_identity(3, 1)
                .unwrap()
                .unwrap()
                .state,
            "authorized"
        );
        assert_eq!(
            replica_restarted
                .node_identity(2, 1)
                .unwrap()
                .unwrap()
                .state,
            "active"
        );
    }

    #[test]
    fn legacy_v011_db_ambiguous_journal_and_v1_snapshot_fail_closed_without_mutating_source_copies()
    {
        // 1. Authentic v0.11.0 (commit 82b8969) schema + v0 raw SnapshotState on disposable copy.
        #[derive(Serialize)]
        struct LegacySnapshotState {
            last_applied_term: u64,
            last_applied_index: u64,
            last_applied_leader_node_id: u64,
            membership_term: u64,
            membership_node_ids: Vec<u64>,
        }
        let dir1 = tempfile::tempdir().unwrap();
        let db1 = dir1.path().join("raft-sm.db");
        let snaps1 = dir1.path().join("snapshots");
        std::fs::create_dir_all(&snaps1).unwrap();
        {
            let conn = Connection::open(&db1).unwrap();
            conn.execute_batch(
                "CREATE TABLE raft_sm_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    last_applied_term INTEGER,
                    last_applied_idx INTEGER,
                    last_applied_leader_node_id INTEGER
                );
                INSERT INTO raft_sm_state (id, last_applied_term, last_applied_idx, last_applied_leader_node_id)
                VALUES (1, 3, 41, 1);",
            ).unwrap();
        }
        let snap1_path = snaps1.join("snapshot.bin");
        let legacy_v0 = bincode::serialize(&LegacySnapshotState {
            last_applied_term: 3,
            last_applied_index: 41,
            last_applied_leader_node_id: 1,
            membership_term: 3,
            membership_node_ids: vec![1, 2],
        })
        .unwrap();
        std::fs::write(&snap1_path, &legacy_v0).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&db1, std::fs::Permissions::from_mode(0o644)).unwrap();
            std::fs::set_permissions(&snap1_path, std::fs::Permissions::from_mode(0o644)).unwrap();
            std::fs::set_permissions(&snaps1, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let db1_sha = sha256_hex(&std::fs::read(&db1).unwrap());
        let snap1_sha = sha256_hex(&std::fs::read(&snap1_path).unwrap());

        let err1 = match StoredStateMachine::new(db1.to_str().unwrap(), snaps1.to_str().unwrap()) {
            Ok(_) => panic!("v0.11.0 legacy schema + v0 snapshot must fail closed"),
            Err(err) => err,
        };
        assert!(format!("{err1:#}").contains("legacy Raft state-machine schema"));
        assert_eq!(sha256_hex(&std::fs::read(&db1).unwrap()), db1_sha);
        assert_eq!(sha256_hex(&std::fs::read(&snap1_path).unwrap()), snap1_sha);
        assert!(!dir1.path().join("raft-sm.db-wal").exists());
        assert!(!dir1.path().join("raft-sm.db-shm").exists());
        assert!(!snaps1.join("snapshot.next.bin").exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&db1).unwrap().permissions().mode() & 0o777,
                0o644
            );
            assert_eq!(
                std::fs::metadata(&snap1_path).unwrap().permissions().mode() & 0o777,
                0o644
            );
            assert_eq!(
                std::fs::metadata(&snaps1).unwrap().permissions().mode() & 0o777,
                0o755
            );
        }

        // 2. Ambiguous pre-`business_result` replay journal with historical rows in WAL mode.
        let dir2 = tempfile::tempdir().unwrap();
        let db2 = dir2.path().join("raft-sm.db");
        let snaps2 = dir2.path().join("snapshots");
        std::fs::create_dir_all(&snaps2).unwrap();
        {
            let conn = Connection::open(&db2).unwrap();
            conn.execute_batch(
                "PRAGMA journal_mode=WAL;
                 CREATE TABLE raft_sm_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    last_applied_term INTEGER,
                    last_applied_idx INTEGER,
                    last_applied_leader_node_id INTEGER,
                    last_membership_json TEXT,
                    founder_bootstrap_completed INTEGER NOT NULL DEFAULT 0
                 );
                 INSERT INTO raft_sm_state(id, last_applied_term, last_applied_idx, last_applied_leader_node_id, founder_bootstrap_completed)
                 VALUES (1, 1, 2, 1, 1);
                 CREATE TABLE raft_applied_commands (
                    log_index INTEGER PRIMARY KEY,
                    request_json TEXT NOT NULL
                 );
                 CREATE TABLE raft_consumed_join_credentials (
                    node_id INTEGER PRIMARY KEY,
                    log_index INTEGER NOT NULL
                 );
                 CREATE TABLE raft_node_identities (
                    node_id INTEGER NOT NULL,
                    generation INTEGER NOT NULL,
                    public_key_sha256 TEXT NOT NULL,
                    certificate_pem TEXT,
                    state TEXT NOT NULL CHECK (state IN ('authorized','active','revoked')),
                    PRIMARY KEY(node_id, generation)
                 );
                 CREATE TABLE raft_node_removals (
                    node_id INTEGER PRIMARY KEY,
                    state TEXT NOT NULL CHECK (state IN ('removing'))
                 );",
            ).unwrap();
            let req_json = serde_json::to_string(&RaftRequest {
                service_id: "2".into(),
                operation: JOIN_CREDENTIAL_CONSUME_OPERATION.into(),
                payload: Vec::new(),
            })
            .unwrap();
            conn.execute(
                "INSERT INTO raft_applied_commands (log_index, request_json) VALUES (1, ?1)",
                [req_json],
            )
            .unwrap();
            conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
                .unwrap();
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&db2, std::fs::Permissions::from_mode(0o644)).unwrap();
        }
        let db2_sha = sha256_hex(&std::fs::read(&db2).unwrap());
        let err2 = match StoredStateMachine::new(db2.to_str().unwrap(), snaps2.to_str().unwrap()) {
            Ok(_) => panic!(
                "ambiguous historical replay journal without business_result must fail closed"
            ),
            Err(err) => err,
        };
        assert!(format!("{err2:#}").contains("business_result"));
        assert_eq!(sha256_hex(&std::fs::read(&db2).unwrap()), db2_sha);
        assert!(!dir2.path().join("raft-sm.db-wal").exists());
        assert!(!dir2.path().join("raft-sm.db-shm").exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&db2).unwrap().permissions().mode() & 0o777,
                0o644
            );
        }

        // 3. Pre-v2 (`format_version = 1`) snapshot fails closed without creating or mutating DB files.
        let dir3 = tempfile::tempdir().unwrap();
        let db3 = dir3.path().join("raft-sm.db");
        let snaps3 = dir3.path().join("snapshots");
        std::fs::create_dir_all(&snaps3).unwrap();
        let legacy_v1 = PersistedSnapshot {
            format_version: 1,
            meta: Smo::default(),
            state: SnapshotState {
                format_version: 1,
                last_applied_term: 0,
                last_applied_index: 0,
                last_applied_leader_node_id: 0,
                membership_term: 0,
                membership_node_ids: vec![],
                founder_bootstrap_phase: FounderBootstrapPhase::Pending,
                projection_requests: Vec::new(),
            },
        };
        let snap3_path = snaps3.join("snapshot.bin");
        let v1_bytes = bincode::serialize(&legacy_v1).unwrap();
        std::fs::write(&snap3_path, &v1_bytes).unwrap();
        let v1_sha = sha256_hex(&v1_bytes);
        let err3 = match StoredStateMachine::new(db3.to_str().unwrap(), snaps3.to_str().unwrap()) {
            Ok(_) => panic!("v1 snapshot format must fail closed"),
            Err(err) => err,
        };
        assert!(format!("{err3:#}").contains("unsupported Raft snapshot format 1"));
        assert!(!db3.exists());
        assert_eq!(sha256_hex(&std::fs::read(&snap3_path).unwrap()), v1_sha);
    }

    #[tokio::test]
    async fn post_commit_wal_checkpoint_failure_preserves_staged_snapshot_and_recovers_forward_on_restart(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let src_db = dir.path().join("src.db");
        let src_snaps = dir.path().join("src-snaps");
        let src =
            StoredStateMachine::new(src_db.to_str().unwrap(), src_snaps.to_str().unwrap()).unwrap();
        let leader = *VO::new(1, 1).leader_id();
        let k1 = "a".repeat(64);
        let k2 = "b".repeat(64);

        assert!(src
            .persist_applied_request_at(
                Some(LE::new(leader, 1)),
                1,
                &node_identity_request(2, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &k1).unwrap(),
            )
            .unwrap());

        let mut b1 = SnapshotBuilder::new(
            src.db.clone(),
            Arc::new(Mutex::new(Some(LE::new(leader, 1)))),
            Arc::new(Mutex::new(StoredM::default())),
            src.projection_checkpoint.clone(),
            src.projection_checkpoint_index.clone(),
            src.snapshot_gate.clone(),
            src.snapshot_meta.clone(),
            src.snapshot_data.clone(),
            src_snaps.to_str().unwrap(),
        );
        let snap1 = b1.build_snapshot().await.unwrap();
        let snap1_sha = sha256_hex(&std::fs::read(src_snaps.join("snapshot.bin")).unwrap());
        drop(b1);

        // Apply index 2 and fail WAL checkpoint AFTER SQLite tx.commit() during build_snapshot.
        assert!(src
            .persist_applied_request_at(
                Some(LE::new(leader, 2)),
                2,
                &node_identity_request(2, ACTIVATE_NODE_IDENTITY_OPERATION, 1, &k1).unwrap(),
            )
            .unwrap());
        let mut b2 = SnapshotBuilder::new(
            src.db.clone(),
            Arc::new(Mutex::new(Some(LE::new(leader, 2)))),
            Arc::new(Mutex::new(StoredM::default())),
            src.projection_checkpoint.clone(),
            src.projection_checkpoint_index.clone(),
            src.snapshot_gate.clone(),
            src.snapshot_meta.clone(),
            src.snapshot_data.clone(),
            src_snaps.to_str().unwrap(),
        );
        b2.post_commit_checkpoint =
            Arc::new(|| anyhow::bail!("injected build post-commit wal_checkpoint error"));
        let build_err = b2.build_snapshot().await.unwrap_err();
        assert!(
            format!("{build_err:#}").contains("injected build post-commit wal_checkpoint error")
        );
        drop(b2);
        // `snapshot.next.bin` must stay on disk so restart promotes and recovers forward.
        assert!(src_snaps.join("snapshot.next.bin").exists());
        assert_eq!(
            sha256_hex(&std::fs::read(src_snaps.join("snapshot.bin")).unwrap()),
            snap1_sha
        );
        drop(src);

        let mut recovered_src =
            StoredStateMachine::new(src_db.to_str().unwrap(), src_snaps.to_str().unwrap()).unwrap();
        assert!(!src_snaps.join("snapshot.next.bin").exists());
        let recovered_snap2 = recovered_src.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(recovered_snap2.meta.last_log_id, Some(LE::new(leader, 2)));
        assert_eq!(
            recovered_src.node_identity(2, 1).unwrap().unwrap().state,
            "active"
        );

        // Build snapshot 3 cleanly, then fail WAL checkpoint AFTER commit in install_snapshot.
        assert!(recovered_src
            .persist_applied_request_at(
                Some(LE::new(leader, 3)),
                3,
                &node_identity_request(3, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &k2).unwrap(),
            )
            .unwrap());
        let mut b3 = SnapshotBuilder::new(
            recovered_src.db.clone(),
            Arc::new(Mutex::new(Some(LE::new(leader, 3)))),
            Arc::new(Mutex::new(StoredM::default())),
            recovered_src.projection_checkpoint.clone(),
            recovered_src.projection_checkpoint_index.clone(),
            recovered_src.snapshot_gate.clone(),
            recovered_src.snapshot_meta.clone(),
            recovered_src.snapshot_data.clone(),
            src_snaps.to_str().unwrap(),
        );
        let snap3 = b3.build_snapshot().await.unwrap();
        drop(b3);

        let rep_db = dir.path().join("rep.db");
        let rep_snaps = dir.path().join("rep-snaps");
        let mut replica =
            StoredStateMachine::new(rep_db.to_str().unwrap(), rep_snaps.to_str().unwrap()).unwrap();
        replica
            .install_snapshot(
                &snap1.meta,
                Cursor::new(snap1.snapshot.clone().into_inner()),
            )
            .await
            .unwrap();
        let rep_snap1_sha = sha256_hex(&std::fs::read(rep_snaps.join("snapshot.bin")).unwrap());

        replica.install_post_commit_checkpoint =
            Arc::new(|| anyhow::bail!("injected install post-commit wal_checkpoint error"));
        let install_err = replica
            .install_snapshot(
                &snap3.meta,
                Cursor::new(snap3.snapshot.clone().into_inner()),
            )
            .await
            .unwrap_err();
        assert!(format!("{install_err:#}")
            .contains("injected install post-commit wal_checkpoint error"));
        assert!(rep_snaps.join("snapshot.next.bin").exists());
        assert_eq!(
            sha256_hex(&std::fs::read(rep_snaps.join("snapshot.bin")).unwrap()),
            rep_snap1_sha
        );
        drop(replica);

        let mut replica_restarted =
            StoredStateMachine::new(rep_db.to_str().unwrap(), rep_snaps.to_str().unwrap()).unwrap();
        assert!(!rep_snaps.join("snapshot.next.bin").exists());
        let rep_snap3 = replica_restarted
            .get_current_snapshot()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rep_snap3.meta.last_log_id, Some(LE::new(leader, 3)));
        assert_eq!(
            replica_restarted
                .node_identity(2, 1)
                .unwrap()
                .unwrap()
                .state,
            "active"
        );
        assert_eq!(
            replica_restarted
                .node_identity(3, 1)
                .unwrap()
                .unwrap()
                .state,
            "authorized"
        );
    }

    #[tokio::test]
    async fn snapshot_validation_rejects_invalid_app_payload_and_unknown_op_preserving_prior_state()
    {
        let dir = tempfile::tempdir().unwrap();
        let leader = *VO::new(1, 1).leader_id();

        let mut valid_spec = sparrow_core::ServiceSpec::new("web", "nginx:latest");
        valid_spec.id = "svc-valid".into();
        valid_spec.desired_replicas = 2;
        let valid_service = RaftRequest {
            service_id: "svc-valid".into(),
            operation: "upsert_service".into(),
            payload: serde_json::to_vec(&valid_spec).unwrap(),
        };

        // 1. Reject invalid app payload (`upsert_service` invalid JSON) and unknown op on build_snapshot
        // BEFORE staging, publishing, or compacting the replay journal.
        for (idx, bad_req, expected_err) in [
            (
                2u64,
                RaftRequest {
                    service_id: "svc-bad".into(),
                    operation: "upsert_service".into(),
                    payload: b"{not-valid-json".to_vec(),
                },
                "key must be a string",
            ),
            (
                3u64,
                RaftRequest {
                    service_id: "svc-unknown".into(),
                    operation: "unknown_app_op".into(),
                    payload: b"{}".to_vec(),
                },
                "unsupported snapshot projection operation",
            ),
        ] {
            let sub = dir.path().join(format!("build-{idx}"));
            let db = sub.join("sm.db");
            let snaps = sub.join("snaps");
            let sm =
                StoredStateMachine::new(db.to_str().unwrap(), snaps.to_str().unwrap()).unwrap();
            sm.persist_applied_request_at(Some(LE::new(leader, 1)), 1, &valid_service)
                .unwrap();

            let mut b_ok = SnapshotBuilder::new(
                sm.db.clone(),
                Arc::new(Mutex::new(Some(LE::new(leader, 1)))),
                Arc::new(Mutex::new(StoredM::default())),
                sm.projection_checkpoint.clone(),
                sm.projection_checkpoint_index.clone(),
                sm.snapshot_gate.clone(),
                sm.snapshot_meta.clone(),
                sm.snapshot_data.clone(),
                snaps.to_str().unwrap(),
            );
            let good_snap = b_ok.build_snapshot().await.unwrap();
            let good_sha = sha256_hex(&std::fs::read(snaps.join("snapshot.bin")).unwrap());
            drop(b_ok);

            sm.persist_applied_request_at(Some(LE::new(leader, idx)), idx, &bad_req)
                .unwrap();
            let mut b_bad = SnapshotBuilder::new(
                sm.db.clone(),
                Arc::new(Mutex::new(Some(LE::new(leader, idx)))),
                Arc::new(Mutex::new(StoredM::default())),
                sm.projection_checkpoint.clone(),
                sm.projection_checkpoint_index.clone(),
                sm.snapshot_gate.clone(),
                sm.snapshot_meta.clone(),
                sm.snapshot_data.clone(),
                snaps.to_str().unwrap(),
            );
            let err = b_bad.build_snapshot().await.unwrap_err();
            assert!(
                format!("{err:#}")
                    .to_lowercase()
                    .contains(&expected_err.to_lowercase()),
                "unexpected build error for {}: {err:#}",
                bad_req.operation
            );
            drop(b_bad);
            assert_eq!(
                sha256_hex(&std::fs::read(snaps.join("snapshot.bin")).unwrap()),
                good_sha
            );
            assert!(!snaps.join("snapshot.next.bin").exists());
            assert_eq!(sm.applied_requests_after(1, 10).await.unwrap().len(), 1);
            drop(sm);

            let mut restarted =
                StoredStateMachine::new(db.to_str().unwrap(), snaps.to_str().unwrap()).unwrap();
            let current = restarted.get_current_snapshot().await.unwrap().unwrap();
            assert_eq!(current.meta, good_snap.meta);
            let restore = restarted.applied_requests_after(0, 10).await.unwrap();
            assert_eq!(restore[0].1.operation, "restore_projection");
            let projected: Vec<(u64, RaftRequest)> =
                serde_json::from_slice(&restore[0].1.payload).unwrap();
            let app_store = sparrow_core::state::StateStore::new(":memory:").unwrap();
            let app_req: Vec<(u64, sparrow_core::state::ProjectionRequest)> = projected
                .into_iter()
                .filter(|(_, r)| !INTERNAL_RAFT_OPERATIONS.contains(&r.operation.as_str()))
                .map(|(i, r)| {
                    (
                        i,
                        sparrow_core::state::ProjectionRequest {
                            service_id: r.service_id,
                            operation: r.operation,
                            payload: r.payload,
                        },
                    )
                })
                .collect();
            app_store
                .restore_raft_projection(current.meta.last_log_id.unwrap().index, &app_req)
                .unwrap();
            assert_eq!(app_store.list_services().unwrap().len(), 1);
        }

        // 2. Reject invalid app payload (`upsert_service` empty name) and unknown op on install_snapshot,
        // preserving prior snapshot, Raft SM cursor, StateStore projection, and restart recovery.
        let rep_db = dir.path().join("rep-install.db");
        let rep_snaps = dir.path().join("rep-install-snaps");
        let mut replica =
            StoredStateMachine::new(rep_db.to_str().unwrap(), rep_snaps.to_str().unwrap()).unwrap();

        let good_meta = Smo {
            snapshot_id: "1-1-1".into(),
            last_log_id: Some(LE::new(leader, 1)),
            last_membership: StoredM::default(),
        };
        let good_payload = PersistedSnapshot {
            format_version: SNAPSHOT_FORMAT_VERSION,
            meta: good_meta.clone(),
            state: SnapshotState {
                format_version: SNAPSHOT_FORMAT_VERSION,
                last_applied_term: 1,
                last_applied_index: 1,
                last_applied_leader_node_id: 1,
                membership_term: 1,
                membership_node_ids: vec![],
                founder_bootstrap_phase: FounderBootstrapPhase::Pending,
                projection_requests: vec![(1, valid_service)],
            },
        };
        replica
            .install_snapshot(
                &good_meta,
                Cursor::new(bincode::serialize(&good_payload).unwrap()),
            )
            .await
            .unwrap();
        let prior_sha = sha256_hex(&std::fs::read(rep_snaps.join("snapshot.bin")).unwrap());

        let app_store =
            sparrow_core::state::StateStore::new(dir.path().join("app.db").to_str().unwrap())
                .unwrap();
        let prior_proj: Vec<(u64, RaftRequest)> = serde_json::from_slice(
            &replica.applied_requests_after(0, 10).await.unwrap()[0]
                .1
                .payload,
        )
        .unwrap();
        let convert =
            |v: Vec<(u64, RaftRequest)>| -> Vec<(u64, sparrow_core::state::ProjectionRequest)> {
                v.into_iter()
                    .filter(|(_, r)| !INTERNAL_RAFT_OPERATIONS.contains(&r.operation.as_str()))
                    .map(|(i, r)| {
                        (
                            i,
                            sparrow_core::state::ProjectionRequest {
                                service_id: r.service_id,
                                operation: r.operation,
                                payload: r.payload,
                            },
                        )
                    })
                    .collect()
            };
        app_store
            .restore_raft_projection(1, &convert(prior_proj))
            .unwrap();

        for (label, bad_op, bad_payload) in [
            (
                "invalid_upsert_service_empty_name",
                "upsert_service",
                br#"{"id":"svc-bad","name":"","image":"nginx","desired_replicas":1,"labels":{}}"#
                    .to_vec(),
            ),
            ("unknown_op", "unknown_snapshot_op", b"{}".to_vec()),
        ] {
            let bad_meta = Smo {
                snapshot_id: "1-2-1".into(),
                last_log_id: Some(LE::new(leader, 2)),
                last_membership: StoredM::default(),
            };
            let bad_snap = PersistedSnapshot {
                format_version: SNAPSHOT_FORMAT_VERSION,
                meta: bad_meta.clone(),
                state: SnapshotState {
                    format_version: SNAPSHOT_FORMAT_VERSION,
                    last_applied_term: 1,
                    last_applied_index: 2,
                    last_applied_leader_node_id: 1,
                    membership_term: 1,
                    membership_node_ids: vec![],
                    founder_bootstrap_phase: FounderBootstrapPhase::Pending,
                    projection_requests: vec![(
                        2,
                        RaftRequest {
                            service_id: label.into(),
                            operation: bad_op.into(),
                            payload: bad_payload,
                        },
                    )],
                },
            };
            let bytes = bincode::serialize(&bad_snap).unwrap();
            assert!(
                replica
                    .install_snapshot(&bad_meta, Cursor::new(bytes))
                    .await
                    .is_err(),
                "{label} must be rejected during install_snapshot"
            );
            assert_eq!(
                sha256_hex(&std::fs::read(rep_snaps.join("snapshot.bin")).unwrap()),
                prior_sha
            );
            assert!(!rep_snaps.join("snapshot.next.bin").exists());
            assert_eq!(
                replica.applied_state().await.unwrap().0,
                Some(LE::new(leader, 1))
            );
        }
        drop(replica);

        let mut restarted_rep =
            StoredStateMachine::new(rep_db.to_str().unwrap(), rep_snaps.to_str().unwrap()).unwrap();
        assert_eq!(
            restarted_rep.applied_state().await.unwrap().0,
            Some(LE::new(leader, 1))
        );
        let replay = restarted_rep.applied_requests_after(0, 10).await.unwrap();
        let proj: Vec<(u64, RaftRequest)> = serde_json::from_slice(&replay[0].1.payload).unwrap();
        app_store
            .restore_raft_projection(1, &convert(proj))
            .unwrap();
        let services = app_store.list_services().unwrap();
        assert_eq!(services.len(), 1);
        assert_eq!(services[0].id, "svc-valid");
    }

    #[tokio::test]
    async fn preflight_with_orphaned_wal_without_shm_does_not_create_shm_or_mutate_source_and_recovers_valid_wal(
    ) {
        // 1. Incompatible legacy DB with committed historical row in an orphaned `-wal`
        // and NO `-shm` sidecar: preflight rejects without creating `-shm` or mutating files.
        let dir1 = tempfile::tempdir().unwrap();
        let db1 = dir1.path().join("legacy.db");
        let snaps1 = dir1.path().join("legacy-snaps");
        std::fs::create_dir_all(&snaps1).unwrap();
        {
            let conn = Connection::open(&db1).unwrap();
            conn.execute_batch(
                "PRAGMA journal_mode=WAL;
                 PRAGMA wal_autocheckpoint=0;
                 CREATE TABLE raft_sm_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    last_applied_term INTEGER,
                    last_applied_idx INTEGER,
                    last_applied_leader_node_id INTEGER,
                    last_membership_json TEXT,
                    founder_bootstrap_completed INTEGER NOT NULL DEFAULT 0
                 );
                 INSERT INTO raft_sm_state(id, last_applied_term, last_applied_idx, last_applied_leader_node_id, founder_bootstrap_completed)
                 VALUES (1, 1, 1, 1, 1);
                 CREATE TABLE raft_applied_commands (
                    log_index INTEGER PRIMARY KEY,
                    request_json TEXT NOT NULL
                 );
                 CREATE TABLE raft_consumed_join_credentials (node_id INTEGER PRIMARY KEY, log_index INTEGER NOT NULL);
                 CREATE TABLE raft_node_identities (node_id INTEGER NOT NULL, generation INTEGER NOT NULL, public_key_sha256 TEXT NOT NULL, certificate_pem TEXT, state TEXT NOT NULL, PRIMARY KEY(node_id, generation));
                 CREATE TABLE raft_node_removals (node_id INTEGER PRIMARY KEY, state TEXT NOT NULL);
                 INSERT INTO raft_applied_commands (log_index, request_json) VALUES (1, '{}');",
            ).unwrap();
            // Do NOT checkpoint WAL; close connection cleanly then drop `-shm` if SQLite removed it,
            // or re-create an orphaned WAL transaction and remove `-shm` explicitly.
        }
        // Ensure a non-empty `-wal` exists without `-shm` (e.g. crash before checkpoint).
        {
            let conn = Connection::open(&db1).unwrap();
            conn.execute_batch("PRAGMA wal_autocheckpoint=0; INSERT INTO raft_applied_commands (log_index, request_json) VALUES (2, '{}');").unwrap();
            // Keep `-wal` bytes on disk by copying before close, then restoring after close without `-shm`.
            let wal_bytes = std::fs::read(dir1.path().join("legacy.db-wal")).unwrap();
            let db_bytes = std::fs::read(&db1).unwrap();
            drop(conn);
            let _ = std::fs::remove_file(dir1.path().join("legacy.db-shm"));
            std::fs::write(&db1, db_bytes).unwrap();
            std::fs::write(dir1.path().join("legacy.db-wal"), wal_bytes).unwrap();
        }
        let wal1_path = dir1.path().join("legacy.db-wal");
        assert!(wal1_path.exists() && std::fs::metadata(&wal1_path).unwrap().len() > 0);
        assert!(!dir1.path().join("legacy.db-shm").exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&db1, std::fs::Permissions::from_mode(0o644)).unwrap();
            std::fs::set_permissions(&wal1_path, std::fs::Permissions::from_mode(0o644)).unwrap();
        }
        let db1_sha = sha256_hex(&std::fs::read(&db1).unwrap());
        let wal1_sha = sha256_hex(&std::fs::read(&wal1_path).unwrap());

        let err = match StoredStateMachine::new(db1.to_str().unwrap(), snaps1.to_str().unwrap()) {
            Ok(_) => panic!("incompatible legacy WAL DB must fail closed"),
            Err(err) => err,
        };
        assert!(format!("{err:#}").contains("business_result"));
        assert!(
            !dir1.path().join("legacy.db-shm").exists(),
            "preflight must not create -shm in source dir"
        );
        assert_eq!(sha256_hex(&std::fs::read(&db1).unwrap()), db1_sha);
        assert_eq!(sha256_hex(&std::fs::read(&wal1_path).unwrap()), wal1_sha);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&db1).unwrap().permissions().mode() & 0o777,
                0o644
            );
            assert_eq!(
                std::fs::metadata(&wal1_path).unwrap().permissions().mode() & 0o777,
                0o644
            );
        }

        // 2. Valid DB with committed `active_snapshot_sha256` ONLY in an orphaned `-wal` (no `-shm`)
        // pointing to `snapshot.next.bin`: startup reads the orphaned WAL via isolated copy and promotes forward.
        let dir2 = tempfile::tempdir().unwrap();
        let db2 = dir2.path().join("valid.db");
        let snaps2 = dir2.path().join("valid-snaps");
        let sm2 = StoredStateMachine::new(db2.to_str().unwrap(), snaps2.to_str().unwrap()).unwrap();
        let leader = *VO::new(1, 1).leader_id();
        let mut wal_spec = sparrow_core::ServiceSpec::new("wal", "nginx");
        wal_spec.id = "svc-wal".into();
        wal_spec.desired_replicas = 1;
        sm2.persist_applied_request_at(
            Some(LE::new(leader, 1)),
            1,
            &RaftRequest {
                service_id: "svc-wal".into(),
                operation: "upsert_service".into(),
                payload: serde_json::to_vec(&wal_spec).unwrap(),
            },
        )
        .unwrap();
        let mut builder = SnapshotBuilder::new(
            sm2.db.clone(),
            Arc::new(Mutex::new(Some(LE::new(leader, 1)))),
            Arc::new(Mutex::new(StoredM::default())),
            sm2.projection_checkpoint.clone(),
            sm2.projection_checkpoint_index.clone(),
            sm2.snapshot_gate.clone(),
            sm2.snapshot_meta.clone(),
            sm2.snapshot_data.clone(),
            snaps2.to_str().unwrap(),
        );
        builder.post_commit_checkpoint = Arc::new(|| anyhow::bail!("stop before checkpoint"));
        assert!(builder.build_snapshot().await.is_err());
        drop(builder);
        // Snapshot the uncheckpointed db + wal bytes before Drop checkpoints WAL, then restore them without `-shm`.
        let uncheckpointed_db = std::fs::read(&db2).unwrap();
        let uncheckpointed_wal = std::fs::read(dir2.path().join("valid.db-wal")).unwrap();
        drop(sm2);
        std::fs::write(&db2, uncheckpointed_db).unwrap();
        std::fs::write(dir2.path().join("valid.db-wal"), uncheckpointed_wal).unwrap();
        let _ = std::fs::remove_file(dir2.path().join("valid.db-shm"));
        assert!(snaps2.join("snapshot.next.bin").exists());
        assert!(!snaps2.join("snapshot.bin").exists());

        let mut recovered =
            StoredStateMachine::new(db2.to_str().unwrap(), snaps2.to_str().unwrap()).unwrap();
        assert!(!snaps2.join("snapshot.next.bin").exists());
        assert!(snaps2.join("snapshot.bin").exists());
        let snap = recovered.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(snap.meta.last_log_id, Some(LE::new(leader, 1)));
    }

    #[tokio::test]
    async fn atomic_admission_transitions_fence_emitters_reject_expiry_and_snapshot_replay() {
        let dir = tempfile::tempdir().unwrap();
        let src_db = dir.path().join("src.db");
        let src_snaps = dir.path().join("src-snaps");
        let mut sm =
            StoredStateMachine::new(src_db.to_str().unwrap(), src_snaps.to_str().unwrap()).unwrap();

        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            crate::certs::generate_ca("sparrow-atomic-sm-test").unwrap();
        let node1_cert = crate::certs::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            "127.0.0.1:17401",
            &ca_pem,
        )
        .unwrap();
        let fp1 = crate::certs::tls_node_identity_from_pem(node1_cert.cert_pem.as_bytes()).unwrap();
        let p3 = crate::certs::prepare_node_csr(3, "127.0.0.1:17403").unwrap();
        let p4 = crate::certs::prepare_node_csr(4, "127.0.0.1:17404").unwrap();
        let cert4 = crate::certs::issue_node_certificate_from_csr(
            &p4.csr_pem,
            4,
            1,
            "127.0.0.1:17404",
            &p4.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let csr4_sha = sha256_hex(p4.csr_pem.as_bytes());

        let leader = *VO::new(1, 1).leader_id();
        let apply_cmd = |sm: &StoredStateMachine, idx: u64, req: RaftRequest| {
            sm.persist_applied_request_at(Some(LE::new(leader, idx)), idx, &req)
                .unwrap()
        };

        assert!(apply_cmd(
            &sm,
            1,
            node_identity_request(
                1,
                AUTHORIZE_NODE_IDENTITY_OPERATION,
                fp1.generation,
                &fp1.public_key_sha256
            )
            .unwrap()
        ));
        assert!(apply_cmd(
            &sm,
            2,
            node_identity_request(
                1,
                ACTIVATE_NODE_IDENTITY_OPERATION,
                fp1.generation,
                &fp1.public_key_sha256
            )
            .unwrap()
        ));
        assert!(apply_cmd(
            &sm,
            3,
            node_identity_request(
                3,
                AUTHORIZE_NODE_IDENTITY_OPERATION,
                1,
                &p3.public_key_sha256
            )
            .unwrap()
        ));
        assert!(apply_cmd(
            &sm,
            4,
            node_identity_request(
                3,
                ACTIVATE_NODE_IDENTITY_OPERATION,
                1,
                &p3.public_key_sha256
            )
            .unwrap()
        ));
        assert!(apply_cmd(
            &sm,
            5,
            admission_issuer_request(3, AUTHORIZE_ADMISSION_ISSUER_OPERATION).unwrap()
        ));

        // 1. Expired command is rejected without leaving any barrier or identity.
        let expired_cmd = AtomicAdmissionCommand {
            proof_nonce: "0".repeat(32),
            issuer_node_id: 3,
            issuer_generation: 1,
            issuer_public_key_sha256: p3.public_key_sha256.clone(),
            target_node_id: 4,
            generation: 1,
            approved_fingerprint: p4.public_key_sha256.clone(),
            csr_sha256: csr4_sha.clone(),
            address: "127.0.0.1:17404".into(),
            certificate_pem: None,
            expires_at_unix: 100,
            leader_received_at_unix: 101,
        };
        assert!(!apply_cmd(
            &sm,
            6,
            atomic_admission_request(ATOMIC_ADMIT_AUTHORIZE_OPERATION, &expired_cmd).unwrap()
        ));
        assert!(!sm.is_node_admission_pending(4).unwrap());
        assert_eq!(sm.latest_node_identity(4).unwrap(), None);
        assert!(!sm
            .has_admission_proof_record(&expired_cmd.proof_nonce)
            .unwrap());

        // 2. Fenced emitter (wrong generation or wrong fingerprint) leaves zero barrier.
        let wrong_gen_cmd = AtomicAdmissionCommand {
            proof_nonce: "1".repeat(32),
            issuer_generation: 2,
            expires_at_unix: 200,
            leader_received_at_unix: 150,
            ..expired_cmd.clone()
        };
        assert!(!apply_cmd(
            &sm,
            7,
            atomic_admission_request(ATOMIC_ADMIT_AUTHORIZE_OPERATION, &wrong_gen_cmd).unwrap()
        ));
        assert!(!sm.is_node_admission_pending(4).unwrap());

        // 3. Valid atomic admit_authorize succeeds and permits idempotent retry only for identical params.
        let auth_cmd = AtomicAdmissionCommand {
            proof_nonce: "a".repeat(32),
            expires_at_unix: 200,
            leader_received_at_unix: 150,
            ..expired_cmd.clone()
        };
        assert!(apply_cmd(
            &sm,
            8,
            atomic_admission_request(ATOMIC_ADMIT_AUTHORIZE_OPERATION, &auth_cmd).unwrap()
        ));
        assert!(sm.is_node_admission_pending(4).unwrap());
        assert_eq!(sm.node_identity(4, 1).unwrap().unwrap().state, "authorized");
        assert_eq!(
            sm.admission_proof_record(&auth_cmd.proof_nonce)
                .unwrap()
                .unwrap()
                .phase,
            "authorized"
        );

        // Exact retry succeeds; divergent address with same nonce is rejected without clearing state.
        assert!(apply_cmd(
            &sm,
            9,
            atomic_admission_request(ATOMIC_ADMIT_AUTHORIZE_OPERATION, &auth_cmd).unwrap()
        ));
        let div_auth = AtomicAdmissionCommand {
            address: "127.0.0.1:17499".into(),
            ..auth_cmd.clone()
        };
        assert!(!apply_cmd(
            &sm,
            10,
            atomic_admission_request(ATOMIC_ADMIT_AUTHORIZE_OPERATION, &div_auth).unwrap()
        ));
        assert!(sm.is_node_admission_pending(4).unwrap());

        // 4. Revoking emitter blocks atomic admit_complete deterministically without dropping barrier.
        assert!(apply_cmd(
            &sm,
            11,
            admission_issuer_request(3, REVOKE_ADMISSION_ISSUER_OPERATION).unwrap()
        ));
        let complete_cmd = AtomicAdmissionCommand {
            proof_nonce: "b".repeat(32),
            certificate_pem: Some(cert4.cert_pem.clone()),
            expires_at_unix: 200,
            leader_received_at_unix: 160,
            ..expired_cmd.clone()
        };
        assert!(!apply_cmd(
            &sm,
            12,
            atomic_admission_request(ATOMIC_ADMIT_COMPLETE_OPERATION, &complete_cmd).unwrap()
        ));
        assert!(!sm
            .has_admission_proof_record(&complete_cmd.proof_nonce)
            .unwrap());
        assert_eq!(sm.node_identity(4, 1).unwrap().unwrap().state, "authorized");

        // Re-grant issuer 3, commit atomic admit_complete, verify idempotency and phase transitions.
        assert!(apply_cmd(
            &sm,
            13,
            admission_issuer_request(3, AUTHORIZE_ADMISSION_ISSUER_OPERATION).unwrap()
        ));
        assert!(apply_cmd(
            &sm,
            14,
            atomic_admission_request(ATOMIC_ADMIT_COMPLETE_OPERATION, &complete_cmd).unwrap()
        ));
        assert_eq!(sm.node_identity(4, 1).unwrap().unwrap().state, "active");
        assert_eq!(
            sm.admission_proof_record(&auth_cmd.proof_nonce)
                .unwrap()
                .unwrap()
                .phase,
            "completed"
        );
        let rec_comp = sm
            .admission_proof_record(&complete_cmd.proof_nonce)
            .unwrap()
            .unwrap();
        assert_eq!(rec_comp.phase, "activated");
        assert_eq!(
            rec_comp.result_certificate_pem.as_deref(),
            Some(cert4.cert_pem.as_str())
        );
        assert!(apply_cmd(
            &sm,
            15,
            atomic_admission_request(ATOMIC_ADMIT_COMPLETE_OPERATION, &complete_cmd).unwrap()
        ));

        // 5. Completing node admission seals phase='completed' & removes barrier; subsequent replay fails.
        assert!(apply_cmd(
            &sm,
            16,
            node_admission_barrier_request(
                4,
                COMPLETE_NODE_ADMISSION_OPERATION,
                1,
                "127.0.0.1:17404"
            )
            .unwrap()
        ));
        assert!(!sm.is_node_admission_pending(4).unwrap());
        assert_eq!(
            sm.admission_proof_record(&complete_cmd.proof_nonce)
                .unwrap()
                .unwrap()
                .phase,
            "completed"
        );
        assert!(!apply_cmd(
            &sm,
            17,
            atomic_admission_request(ATOMIC_ADMIT_COMPLETE_OPERATION, &complete_cmd).unwrap()
        ));
        assert!(!sm.is_node_admission_pending(4).unwrap());

        // 6. Revoke issuer 3 AFTER committed atomic commands, build snapshot, install on replica, verify restart.
        assert!(apply_cmd(
            &sm,
            18,
            admission_issuer_request(3, REVOKE_ADMISSION_ISSUER_OPERATION).unwrap()
        ));
        *sm.last_applied.lock().unwrap() = Some(LE::new(leader, 18));
        {
            let mut tx = sm.db.lock().unwrap();
            let t = tx.transaction().unwrap();
            t.execute("UPDATE raft_sm_state SET last_applied_term=1,last_applied_idx=18,last_applied_leader_node_id=1 WHERE id=1", []).unwrap();
            t.commit().unwrap();
        }
        let mut builder = sm.get_snapshot_builder().await;
        let snap = builder.build_snapshot().await.unwrap();

        let rep_db = dir.path().join("rep.db");
        let rep_snaps = dir.path().join("rep-snaps");
        let mut rep =
            StoredStateMachine::new(rep_db.to_str().unwrap(), rep_snaps.to_str().unwrap()).unwrap();
        rep.install_snapshot(&snap.meta, snap.snapshot)
            .await
            .unwrap();
        assert!(!rep.is_admission_issuer(3).unwrap());
        assert!(!rep.is_node_admission_pending(4).unwrap());
        assert_eq!(
            rep.admission_proof_record(&complete_cmd.proof_nonce)
                .unwrap()
                .unwrap()
                .phase,
            "completed"
        );
        drop(rep);
        let rep_restarted =
            StoredStateMachine::new(rep_db.to_str().unwrap(), rep_snaps.to_str().unwrap()).unwrap();
        assert_eq!(
            rep_restarted
                .admission_proof_record(&complete_cmd.proof_nonce)
                .unwrap()
                .unwrap()
                .phase,
            "completed"
        );
        assert!(!rep_restarted.is_node_admission_pending(4).unwrap());

        // 7. Reject pre-v0.12 raft_admission_proofs schema cleanly without mutating files.
        let legacy_dir = tempfile::tempdir().unwrap();
        let legacy_db = legacy_dir.path().join("legacy-proofs.db");
        let legacy_snaps = legacy_dir.path().join("legacy-snaps");
        {
            let conn = Connection::open(&legacy_db).unwrap();
            conn.execute_batch(
                "CREATE TABLE raft_sm_state (id INTEGER PRIMARY KEY, last_applied_term INTEGER, last_applied_idx INTEGER, last_applied_leader_node_id INTEGER, last_membership_json TEXT, founder_bootstrap_completed INTEGER NOT NULL DEFAULT 0, active_snapshot_sha256 TEXT);
                 INSERT INTO raft_sm_state (id, founder_bootstrap_completed) VALUES (1, 0);
                 CREATE TABLE raft_applied_commands (log_index INTEGER PRIMARY KEY, request_json TEXT NOT NULL, business_result INTEGER NOT NULL DEFAULT 1);
                 CREATE TABLE raft_consumed_join_credentials (node_id INTEGER PRIMARY KEY, log_index INTEGER NOT NULL);
                 CREATE TABLE raft_node_identities (node_id INTEGER NOT NULL, generation INTEGER NOT NULL, public_key_sha256 TEXT NOT NULL, certificate_pem TEXT, state TEXT NOT NULL, PRIMARY KEY (node_id, generation));
                 CREATE TABLE raft_node_removals (node_id INTEGER PRIMARY KEY, state TEXT NOT NULL);
                 CREATE TABLE raft_admission_proofs (proof_nonce TEXT PRIMARY KEY, operation TEXT NOT NULL, issuer_node_id INTEGER NOT NULL, target_node_id INTEGER NOT NULL, generation INTEGER NOT NULL, csr_sha256 TEXT NOT NULL, address TEXT NOT NULL, expires_at_unix INTEGER NOT NULL, status TEXT NOT NULL, recorded_at_unix INTEGER NOT NULL);"
            ).unwrap();
        }
        let legacy_sha = sha256_hex(&std::fs::read(&legacy_db).unwrap());
        let err = match StoredStateMachine::new(
            legacy_db.to_str().unwrap(),
            legacy_snaps.to_str().unwrap(),
        ) {
            Ok(_) => panic!("incompatible legacy raft_admission_proofs schema must be rejected"),
            Err(e) => e,
        };
        assert!(format!("{err:#}").contains("raft_admission_proofs"));
        assert_eq!(sha256_hex(&std::fs::read(&legacy_db).unwrap()), legacy_sha);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn raft_stores_reject_hardlinked_db_or_sidecar_and_preserve_restart_wal_locks() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let priv_dir = dir.path().join("private");
        sparrow_core::secure_fs::ensure_private_directory(&priv_dir).unwrap();
        let victim = dir.path().join("victim");
        std::fs::write(&victim, b"untouched-victim").unwrap();
        std::fs::set_permissions(&victim, std::fs::Permissions::from_mode(0o644)).unwrap();

        // 1. Hardlinked raft-log.db or -wal must be rejected without touching victim permissions.
        let bad_log_db = priv_dir.join("bad-log.db");
        std::fs::hard_link(&victim, &bad_log_db).unwrap();
        assert!(StoredRaftLog::new(bad_log_db.to_str().unwrap()).is_err());
        assert_eq!(
            std::fs::metadata(&victim).unwrap().permissions().mode() & 0o777,
            0o644
        );

        let log_db = priv_dir.join("raft-log.db");
        let log = StoredRaftLog::new(log_db.to_str().unwrap()).unwrap();
        drop(log);
        let log_wal = priv_dir.join("raft-log.db-wal");
        let _ = std::fs::remove_file(&log_wal);
        std::fs::hard_link(&victim, &log_wal).unwrap();
        assert!(StoredRaftLog::new(log_db.to_str().unwrap()).is_err());
        assert_eq!(
            std::fs::metadata(&victim).unwrap().permissions().mode() & 0o777,
            0o644
        );
        std::fs::remove_file(&log_wal).unwrap();
        let restarted_log = StoredRaftLog::new(log_db.to_str().unwrap()).unwrap();
        drop(restarted_log);

        // 2. Hardlinked raft-sm.db or -shm must be rejected on startup and clean restart preserves WAL locks.
        let sm_db = priv_dir.join("raft-sm.db");
        let sm_snaps = priv_dir.join("snaps");
        {
            let sm = StoredStateMachine::new(sm_db.to_str().unwrap(), sm_snaps.to_str().unwrap())
                .unwrap();
            let leader = *VO::new(1, 1).leader_id();
            assert!(sm
                .persist_applied_request_at(
                    Some(LE::new(leader, 1)),
                    1,
                    &node_identity_request(
                        1,
                        AUTHORIZE_NODE_IDENTITY_OPERATION,
                        1,
                        &"1".repeat(64)
                    )
                    .unwrap(),
                )
                .unwrap());
        }
        let sm_wal = priv_dir.join("raft-sm.db-wal");
        let _ = std::fs::remove_file(&sm_wal);
        std::fs::hard_link(&victim, &sm_wal).unwrap();
        assert!(
            StoredStateMachine::new(sm_db.to_str().unwrap(), sm_snaps.to_str().unwrap()).is_err(),
            "hardlinked raft-sm WAL sidecar must fail closed"
        );
        assert_eq!(
            std::fs::metadata(&victim).unwrap().permissions().mode() & 0o777,
            0o644
        );
        std::fs::remove_file(&sm_wal).unwrap();

        let restarted_sm =
            StoredStateMachine::new(sm_db.to_str().unwrap(), sm_snaps.to_str().unwrap()).unwrap();
        assert_eq!(
            restarted_sm.node_identity(1, 1).unwrap().unwrap().state,
            "authorized"
        );
        let leader = *VO::new(1, 2).leader_id();
        assert!(restarted_sm
            .persist_applied_request_at(
                Some(LE::new(leader, 2)),
                2,
                &node_identity_request(2, AUTHORIZE_NODE_IDENTITY_OPERATION, 1, &"2".repeat(64))
                    .unwrap(),
            )
            .unwrap());
        let sm_shm = priv_dir.join("raft-sm.db-shm");
        assert!(sm_shm.exists());
        assert_eq!(
            std::fs::metadata(&sm_shm).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let shm_len_before = std::fs::metadata(&sm_shm).unwrap().len();
        assert!(shm_len_before >= 32_768);
        let ro_conn = Connection::open_with_flags(
            &sm_db,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .unwrap();
        let ro_state: String = ro_conn
            .query_row(
                "SELECT state FROM raft_node_identities WHERE node_id = 2 AND generation = 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(ro_state, "authorized");
        drop(ro_conn);
        assert!(std::fs::metadata(&sm_shm).unwrap().len() >= 32_768);
    }
}
