use std::path::{Path, PathBuf};
use std::sync::Arc;

use clap::CommandFactory;
use clap::Parser;
use clap_complete::{generate, Shell};
use tokio::time::{sleep, Duration};
use tracing::error;
use tracing_subscriber::EnvFilter;

use sparrow_api::init_cluster_with_vault;
use sparrow_core::autoscale::AutoscaleEngine;
use sparrow_core::cli::{
    AlertAction, AutoscaleAction, Cli, ClusterAction, Command, ConfigAction, NetworkAction,
    NodeAction, SecretAction, ServiceAction, StackAction, UpdateAction,
};
use sparrow_core::config::SparrowConfig;
use sparrow_core::network::{peers_in_membership, OverlayPeer, WireguardManager};
use sparrow_core::state::StateStore;
use sparrow_podman::PodmanRuntime;
use sparrow_proto::*;

mod update;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct LocalAdmissionRequest {
    node_id: u64,
    generation: u64,
    address: String,
    csr_pem: String,
    approved_fingerprint: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct LocalAdmissionCompleteRequest {
    node_id: u64,
    generation: u64,
    address: String,
    csr_pem: String,
    approved_fingerprint: String,
    certificate_pem: String,
    proof: sparrow_raft::certs::AdmissionApprovalProof,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
enum LocalAdminWire {
    Promote {
        promote_node_id: u64,
    },
    AdmitAuthorize {
        authorize: LocalAdmissionRequest,
        proof: sparrow_raft::certs::AdmissionApprovalProof,
    },
    AdmitComplete {
        complete: LocalAdmissionCompleteRequest,
    },
    Admit(LocalAdmissionRequest),
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct LocalAdmissionResponse {
    #[serde(default)]
    accepted: bool,
    certificate_pem: Option<String>,
    error: Option<String>,
}

const LOCAL_ADMIN_MAX_FRAME: usize = 256 * 1024;

#[cfg(unix)]
async fn send_local_admin_wire(data_dir: &Path, payload: &[u8]) -> anyhow::Result<Option<String>> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let path = data_dir.join("node-admission.sock");
    let mut stream = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::net::UnixStream::connect(&path),
    )
    .await
    .map_err(|_| anyhow::anyhow!("timed out connecting to local node-admission socket"))??;
    anyhow::ensure!(
        payload.len() <= LOCAL_ADMIN_MAX_FRAME,
        "local admission request is too large"
    );
    stream
        .write_all(&(payload.len() as u32).to_be_bytes())
        .await?;
    stream.write_all(payload).await?;
    stream.flush().await?;
    let mut length = [0u8; 4];
    tokio::time::timeout(Duration::from_secs(60), stream.read_exact(&mut length))
        .await
        .map_err(|_| anyhow::anyhow!("timed out waiting for local admission result"))??;
    let length = u32::from_be_bytes(length) as usize;
    anyhow::ensure!(
        length <= LOCAL_ADMIN_MAX_FRAME,
        "local admission response is too large"
    );
    let mut response = vec![0u8; length];
    stream.read_exact(&mut response).await?;
    let response: LocalAdmissionResponse = serde_json::from_slice(&response)?;
    if let Some(error) = response.error {
        anyhow::bail!("local admission failed: {error}");
    }
    anyhow::ensure!(
        response.accepted,
        "local administrative socket returned an incomplete response"
    );
    Ok(response.certificate_pem)
}

#[cfg(unix)]
async fn send_local_admission_request(
    data_dir: &Path,
    request: &LocalAdmissionRequest,
) -> anyhow::Result<String> {
    let bytes = serde_json::to_vec(request)?;
    send_local_admin_wire(data_dir, &bytes)
        .await?
        .ok_or_else(|| anyhow::anyhow!("local admission returned no certificate"))
}

#[cfg(unix)]
async fn send_local_admit_authorize_request(
    data_dir: &Path,
    request: &LocalAdmissionRequest,
    proof: &sparrow_raft::certs::AdmissionApprovalProof,
) -> anyhow::Result<Option<String>> {
    let bytes = serde_json::to_vec(&LocalAdminWire::AdmitAuthorize {
        authorize: request.clone(),
        proof: proof.clone(),
    })?;
    send_local_admin_wire(data_dir, &bytes).await
}

#[cfg(unix)]
async fn send_local_admit_complete_request(
    data_dir: &Path,
    request: &LocalAdmissionCompleteRequest,
) -> anyhow::Result<String> {
    let bytes = serde_json::to_vec(&LocalAdminWire::AdmitComplete {
        complete: request.clone(),
    })?;
    send_local_admin_wire(data_dir, &bytes)
        .await?
        .ok_or_else(|| anyhow::anyhow!("local admission completion returned no certificate"))
}

#[cfg(unix)]
async fn send_local_promote_request(data_dir: &Path, node_id: u64) -> anyhow::Result<()> {
    let bytes = serde_json::to_vec(&LocalAdminWire::Promote {
        promote_node_id: node_id,
    })?;
    let _ = send_local_admin_wire(data_dir, &bytes).await?;
    Ok(())
}

#[cfg(not(unix))]
async fn send_local_admission_request(
    _data_dir: &Path,
    _request: &LocalAdmissionRequest,
) -> anyhow::Result<String> {
    anyhow::bail!("local administrative admission socket requires Unix peer credentials and filesystem permissions")
}

#[cfg(not(unix))]
async fn send_local_admit_authorize_request(
    _data_dir: &Path,
    _request: &LocalAdmissionRequest,
    _proof: &sparrow_raft::certs::AdmissionApprovalProof,
) -> anyhow::Result<Option<String>> {
    anyhow::bail!("local administrative admission socket requires Unix peer credentials and filesystem permissions")
}

#[cfg(not(unix))]
async fn send_local_admit_complete_request(
    _data_dir: &Path,
    _request: &LocalAdmissionCompleteRequest,
) -> anyhow::Result<String> {
    anyhow::bail!("local administrative admission socket requires Unix peer credentials and filesystem permissions")
}

#[cfg(not(unix))]
async fn send_local_promote_request(_data_dir: &Path, _node_id: u64) -> anyhow::Result<()> {
    anyhow::bail!("local administrative admission socket requires Unix peer credentials and filesystem permissions")
}

fn to_api_authorize_request(
    request: &LocalAdmissionRequest,
    proof: sparrow_raft::certs::AdmissionApprovalProof,
) -> sparrow_api::AdmitAuthorizeRequest {
    sparrow_api::AdmitAuthorizeRequest {
        node_id: request.node_id,
        generation: request.generation,
        address: request.address.clone(),
        csr_pem: request.csr_pem.clone(),
        approved_fingerprint: request.approved_fingerprint.clone(),
        proof,
    }
}

fn to_api_complete_request(
    request: &LocalAdmissionRequest,
    certificate_pem: String,
    proof: sparrow_raft::certs::AdmissionApprovalProof,
) -> sparrow_api::AdmitCompleteRequest {
    sparrow_api::AdmitCompleteRequest {
        node_id: request.node_id,
        generation: request.generation,
        address: request.address.clone(),
        csr_pem: request.csr_pem.clone(),
        approved_fingerprint: request.approved_fingerprint.clone(),
        certificate_pem,
        proof,
    }
}

#[cfg(unix)]
async fn serve_local_admission_socket(
    data_dir: PathBuf,
    raft: Arc<sparrow_raft::RaftCluster>,
    ca_pem: Option<String>,
    ca_key_pem: Option<String>,
) -> anyhow::Result<()> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let path = data_dir.join("node-admission.sock");
    let euid = unsafe { libc::geteuid() };
    match std::fs::symlink_metadata(&path) {
        Ok(metadata) => {
            anyhow::ensure!(
                metadata.file_type().is_socket()
                    && metadata.uid() == euid
                    && metadata.permissions().mode() & 0o777 == 0o600,
                "refusing unsafe existing local admission socket path"
            );
            match tokio::net::UnixStream::connect(&path).await {
                Ok(_active) => {
                    anyhow::bail!("local admission socket is already active; refusing to unlink it")
                }
                Err(error) if error.kind() == std::io::ErrorKind::ConnectionRefused => {
                    std::fs::remove_file(&path)?
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(anyhow::anyhow!(
                        "cannot determine whether local admission socket is active: {error}"
                    ))
                }
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let listener = tokio::net::UnixListener::bind(&path)?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
    let socket_meta = std::fs::symlink_metadata(&path)?;
    anyhow::ensure!(
        socket_meta.file_type().is_socket()
            && socket_meta.uid() == euid
            && socket_meta.permissions().mode() & 0o777 == 0o600,
        "local admission socket permissions are not private"
    );
    let admin_mutex = Arc::new(tokio::sync::Mutex::new(()));
    tracing::info!(socket = %path.display(), has_ca_signer = ca_key_pem.is_some(), "local OS-authenticated admin socket ready");
    loop {
        let (mut stream, _) = listener.accept().await?;
        let credential = stream.peer_cred()?;
        if credential.uid() != euid {
            tracing::warn!(
                peer_uid = credential.uid(),
                "rejecting local admission client with different OS uid"
            );
            continue;
        }
        let raft = Arc::clone(&raft);
        let ca_pem = ca_pem.clone();
        let ca_key_pem = ca_key_pem.clone();
        let admin_mutex = Arc::clone(&admin_mutex);
        tokio::spawn(async move {
            let result: anyhow::Result<Option<String>> = async {
                let mut length = [0u8; 4];
                tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut length)).await
                    .map_err(|_| anyhow::anyhow!("request frame timeout"))??;
                let length = u32::from_be_bytes(length) as usize;
                anyhow::ensure!(length <= LOCAL_ADMIN_MAX_FRAME, "request frame exceeds limit");
                let mut bytes = vec![0u8; length];
                stream.read_exact(&mut bytes).await?;
                let request: LocalAdminWire = serde_json::from_slice(&bytes)?;
                let _admin_guard = admin_mutex.lock().await;
                match request {
                    LocalAdminWire::Admit(req) => {
                        let (Some(ca), Some(ca_key)) = (ca_pem.as_deref(), ca_key_pem.as_deref()) else {
                            anyhow::bail!(
                                "cannot issue node certificate on node {}: cluster CA signing key (ca-key.pem) is not present on this node; run 'sparrow cluster admit-node' on a member holding ca-key.pem (forwarded via mTLS without exporting ca-key.pem) or provide '--ca-key <path>' locally",
                                raft.node_id
                            );
                        };
                        Ok(Some(issue_local_admission(&raft, ca, ca_key, req).await?))
                    }
                    LocalAdminWire::AdmitAuthorize { authorize, proof } => {
                        let ca = ca_pem.as_deref().ok_or_else(|| {
                            anyhow::anyhow!("cluster CA certificate is not loaded on node {}", raft.node_id)
                        })?;
                        let resp = sparrow_api::authorize_admission_on_leader(
                            &raft,
                            ca,
                            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
                            &to_api_authorize_request(&authorize, proof),
                        )
                        .await?;
                        Ok(resp.existing_certificate_pem)
                    }
                    LocalAdminWire::AdmitComplete { complete } => {
                        let ca = ca_pem.as_deref().ok_or_else(|| {
                            anyhow::anyhow!("cluster CA certificate is not loaded on node {}", raft.node_id)
                        })?;
                        let api_req = sparrow_api::AdmitCompleteRequest {
                            node_id: complete.node_id,
                            generation: complete.generation,
                            address: complete.address,
                            csr_pem: complete.csr_pem,
                            approved_fingerprint: complete.approved_fingerprint,
                            certificate_pem: complete.certificate_pem,
                            proof: complete.proof,
                        };
                        let resp = sparrow_api::complete_admission_on_leader(
                            &raft,
                            ca,
                            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
                            &api_req,
                        )
                        .await?;
                        Ok(Some(resp.certificate_pem))
                    }
                    LocalAdminWire::Promote { promote_node_id } => {
                        promote_local_member(&raft, promote_node_id).await?;
                        Ok(Some("promoted".to_string()))
                    }
                }
            }.await;
            let response = match result {
                Ok(certificate_pem) => LocalAdmissionResponse {
                    accepted: true,
                    certificate_pem,
                    error: None,
                },
                Err(error) => LocalAdmissionResponse {
                    accepted: false,
                    certificate_pem: None,
                    error: Some(format!("{error:#}")),
                },
            };
            if let Ok(bytes) = serde_json::to_vec(&response) {
                if bytes.len() <= LOCAL_ADMIN_MAX_FRAME {
                    let _ = stream.write_all(&(bytes.len() as u32).to_be_bytes()).await;
                    let _ = stream.write_all(&bytes).await;
                    let _ = stream.flush().await;
                }
            }
        });
    }
}

#[cfg(unix)]
async fn post_mtls_json<Req, Resp>(
    conn: &sparrow_raft::NetworkConnection,
    path: &str,
    body: &Req,
) -> anyhow::Result<Resp>
where
    Req: serde::Serialize + ?Sized,
    Resp: serde::de::DeserializeOwned,
{
    let response = conn
        .post_json_checked(path, body, Duration::from_secs(15))
        .await?;
    let status = response.status();
    let text = response.text().await?;
    if !status.is_success() {
        anyhow::bail!("{text}");
    }
    serde_json::from_str(&text)
        .map_err(|e| anyhow::anyhow!("invalid JSON response from {path}: {e}"))
}

#[cfg(unix)]
async fn recover_forwarded_admission(
    raft: &sparrow_raft::RaftCluster,
    request: &LocalAdmissionRequest,
    fingerprint: &str,
    ca_pem: &str,
    ca_key_pem: &str,
) -> anyhow::Result<String> {
    let leader_id = raft
        .current_leader()
        .await
        .ok_or_else(|| anyhow::anyhow!("admission recovery requires an active Raft leader"))?;
    let recover_proof = sparrow_raft::certs::sign_admission_approval_proof(
        sparrow_raft::certs::ADMISSION_OP_RECOVER,
        raft.node_id,
        request.node_id,
        request.generation,
        fingerprint,
        &request.csr_pem,
        &request.address,
        sparrow_raft::certs::DEFAULT_ADMISSION_PROOF_TTL_SECS,
        ca_pem,
        ca_key_pem,
    )?;
    let recover_req = to_api_authorize_request(request, recover_proof);
    let conn = raft.mtls_client_for_node(leader_id).await?;
    let recover_resp: sparrow_api::AdmitCompleteResponse =
        post_mtls_json(&conn, "/raft/admit_recover", &recover_req).await?;
    sparrow_raft::certs::validate_issued_node_certificate_for_address(
        &recover_resp.certificate_pem,
        request.node_id,
        request.generation,
        fingerprint,
        &request.address,
    )?;
    sparrow_raft::certs::verify_certificate_signed_by_ca(&recover_resp.certificate_pem, ca_pem)?;
    Ok(recover_resp.certificate_pem)
}

#[cfg(unix)]
async fn issue_local_admission(
    raft: &sparrow_raft::RaftCluster,
    ca_pem: &str,
    ca_key_pem: &str,
    request: LocalAdmissionRequest,
) -> anyhow::Result<String> {
    anyhow::ensure!(
        request.generation > 0 && request.node_id > 1,
        "invalid node ID or generation"
    );
    anyhow::ensure!(
        !raft.is_node_removal_pending(request.node_id).await?,
        "node {} has a pending removal in Raft; complete removal before issuing a new admission",
        request.node_id
    );
    anyhow::ensure!(
        request.approved_fingerprint.len() == 64
            && request
                .approved_fingerprint
                .bytes()
                .all(|b| b.is_ascii_hexdigit()),
        "invalid approved fingerprint"
    );
    let fingerprint = sparrow_raft::certs::validate_node_csr(
        &request.csr_pem,
        request.node_id,
        &request.approved_fingerprint,
    )?;
    let leader = raft.current_leader().await;

    if leader == Some(raft.node_id) {
        if let Some(existing) = raft
            .node_identity_state(request.node_id, request.generation)
            .await?
        {
            anyhow::ensure!(
                existing.public_key_sha256 == fingerprint,
                "generation is already bound to a different public key"
            );
            anyhow::ensure!(
                existing.state != "revoked",
                "identity generation is revoked"
            );
            if existing.state == "active" {
                let cert = existing.certificate_pem.ok_or_else(|| {
                    anyhow::anyhow!(
                        "active identity for node {} lacks committed certificate",
                        request.node_id
                    )
                })?;
                sparrow_raft::certs::validate_issued_node_certificate_for_address(
                    &cert,
                    request.node_id,
                    request.generation,
                    &fingerprint,
                    &request.address,
                )?;
                sparrow_raft::certs::verify_certificate_signed_by_ca(&cert, ca_pem)?;
                if let Some((_, known_addr)) = raft
                    .known_node_addresses()
                    .await
                    .into_iter()
                    .find(|(id, _)| *id == request.node_id)
                {
                    anyhow::ensure!(
                        known_addr == request.address,
                        "Raft node {} is already registered at {known_addr}, refusing conflicting address {}",
                        request.node_id,
                        request.address
                    );
                } else {
                    raft.add_admitted_learner(
                        request.node_id,
                        request.generation,
                        &request.address,
                    )
                    .await?;
                }
                return Ok(cert);
            }
        }
        let auth_proof = sparrow_raft::certs::sign_admission_approval_proof(
            sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            request.node_id,
            request.generation,
            &fingerprint,
            &request.csr_pem,
            &request.address,
            sparrow_raft::certs::DEFAULT_ADMISSION_PROOF_TTL_SECS,
            ca_pem,
            ca_key_pem,
        )?;
        let auth_req = to_api_authorize_request(&request, auth_proof);
        let auth_resp = sparrow_api::authorize_admission_on_leader(
            raft,
            ca_pem,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            &auth_req,
        )
        .await?;
        let cert_to_record = if let Some(cert) = auth_resp.existing_certificate_pem {
            cert
        } else {
            sparrow_raft::certs::issue_node_certificate_from_csr(
                &request.csr_pem,
                request.node_id,
                request.generation,
                &request.address,
                &fingerprint,
                ca_pem,
                ca_key_pem,
            )?
            .cert_pem
        };
        let complete_proof = sparrow_raft::certs::sign_admission_approval_proof(
            sparrow_raft::certs::ADMISSION_OP_COMPLETE,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            request.node_id,
            request.generation,
            &fingerprint,
            &request.csr_pem,
            &request.address,
            sparrow_raft::certs::DEFAULT_ADMISSION_PROOF_TTL_SECS,
            ca_pem,
            ca_key_pem,
        )?;
        let complete_req = to_api_complete_request(&request, cert_to_record, complete_proof);
        return Ok(sparrow_api::complete_admission_on_leader(
            raft,
            ca_pem,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            &complete_req,
        )
        .await?
        .certificate_pem);
    }

    let leader_id = leader.ok_or_else(|| {
        anyhow::anyhow!(
            "admission requests must be handled by the current Raft leader (no active Raft leader)"
        )
    })?;
    anyhow::ensure!(
        raft.is_voter(raft.node_id).await,
        "admission issuer node {} is not a committed Raft voter; cannot forward to current Raft leader {leader_id}",
        raft.node_id
    );
    anyhow::ensure!(
        raft.is_admission_issuer(raft.node_id).await?,
        "node {} is not an explicitly authorized admission issuer in Raft",
        raft.node_id
    );
    if let Some(existing) = raft
        .node_identity_state(request.node_id, request.generation)
        .await?
    {
        anyhow::ensure!(
            existing.public_key_sha256 == fingerprint,
            "generation is already bound to a different public key"
        );
        anyhow::ensure!(
            existing.state != "revoked",
            "identity generation is revoked"
        );
        if existing.state == "active" {
            return recover_forwarded_admission(raft, &request, &fingerprint, ca_pem, ca_key_pem)
                .await;
        }
    }
    let auth_proof = sparrow_raft::certs::sign_admission_approval_proof(
        sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
        raft.node_id,
        request.node_id,
        request.generation,
        &fingerprint,
        &request.csr_pem,
        &request.address,
        sparrow_raft::certs::DEFAULT_ADMISSION_PROOF_TTL_SECS,
        ca_pem,
        ca_key_pem,
    )?;
    let auth_req = to_api_authorize_request(&request, auth_proof);
    let conn = raft.mtls_client_for_node(leader_id).await?;
    let auth_resp: sparrow_api::AdmitAuthorizeResponse =
        match post_mtls_json(&conn, "/raft/admit_authorize", &auth_req).await {
            Ok(resp) => resp,
            Err(auth_err) => {
                if let Ok(cert) =
                    recover_forwarded_admission(raft, &request, &fingerprint, ca_pem, ca_key_pem)
                        .await
                {
                    return Ok(cert);
                }
                return Err(auth_err);
            }
        };
    let cert_to_record = if let Some(cert) = auth_resp.existing_certificate_pem {
        cert
    } else {
        // CA private key stays on this issuer node; only the signed leaf
        // certificate and operation-bound approval proof are forwarded over mTLS.
        sparrow_raft::certs::issue_node_certificate_from_csr(
            &request.csr_pem,
            request.node_id,
            request.generation,
            &request.address,
            &fingerprint,
            ca_pem,
            ca_key_pem,
        )?
        .cert_pem
    };
    let complete_proof = sparrow_raft::certs::sign_admission_approval_proof(
        sparrow_raft::certs::ADMISSION_OP_COMPLETE,
        raft.node_id,
        request.node_id,
        request.generation,
        &fingerprint,
        &request.csr_pem,
        &request.address,
        sparrow_raft::certs::DEFAULT_ADMISSION_PROOF_TTL_SECS,
        ca_pem,
        ca_key_pem,
    )?;
    let complete_req = to_api_complete_request(&request, cert_to_record, complete_proof);
    let conn = raft.mtls_client_for_node(leader_id).await?;
    match post_mtls_json::<_, sparrow_api::AdmitCompleteResponse>(
        &conn,
        "/raft/admit_complete",
        &complete_req,
    )
    .await
    {
        Ok(complete_resp) => Ok(complete_resp.certificate_pem),
        Err(complete_err) => {
            if let Ok(cert) =
                recover_forwarded_admission(raft, &request, &fingerprint, ca_pem, ca_key_pem).await
            {
                return Ok(cert);
            }
            Err(complete_err)
        }
    }
}

#[cfg(unix)]
async fn promote_local_member(
    raft: &sparrow_raft::RaftCluster,
    node_id: u64,
) -> anyhow::Result<()> {
    let leader = raft.current_leader().await;
    anyhow::ensure!(
        leader == Some(raft.node_id),
        "promotion requests must be handled by the current Raft leader (node {} is not leader; current leader: {:?})",
        raft.node_id,
        leader
    );
    anyhow::ensure!(
        node_id > 1,
        "cannot promote invalid or founder node ID {node_id}"
    );
    anyhow::ensure!(
        raft.known_node_ids().await.contains(&node_id),
        "node {node_id} is not in committed Raft membership"
    );
    let identity = raft
        .active_node_identity(node_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("node {node_id} has no active replicated identity"))?;
    anyhow::ensure!(
        identity.state == "active",
        "node {node_id} identity is not active (state={})",
        identity.state
    );
    raft.promote_learner(&[node_id]).await?;
    Ok(())
}

/// Ensure private TLS material is stored in a real, owner-only directory.
/// Cluster CA material is intentionally unavailable on platforms where this
/// process cannot enforce Unix file modes and no-follow opens.
fn ensure_private_directory(path: &Path) -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        sparrow_core::secure_fs::ensure_private_directory(path)
            .map_err(|error| anyhow::anyhow!("unsafe TLS directory {}: {error}", path.display()))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        anyhow::bail!("cluster CA storage requires Unix descriptor-relative no-follow support")
    }
}

/// Create Sparrow's dedicated data directory with private permissions from its
/// first inode. On Unix, never repair/chmod an existing directory: operators
/// must explicitly move data into a private dedicated directory instead.
fn ensure_data_directory(path: &Path) -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        use anyhow::Context;
        sparrow_core::secure_fs::ensure_private_directory(path).with_context(|| {
            format!(
                "unsafe Sparrow data directory {}; use a dedicated directory owned by this user with mode 0700",
                path.display()
            )
        })
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir_all(path).map_err(|error| {
            anyhow::anyhow!("create Sparrow data directory {}: {error}", path.display())
        })
    }
}

/// Hold an exclusive data-directory lock for the full init/resume daemon
/// lifetime. The lock file is opened without following symlinks; closing the
/// descriptor on shutdown releases the kernel lock.
#[cfg(unix)]
fn acquire_cluster_data_dir_lock(data_dir: &Path) -> anyhow::Result<std::fs::File> {
    use std::os::fd::AsRawFd;

    ensure_data_directory(data_dir)?;
    let lock_path = data_dir.join(".cluster-init.lock");
    let file =
        sparrow_core::secure_fs::open_private_file_or_create(&lock_path).map_err(|error| {
            anyhow::anyhow!(
                "unsafe cluster data-dir lock {}: {error}",
                lock_path.display()
            )
        })?;
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        let error = std::io::Error::last_os_error();
        if error.kind() == std::io::ErrorKind::WouldBlock {
            anyhow::bail!(
                "another Sparrow daemon already owns data directory {}",
                data_dir.display()
            );
        }
        return Err(error.into());
    }
    Ok(file)
}

#[cfg(not(unix))]
fn acquire_cluster_data_dir_lock(_data_dir: &Path) -> anyhow::Result<std::fs::File> {
    anyhow::bail!("cluster daemon process locking is currently supported only on Unix")
}

fn open_private_file(path: &Path, create_new: bool) -> anyhow::Result<std::fs::File> {
    #[cfg(unix)]
    {
        let result = if create_new {
            sparrow_core::secure_fs::create_private_file_new(path)
        } else {
            sparrow_core::secure_fs::open_private_file(path)
        };
        result.map_err(|error| anyhow::anyhow!("unsafe TLS file {}: {error}", path.display()))
    }
    #[cfg(not(unix))]
    {
        let _ = (path, create_new);
        anyhow::bail!("cluster CA storage requires Unix descriptor-relative no-follow support")
    }
}

fn read_private_file(path: &Path) -> anyhow::Result<String> {
    use std::io::Read;
    let mut file = open_private_file(path, false)?;
    let mut contents = String::new();
    file.read_to_string(&mut contents)?;
    Ok(contents)
}

fn read_private_file_if_exists(path: &Path) -> anyhow::Result<Option<String>> {
    use std::io::Read;
    let Some(mut file) = sparrow_core::secure_fs::open_private_file_if_exists(path)
        .map_err(|error| anyhow::anyhow!("unsafe TLS file {}: {error}", path.display()))?
    else {
        return Ok(None);
    };
    let mut contents = String::new();
    file.read_to_string(&mut contents)?;
    Ok(Some(contents))
}

fn read_regular_file_nofollow(path: &Path) -> anyhow::Result<String> {
    use std::io::Read;
    let metadata = std::fs::symlink_metadata(path)
        .map_err(|error| anyhow::anyhow!("cannot inspect {}: {error}", path.display()))?;
    anyhow::ensure!(
        metadata.file_type().is_file(),
        "refusing non-regular or symlinked file {}",
        path.display()
    );
    #[cfg(unix)]
    let mut file = {
        use std::os::unix::fs::OpenOptionsExt;
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(path)?
    };
    #[cfg(not(unix))]
    let mut file = std::fs::File::open(path)?;
    let mut contents = String::new();
    file.read_to_string(&mut contents)?;
    Ok(contents)
}

fn prepare_node_identity_files(
    data_dir: &Path,
    node_id: u64,
    address: &str,
) -> anyhow::Result<(String, PathBuf, PathBuf)> {
    ensure_data_directory(data_dir)?;
    let identity_dir = data_dir.join("node-identities").join(node_id.to_string());
    ensure_private_directory(&identity_dir)?;
    let key_path = identity_dir.join("operational-key.pem");
    let csr_path = identity_dir.join("request.csr.pem");
    let key_pem = match read_private_file_if_exists(&key_path)? {
        Some(existing) => existing,
        None => {
            let prepared = sparrow_raft::certs::prepare_node_csr(node_id, address)?;
            write_private_file_new(&key_path, prepared.private_key_pem.as_bytes())?;
            prepared.private_key_pem
        }
    };
    let prepared =
        sparrow_raft::certs::prepare_node_csr_with_private_key(node_id, address, &key_pem)?;
    match read_private_file_if_exists(&csr_path)? {
        Some(existing) => {
            sparrow_raft::certs::validate_csr_private_key(&existing, &key_pem)?;
            anyhow::ensure!(
                sparrow_raft::certs::csr_spki_sha256(&existing)? == prepared.public_key_sha256,
                "existing CSR fingerprint differs from operational key"
            );
        }
        None => {
            use std::io::Write;
            let mut file = open_private_file(&csr_path, true)?;
            file.write_all(prepared.csr_pem.as_bytes())?;
            file.sync_all()?;
        }
    }
    Ok((prepared.public_key_sha256, key_path, csr_path))
}

fn read_existing_tls_file(path: &Path) -> anyhow::Result<Option<String>> {
    use std::io::Read;
    let Some(mut file) = sparrow_core::secure_fs::open_private_file_if_exists_strict(path)
        .map_err(|error| anyhow::anyhow!("unsafe existing TLS file {}: {error}", path.display()))?
    else {
        return Ok(None);
    };
    let mut contents = String::new();
    file.read_to_string(&mut contents)?;
    Ok(Some(contents))
}

fn install_init_tls_directory<F>(
    cert_dir: &Path,
    ca: &str,
    cert: &str,
    node_key: &str,
    ca_key: &str,
    replace_incomplete: bool,
    write_file: F,
) -> anyhow::Result<()>
where
    F: FnMut(&Path, &[u8]) -> anyhow::Result<()>,
{
    install_init_tls_directory_with_ops(
        cert_dir,
        ca,
        cert,
        node_key,
        ca_key,
        replace_incomplete,
        write_file,
        |from, to| std::fs::rename(from, to),
        sync_directory,
    )
}

fn sync_directory(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(path)?
            .sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

fn directory_identity(path: &Path) -> anyhow::Result<Option<(u64, u64)>> {
    use anyhow::Context;
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("inspect TLS destination"),
    };
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        anyhow::bail!("TLS destination must be a real directory, not a link or other file");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(Some((metadata.dev(), metadata.ino())))
    }
    #[cfg(not(unix))]
    {
        let modified = metadata
            .modified()?
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        Ok(Some((metadata.len(), modified)))
    }
}

#[allow(clippy::too_many_arguments)]
fn install_init_tls_directory_with_ops<F, R, S>(
    cert_dir: &Path,
    ca: &str,
    cert: &str,
    node_key: &str,
    ca_key: &str,
    replace_incomplete: bool,
    mut write_file: F,
    mut rename_path: R,
    mut sync_dir: S,
) -> anyhow::Result<()>
where
    F: FnMut(&Path, &[u8]) -> anyhow::Result<()>,
    R: FnMut(&Path, &Path) -> std::io::Result<()>,
    S: FnMut(&Path) -> std::io::Result<()>,
{
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT_STAGE: AtomicU64 = AtomicU64::new(1);

    let parent = cert_dir
        .parent()
        .ok_or_else(|| anyhow::anyhow!("TLS directory must have a parent"))?;
    ensure_data_directory(parent)?;
    let original_identity = directory_identity(cert_dir)?;
    if replace_incomplete != original_identity.is_some() {
        anyhow::bail!("TLS destination changed before cluster init; refusing to replace it");
    }
    if original_identity.is_some() {
        ensure_private_directory(cert_dir)?;
    }
    let cert_name = cert_dir
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("TLS directory must have a final component"))?
        .to_string_lossy();
    let stage_dir = loop {
        let suffix = NEXT_STAGE.fetch_add(1, Ordering::Relaxed);
        let path = parent.join(format!(".{cert_name}.init-{}-{suffix}", std::process::id()));
        #[allow(unused_mut)]
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(&path) {
            Ok(()) => break path,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error.into()),
        }
    };

    let result = (|| {
        ensure_private_directory(&stage_dir)?;
        for (name, value) in [
            ("ca.pem", ca),
            ("node.pem", cert),
            ("node-key.pem", node_key),
            ("ca-key.pem", ca_key),
        ] {
            write_file(&stage_dir.join(name), value.as_bytes())?;
        }
        #[cfg(unix)]
        std::fs::File::open(&stage_dir)?.sync_all()?;
        sync_dir(parent)?;

        if directory_identity(cert_dir)? != original_identity {
            anyhow::bail!("TLS destination changed during cluster init; refusing to replace it");
        }
        let backup_dir = if let Some(expected_identity) = original_identity {
            ensure_private_directory(cert_dir)?;
            if directory_identity(cert_dir)? != Some(expected_identity) {
                anyhow::bail!(
                    "TLS destination changed during cluster init; refusing to replace it"
                );
            }
            let suffix = NEXT_STAGE.fetch_add(1, Ordering::Relaxed);
            let backup = parent.join(format!(
                ".{cert_name}.init-backup-{}-{suffix}",
                std::process::id()
            ));
            rename_path(cert_dir, &backup)?;
            if let Err(error) = sync_dir(parent) {
                if let Err(rollback_error) = rename_path(&backup, cert_dir) {
                    anyhow::bail!(
                        "sync TLS backup failed ({error}); restoring previous TLS also failed ({rollback_error}) at {}",
                        backup.display()
                    );
                }
                if let Err(rollback_sync_error) = sync_dir(parent) {
                    anyhow::bail!(
                        "sync TLS backup failed ({error}); restored previous TLS but could not sync rollback ({rollback_sync_error})"
                    );
                }
                return Err(error.into());
            }
            Some(backup)
        } else {
            None
        };
        if let Err(error) = rename_path(&stage_dir, cert_dir) {
            if let Some(backup) = backup_dir {
                if let Err(rollback_error) = rename_path(&backup, cert_dir) {
                    anyhow::bail!(
                        "publish cluster TLS failed ({error}); restoring previous TLS also failed ({rollback_error}) at {}",
                        backup.display()
                    );
                }
                if let Err(rollback_sync_error) = sync_dir(parent) {
                    anyhow::bail!(
                        "publish cluster TLS failed ({error}); restored previous TLS but could not sync rollback ({rollback_sync_error})"
                    );
                }
            }
            return Err(error.into());
        }
        if let Err(error) = sync_dir(parent) {
            let rollback = (|| -> std::io::Result<()> {
                std::fs::remove_dir_all(cert_dir)?;
                if let Some(backup) = backup_dir.as_ref() {
                    rename_path(backup, cert_dir)?;
                }
                sync_dir(parent)
            })();
            if let Err(rollback_error) = rollback {
                anyhow::bail!(
                    "sync published TLS failed ({error}); rollback also failed ({rollback_error})"
                );
            }
            return Err(error.into());
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_dir_all(&stage_dir);
    }
    result
}

fn load_or_install_join_tls(
    cert_dir: &Path,
    token: &str,
    listen_addr: &str,
) -> anyhow::Result<(u64, String, String, String)> {
    let data_dir = cert_dir
        .parent()
        .ok_or_else(|| anyhow::anyhow!("TLS directory must be inside Sparrow data_dir"))?;
    ensure_data_directory(data_dir)?;
    let ca_path = cert_dir.join("ca.pem");
    let cert_path = cert_dir.join("node.pem");
    let key_path = cert_dir.join("node-key.pem");
    let id_path = cert_dir.join("node-id");

    let cert_dir_exists = match std::fs::symlink_metadata(cert_dir) {
        Ok(_) => {
            ensure_private_directory(cert_dir)?;
            true
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => return Err(error.into()),
    };
    if !cert_dir_exists {
        // Parse and validate before creating any state. Credentials are first
        // written into a private sibling directory and become visible together
        // only after a directory rename. A process crash leaves only an
        // unreferenced private staging directory; retrying with the token is
        // safe and never mistakes a partial install for a complete one.
        let (node_id, ca, cert, key) = sparrow_raft::parse_join_token(token)?;
        sparrow_raft::validate_node_cert_endpoint(&cert, node_id, listen_addr)?;
        install_join_tls_directory(
            cert_dir,
            node_id,
            &ca,
            &cert,
            &key,
            false,
            write_private_file_new,
        )?;
        return Ok((node_id, ca, cert, key));
    }

    let ca = read_private_file_if_exists(&ca_path)?;
    let cert = read_private_file_if_exists(&cert_path)?;
    let key = read_private_file_if_exists(&key_path)?;
    let stored_node_id = read_private_file_if_exists(&id_path)?;
    match (&ca, &cert, &key, &stored_node_id) {
        (Some(ca), Some(cert), Some(key), Some(node_id)) => {
            let node_id = node_id
                .trim()
                .parse::<u64>()
                .map_err(|_| anyhow::anyhow!("stored node-id is invalid; refusing TLS startup"))?;
            sparrow_raft::validate_node_cert_endpoint(cert, node_id, listen_addr)?;
            Ok((node_id, ca.clone(), cert.clone(), key.clone()))
        }
        _ => {
            // Older join attempts wrote credentials one at a time. Resume only
            // if each existing file exactly matches the supplied token.
            let (node_id, expected_ca, expected_cert, expected_key) =
                sparrow_raft::parse_join_token(token)?;
            sparrow_raft::validate_node_cert_endpoint(&expected_cert, node_id, listen_addr)?;
            for (name, found, expected) in [
                ("ca.pem", ca.as_deref(), expected_ca.as_str()),
                ("node.pem", cert.as_deref(), expected_cert.as_str()),
                ("node-key.pem", key.as_deref(), expected_key.as_str()),
            ] {
                if found.is_some_and(|found| found != expected) {
                    anyhow::bail!("partial join credential {name} does not match supplied token");
                }
            }
            if stored_node_id
                .as_deref()
                .is_some_and(|found| found.trim() != node_id.to_string())
            {
                anyhow::bail!("partial join node-id does not match supplied token");
            }
            for entry in std::fs::read_dir(cert_dir)? {
                let entry = entry?;
                let name = entry.file_name();
                let name = name.to_str().ok_or_else(|| {
                    anyhow::anyhow!("partial join directory contains a non-UTF8 entry")
                })?;
                if !["ca.pem", "node.pem", "node-key.pem", "node-id"].contains(&name) {
                    anyhow::bail!("partial join directory contains unexpected entry {name}");
                }
            }
            install_join_tls_directory(
                cert_dir,
                node_id,
                &expected_ca,
                &expected_cert,
                &expected_key,
                true,
                write_private_file_new,
            )?;
            Ok((node_id, expected_ca, expected_cert, expected_key))
        }
    }
}

fn install_join_tls_directory<F>(
    cert_dir: &Path,
    node_id: u64,
    ca: &str,
    cert: &str,
    key: &str,
    replace_incomplete: bool,
    mut write_file: F,
) -> anyhow::Result<()>
where
    F: FnMut(&Path, &[u8]) -> anyhow::Result<()>,
{
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT_STAGE: AtomicU64 = AtomicU64::new(1);

    let parent = cert_dir
        .parent()
        .ok_or_else(|| anyhow::anyhow!("TLS directory must have a parent"))?;
    ensure_data_directory(parent)?;
    let cert_name = cert_dir
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("TLS directory must have a final component"))?;
    let cert_name = cert_name.to_string_lossy();
    let stage_dir = loop {
        let suffix = NEXT_STAGE.fetch_add(1, Ordering::Relaxed);
        let path = parent.join(format!(".{cert_name}.join-{}-{suffix}", std::process::id()));
        #[allow(unused_mut)]
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(&path) {
            Ok(()) => break path,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error.into()),
        }
    };

    let result = (|| {
        ensure_private_directory(&stage_dir)?;
        write_file(&stage_dir.join("ca.pem"), ca.as_bytes())?;
        write_file(&stage_dir.join("node.pem"), cert.as_bytes())?;
        write_file(&stage_dir.join("node-key.pem"), key.as_bytes())?;
        write_file(&stage_dir.join("node-id"), node_id.to_string().as_bytes())?;
        // Persist the directory entries before publishing the directory.
        #[cfg(unix)]
        {
            use std::fs::File;
            use std::os::unix::fs::OpenOptionsExt;
            let stage = File::open(&stage_dir)?;
            stage.sync_all()?;
            let parent_fd = std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
                .open(parent)?;
            parent_fd.sync_all()?;
        }
        // The parent is owner-only, so another local user cannot race this
        // publication. A validated partial directory from an older binary is
        // preserved as a private backup before the complete directory appears.
        let backup_dir = match std::fs::symlink_metadata(cert_dir) {
            Ok(_) if !replace_incomplete => {
                anyhow::bail!("TLS destination appeared during join; refusing to replace it")
            }
            Ok(_) => {
                ensure_private_directory(cert_dir)?;
                let suffix = NEXT_STAGE.fetch_add(1, Ordering::Relaxed);
                let backup = parent.join(format!(
                    ".{cert_name}.join-backup-{}-{suffix}",
                    std::process::id()
                ));
                std::fs::rename(cert_dir, &backup)?;
                Some(backup)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        if let Err(error) = std::fs::rename(&stage_dir, cert_dir) {
            if let Some(backup) = backup_dir {
                if let Err(rollback_error) = std::fs::rename(&backup, cert_dir) {
                    anyhow::bail!(
                        "publish joined TLS failed ({error}); restoring prior partial credentials also failed ({rollback_error}) at {}",
                        backup.display()
                    );
                }
            }
            return Err(error.into());
        }
        #[cfg(unix)]
        {
            use std::fs::File;
            let parent_fd = File::open(parent)?;
            parent_fd.sync_all()?;
        }
        Ok(())
    })();
    if result.is_err() {
        // Cleanup is best effort; if interrupted, the private staging folder
        // is harmless and a later join attempt uses a fresh unique name.
        let _ = std::fs::remove_dir_all(&stage_dir);
    }
    result
}

fn write_private_file_new(path: &Path, contents: &[u8]) -> anyhow::Result<()> {
    use std::io::Write;
    let mut file = open_private_file(path, true)?;
    file.write_all(contents)?;
    file.sync_all()?;
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // When running under sudo, use the original user's HOME so config and state
    // remain consistent regardless of privilege level.
    if let Ok(sudo_user) = std::env::var("SUDO_USER") {
        if sudo_user != "root" {
            let user_home = std::process::Command::new("getent")
                .args(["passwd", &sudo_user])
                .output()
                .ok()
                .and_then(|o| {
                    let line = String::from_utf8_lossy(&o.stdout);
                    line.split(':').nth(5).map(|s| s.trim().to_string())
                })
                .unwrap_or_else(|| format!("/home/{sudo_user}"));
            std::env::set_var("HOME", &user_home);
            std::env::set_var("XDG_CONFIG_HOME", format!("{user_home}/.config"));
            std::env::set_var("XDG_DATA_HOME", format!("{user_home}/.local/share"));
        }
    }

    // Init logging
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    // Resolve config path
    let config_path: std::path::PathBuf = match cli.config.as_ref() {
        Some(p) => Path::new(p).to_path_buf(),
        None => SparrowConfig::default_path(),
    };

    // Load config (skip for `config init` — we create the file)
    let config = match &cli.command {
        Command::Config { action } => match action {
            ConfigAction::Init { .. } => SparrowConfig::default(),
            ConfigAction::Show { .. } => load_config_or_default(&config_path),
        },
        _ => load_config_or_default(&config_path),
    };

    // Use XDG data dir or fallback with permission check
    let data_dir = if config.cluster.data_dir.is_empty() {
        dirs::data_dir()
            .unwrap_or_else(|| Path::new("/var/lib").to_path_buf())
            .join("sparrow")
    } else {
        Path::new(&config.cluster.data_dir).to_path_buf()
    };

    // The final Sparrow-owned directory is created private from the first
    // mkdir. Do not chmod or otherwise mutate a pre-existing generic parent.
    let data_dir = match ensure_data_directory(&data_dir) {
        Ok(()) => data_dir,
        Err(e)
            if e.downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == std::io::ErrorKind::PermissionDenied) =>
        {
            let fallback = dirs::data_dir()
                .unwrap_or_else(|| Path::new("/tmp").to_path_buf())
                .join("sparrow");
            tracing::warn!(
                "Cannot write to {}, falling back to {}: {e}",
                data_dir.display(),
                fallback.display()
            );
            ensure_data_directory(&fallback)?;
            fallback
        }
        Err(e) => {
            return Err(anyhow::anyhow!(
                "Failed to safely initialize data dir {}: {e}",
                data_dir.display()
            ));
        }
    };

    let data_dir_lock = match &cli.command {
        Command::Cluster {
            action:
                ClusterAction::Init { .. }
                | ClusterAction::Resume { .. }
                | ClusterAction::JoinAdmitted { .. }
                | ClusterAction::PinFounder { .. }
                | ClusterAction::PinLeader { .. },
        } => Some(acquire_cluster_data_dir_lock(&data_dir)?),
        _ => None,
    };

    let db_path = data_dir.join("sparrow.db");
    let db_path_str = db_path
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("Data path is not valid UTF-8: {}", db_path.display()))?;
    let state = Arc::new(StateStore::new(db_path_str)?);

    let runtime = Arc::new(
        PodmanRuntime::new(config.runtime.rootless)
            .with_default_network(config.cluster.overlay.enabled.then_some("sparrow-overlay")),
    );

    // Check podman availability
    let podman_ok = match runtime.check_available().await {
        Ok(true) => {
            tracing::debug!("Podman available");
            true
        }
        Ok(false) => {
            tracing::warn!("Podman not found");
            false
        }
        Err(e) => {
            tracing::warn!("Podman check: {}", e);
            false
        }
    };

    // The legacy scaler treats every desired replica as local. Keep it limited
    // to the long-running single-node MCP mode; clustered nodes use the scheduler.
    if podman_ok && should_start_legacy_maintenance(&cli.command, config.cluster.raft_port) {
        let hc_state = Arc::clone(&state);
        let hc_runtime = Arc::clone(&runtime);
        let hc_data_dir = data_dir.clone();
        tokio::spawn(async move {
            health_check_loop(hc_state, hc_runtime, hc_data_dir).await;
        });

        // Start autoscaling engine
        let as_state = Arc::clone(&state);
        let as_runtime = Arc::clone(&runtime);
        let engine = AutoscaleEngine::new(as_state, as_runtime, &data_dir.display().to_string());
        tokio::spawn(async move {
            let _ = engine.start().await;
        });
    }

    let mut cluster_state: Option<sparrow_api::SharedAppState> = None;

    // Try to load vault key for secrets API
    let vault_key = match sparrow_core::vault::Vault::open(&data_dir) {
        Ok(v) => Some(v.seed().to_string()),
        Err(_) => None,
    };

    if let Command::Config { action } = &cli.command {
        handle_config(action, &config_path).await?;
        return Ok(());
    }

    match cli.command {
        Command::Cluster { action } => {
            handle_cluster(
                action,
                &state,
                &runtime,
                &config,
                &data_dir,
                &mut cluster_state,
                vault_key.clone(),
                podman_ok,
                data_dir_lock,
            )
            .await?
        }

        // ── Service Commands ──
        Command::Service { action } => {
            handle_service(
                action,
                &state,
                &runtime,
                &data_dir,
                podman_ok,
                &cluster_state,
            )
            .await?
        }

        Command::Stack { action } => handle_stack(action, &state, &cluster_state, &config).await?,

        // ── Node Commands (Fase 2) ──
        Command::Node { action } => handle_node(action, &state, &cluster_state, &data_dir).await?,

        // ── Network Commands (Fase 2) ──
        Command::Network { action } => handle_network(action).await?,

        // ── Autoscale Commands (Fase 3) ──
        Command::Autoscale { action } => handle_autoscale(action, &state).await?,

        // ── Alert Commands (Fase 4) ──
        Command::Alert { action } => handle_alert(action, &state).await?,

        Command::Mcp { port, host, stdio } => {
            let cluster_name = &config.cluster.name;
            let app_state = cluster_state.clone().unwrap_or_else(|| {
                init_cluster_with_vault(
                    cluster_name,
                    "localhost",
                    &format!("{host}:{port}"),
                    None,
                    None,
                    vault_key.clone(),
                    Some(Arc::clone(&state)),
                )
            });

            if stdio {
                eprintln!("🔌 Starting MCP server (stdio mode)...");
                sparrow_mcp::start_mcp_stdio(app_state, state.clone(), runtime.clone()).await;
            } else {
                // Resolve hostname to IP (SocketAddr doesn't accept hostnames)
                let addr = if host == "localhost" {
                    format!("127.0.0.1:{port}")
                } else {
                    match tokio::net::lookup_host((host.as_str(), port)).await {
                        Ok(mut addrs) => addrs
                            .next()
                            .map(|a| a.to_string())
                            .unwrap_or_else(|| format!("127.0.0.1:{port}")),
                        Err(_) => format!("127.0.0.1:{port}"),
                    }
                };
                println!("🔌 Starting MCP server on {addr}...");
                sparrow_mcp::start_mcp(app_state, state.clone(), runtime.clone(), &addr).await?;
            }
        }

        // ── Deploy (Fase 3) ──
        Command::Deploy { file } => {
            // Compose subset first when the doc has top-level services:, else manifest.
            let is_compose = std::fs::read_to_string(&file)
                .map(|c| c.lines().any(|l| l.trim() == "services:"))
                .unwrap_or(false);
            if is_compose {
                match sparrow_core::deploy::DeployManifest::from_compose_file(&file) {
                    Ok(ms) => {
                        println!("📄 Compose file detected: {} service(s)", ms.len());
                        for manifest in &ms {
                            let spec = manifest.to_service_spec();
                            if let Err(e) =
                                boot_spec(&state, &runtime, &data_dir, podman_ok, &spec).await
                            {
                                error!("❌ Deploy of '{}' failed: {e}", spec.name);
                            }
                        }
                        return Ok(());
                    }
                    Err(e) => {
                        error!("❌ Deploy failed: {e}");
                        return Ok(());
                    }
                }
            }
            match sparrow_core::deploy::DeployManifest::from_file(&file) {
                Ok(manifest) => {
                    let spec = manifest.to_service_spec();
                    if let Err(e) = boot_spec(&state, &runtime, &data_dir, podman_ok, &spec).await {
                        error!("❌ Deploy failed: {e}");
                    }
                }
                Err(e) => error!("❌ Deploy failed: {e}"),
            }
        }

        // ── Status ──
        Command::Status => {
            let services = state.list_services().unwrap_or_default();
            let podman_status = if podman_ok {
                "✓ available"
            } else {
                "✗ not found"
            };
            print_box(
                "Sparrow Cluster Status",
                &[
                    ("Mode", "Single-node"),
                    ("Podman", podman_status),
                    ("Data", &data_dir.display().to_string()),
                    ("Services", &services.len().to_string()),
                    ("Raft", "Stopped (single-node)"),
                ],
            );
        }

        // Config handled in early return above
        Command::Config { .. } => unreachable!(),

        // ── Database Commands ──
        Command::Db { operation, path } => match operation.as_str() {
            "backup" => {
                let dest = path.unwrap_or_else(|| format!("{}.backup.db", config.cluster.data_dir));
                match state.backup(&dest) {
                    Ok(_) => println!("✅ Database backed up to {dest}"),
                    Err(e) => eprintln!("❌ Backup failed: {e}"),
                }
            }
            "vacuum" => match state.vacuum() {
                Ok(_) => println!("✅ Database vacuumed"),
                Err(e) => eprintln!("❌ Vacuum failed: {e}"),
            },
            _ => eprintln!("❌ Unknown operation: {operation}. Use: backup, vacuum"),
        },

        // ── Update Commands (Fase 4) ──
        Command::Update { action } => handle_update(action).await?,

        // ── Shell Completion ──
        Command::Completion { shell } => {
            let shell: Shell = shell.parse().map_err(|_| {
                anyhow::anyhow!("Invalid shell: {shell}. Use: bash, zsh, fish, powershell, elvish")
            })?;
            let mut cmd = Cli::command();
            let name = cmd.get_name().to_string();
            generate(shell, &mut cmd, name, &mut std::io::stdout());
        }

        // ── Secrets Vault ──
        Command::Secret { action } => {
            use sparrow_core::vault::Vault;

            let vault = match &action {
                // Init creates a new vault key regardless
                SecretAction::Init => {
                    Vault::init(&data_dir)?;
                    return Ok(());
                }
                _ => Vault::open(&data_dir)?,
            };

            match action {
                SecretAction::Init => unreachable!(), // handled above
                SecretAction::Set { name, value } => {
                    let encrypted = vault.encrypt(&value);
                    state.set_secret(&name, &encrypted)?;
                    println!("🔐 Secret '{name}' stored");
                }
                SecretAction::Get { name } => {
                    let encrypted = state.get_secret(&name)?;
                    match encrypted {
                        Some(enc) => match vault.decrypt(&enc) {
                            Some(val) => println!("{}", val),
                            None => eprintln!("❌ Failed to decrypt secret '{name}'"),
                        },
                        None => eprintln!("❌ Secret '{name}' not found"),
                    }
                }
                SecretAction::List => {
                    let names = state.list_secrets()?;
                    if names.is_empty() {
                        println!("📭 No secrets stored");
                    } else {
                        println!("🔐 Secrets:");
                        for name in names {
                            println!("  • {name}");
                        }
                    }
                }
                SecretAction::Rm { name } => {
                    if state.delete_secret(&name)? {
                        println!("🗑️ Secret '{name}' removed");
                    } else {
                        eprintln!("❌ Secret '{name}' not found");
                    }
                }
            }
        }
    }

    Ok(())
}

async fn handle_stack(
    action: StackAction,
    state: &StateStore,
    cluster_state: &Option<sparrow_api::SharedAppState>,
    config: &SparrowConfig,
) -> anyhow::Result<()> {
    match action {
        StackAction::Deploy { file, stack_name } => {
            let yaml = std::fs::read_to_string(&file)
                .map_err(|e| anyhow::anyhow!("failed to read stack manifest '{file}': {e}"))?;
            let services =
                sparrow_core::deploy::DeployManifest::stack_service_specs(&yaml, &stack_name)?;
            let request = sparrow_api::applier::request(
                &stack_name,
                sparrow_api::applier::OP_UPSERT_STACK,
                serde_json::to_value(&services)?,
            );
            submit_stack_request(state, cluster_state, config, request).await?;
            println!(
                "Stack '{stack_name}' deployed with {} service(s)",
                services.len()
            );
        }
        StackAction::Ls => {
            let mut stacks = std::collections::BTreeMap::<String, Vec<ServiceSpec>>::new();
            for service in state.list_services()? {
                if let Some(stack_name) = service.labels.get("sparrow.stack") {
                    stacks.entry(stack_name.clone()).or_default().push(service);
                }
            }
            if stacks.is_empty() {
                println!("No stacks deployed");
            } else {
                for (stack_name, mut services) in stacks {
                    services.sort_by(|left, right| left.name.cmp(&right.name));
                    println!("{stack_name}");
                    for service in services {
                        println!(
                            "  {}\t{} replica(s)\t{}",
                            service.name, service.desired_replicas, service.image
                        );
                    }
                }
            }
        }
        StackAction::Remove { stack_name } => {
            let request = sparrow_api::applier::request(
                &stack_name,
                sparrow_api::applier::OP_DELETE_STACK,
                serde_json::json!({ "stack_name": stack_name }),
            );
            submit_stack_request(state, cluster_state, config, request).await?;
            println!("Stack '{stack_name}' removal applied");
        }
    }
    Ok(())
}

async fn submit_stack_request(
    state: &StateStore,
    cluster_state: &Option<sparrow_api::SharedAppState>,
    config: &SparrowConfig,
    request: sparrow_raft::RaftRequest,
) -> anyhow::Result<()> {
    if let Some(app_state) = cluster_state {
        let cluster = app_state.raft_cluster.read().await.clone();
        if let Some(cluster) = cluster {
            let response = cluster.propose(request).await?;
            if !response.success {
                anyhow::bail!(
                    "stack transaction rejected by Raft: {}",
                    response
                        .error
                        .unwrap_or_else(|| "unknown error".to_string())
                );
            }
            return Ok(());
        }
    }

    if config.cluster.raft_port.is_none() {
        return sparrow_api::applier::apply_request(state, &request);
    }

    let listen = config
        .api
        .listen
        .trim_start_matches("http://")
        .trim_start_matches("https://");
    let listen = if let Some(port) = listen.strip_prefix("0.0.0.0:") {
        format!("127.0.0.1:{port}")
    } else if let Some(port) = listen.strip_prefix("[::]:") {
        format!("[::1]:{port}")
    } else {
        listen.to_string()
    };
    let scheme = if config.api.tls_cert.is_some() {
        "https"
    } else {
        "http"
    };
    let stack_name = &request.service_id;
    if stack_name.is_empty()
        || !stack_name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.'))
    {
        anyhow::bail!("stack name may contain only ASCII letters, digits, '-', '_' and '.'");
    }
    let url = format!("{scheme}://{listen}/api/v1/stacks/{stack_name}");

    let mut client_builder = reqwest::Client::builder();
    if let Some(cert_path) = config.api.tls_cert.as_deref() {
        let pem = std::fs::read(cert_path)?;
        client_builder = client_builder.add_root_certificate(reqwest::Certificate::from_pem(&pem)?);
    }
    let client = client_builder.build()?;
    let mut api_request = match request.operation.as_str() {
        sparrow_api::applier::OP_UPSERT_STACK => {
            let services: Vec<ServiceSpec> = serde_json::from_slice(&request.payload)?;
            client.post(&url).json(&services)
        }
        sparrow_api::applier::OP_DELETE_STACK => client.delete(&url),
        operation => anyhow::bail!("unsupported stack operation '{operation}'"),
    };
    if let Some(token) = config.api.auth_token.as_deref() {
        api_request = api_request.bearer_auth(token);
    }
    api_request.send().await?.error_for_status()?;
    Ok(())
}

/// Boot one resolved ServiceSpec: guard ports, persist, run replicas, wire autoscale.
/// Shared by manifest deploy and compose deploy (one call per service).
async fn boot_spec(
    state: &std::sync::Arc<StateStore>,
    runtime: &std::sync::Arc<PodmanRuntime>,
    data_dir: &std::path::Path,
    podman_ok: bool,
    spec: &sparrow_proto::ServiceSpec,
) -> anyhow::Result<()> {
    use sparrow_proto::PortMapping;
    println!(
        "📦 Deploying '{}' ({} replicas of {})...",
        spec.name, spec.desired_replicas, spec.image
    );
    if !podman_ok {
        anyhow::bail!("Podman not available (verify Podman is installed)");
    }
    if spec.desired_replicas > 1 && !spec.ports.is_empty() {
        let host_ports: Vec<String> = spec.ports.iter().map(|p| p.published.to_string()).collect();
        anyhow::bail!(
            "Cannot expose host ports [{}] with {} replicas in deploy. Each replica would try to bind the same port.",
            host_ports.join(", "),
            spec.desired_replicas
        );
    }
    state.create_service(spec)?;
    println!("📦 Service '{}' ({}) created", spec.name, spec.id);
    let mut success = 0u32;
    let ports_base = &spec.ports;
    let env_base = &spec.env;
    for i in 1..=spec.desired_replicas {
        let cname = format!("{}-{}", spec.name, i);
        let ports: Vec<PortMapping> = if i == 1 { ports_base.clone() } else { vec![] };
        let env_refs = match sparrow_core::vault::resolve_secrets(env_base, data_dir, state) {
            Ok(env) => env,
            Err(e) => {
                eprintln!("  ❌ {cname}: secret resolution failed: {e}");
                state.record_container_with_ip(&cname, &spec.id, &spec.image, i, "Failed")?;
                continue;
            }
        };
        match runtime
            .run_container(
                &cname,
                &spec.image,
                &ports,
                &env_refs,
                &std::collections::HashMap::new(),
                &spec.volumes,
                &spec.networks,
            )
            .await
        {
            Ok(cid) => {
                state.record_container_with_ip(&cname, &spec.id, &spec.image, i, "Running")?;
                println!("  ✅ {cname} -> {cid:.12}");
                success += 1;
            }
            Err(e) => {
                state.record_container_with_ip(&cname, &spec.id, &spec.image, i, "Failed")?;
                eprintln!("  ❌ {cname}: {e}");
            }
        }
    }
    if let Some(as_config) = &spec.autoscaling {
        state.set_autoscale(&spec.id, as_config, false)?;
        println!(
            "📊 Autoscale configured: min={} max={} cpu={}% mem={}%",
            as_config.min_replicas,
            as_config.max_replicas,
            as_config
                .cpu_target_percent
                .map_or("-".to_string(), |v| v.to_string()),
            as_config
                .memory_target_percent
                .map_or("-".to_string(), |v| v.to_string())
        );
    }
    println!(
        "🎯 Deploy complete: {}/{} replicas running",
        success, spec.desired_replicas
    );
    Ok(())
}

// ── Config Helpers ──

fn load_config_or_default(path: &Path) -> SparrowConfig {
    if path.exists() {
        SparrowConfig::load(path).unwrap_or_else(|e| {
            eprintln!("⚠ Failed to parse config: {e}. Using defaults.");
            SparrowConfig::default()
        })
    } else {
        tracing::info!("No config file at {}, using defaults", path.display());
        SparrowConfig::default()
    }
}

// ── Config Handler ──

async fn handle_config(action: &ConfigAction, config_path: &Path) -> anyhow::Result<()> {
    match action {
        ConfigAction::Init {
            path,
            cluster_name,
            listen,
            raft_port,
            data_dir,
            runtime_backend,
            rootless,
            podman_socket,
            log_level,
            log_format,
            log_file,
            api_listen,
        } => {
            let out_path = path.as_ref().map(Path::new).unwrap_or(config_path);

            if out_path.exists() {
                eprint!(
                    "⚠ Config already exists at {}. Overwrite? [y/N] ",
                    out_path.display()
                );
                let mut input = String::new();
                std::io::stdin().read_line(&mut input)?;
                if !input.trim().eq_ignore_ascii_case("y") {
                    println!("✖ Aborted.");
                    return Ok(());
                }
            }

            let mut cfg = SparrowConfig::default();

            if let Some(v) = cluster_name {
                cfg.cluster.name = v.clone();
            }
            if let Some(v) = listen {
                cfg.cluster.listen = v.clone();
            }
            if let Some(v) = raft_port {
                cfg.cluster.raft_port = Some(*v);
            }
            if let Some(v) = data_dir {
                cfg.cluster.data_dir = v.clone();
            }
            if let Some(v) = runtime_backend {
                cfg.runtime.backend = v.clone();
            }
            if let Some(v) = rootless {
                cfg.runtime.rootless = *v;
            }
            if let Some(v) = podman_socket {
                cfg.runtime.podman_socket = v.clone();
            }
            if let Some(v) = log_level {
                cfg.logging.level = v.clone();
            }
            if let Some(v) = log_format {
                cfg.logging.format = v.clone();
            }
            if let Some(v) = log_file {
                cfg.logging.file = Some(v.clone());
            }
            if let Some(v) = api_listen {
                cfg.api.listen = v.clone();
            }

            cfg.save(out_path)?;
            println!("✅ Config written to {}", out_path.display());
            println!("{}", cfg.to_yaml()?);
        }

        ConfigAction::Show { path, yaml } => {
            let show_path = path.as_ref().map(Path::new).unwrap_or(config_path);
            let cfg = if show_path.exists() {
                SparrowConfig::load(show_path)?
            } else {
                eprintln!("⚠ No config at {}, showing defaults", show_path.display());
                SparrowConfig::default()
            };

            if *yaml {
                println!("{}", cfg.to_yaml()?);
            } else {
                print_box(
                    "Sparrow Configuration",
                    &[
                        ("Config path", &show_path.display().to_string()),
                        ("Cluster name", &cfg.cluster.name),
                        ("Listen", &cfg.cluster.listen),
                        (
                            "Raft port",
                            &cfg.cluster
                                .raft_port
                                .map_or("none".to_string(), |p| p.to_string()),
                        ),
                        ("Data dir", &cfg.cluster.data_dir),
                        ("Runtime", &cfg.runtime.backend),
                        ("Rootless", if cfg.runtime.rootless { "yes" } else { "no" }),
                        (
                            "Socket",
                            if cfg.runtime.podman_socket.is_empty() {
                                "default"
                            } else {
                                &cfg.runtime.podman_socket
                            },
                        ),
                        ("Log level", &cfg.logging.level),
                        ("Log format", &cfg.logging.format),
                        ("Log file", cfg.logging.file.as_deref().unwrap_or("stdout")),
                        ("Log max size (MB)", &cfg.logging.max_size_mb.to_string()),
                        (
                            "Log retention (days)",
                            &cfg.logging.retention_days.to_string(),
                        ),
                        ("API listen", &cfg.api.listen),
                    ],
                );
            }
        }
    }
    Ok(())
}

fn address_with_port(address: &str, port: u16) -> anyhow::Result<String> {
    let address = address.trim();
    if let Ok(socket_addr) = address.parse::<std::net::SocketAddr>() {
        return Ok(std::net::SocketAddr::new(socket_addr.ip(), port).to_string());
    }

    let (host, current_port) = address
        .rsplit_once(':')
        .ok_or_else(|| anyhow::anyhow!("invalid address '{address}': expected host:port"))?;
    current_port
        .parse::<u16>()
        .map_err(|_| anyhow::anyhow!("invalid address '{address}': invalid port"))?;
    if host.is_empty() {
        anyhow::bail!("invalid address '{address}': host cannot be empty");
    }
    if host.contains(':') && !host.starts_with('[') {
        anyhow::bail!("invalid address '{address}': IPv6 hosts must be bracketed");
    }

    Ok(format!("{host}:{port}"))
}

fn ensure_secure_join_protocol() -> anyhow::Result<()> {
    anyhow::bail!(
        "new-node admission is disabled: SPARJOIN2 embeds the permanent operational private key and does not provide durable key-bound admission/revocation; use an existing admitted node or wait for the secure CSR-based admission protocol"
    )
}

const OVERLAY_BOOTSTRAP_LEADER_TIMEOUT: Duration = Duration::from_secs(5);

async fn publish_local_overlay_peer_with_timeout(
    raft_cluster: &sparrow_raft::RaftCluster,
    state: &StateStore,
    peer: &OverlayPeer,
    timeout: Duration,
) -> anyhow::Result<()> {
    let req = sparrow_api::applier::request(
        &peer.node_id.to_string(),
        sparrow_api::applier::OP_UPSERT_OVERLAY_PEER,
        serde_json::to_value(peer)?,
    );
    let deadline = tokio::time::Instant::now() + timeout;
    let response = loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            anyhow::bail!(
                "timed out waiting for Raft leader readiness after {timeout:?} before publishing local overlay peer"
            );
        }
        raft_cluster.wait_until_leader(remaining).await?;
        match raft_cluster.propose(req.clone()).await {
            Ok(resp) => break resp,
            Err(error)
                if error.to_string().contains("has to forward request to:")
                    && tokio::time::Instant::now() < deadline =>
            {
                let backoff = deadline
                    .saturating_duration_since(tokio::time::Instant::now())
                    .min(Duration::from_millis(25));
                if backoff.is_zero() {
                    return Err(error);
                }
                sleep(backoff).await;
            }
            Err(error) => return Err(error),
        }
    };
    if !response.success {
        anyhow::bail!(
            "Raft rejected local overlay metadata: {}",
            response.error.unwrap_or_default()
        );
    }
    sparrow_api::applier::apply_request(state, &req)?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum JoinProgressPhase {
    Prepared,
    RegisterAttempted,
    Completed,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct JoinProgressState {
    node_id: u64,
    leader_addr: String,
    listen_addr: String,
    generation: u64,
    public_key_sha256: String,
    ca_pem: String,
    founder_pin: sparrow_raft::certs::TlsNodeIdentity,
    phase: JoinProgressPhase,
}

fn join_progress_path(data_dir: &Path, node_id: u64) -> PathBuf {
    data_dir.join(format!("join-state-{node_id}.json"))
}

fn read_strict_founder_pin(
    data_dir: &Path,
) -> anyhow::Result<sparrow_raft::certs::TlsNodeIdentity> {
    use std::io::Read;
    let leader_pin_path = data_dir.join("leader-pin.json");
    if let Some(mut file) =
        sparrow_core::secure_fs::open_private_file_if_exists_strict(&leader_pin_path)?
    {
        let mut raw = String::new();
        file.read_to_string(&mut raw)?;
        let pin: sparrow_raft::certs::TlsNodeIdentity = serde_json::from_str(&raw)?;
        anyhow::ensure!(
            pin.node_id > 1 && pin.generation > 0 && pin.public_key_sha256.len() == 64,
            "persisted leader pin {} is malformed",
            leader_pin_path.display()
        );
        return Ok(pin);
    }
    let pin_path = data_dir.join("founder-pin.json");
    let Some(mut file) = sparrow_core::secure_fs::open_private_file_if_exists_strict(&pin_path)?
    else {
        anyhow::bail!(
            "founder or leader identity pin is required before joining; run 'sparrow cluster pin-founder' or 'sparrow cluster pin-leader' first"
        );
    };
    let mut raw = String::new();
    file.read_to_string(&mut raw)?;
    let pin: sparrow_raft::certs::TlsNodeIdentity = serde_json::from_str(&raw)?;
    anyhow::ensure!(
        pin.node_id == 1 && pin.generation > 0 && pin.public_key_sha256.len() == 64,
        "persisted founder pin {} is malformed",
        pin_path.display()
    );
    Ok(pin)
}

fn read_join_progress_state(
    data_dir: &Path,
    node_id: u64,
) -> anyhow::Result<Option<JoinProgressState>> {
    use std::io::Read;
    let path = join_progress_path(data_dir, node_id);
    let Some(mut file) = sparrow_core::secure_fs::open_private_file_if_exists_strict(&path)? else {
        return Ok(None);
    };
    let mut raw = String::new();
    file.read_to_string(&mut raw)?;
    let parsed: JoinProgressState = serde_json::from_str(&raw).map_err(|error| {
        anyhow::anyhow!("invalid persisted join state {}: {error}", path.display())
    })?;
    Ok(Some(parsed))
}

fn write_join_progress_state(data_dir: &Path, state: &JoinProgressState) -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT_NONCE: AtomicU64 = AtomicU64::new(1);

    ensure_data_directory(data_dir)?;
    let target = join_progress_path(data_dir, state.node_id);
    let nonce = NEXT_NONCE.fetch_add(1, Ordering::Relaxed);
    let tmp = data_dir.join(format!(
        ".join-state-{}.tmp.{}.{}",
        state.node_id,
        std::process::id(),
        nonce
    ));
    let payload = serde_json::to_vec_pretty(state)?;
    let write_res = (|| {
        write_private_file_new(&tmp, &payload)?;
        #[cfg(unix)]
        std::fs::File::open(data_dir)?.sync_all()?;
        std::fs::rename(&tmp, &target)?;
        #[cfg(unix)]
        std::fs::File::open(data_dir)?.sync_all()?;
        Ok::<(), anyhow::Error>(())
    })();
    if write_res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    write_res
}

fn prepare_or_resume_join_progress(
    data_dir: &Path,
    expected: JoinProgressState,
) -> anyhow::Result<JoinProgressState> {
    match read_join_progress_state(data_dir, expected.node_id)? {
        Some(existing) => {
            anyhow::ensure!(
                existing.phase != JoinProgressPhase::Completed,
                "node {} already completed join-admitted; run 'sparrow cluster resume --node-id {}'",
                expected.node_id,
                expected.node_id
            );
            anyhow::ensure!(
                existing.node_id == expected.node_id
                    && existing.leader_addr == expected.leader_addr
                    && existing.listen_addr == expected.listen_addr
                    && existing.generation == expected.generation
                    && existing
                        .public_key_sha256
                        .eq_ignore_ascii_case(&expected.public_key_sha256)
                    && existing.ca_pem == expected.ca_pem
                    && existing.founder_pin == expected.founder_pin,
                "interrupted join state conflicts with supplied node ID, key, certificate, leader address, or founder pin"
            );
            Ok(existing)
        }
        None => {
            sparrow_raft::RaftCluster::ensure_init_allowed(
                &data_dir.display().to_string(),
                expected.node_id,
            )?;
            write_join_progress_state(data_dir, &expected)?;
            Ok(expected)
        }
    }
}

fn is_consumed_credential_conflict(error: &anyhow::Error) -> bool {
    let message = format!("{error:#}");
    message.contains("join credential was already consumed")
        || message.contains("join credential has already been consumed")
}

async fn has_local_admitted_state(
    raft_cluster: &sparrow_raft::RaftCluster,
    node_id: u64,
    cert_identity: &sparrow_raft::certs::TlsNodeIdentity,
) -> anyhow::Result<bool> {
    let has_member = raft_cluster.known_node_ids().await.contains(&node_id);
    if !has_member {
        return Ok(false);
    }
    let has_active_identity = raft_cluster
        .active_node_identity(node_id)
        .await?
        .is_some_and(|identity| {
            identity.state == "active"
                && identity.generation == cert_identity.generation
                && identity
                    .public_key_sha256
                    .eq_ignore_ascii_case(&cert_identity.public_key_sha256)
        });
    if !has_active_identity {
        return Ok(false);
    }
    raft_cluster.has_consumed_join_credential(node_id).await
}

async fn complete_join_admission(
    raft_cluster: &sparrow_raft::RaftCluster,
    leader_addr: &str,
    data_dir: &Path,
    node_id: u64,
    cert_identity: &sparrow_raft::certs::TlsNodeIdentity,
    progress: &mut JoinProgressState,
) -> anyhow::Result<()> {
    if !has_local_admitted_state(raft_cluster, node_id, cert_identity).await? {
        let prior_phase = progress.phase.clone();
        if prior_phase == JoinProgressPhase::Prepared {
            progress.phase = JoinProgressPhase::RegisterAttempted;
            write_join_progress_state(data_dir, progress)?;
        }
        if let Err(error) = raft_cluster.register_with_leader(leader_addr).await {
            if !(prior_phase == JoinProgressPhase::RegisterAttempted
                && is_consumed_credential_conflict(&error))
            {
                return Err(error);
            }
            tracing::warn!(
                node_id,
                leader = %leader_addr,
                "join credential already consumed during an earlier attempt; waiting for replicated admission state"
            );
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if has_local_admitted_state(raft_cluster, node_id, cert_identity).await? {
                    return Ok::<(), anyhow::Error>(());
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "timed out waiting for founder {leader_addr} to replicate membership, active identity, and admission confirmation for node {node_id}"
            )
        })??;
    }

    progress.phase = JoinProgressPhase::Completed;
    write_join_progress_state(data_dir, progress)?;
    Ok(())
}

async fn commit_local_overlay_peer(
    raft_cluster: Arc<sparrow_raft::RaftCluster>,
    state: Arc<StateStore>,
    peer: OverlayPeer,
    data_dir: std::path::PathBuf,
    listen_port: u16,
    bootstrap_peers: Vec<OverlayPeer>,
) -> anyhow::Result<()> {
    publish_local_overlay_peer_with_timeout(
        &raft_cluster,
        &state,
        &peer,
        OVERLAY_BOOTSTRAP_LEADER_TIMEOUT,
    )
    .await?;
    spawn_overlay_peer_sync_loop(
        raft_cluster,
        state,
        peer.node_id,
        data_dir,
        listen_port,
        bootstrap_peers,
        Some(peer),
    );
    Ok(())
}

async fn try_publish_local_overlay_peer(
    raft_cluster: &sparrow_raft::RaftCluster,
    state: &StateStore,
    peer: &OverlayPeer,
) -> anyhow::Result<bool> {
    let local_node_id = peer.node_id as u64;
    if !raft_cluster.is_voter(local_node_id).await {
        return Ok(false);
    }
    if state.is_overlay_peer_revoked(peer.node_id)? {
        return Ok(false);
    }
    if state
        .list_overlay_peers()?
        .iter()
        .any(|existing| existing == peer)
    {
        return Ok(true);
    }
    let Some(leader_id) = raft_cluster.current_leader().await else {
        return Ok(false);
    };
    if leader_id == local_node_id {
        let req = sparrow_api::applier::request(
            &peer.node_id.to_string(),
            sparrow_api::applier::OP_UPSERT_OVERLAY_PEER,
            serde_json::to_value(peer)?,
        );
        let response = raft_cluster.propose(req.clone()).await?;
        anyhow::ensure!(
            response.success,
            "Raft rejected local overlay metadata: {}",
            response.error.unwrap_or_default()
        );
        sparrow_api::applier::apply_request(state, &req)?;
        return Ok(true);
    }
    let Some((_, leader_addr)) = raft_cluster
        .known_node_addresses()
        .await
        .into_iter()
        .find(|(id, _)| *id == leader_id)
    else {
        return Ok(false);
    };
    let payload = serde_json::to_value(peer)?;
    raft_cluster
        .register_overlay_peer_with_leader(&leader_addr, &payload)
        .await?;
    Ok(true)
}

fn spawn_overlay_peer_sync_loop(
    raft_cluster: Arc<sparrow_raft::RaftCluster>,
    state: Arc<StateStore>,
    local_node_id: u8,
    data_dir: std::path::PathBuf,
    listen_port: u16,
    bootstrap_peers: Vec<OverlayPeer>,
    local_peer: Option<OverlayPeer>,
) {
    tokio::spawn(async move {
        let mut local_published = local_peer.is_none();
        loop {
            if !local_published {
                if let Some(peer) = local_peer.as_ref() {
                    match try_publish_local_overlay_peer(&raft_cluster, &state, peer).await {
                        Ok(true) => {
                            local_published = true;
                            tracing::info!(
                                node_id = peer.node_id,
                                "Published promoted node WireGuard overlay metadata"
                            );
                        }
                        Ok(false) => {}
                        Err(error) => {
                            tracing::warn!(%error, "deferred local overlay peer publication failed; will retry");
                        }
                    }
                }
            }
            let known_ids = raft_cluster.known_node_ids().await;
            let mut peers = std::collections::BTreeMap::new();
            for peer in &bootstrap_peers {
                peers.insert(peer.node_id, peer.clone());
            }
            match state.list_overlay_peers() {
                Ok(committed) => {
                    for peer in committed {
                        peers.insert(peer.node_id, peer);
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "could not read committed overlay peers");
                    sleep(Duration::from_secs(5)).await;
                    continue;
                }
            }
            match state.list_revoked_overlay_peer_ids() {
                Ok(revoked) => peers.retain(|node_id, _| !revoked.contains(node_id)),
                Err(error) => {
                    tracing::warn!(%error, "could not read overlay peer revocations; refusing reconciliation");
                    sleep(Duration::from_secs(5)).await;
                    continue;
                }
            }
            let peers = peers_in_membership(
                local_node_id,
                &known_ids,
                &peers.into_values().collect::<Vec<_>>(),
            );
            if let Err(error) = WireguardManager::sync_node_overlay_peers(
                local_node_id as u64,
                &data_dir,
                listen_port,
                &peers,
            )
            .await
            {
                tracing::warn!(%error, "WireGuard peer reconciliation failed");
            }
            let delay = if local_published {
                Duration::from_secs(5)
            } else {
                Duration::from_millis(200)
            };
            sleep(delay).await;
        }
    });
}

async fn wait_for_raft_listener(port: u16) -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .is_ok()
            {
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("Raft mTLS listener on port {port} did not become ready"))
}

fn spawn_optional_proxy(
    state: sparrow_api::SharedAppState,
    proxy_port: u16,
) -> Option<tokio::task::JoinHandle<()>> {
    if proxy_port == 0 {
        tracing::info!("Proxy server disabled (port 0)");
        return None;
    }
    Some(tokio::spawn(async move {
        if let Err(e) = sparrow_api::start_proxy(state, proxy_port).await {
            tracing::error!("Proxy server failed: {e}");
        }
    }))
}

async fn run_cluster_daemon_until<F: std::future::Future<Output = ()>>(
    api_handle: tokio::task::JoinHandle<()>,
    proxy_handle: Option<tokio::task::JoinHandle<()>>,
    raft_handle: tokio::task::JoinHandle<()>,
    shutdown: F,
) {
    let proxy_wait = async {
        match proxy_handle {
            Some(handle) => {
                let _ = handle.await;
            }
            None => std::future::pending::<()>().await,
        }
    };
    tokio::select! {
        _ = api_handle => {},
        _ = proxy_wait => {},
        _ = raft_handle => {},
        _ = shutdown => {
            println!("\n⏹ Shutting down...");
        }
    }
}

/// Reopen an existing Raft member without calling initialize or creating new
/// membership. Non-founder identity must match the exact certificate already
/// committed for its active generation in replicated Raft state.
async fn resume_raft_member(
    node_id: u64,
    listen_addr: &str,
    data_dir: &str,
    cert_pem: &str,
    ca_pem: &str,
    key_pem: &str,
) -> anyhow::Result<Arc<sparrow_raft::RaftCluster>> {
    sparrow_raft::RaftCluster::ensure_resume_allowed(data_dir, node_id)?;
    let certificate = pem::parse(cert_pem)?;
    anyhow::ensure!(
        certificate.tag() == "CERTIFICATE",
        "node leaf is not a certificate"
    );
    let cert_node_id = sparrow_raft::node_id_from_client_cert_der(certificate.contents())?;
    anyhow::ensure!(
        cert_node_id == node_id,
        "node certificate ID differs from requested Raft ID"
    );
    sparrow_raft::certs::validate_certificate_private_key(cert_pem, key_pem)?;

    let tls = sparrow_raft::TlsConfig {
        ca: ca_pem.as_bytes().to_vec(),
        cert: cert_pem.as_bytes().to_vec(),
        key: key_pem.as_bytes().to_vec(),
    };
    let cluster = Arc::new(sparrow_raft::RaftCluster::with_tls(
        node_id,
        listen_addr,
        tls,
        data_dir,
    ));
    cluster.start_joiner().await?;
    let check = async {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if cluster.known_node_ids().await.contains(&node_id) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "persisted Raft membership does not contain node {node_id}; refusing initialization or self-admission"
            )
        })?;

        let leaf_identity = sparrow_raft::certs::tls_node_identity_from_pem(cert_pem.as_bytes())?;
        anyhow::ensure!(
            leaf_identity.node_id == node_id,
            "leaf identity node {} differs from requested Raft ID {node_id}",
            leaf_identity.node_id
        );
        if let Some(identity) = cluster.active_node_identity(node_id).await? {
            anyhow::ensure!(identity.state == "active", "replicated identity is not active");
            anyhow::ensure!(
                identity.generation == leaf_identity.generation
                    && identity
                        .public_key_sha256
                        .eq_ignore_ascii_case(&leaf_identity.public_key_sha256),
                "local certificate identity differs from the committed active identity"
            );
            if node_id > 1 {
                let fingerprint = &identity.public_key_sha256;
                let committed = identity
                    .certificate_pem
                    .as_deref()
                    .ok_or_else(|| anyhow::anyhow!("active identity has no committed certificate"))?;
                sparrow_raft::certs::validate_issued_node_certificate(
                    committed,
                    node_id,
                    identity.generation,
                    fingerprint,
                )?;
                sparrow_raft::certs::validate_issued_node_certificate(
                    cert_pem,
                    node_id,
                    identity.generation,
                    fingerprint,
                )?;
                anyhow::ensure!(
                    pem::parse(committed)?.contents() == certificate.contents(),
                    "local certificate differs from the committed active certificate"
                );
            }
        } else {
            anyhow::ensure!(
                node_id == 1,
                "no active replicated identity for node {node_id}"
            );
            anyhow::ensure!(
                !cluster.is_node_removal_pending(1).await?,
                "founder node 1 has a pending removal in Raft"
            );
            if let Some(latest) = cluster.latest_node_identity(1).await? {
                anyhow::ensure!(
                    latest.state == "authorized"
                        && latest.generation == leaf_identity.generation
                        && latest
                            .public_key_sha256
                            .eq_ignore_ascii_case(&leaf_identity.public_key_sha256),
                    "founder node 1 identity state '{}' cannot resume with this certificate",
                    latest.state
                );
            }
        }
        Ok::<(), anyhow::Error>(())
    }
    .await;
    if let Err(error) = check {
        let _ = cluster.shutdown().await;
        return Err(error);
    }
    Ok(cluster)
}

// ── Cluster Handler ──

#[allow(clippy::too_many_arguments)]
async fn handle_cluster(
    action: ClusterAction,
    state: &Arc<StateStore>,
    runtime: &Arc<PodmanRuntime>,
    config: &SparrowConfig,
    data_dir: &Path,
    cluster_state: &mut Option<sparrow_api::SharedAppState>,
    vault_key: Option<String>,
    podman_ok: bool,
    data_dir_lock: Option<std::fs::File>,
) -> anyhow::Result<()> {
    let raft_data_dir = data_dir.display().to_string();
    match action {
        ClusterAction::Init {
            name,
            listen,
            advertise,
        } => {
            // The lock stays held while the daemon serves, preventing another
            // init/resume process from sharing its Raft stores or socket.
            let _data_dir_lock = match data_dir_lock {
                Some(lock) => lock,
                None => acquire_cluster_data_dir_lock(data_dir)?,
            };
            sparrow_raft::RaftCluster::ensure_init_allowed(&raft_data_dir, 1)?;
            let addr = if listen.is_empty() {
                "0.0.0.0:7443"
            } else {
                &listen
            };
            println!("🔧 Initializing cluster '{name}' on {addr}...");
            let raft_port = config.cluster.raft_port.unwrap_or(7444);
            let raft_addr = match advertise {
                Some(advertise) => advertise,
                None => address_with_port(addr, raft_port)?,
            };
            if address_with_port(&raft_addr, raft_port)? != raft_addr {
                anyhow::bail!(
                    "cluster init advertise address '{raft_addr}' must use Raft port {raft_port}"
                );
            }

            // Generate mTLS certificates if not provided in config
            let (ca_pem, cert_pem, key_pem) = match (
                &config.cluster.tls_ca,
                &config.cluster.tls_cert,
                &config.cluster.tls_key,
            ) {
                (Some(ca), Some(cert), Some(key)) => (
                    read_private_file(Path::new(ca))?,
                    read_private_file(Path::new(cert))?,
                    read_private_file(Path::new(key))?,
                ),
                (None, None, None) => {
                    let cert_dir = data_dir.join("certs");
                    let ca_path = cert_dir.join("ca.pem");
                    let node_cert_path = cert_dir.join("node.pem");
                    let node_key_path = cert_dir.join("node-key.pem");
                    let ca_key_path = cert_dir.join("ca-key.pem");
                    let cert_dir_exists = match std::fs::symlink_metadata(&cert_dir) {
                        Ok(_) => {
                            ensure_private_directory(&cert_dir)?;
                            true
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
                        Err(error) => return Err(error.into()),
                    };
                    let (existing_ca, existing_cert, existing_node_key, existing_ca_key) =
                        if cert_dir_exists {
                            (
                                read_existing_tls_file(&ca_path)?,
                                read_existing_tls_file(&node_cert_path)?,
                                read_existing_tls_file(&node_key_path)?,
                                read_existing_tls_file(&ca_key_path)?,
                            )
                        } else {
                            (None, None, None, None)
                        };
                    if let (Some(ca), Some(cert), Some(node_key), Some(_ca_key)) = (
                        existing_ca,
                        existing_cert,
                        existing_node_key,
                        existing_ca_key,
                    ) {
                        (ca, cert, node_key)
                    } else {
                        let (ca_pem_str, ca_key_pem, ca_cert, ca_key) =
                            sparrow_raft::generate_ca(name.as_str())?;
                        let bundle = sparrow_raft::generate_node_cert(
                            &ca_cert,
                            &ca_key,
                            "node-1",
                            &raft_addr,
                            &ca_pem_str,
                        )?;
                        install_init_tls_directory(
                            &cert_dir,
                            &bundle.ca_pem,
                            &bundle.cert_pem,
                            &bundle.key_pem,
                            &ca_key_pem,
                            cert_dir_exists,
                            write_private_file_new,
                        )?;
                        (bundle.ca_pem, bundle.cert_pem, bundle.key_pem)
                    }
                }
                _ => anyhow::bail!("cluster TLS requires tls_ca, tls_cert, and tls_key together"),
            };

            let tls = sparrow_raft::TlsConfig {
                ca: ca_pem.as_bytes().to_vec(),
                cert: cert_pem.as_bytes().to_vec(),
                key: key_pem.as_bytes().to_vec(),
            };
            let raft_cluster = std::sync::Arc::new(sparrow_raft::RaftCluster::with_tls(
                1,
                &raft_addr,
                tls,
                &raft_data_dir,
            ));
            let overlay_advertise_endpoint = if config.cluster.overlay.enabled {
                let endpoint = config
                    .cluster
                    .overlay
                    .advertise_endpoint
                    .as_deref()
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "cluster.overlay.advertise_endpoint is required when overlay is enabled"
                        )
                    })?;
                sparrow_core::network::validate_overlay_endpoint(endpoint)?;
                Some(endpoint.to_string())
            } else {
                None
            };
            let overlay_public_key = if config.cluster.overlay.enabled {
                if config.runtime.rootless {
                    anyhow::bail!(
                        "the configured WireGuard overlay currently requires rootful Podman"
                    );
                }
                Some(
                    WireguardManager::start_node_overlay(
                        raft_cluster.node_id,
                        data_dir,
                        config.cluster.overlay.listen_port,
                        &config.cluster.overlay.peers,
                    )
                    .await?,
                )
            } else {
                None
            };
            raft_cluster.init().await?;
            // The administrative channel is local-only and accepts `promote` on the
            // active Raft leader even without a CA signer key, while `admit-node`
            // still requires a CA signer (`ca-key.pem` or local `--ca-key`).
            #[cfg(unix)]
            {
                let ca_dir = data_dir.join("certs");
                let local_ca = read_private_file_if_exists(&ca_dir.join("ca.pem"))?
                    .or_else(|| Some(ca_pem.clone()));
                let local_signer = read_private_file_if_exists(&ca_dir.join("ca-key.pem"))?;
                let admin_data_dir = data_dir.to_path_buf();
                let admin_raft = Arc::clone(&raft_cluster);
                tokio::spawn(async move {
                    if let Err(error) = serve_local_admission_socket(
                        admin_data_dir,
                        admin_raft,
                        local_ca,
                        local_signer,
                    )
                    .await
                    {
                        tracing::error!("local node-admission channel stopped: {error:#}");
                    }
                });
            }
            if let Some(applied) = raft_cluster.subscribe_applied().await {
                sparrow_api::applier::spawn_applier(
                    Arc::clone(state),
                    Arc::clone(&raft_cluster),
                    applied,
                );
            }
            if let (Some(public_key), Some(endpoint)) =
                (overlay_public_key, overlay_advertise_endpoint)
            {
                let peer = OverlayPeer {
                    node_id: u8::try_from(raft_cluster.node_id)?,
                    public_key,
                    endpoint,
                };
                commit_local_overlay_peer(
                    Arc::clone(&raft_cluster),
                    Arc::clone(state),
                    peer,
                    data_dir.to_path_buf(),
                    config.cluster.overlay.listen_port,
                    config.cluster.overlay.peers.clone(),
                )
                .await?;
            }
            let node_cluster = Arc::clone(&raft_cluster);
            let node_id = raft_cluster.node_id;

            let app_state = sparrow_api::init_cluster_with_vault(
                &name,
                "localhost",
                &raft_addr,
                Some(Arc::clone(&raft_cluster)),
                config.api.auth_token.clone(),
                vault_key.clone(),
                Some(Arc::clone(state)),
            );
            sparrow_api::set_runtime(&app_state, runtime.clone());
            if podman_ok {
                sparrow_node::spawn_reconciler(Arc::clone(state), runtime.clone(), node_id);
                sparrow_node::spawn_scheduler(Arc::clone(state), node_cluster);
            }
            let raft_addr = format!("0.0.0.0:{raft_port}");
            let mtls_state = app_state.clone();
            let mtls_ca = ca_pem.clone();
            let mtls_cert = cert_pem.clone();
            let mtls_key = key_pem.clone();
            let raft_handle = tokio::spawn(async move {
                if let Err(e) = sparrow_api::start_mtls_raft_listener(
                    mtls_state, &raft_addr, &mtls_ca, &mtls_cert, &mtls_key,
                )
                .await
                {
                    tracing::error!("Raft mTLS listener failed: {e}");
                }
            });

            let cs_clone = app_state.clone();
            let listen_addr = addr.to_string();
            let tls_cert = config.api.tls_cert.clone();
            let tls_key = config.api.tls_key.clone();
            let api_handle = tokio::spawn(async move {
                if let Err(e) = sparrow_api::start_api(
                    cs_clone,
                    &listen_addr,
                    tls_cert.as_deref(),
                    tls_key.as_deref(),
                )
                .await
                {
                    tracing::error!("API server failed: {e}");
                }
            });

            let proxy_port = config.cluster.proxy_port;
            let proxy_handle = spawn_optional_proxy(app_state.clone(), proxy_port);

            let founder_identity =
                sparrow_raft::certs::tls_node_identity_from_pem(cert_pem.as_bytes())?;
            println!(
                "✅ Cluster '{name}' initialized. API on {addr}, proxy on {proxy_port}, Raft mTLS on {raft_port}"
            );
            println!(
                "   Founder identity: generation {}, fingerprint {}",
                founder_identity.generation, founder_identity.public_key_sha256
            );
            println!("   Dashboard: http://{addr}/");
            println!("   Certificates in {}/certs", data_dir.display());
            println!("   Press Ctrl+C to stop.");
            *cluster_state = Some(app_state);

            // Keep process alive until servers stop or ctrl+c
            run_cluster_daemon_until(api_handle, proxy_handle, raft_handle, async {
                let _ = tokio::signal::ctrl_c().await;
            })
            .await;
        }
        ClusterAction::Resume { node_id } => {
            let _data_dir_lock = match data_dir_lock {
                Some(lock) => lock,
                None => acquire_cluster_data_dir_lock(data_dir)?,
            };
            let raft_port = config.cluster.raft_port.unwrap_or(7444);
            let raft_advertise = address_with_port(&config.cluster.listen, raft_port)?;
            let (ca_pem, cert_pem, key_pem, ca_key_pem) = match (
                &config.cluster.tls_ca,
                &config.cluster.tls_cert,
                &config.cluster.tls_key,
            ) {
                (Some(ca), Some(cert), Some(key)) => (
                    read_private_file(Path::new(ca))?,
                    read_private_file(Path::new(cert))?,
                    read_private_file(Path::new(key))?,
                    None,
                ),
                (None, None, None) => {
                    let cert_dir = data_dir.join("certs");
                    ensure_private_directory(&cert_dir)?;
                    (
                        read_private_file(&cert_dir.join("ca.pem"))?,
                        read_private_file(&cert_dir.join("node.pem"))?,
                        read_private_file(&cert_dir.join("node-key.pem"))?,
                        read_private_file_if_exists(&cert_dir.join("ca-key.pem"))?,
                    )
                }
                _ => anyhow::bail!("cluster TLS requires tls_ca, tls_cert, and tls_key together"),
            };
            let cert = pem::parse(&cert_pem)?;
            let cert_id = sparrow_raft::node_id_from_client_cert_der(cert.contents())?;
            anyhow::ensure!(cert_id == node_id, "stored TLS certificate belongs to Raft node {cert_id}, not requested node {node_id}");
            let raft_cluster = resume_raft_member(
                node_id,
                &raft_advertise,
                &raft_data_dir,
                &cert_pem,
                &ca_pem,
                &key_pem,
            )
            .await?;
            let overlay_public_key = if config.cluster.overlay.enabled {
                anyhow::ensure!(
                    !config.runtime.rootless,
                    "the configured WireGuard overlay currently requires rootful Podman"
                );
                Some(
                    WireguardManager::start_node_overlay(
                        node_id,
                        data_dir,
                        config.cluster.overlay.listen_port,
                        &config.cluster.overlay.peers,
                    )
                    .await?,
                )
            } else {
                None
            };

            if let Some(applied) = raft_cluster.subscribe_applied().await {
                sparrow_api::applier::spawn_applier(
                    Arc::clone(state),
                    Arc::clone(&raft_cluster),
                    applied,
                );
            }
            let app_state = sparrow_api::init_cluster_with_vault(
                &config.cluster.name,
                "localhost",
                &raft_advertise,
                Some(Arc::clone(&raft_cluster)),
                config.api.auth_token.clone(),
                vault_key.clone(),
                Some(Arc::clone(state)),
            );
            sparrow_api::set_runtime(&app_state, runtime.clone());
            if podman_ok {
                sparrow_node::spawn_reconciler(Arc::clone(state), runtime.clone(), node_id);
                sparrow_node::spawn_scheduler(Arc::clone(state), Arc::clone(&raft_cluster));
            }
            let raft_bind = format!("0.0.0.0:{raft_port}");
            let mtls_state = app_state.clone();
            let listener_ca = ca_pem.clone();
            let listener_cert = cert_pem.clone();
            let listener_key = key_pem.clone();
            let raft_handle = tokio::spawn(async move {
                if let Err(error) = sparrow_api::start_mtls_raft_listener(
                    mtls_state,
                    &raft_bind,
                    &listener_ca,
                    &listener_cert,
                    &listener_key,
                )
                .await
                {
                    tracing::error!("Raft mTLS listener failed: {error}");
                }
            });
            #[cfg(unix)]
            {
                if node_id == 1 {
                    // Ensure founder TLS identity finishes pinning once this node
                    // holds leadership, without blocking follower startup or mTLS
                    // transport listeners.
                    let pin_raft = Arc::clone(&raft_cluster);
                    tokio::spawn(async move {
                        loop {
                            match pin_raft.active_node_identity(1).await {
                                Ok(Some(_)) => break,
                                Ok(None) => {
                                    if pin_raft.current_leader().await == Some(1) {
                                        if let Err(error) =
                                            pin_raft.ensure_founder_identity_pinned().await
                                        {
                                            tracing::warn!(%error, "deferred founder identity pin attempt failed");
                                        } else {
                                            break;
                                        }
                                    }
                                }
                                Err(error) => {
                                    tracing::warn!(%error, "could not inspect founder identity state");
                                }
                            }
                            sleep(Duration::from_millis(250)).await;
                        }
                    });
                }
                let admin_dir = data_dir.to_path_buf();
                let admin_raft = Arc::clone(&raft_cluster);
                let admin_ca = Some(ca_pem.clone());
                let admin_signer = ca_key_pem;
                tokio::spawn(async move {
                    if let Err(error) =
                        serve_local_admission_socket(admin_dir, admin_raft, admin_ca, admin_signer)
                            .await
                    {
                        tracing::error!("local admin channel stopped after resume: {error:#}");
                    }
                });
            }
            let api_state = app_state.clone();
            let api_listen = config.api.listen.clone();
            let api_tls_cert = config.api.tls_cert.clone();
            let api_tls_key = config.api.tls_key.clone();
            let api_handle = tokio::spawn(async move {
                if let Err(error) = sparrow_api::start_api(
                    api_state,
                    &api_listen,
                    api_tls_cert.as_deref(),
                    api_tls_key.as_deref(),
                )
                .await
                {
                    tracing::error!("API server failed: {error}");
                }
            });
            let proxy_handle = spawn_optional_proxy(app_state.clone(), config.cluster.proxy_port);
            if let Some(public_key) = overlay_public_key {
                if let Some(endpoint) = config.cluster.overlay.advertise_endpoint.as_deref() {
                    let peer = OverlayPeer {
                        node_id: u8::try_from(node_id)?,
                        public_key,
                        endpoint: endpoint.to_owned(),
                    };
                    spawn_overlay_peer_sync_loop(
                        Arc::clone(&raft_cluster),
                        Arc::clone(state),
                        peer.node_id,
                        data_dir.to_path_buf(),
                        config.cluster.overlay.listen_port,
                        config.cluster.overlay.peers.clone(),
                        Some(peer),
                    );
                }
            }
            *cluster_state = Some(app_state);
            println!("Resumed existing Raft node {node_id} from persisted stores at {raft_advertise}; cluster was not initialized.");
            run_cluster_daemon_until(api_handle, proxy_handle, raft_handle, async {
                let _ = tokio::signal::ctrl_c().await;
            })
            .await;
        }
        ClusterAction::AdmitNode {
            node_id,
            generation,
            address,
            csr,
            approve_fingerprint,
            ca_key,
            ca,
        } => {
            let csr_pem = read_regular_file_nofollow(Path::new(&csr))?;
            let request = LocalAdmissionRequest {
                node_id,
                generation,
                address,
                csr_pem,
                approved_fingerprint: approve_fingerprint,
            };
            let certificate = if let Some(ca_key_path) = ca_key {
                // Recoverable CA signing stays inside this short-lived CLI
                // process: the CA private key is never sent over IPC/network
                // or written into a non-issuer node's `certs/` directory.
                let ca_key_pem = read_private_file(Path::new(&ca_key_path))?;
                let ca_pem = match ca {
                    Some(ca_path) => read_regular_file_nofollow(Path::new(&ca_path))?,
                    None => read_private_file(&data_dir.join("certs").join("ca.pem"))?,
                };
                let fingerprint = sparrow_raft::certs::validate_node_csr(
                    &request.csr_pem,
                    request.node_id,
                    &request.approved_fingerprint,
                )?;
                let auth_proof = sparrow_raft::certs::sign_admission_approval_proof(
                    sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
                    sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
                    request.node_id,
                    request.generation,
                    &fingerprint,
                    &request.csr_pem,
                    &request.address,
                    sparrow_raft::certs::DEFAULT_ADMISSION_PROOF_TTL_SECS,
                    &ca_pem,
                    &ca_key_pem,
                )?;
                let existing =
                    send_local_admit_authorize_request(data_dir, &request, &auth_proof).await?;
                let cert_to_record = if let Some(cert) = existing {
                    cert
                } else {
                    sparrow_raft::certs::issue_node_certificate_from_csr(
                        &request.csr_pem,
                        request.node_id,
                        request.generation,
                        &request.address,
                        &fingerprint,
                        &ca_pem,
                        &ca_key_pem,
                    )?
                    .cert_pem
                };
                let complete_proof = sparrow_raft::certs::sign_admission_approval_proof(
                    sparrow_raft::certs::ADMISSION_OP_COMPLETE,
                    sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
                    request.node_id,
                    request.generation,
                    &fingerprint,
                    &request.csr_pem,
                    &request.address,
                    sparrow_raft::certs::DEFAULT_ADMISSION_PROOF_TTL_SECS,
                    &ca_pem,
                    &ca_key_pem,
                )?;
                send_local_admit_complete_request(
                    data_dir,
                    &LocalAdmissionCompleteRequest {
                        node_id: request.node_id,
                        generation: request.generation,
                        address: request.address,
                        csr_pem: request.csr_pem,
                        approved_fingerprint: request.approved_fingerprint,
                        certificate_pem: cert_to_record,
                        proof: complete_proof,
                    },
                )
                .await?
            } else {
                anyhow::ensure!(
                    ca.is_none(),
                    "`--ca` on `cluster admit-node` requires `--ca-key`"
                );
                send_local_admission_request(data_dir, &request).await?
            };
            println!("{certificate}");
        }
        ClusterAction::Promote { node_id } => {
            send_local_promote_request(data_dir, node_id).await?;
            println!("Promoted Raft node {node_id} to voter.");
        }
        ClusterAction::JoinAdmitted {
            addr,
            node_id,
            ca,
            cert,
            listen,
        } => {
            let _data_dir_lock = match data_dir_lock {
                Some(lock) => lock,
                None => acquire_cluster_data_dir_lock(data_dir)?,
            };
            anyhow::ensure!(
                node_id > 1,
                "joining node_id must be >= 2 (1 is the founder)"
            );
            let founder_pin = read_strict_founder_pin(data_dir)?;

            let raft_port = config.cluster.raft_port.unwrap_or(7444);
            let listen_addr = match listen {
                Some(listen) => listen,
                None => address_with_port(&config.cluster.listen, raft_port)?,
            };
            if address_with_port(&listen_addr, raft_port)? != listen_addr {
                anyhow::bail!(
                    "cluster join-admitted listen address '{listen_addr}' must use Raft port {raft_port}"
                );
            }

            let key_path = data_dir
                .join("node-identities")
                .join(node_id.to_string())
                .join("operational-key.pem");
            let key_pem = read_private_file(&key_path).map_err(|error| {
                anyhow::anyhow!(
                    "cannot load local operational key at {} (run 'sparrow node prepare --node-id {node_id}' first): {error}",
                    key_path.display()
                )
            })?;
            let ca_pem = read_regular_file_nofollow(Path::new(&ca))?;
            let cert_pem = read_regular_file_nofollow(Path::new(&cert))?;
            sparrow_raft::certs::validate_certificate_private_key(&cert_pem, &key_pem)?;
            let cert_identity =
                sparrow_raft::certs::tls_node_identity_from_pem(cert_pem.as_bytes())?;
            anyhow::ensure!(
                cert_identity.node_id == node_id,
                "certificate belongs to node {}, not requested node {node_id}",
                cert_identity.node_id
            );
            sparrow_raft::certs::validate_issued_node_certificate_for_address(
                &cert_pem,
                node_id,
                cert_identity.generation,
                &cert_identity.public_key_sha256,
                &listen_addr,
            )?;

            let mut join_progress = prepare_or_resume_join_progress(
                data_dir,
                JoinProgressState {
                    node_id,
                    leader_addr: addr.clone(),
                    listen_addr: listen_addr.clone(),
                    generation: cert_identity.generation,
                    public_key_sha256: cert_identity.public_key_sha256.clone(),
                    ca_pem: ca_pem.clone(),
                    founder_pin,
                    phase: JoinProgressPhase::Prepared,
                },
            )?;

            let cert_dir = data_dir.join("certs");
            match std::fs::symlink_metadata(&cert_dir) {
                Ok(_) => {
                    ensure_private_directory(&cert_dir)?;
                    let existing_ca = read_private_file(&cert_dir.join("ca.pem"))?;
                    let existing_cert = read_private_file(&cert_dir.join("node.pem"))?;
                    let existing_key = read_private_file(&cert_dir.join("node-key.pem"))?;
                    let existing_id = read_private_file(&cert_dir.join("node-id"))?;
                    anyhow::ensure!(
                        existing_ca == ca_pem
                            && existing_cert == cert_pem
                            && existing_key == key_pem
                            && existing_id.trim() == node_id.to_string(),
                        "existing TLS directory {} conflicts with supplied admitted credentials",
                        cert_dir.display()
                    );
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    install_join_tls_directory(
                        &cert_dir,
                        node_id,
                        &ca_pem,
                        &cert_pem,
                        &key_pem,
                        false,
                        write_private_file_new,
                    )?;
                }
                Err(error) => return Err(error.into()),
            }

            let overlay_advertise_endpoint = if config.cluster.overlay.enabled {
                let endpoint = config
                    .cluster
                    .overlay
                    .advertise_endpoint
                    .as_deref()
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "cluster.overlay.advertise_endpoint is required when overlay is enabled"
                        )
                    })?;
                sparrow_core::network::validate_overlay_endpoint(endpoint)?;
                Some(endpoint.to_string())
            } else {
                None
            };
            if config.cluster.overlay.enabled && config.runtime.rootless {
                anyhow::bail!("the configured WireGuard overlay currently requires rootful Podman");
            }
            let overlay_public_key = if config.cluster.overlay.enabled {
                Some(
                    WireguardManager::start_node_overlay(
                        node_id,
                        data_dir,
                        config.cluster.overlay.listen_port,
                        &config.cluster.overlay.peers,
                    )
                    .await?,
                )
            } else {
                None
            };

            let tls = sparrow_raft::TlsConfig {
                ca: ca_pem.as_bytes().to_vec(),
                cert: cert_pem.as_bytes().to_vec(),
                key: key_pem.as_bytes().to_vec(),
            };
            let raft_cluster = std::sync::Arc::new(sparrow_raft::RaftCluster::with_tls(
                node_id,
                &listen_addr,
                tls,
                &raft_data_dir,
            ));
            raft_cluster.start_joiner().await?;
            if let Some(applied) = raft_cluster.subscribe_applied().await {
                sparrow_api::applier::spawn_applier(
                    Arc::clone(state),
                    Arc::clone(&raft_cluster),
                    applied,
                );
            }
            let node_cluster = Arc::clone(&raft_cluster);
            let raft_bind = format!("0.0.0.0:{raft_port}");
            let app_state = sparrow_api::init_cluster_with_vault(
                &config.cluster.name,
                "localhost",
                &listen_addr,
                Some(Arc::clone(&raft_cluster)),
                config.api.auth_token.clone(),
                vault_key.clone(),
                Some(Arc::clone(state)),
            );
            sparrow_api::set_runtime(&app_state, runtime.clone());
            let mtls_state = app_state.clone();
            let mtls_ca = ca_pem.clone();
            let mtls_cert = cert_pem.clone();
            let mtls_key = key_pem.clone();
            let raft_handle = tokio::spawn(async move {
                if let Err(e) = sparrow_api::start_mtls_raft_listener(
                    mtls_state, &raft_bind, &mtls_ca, &mtls_cert, &mtls_key,
                )
                .await
                {
                    tracing::error!("Raft mTLS listener failed: {e}");
                }
            });
            wait_for_raft_listener(raft_port).await?;
            if let Err(error) = complete_join_admission(
                &raft_cluster,
                &addr,
                data_dir,
                node_id,
                &cert_identity,
                &mut join_progress,
            )
            .await
            {
                raft_handle.abort();
                let _ = raft_cluster.shutdown().await;
                return Err(error);
            }

            if let (Some(public_key), Some(endpoint)) =
                (overlay_public_key, overlay_advertise_endpoint)
            {
                let peer = OverlayPeer {
                    node_id: u8::try_from(node_id)?,
                    public_key,
                    endpoint,
                };
                match try_publish_local_overlay_peer(&raft_cluster, state, &peer).await {
                    Ok(true) => {}
                    Ok(false) => {
                        println!(
                            "   WireGuard overlay armed for node {node_id}; metadata will be published automatically after promotion to voter."
                        );
                    }
                    Err(error) => {
                        tracing::warn!(%error, node_id, "initial overlay publication deferred");
                    }
                }
                spawn_overlay_peer_sync_loop(
                    Arc::clone(&raft_cluster),
                    Arc::clone(state),
                    peer.node_id,
                    data_dir.to_path_buf(),
                    config.cluster.overlay.listen_port,
                    config.cluster.overlay.peers.clone(),
                    Some(peer),
                );
            }
            if podman_ok {
                sparrow_node::spawn_reconciler(Arc::clone(state), runtime.clone(), node_id);
                sparrow_node::spawn_scheduler(Arc::clone(state), node_cluster);
            }
            let api_state = app_state.clone();
            let api_listen = config.api.listen.clone();
            let api_tls_cert = config.api.tls_cert.clone();
            let api_tls_key = config.api.tls_key.clone();
            let api_handle = tokio::spawn(async move {
                if let Err(e) = sparrow_api::start_api(
                    api_state,
                    &api_listen,
                    api_tls_cert.as_deref(),
                    api_tls_key.as_deref(),
                )
                .await
                {
                    tracing::error!("API server failed: {e}");
                }
            });
            let proxy_port = config.cluster.proxy_port;
            let proxy_handle = spawn_optional_proxy(app_state.clone(), proxy_port);

            #[cfg(unix)]
            {
                let admin_dir = data_dir.to_path_buf();
                let admin_raft = Arc::clone(&raft_cluster);
                let admin_ca = Some(ca_pem.clone());
                tokio::spawn(async move {
                    if let Err(error) =
                        serve_local_admission_socket(admin_dir, admin_raft, admin_ca, None).await
                    {
                        tracing::error!("local admin channel stopped: {error:#}");
                    }
                });
            }

            *cluster_state = Some(app_state);
            println!(
                "✅ Joined cluster at {addr} as node {node_id}. API on {}, proxy on {proxy_port}, Raft mTLS on {raft_port}",
                config.api.listen
            );
            println!("   Press Ctrl+C to stop.");
            run_cluster_daemon_until(api_handle, proxy_handle, raft_handle, async {
                let _ = tokio::signal::ctrl_c().await;
            })
            .await;
        }
        ClusterAction::JoinToken {
            node_id,
            addr,
            node_address,
        } => {
            ensure_secure_join_protocol()?;
            // Leader-side: mint a node-scoped credential; never disclose the CA signing key.
            // Requires the leader's certs on disk (cluster init first).
            let cert_dir = data_dir.join("certs");
            ensure_private_directory(&cert_dir)?;
            let ca_pem = read_private_file(&cert_dir.join("ca.pem")).map_err(|_| {
                anyhow::anyhow!(
                    "no CA at {}/certs/ca.pem — run 'sparrow cluster init' first",
                    data_dir.display()
                )
            })?;
            let ca_key_pem = read_private_file(&cert_dir.join("ca-key.pem")).map_err(|_| {
                anyhow::anyhow!(
                    "no CA key at {}/certs/ca-key.pem — cannot mint join tokens",
                    data_dir.display()
                )
            })?;
            // node_id 1 is the founder; refuse to mint a colliding token.
            if node_id <= 1 {
                anyhow::bail!("node_id must be >= 2 (1 is the founder)");
            }
            let node_address = node_address.unwrap_or_else(|| format!("node-{node_id}:7444"));
            let token =
                sparrow_raft::mint_join_token(node_id, &node_address, &ca_pem, &ca_key_pem)?;
            println!("🔑 Join token for node {node_id} (addr {addr}):");
            println!("{token}");
            println!();
            println!("On the new node, run:");
            println!("  sparrow cluster join {addr} --token <token-acima>");
            println!();
            println!(
                "⚠️  The token contains this node's private certificate key; transmit securely and use it once."
            );
        }
        ClusterAction::Join {
            addr,
            token,
            listen,
        } => {
            ensure_secure_join_protocol()?;
            let raft_port = config.cluster.raft_port.unwrap_or(7444);
            let listen_addr = match listen {
                Some(listen) => listen,
                None => address_with_port(&config.cluster.listen, raft_port)?,
            };
            if address_with_port(&listen_addr, raft_port)? != listen_addr {
                anyhow::bail!(
                    "cluster join listen address '{listen_addr}' must use Raft port {raft_port}"
                );
            }
            println!("🔗 Joining cluster at {addr} with local Raft address {listen_addr}...");
            let cert_dir = data_dir.join("certs");
            let (token_node_id, ca_pem, cert_pem, key_pem) =
                load_or_install_join_tls(&cert_dir, &token, &listen_addr).map_err(|error| {
                    anyhow::anyhow!(
                        "cannot safely load cluster join TLS material: {error} — verify certs/ ownership and permissions, or copy a fresh join token"
                    )
                })?;

            let tls = sparrow_raft::TlsConfig {
                ca: ca_pem.as_bytes().to_vec(),
                cert: cert_pem.as_bytes().to_vec(),
                key: key_pem.as_bytes().to_vec(),
            };
            let raft_id = token_node_id;
            let overlay_advertise_endpoint = if config.cluster.overlay.enabled {
                let endpoint = config
                    .cluster
                    .overlay
                    .advertise_endpoint
                    .as_deref()
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "cluster.overlay.advertise_endpoint is required when overlay is enabled"
                        )
                    })?;
                sparrow_core::network::validate_overlay_endpoint(endpoint)?;
                Some(endpoint.to_string())
            } else {
                None
            };
            if config.cluster.overlay.enabled && config.runtime.rootless {
                anyhow::bail!("the configured WireGuard overlay currently requires rootful Podman");
            }
            let overlay_public_key = if config.cluster.overlay.enabled {
                Some(
                    WireguardManager::start_node_overlay(
                        raft_id,
                        data_dir,
                        config.cluster.overlay.listen_port,
                        &config.cluster.overlay.peers,
                    )
                    .await?,
                )
            } else {
                None
            };
            let raft_cluster = std::sync::Arc::new(sparrow_raft::RaftCluster::with_tls(
                raft_id,
                &listen_addr,
                tls,
                &raft_data_dir,
            ));
            raft_cluster.start_joiner().await?;
            if let Some(applied) = raft_cluster.subscribe_applied().await {
                sparrow_api::applier::spawn_applier(
                    Arc::clone(state),
                    Arc::clone(&raft_cluster),
                    applied,
                );
            }
            let node_cluster = Arc::clone(&raft_cluster);
            let node_id = raft_cluster.node_id;

            // Start mTLS Raft listener
            let raft_addr = format!("0.0.0.0:{raft_port}");
            let app_state = sparrow_api::init_cluster_with_vault(
                "default",
                "localhost",
                &listen_addr,
                Some(Arc::clone(&raft_cluster)),
                None,
                vault_key.clone(),
                Some(Arc::clone(state)),
            );
            sparrow_api::set_runtime(&app_state, runtime.clone());
            let mtls_state = app_state.clone();
            let mtls_ca = ca_pem.clone();
            let mtls_cert = cert_pem.clone();
            let mtls_key = key_pem.clone();
            let raft_addr_clone = raft_addr.clone();
            let raft_handle = tokio::spawn(async move {
                if let Err(e) = sparrow_api::start_mtls_raft_listener(
                    mtls_state,
                    &raft_addr_clone,
                    &mtls_ca,
                    &mtls_cert,
                    &mtls_key,
                )
                .await
                {
                    tracing::error!("Raft mTLS listener failed: {e}");
                }
            });

            wait_for_raft_listener(raft_port).await?;
            if raft_cluster
                .known_node_ids()
                .await
                .contains(&raft_cluster.node_id)
            {
                tracing::info!(
                    node_id = raft_cluster.node_id,
                    "restarting an admitted Raft member; one-time join credential is not reused"
                );
            } else {
                raft_cluster.register_with_leader(&addr).await?;
            }
            if let (Some(public_key), Some(endpoint)) =
                (overlay_public_key, overlay_advertise_endpoint)
            {
                let peer = OverlayPeer {
                    node_id: u8::try_from(raft_cluster.node_id)?,
                    public_key,
                    endpoint,
                };
                let payload = serde_json::to_value(&peer)?;
                raft_cluster
                    .register_overlay_peer_with_leader(&addr, &payload)
                    .await?;
                spawn_overlay_peer_sync_loop(
                    Arc::clone(&raft_cluster),
                    Arc::clone(state),
                    peer.node_id,
                    data_dir.to_path_buf(),
                    config.cluster.overlay.listen_port,
                    config.cluster.overlay.peers.clone(),
                    Some(peer),
                );
            }
            if podman_ok {
                sparrow_node::spawn_reconciler(Arc::clone(state), runtime.clone(), node_id);
                sparrow_node::spawn_scheduler(Arc::clone(state), node_cluster);
            }

            let api_state = app_state.clone();
            let api_listen = config.api.listen.clone();
            let api_tls_cert = config.api.tls_cert.clone();
            let api_tls_key = config.api.tls_key.clone();
            let api_handle = tokio::spawn(async move {
                if let Err(e) = sparrow_api::start_api(
                    api_state,
                    &api_listen,
                    api_tls_cert.as_deref(),
                    api_tls_key.as_deref(),
                )
                .await
                {
                    tracing::error!("API server failed: {e}");
                }
            });

            let proxy_port = config.cluster.proxy_port;
            let proxy_handle = spawn_optional_proxy(app_state.clone(), proxy_port);

            #[cfg(unix)]
            {
                let admin_dir = data_dir.to_path_buf();
                let admin_raft = Arc::clone(&raft_cluster);
                let admin_ca = Some(ca_pem.clone());
                tokio::spawn(async move {
                    if let Err(error) =
                        serve_local_admission_socket(admin_dir, admin_raft, admin_ca, None).await
                    {
                        tracing::error!("local admin channel stopped: {error:#}");
                    }
                });
            }

            *cluster_state = Some(app_state);
            println!(
                "✅ Joined cluster at {addr}. API on {}, proxy on {proxy_port}, Raft mTLS on {raft_port}",
                config.api.listen
            );
            println!("   Press Ctrl+C to stop.");
            run_cluster_daemon_until(api_handle, proxy_handle, raft_handle, async {
                let _ = tokio::signal::ctrl_c().await;
            })
            .await;
        }
        ClusterAction::PinFounder {
            generation,
            fingerprint,
        } => {
            let _data_dir_lock = match data_dir_lock {
                Some(lock) => lock,
                None => acquire_cluster_data_dir_lock(data_dir)?,
            };
            sparrow_raft::RaftCluster::pin_bootstrap_founder(
                &raft_data_dir,
                generation,
                &fingerprint,
            )?;
            println!(
                "Pinned founder node 1 generation {generation} in {}",
                data_dir.join("founder-pin.json").display()
            );
        }
        ClusterAction::PinLeader {
            node_id,
            generation,
            fingerprint,
        } => {
            let _data_dir_lock = match data_dir_lock {
                Some(lock) => lock,
                None => acquire_cluster_data_dir_lock(data_dir)?,
            };
            sparrow_raft::RaftCluster::pin_bootstrap_leader(
                &raft_data_dir,
                node_id,
                generation,
                &fingerprint,
            )?;
            println!(
                "Pinned bootstrap leader node {node_id} generation {generation} in {}",
                data_dir.join("leader-pin.json").display()
            );
        }
        ClusterAction::Status => match cluster_state {
            Some(cs) => {
                let cluster = cs.cluster.read().await;
                let cluster_name = cluster.name.clone();
                let nodes: Vec<_> = cluster
                    .nodes
                    .values()
                    .map(|n| format!("   {} @ {} — {} ({})", n.name, n.addr, n.role, n.status))
                    .collect();
                drop(cluster);

                let raft_leader = {
                    let ra = cs.raft_cluster.read().await;
                    match ra.as_ref() {
                        Some(rc) => rc.current_leader().await,
                        None => None,
                    }
                };

                println!("📊 Cluster: '{cluster_name}' ({} nodes)", nodes.len());
                for line in &nodes {
                    println!("{line}");
                }
                if let Some(lid) = raft_leader {
                    println!("   Raft leader: node {lid}");
                }
            }
            None => {
                println!("📊 Cluster: single-node mode (no peers)");
                println!("   To form a multi-node cluster, use: sparrow cluster init");
            }
        },
        ClusterAction::Members => match cluster_state {
            Some(cs) => {
                let cluster = cs.cluster.read().await;
                println!("📋 Cluster members:");
                for node in cluster.nodes.values() {
                    println!(
                        "   {} ({}) — {} — {}",
                        node.id, node.name, node.role, node.status
                    );
                }
            }
            None => println!("📋 Cluster members:\n   localhost (self) — Leader"),
        },
    }
    Ok(())
}

// ── Service Handler ──

async fn handle_service(
    action: ServiceAction,
    state: &StateStore,
    runtime: &PodmanRuntime,
    data_dir: &Path,
    podman_ok: bool,
    cluster_state: &Option<sparrow_api::SharedAppState>,
) -> anyhow::Result<()> {
    match action {
        ServiceAction::Create {
            name,
            image,
            replicas,
            port,
            env,
            volume,
            network,
            restart: _,
            domain,
            autoscale: _,
        } => {
            if !podman_ok {
                error!("❌ Podman not available (verify Podman is installed)");
                std::process::exit(1);
            }

            // Parse ports
            let ports: Vec<PortMapping> = port
                .iter()
                .filter_map(|p| {
                    let parts: Vec<&str> = p.split(':').collect();
                    if parts.len() == 2 {
                        Some(PortMapping {
                            published: parts[0].parse().unwrap_or(80),
                            target: parts[1].parse().unwrap_or(80),
                            protocol: Protocol::Tcp,
                        })
                    } else {
                        None
                    }
                })
                .collect();

            if replicas > 1 && !ports.is_empty() {
                let host_ports: Vec<String> =
                    ports.iter().map(|p| p.published.to_string()).collect();
                eprintln!(
                    "❌ Cannot expose host ports [{ports}] with {replicas} replicas.\n\
                       Each replica would try to bind the same port — only 1 would succeed.\n\n\
                       Options:\n  \
                       • Use --replicas 1 for direct port access\n  \
                       • Use --domain <domain> to route through the proxy (no host port conflict)\n    \
                       Example: sparrow service create --name {name} --image {image} --replicas {replicas} --domain myapp.local\n\n\
                       The proxy (port 7444) routes by domain to container IPs on the internal Podman network.",
                    ports = host_ports.join(", ")
                );
                return Ok(());
            }

            // Parse env
            let env_vars: Vec<EnvVar> = env
                .iter()
                .filter_map(|e| {
                    let mut parts = e.splitn(2, '=');
                    match (parts.next(), parts.next()) {
                        (Some(k), Some(v)) => Some(EnvVar {
                            key: k.to_string(),
                            value: v.to_string(),
                        }),
                        _ => None,
                    }
                })
                .collect();

            let volumes: Vec<VolumeMount> = volume
                .iter()
                .filter_map(|v| {
                    let parts: Vec<&str> = v.split(':').collect();
                    if parts.len() >= 2 {
                        Some(VolumeMount {
                            source: parts[0].to_string(),
                            target: parts[1].to_string(),
                            read_only: parts.get(2).map(|s| *s == "ro").unwrap_or(false),
                        })
                    } else {
                        None
                    }
                })
                .collect();

            // Create service spec
            let mut spec = ServiceSpec::new(&name, &image);
            spec.desired_replicas = replicas;
            spec.ports = ports;
            spec.env = env_vars;
            spec.volumes = volumes;
            if let Some(net) = network {
                spec.networks = vec![net];
            }

            // Persist to state store
            state.create_service(&spec)?;
            println!("📦 Service '{}' ({}) created", name, spec.id);

            // Run containers
            let mut success = 0u32;
            let ports_base = spec.ports.clone();
            let env_base = spec.env.clone();
            let mut container_ips: Vec<String> = Vec::new();
            for i in 1..=replicas {
                let container_name = format!("{}-{}", name, i);
                let port_refs: Vec<PortMapping> = if i == 1 { ports_base.clone() } else { vec![] };
                let env_refs =
                    match sparrow_core::vault::resolve_secrets(&env_base, data_dir, state) {
                        Ok(env) => env,
                        Err(e) => {
                            eprintln!("  ❌ {container_name}: secret resolution failed: {e}");
                            state.record_container(
                                &container_name,
                                &spec.id,
                                &image,
                                i,
                                "Failed",
                                "",
                            )?;
                            continue;
                        }
                    };
                let labels = std::collections::HashMap::new();

                match runtime
                    .run_container(
                        &container_name,
                        &image,
                        &port_refs,
                        &env_refs,
                        &labels,
                        &spec.volumes,
                        &spec.networks,
                    )
                    .await
                {
                    Ok(cid) => {
                        let ip = runtime
                            .inspect_ip(&container_name)
                            .await
                            .unwrap_or_default();
                        state.record_container(
                            &container_name,
                            &spec.id,
                            &image,
                            i,
                            "Running",
                            &ip,
                        )?;
                        println!("  ✅ {container_name} -> {cid:.12} ({})", ip);
                        if !ip.is_empty() {
                            container_ips.push(ip);
                        }
                        success += 1;
                    }
                    Err(e) => {
                        state.record_container(
                            &container_name,
                            &spec.id,
                            &image,
                            i,
                            "Failed",
                            "",
                        )?;
                        eprintln!("  ❌ {container_name}: {e}");
                    }
                }
            }

            if let (Some(state_ref), Some(domain_val)) = (cluster_state.as_ref(), &domain) {
                let target_port = ports_base.first().map(|p| p.target).unwrap_or(80);
                state_ref
                    .register_route(domain_val, &name, target_port, false)
                    .await;
                for ip in &container_ips {
                    state_ref.add_container_ip(&name, ip).await;
                }
                println!(
                    "  🌐 Proxy route '{domain_val}' → {name}:{target_port} ({})",
                    container_ips.len()
                );
            }

            println!("🎯 Service '{name}' created with {success}/{replicas} replicas");
        }

        ServiceAction::List => {
            let services = state.list_services()?;
            if services.is_empty() {
                println!(
                    "📭 No services. Create one: sparrow service create --name myapp --image nginx"
                );
                return Ok(());
            }

            print_table(
                &["NAME", "IMAGE", "REPLICAS", "CREATED"],
                services
                    .iter()
                    .map(|s| {
                        vec![
                            s.name.clone(),
                            s.image.clone(),
                            s.desired_replicas.to_string(),
                            s.created_at.format("%Y-%m-%d %H:%M").to_string(),
                        ]
                    })
                    .collect(),
            );
        }

        ServiceAction::Ps { name } => {
            // Resolve service
            let svc = state.get_service(&name)?;
            match svc {
                Some(s) => {
                    let containers = runtime.list_containers(&s.name).await?;
                    if containers.is_empty() {
                        println!("📭 No containers for service '{}'", s.name);
                    } else {
                        let mut rows: Vec<Vec<String>> = Vec::new();
                        for c in &containers {
                            let (cpu, mem, _) = if c.state == ContainerState::Running {
                                runtime.stats(&c.name).await.unwrap_or((0.0, 0, 0))
                            } else {
                                (0.0, 0, 0)
                            };
                            rows.push(vec![
                                c.name.clone(),
                                c.state.to_string(),
                                format_cpu(cpu),
                                if mem > 0 {
                                    format_bytes(mem)
                                } else {
                                    "-".to_string()
                                },
                            ]);
                        }
                        print_table(&["CONTAINER", "STATUS", "CPU", "MEM"], rows);
                    }
                }
                None => error!("❌ Service '{name}' not found"),
            }
        }

        ServiceAction::Inspect { name } => {
            match runtime.inspect_container(&format!("{name}-1")).await {
                Ok(status) => {
                    println!("{:#?}", status);

                    // Show ports from state
                    if let Ok(Some(svc)) = state.get_service(&name) {
                        if !svc.ports.is_empty() {
                            println!("\nPorts:");
                            for p in &svc.ports {
                                println!(
                                    "  {}:{} -> {}",
                                    match p.protocol {
                                        Protocol::Tcp => "tcp",
                                        Protocol::Udp => "udp",
                                    },
                                    p.published,
                                    p.target
                                );
                            }
                        }
                    }
                }
                Err(e) => error!("❌ Inspect failed: {e}"),
            }
        }

        ServiceAction::Scale { name, replicas } => {
            if !podman_ok {
                error!("❌ Podman unavailable");
                return Ok(());
            }

            let svc = match state.get_service(&name)? {
                Some(s) => s,
                None => {
                    error!("❌ Service '{name}' not found");
                    return Ok(());
                }
            };

            let current = runtime.list_containers(&svc.name).await?.len() as u32;

            if replicas > current {
                // Scale up
                for i in (current + 1)..=replicas {
                    let container_name = format!("{}-{}", svc.name, i);
                    let port_refs: Vec<PortMapping> = svc.ports.clone();
                    let env_refs: Vec<(String, String)> = svc
                        .env
                        .iter()
                        .map(|e| (e.key.clone(), e.value.clone()))
                        .collect();
                    let labels = std::collections::HashMap::new();

                    match runtime
                        .run_container(
                            &container_name,
                            &svc.image,
                            &port_refs,
                            &env_refs,
                            &labels,
                            &svc.volumes,
                            &svc.networks,
                        )
                        .await
                    {
                        Ok(cid) => {
                            state.record_container_with_ip(
                                &container_name,
                                &svc.id,
                                &svc.image,
                                i,
                                "Running",
                            )?;
                            println!("  ✅ {container_name} -> {cid:.12}");
                        }
                        Err(e) => {
                            state.record_container_with_ip(
                                &container_name,
                                &svc.id,
                                &svc.image,
                                i,
                                "Failed",
                            )?;
                            eprintln!("  ❌ {container_name}: {e}");
                        }
                    }
                }
            } else {
                // Scale down - remove last containers
                for i in (replicas + 1)..=current {
                    let container_name = format!("{}-{}", svc.name, i);
                    match runtime.remove_container(&container_name).await {
                        Ok(_) => {
                            state.update_container_state(&container_name, "Removed")?;
                            println!("  ✅ {container_name} removed");
                        }
                        Err(e) => eprintln!("  ❌ {container_name}: {e}"),
                    }
                }
            }

            state.update_replicas(&svc.id, replicas)?;
            println!("🎯 Service '{}' scaled to {} replicas", svc.name, replicas);
        }

        ServiceAction::Rm { name } => {
            if !podman_ok {
                error!("❌ Podman unavailable");
                return Ok(());
            }

            let svc = match state.get_service(&name)? {
                Some(s) => s,
                None => {
                    error!("❌ Service '{name}' not found");
                    return Ok(());
                }
            };

            let containers = runtime.list_containers(&svc.name).await?;
            let mut removed = 0u32;
            for c in &containers {
                match runtime.remove_container(&c.name).await {
                    Ok(_) => {
                        state.update_container_state(&c.name, "Removed")?;
                        println!("  ✅ {} removed", c.name);
                        removed += 1;
                    }
                    Err(e) => eprintln!("  ❌ {}: {e}", c.name),
                }
            }

            state.delete_service(&svc.id)?;
            println!("📦 Service '{}' removed ({removed} containers)", svc.name);
        }

        ServiceAction::Logs { name, tail, follow } => {
            if !podman_ok {
                error!("❌ Podman unavailable");
                return Ok(());
            }

            let svc = match state.get_service(&name)? {
                Some(s) => s,
                None => {
                    error!("❌ Service '{name}' not found");
                    return Ok(());
                }
            };

            let containers = runtime.list_containers(&svc.name).await?;
            if containers.is_empty() {
                println!("📭 No containers for service '{}'", name);
                return Ok(());
            }

            if follow {
                let mut children = Vec::new();
                for c in &containers {
                    if c.state != ContainerState::Running {
                        continue;
                    }
                    let prefix = if containers.len() > 1 {
                        format!("[{}] ", c.name)
                    } else {
                        String::new()
                    };
                    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
                    match runtime.logs_follow(&c.name, tail, tx).await {
                        Ok(child) => {
                            children.push(child);
                            tokio::spawn(async move {
                                while let Some(line) = rx.recv().await {
                                    println!("{prefix}{line}");
                                }
                            });
                        }
                        Err(e) => eprintln!("{prefix}Error: {e}"),
                    }
                }

                if children.is_empty() {
                    return Ok(());
                }

                let _ = tokio::signal::ctrl_c().await;
                for mut child in children {
                    let _ = child.start_kill();
                }
            } else {
                for c in &containers {
                    if c.state != ContainerState::Running {
                        continue;
                    }
                    let prefix = if containers.len() > 1 {
                        format!("[{}] ", c.name)
                    } else {
                        String::new()
                    };
                    match runtime.logs(&c.name, tail).await {
                        Ok(lines) => {
                            for line in &lines {
                                println!("{prefix}{line}");
                            }
                        }
                        Err(e) => eprintln!("{prefix}Error: {e}"),
                    }
                }
            }
        }

        ServiceAction::Update {
            name,
            image,
            parallelism,
            delay,
        } => {
            println!("🔄 Updating '{name}' (par={parallelism}, delay={delay})...");
            let svc = match state.get_service(&name)? {
                Some(s) => s,
                None => {
                    error!("❌ Service '{name}' not found");
                    return Ok(());
                }
            };

            let new_image = match image {
                Some(ref img) => img.clone(),
                None => {
                    error!("❌ No --image specified for update");
                    return Ok(());
                }
            };

            // Simple rolling update: create new, remove old, one by one
            let containers = runtime.list_containers(&svc.name).await?;
            for (i, c) in containers.iter().enumerate() {
                let new_name = format!("{}-new-{}", svc.name, i + 1);
                let port_refs: Vec<PortMapping> = svc.ports.clone();
                let env_refs: Vec<(String, String)> = svc
                    .env
                    .iter()
                    .map(|e| (e.key.clone(), e.value.clone()))
                    .collect();
                let labels = std::collections::HashMap::new();

                println!("  🚀 Deploying {new_name} ({new_image})...");
                match runtime
                    .run_container(
                        &new_name,
                        &new_image,
                        &port_refs,
                        &env_refs,
                        &labels,
                        &svc.volumes,
                        &svc.networks,
                    )
                    .await
                {
                    Ok(cid) => {
                        println!("    ✅ {new_name} -> {cid:.12} (waiting for {delay})");
                        state.record_container_with_ip(
                            &new_name,
                            &svc.id,
                            &new_image,
                            (containers.len() + i + 1) as u32,
                            "Running",
                        )?;

                        // Remove old
                        match runtime.remove_container(&c.name).await {
                            Ok(_) => println!("    ✅ {} removed", c.name),
                            Err(e) => eprintln!("    ❌ {}: {e}", c.name),
                        }
                    }
                    Err(e) => eprintln!("    ❌ {new_name}: {e}"),
                }
            }

            println!("🎯 Update complete for '{name}'");
        }
    }
    Ok(())
}

// ── Node Handler (Fase 2) ──

async fn handle_node(
    action: NodeAction,
    state: &StateStore,
    cluster_state: &Option<sparrow_api::SharedAppState>,
    data_dir: &Path,
) -> anyhow::Result<()> {
    match action {
        NodeAction::Prepare { node_id, address } => {
            let (fingerprint, key_path, csr_path) =
                prepare_node_identity_files(data_dir, node_id, &address)?;
            println!("Prepared node identity {node_id}");
            println!("Generation: assign during administrative authorization");
            println!("SPKI SHA-256: {fingerprint}");
            println!("CSR: {}", csr_path.display());
            println!("Private key remains local: {}", key_path.display());
        }
        NodeAction::List => {
            let nodes = if let Some(app_state) = cluster_state {
                let cluster = app_state.cluster.read().await;
                cluster.nodes.keys().cloned().collect::<Vec<_>>()
            } else {
                vec![]
            };
            if nodes.is_empty() {
                println!("📋 Nodes:\n  localhost (self) - Ready");
            } else {
                println!("📋 Nodes:");
                for node in &nodes {
                    println!("  {node} - Ready");
                }
            }
        }
        NodeAction::Inspect { name } => {
            let (in_cluster, _node_list) = if let Some(app_state) = cluster_state {
                let cluster = app_state.cluster.read().await;
                (
                    cluster.nodes.contains_key(&name),
                    cluster.nodes.keys().cloned().collect::<Vec<_>>(),
                )
            } else {
                (false, vec![])
            };
            if in_cluster || name == "localhost" || name == "self" {
                println!("📋 Node '{}':", name);
                let services = state.list_services()?;
                let total: usize = services
                    .iter()
                    .map(|s| {
                        state
                            .get_service_containers(&s.id)
                            .map(|cs| {
                                cs.iter()
                                    .filter(|c| {
                                        c.node_id == name || name == "localhost" || name == "self"
                                    })
                                    .count()
                            })
                            .unwrap_or(0)
                    })
                    .sum();
                println!("  Containers running: {total}");
                println!("  Status: Ready");
            } else {
                error!("❌ Node '{name}' not found in cluster");
            }
        }
        NodeAction::Drain { name } => {
            if let Some(app_state) = cluster_state {
                let in_cluster = {
                    let cluster = app_state.cluster.read().await;
                    cluster.nodes.contains_key(&name)
                };
                if in_cluster {
                    let services = state.list_services()?;
                    for svc in &services {
                        let containers = state.get_service_containers(&svc.id)?;
                        for c in containers.iter().filter(|c| c.node_id == name) {
                            state.update_container_state(&c.name, "Drained")?;
                            println!("  Drained {}/{}", svc.name, c.name);
                        }
                    }
                    println!("✅ Node '{name}' drained");
                } else {
                    error!("❌ Node '{name}' not found in cluster");
                }
            } else {
                error!("❌ Drain requires multi-node cluster (init with `sparrow cluster init`)");
            }
        }
        NodeAction::Rm { name } => {
            if let Some(app_state) = cluster_state {
                let mut cluster = app_state.cluster.write().await;
                if cluster.nodes.contains_key(&name) {
                    cluster.nodes.remove(&name);
                    println!("✅ Node '{name}' removed from cluster");
                } else if name == "localhost" || name == "self" {
                    error!("❌ Cannot remove self node");
                } else {
                    error!("❌ Node '{name}' not found in cluster");
                }
            } else {
                error!("❌ Remove requires multi-node cluster (init with `sparrow cluster init`)");
            }
        }
    }
    Ok(())
}

// ── Network Handler (Fase 2) ──

async fn handle_network(action: NetworkAction) -> anyhow::Result<()> {
    match action {
        NetworkAction::Create { name, subnet } => {
            let subnet_str = subnet.as_deref().unwrap_or("10.88.0.0/16");
            println!("🌐 Creating network '{name}' ({subnet_str})...");
            let out = tokio::process::Command::new("podman")
                .args(["network", "create", "--subnet", subnet_str, &name])
                .output()
                .await?;
            if out.status.success() {
                println!("  ✅ Network '{name}' created");
            } else {
                eprintln!("  ❌ {}", String::from_utf8_lossy(&out.stderr));
            }
        }
        NetworkAction::List => {
            let out = tokio::process::Command::new("podman")
                .args([
                    "network",
                    "ls",
                    "--format",
                    "{{.Name}}\t{{.Driver}}\t{{.Subnet}}",
                ])
                .output()
                .await?;
            let stdout = String::from_utf8_lossy(&out.stdout);
            let rows: Vec<Vec<String>> = stdout
                .lines()
                .filter(|l| !l.is_empty())
                .map(|line| {
                    let parts: Vec<&str> = line.split('\t').collect();
                    vec![
                        parts.first().unwrap_or(&"").to_string(),
                        parts.get(1).unwrap_or(&"").to_string(),
                        parts.get(2).unwrap_or(&"").to_string(),
                    ]
                })
                .collect();
            if !rows.is_empty() {
                print_table(&["NAME", "DRIVER", "SUBNET"], rows);
            }
        }
        NetworkAction::Rm { name } => {
            let out = tokio::process::Command::new("podman")
                .args(["network", "rm", &name])
                .output()
                .await?;
            if out.status.success() {
                println!("  ✅ Network '{name}' removed");
            } else {
                eprintln!("  ❌ {}", String::from_utf8_lossy(&out.stderr));
            }
        }
    }
    Ok(())
}

// ── Autoscale Handler (Fase 3) ──

async fn handle_autoscale(action: AutoscaleAction, state: &StateStore) -> anyhow::Result<()> {
    match action {
        AutoscaleAction::Set {
            service,
            min,
            max,
            cpu_target,
            mem_target,
            cooldown,
        } => {
            let svc = match state.get_service(&service)? {
                Some(s) => s,
                None => {
                    error!("❌ Service '{service}' not found");
                    return Ok(());
                }
            };

            let config = AutoscalingConfig {
                min_replicas: min.unwrap_or(1),
                max_replicas: max.unwrap_or(10),
                cpu_target_percent: cpu_target,
                memory_target_percent: mem_target,
                cooldown_seconds: cooldown.unwrap_or(60),
            };
            state.set_autoscale(&svc.id, &config, false)?;
            println!("📊 Autoscale configured for '{}'", svc.name);
            println!(
                "   Min: {}  Max: {}  CPU: {}%  Mem: {}%  Cooldown: {}s",
                config.min_replicas,
                config.max_replicas,
                config
                    .cpu_target_percent
                    .map_or("-".to_string(), |v| v.to_string()),
                config
                    .memory_target_percent
                    .map_or("-".to_string(), |v| v.to_string()),
                config.cooldown_seconds
            );
        }
        AutoscaleAction::Status { service } => {
            let svc = match state.get_service(&service)? {
                Some(s) => s,
                None => {
                    error!("❌ Service '{service}' not found");
                    return Ok(());
                }
            };
            match state.get_autoscale(&svc.id)? {
                Some((config, paused)) => {
                    println!("📊 Autoscale for '{}'", svc.name);
                    println!(
                        "   Status:   {}",
                        if paused { "⏸ Paused" } else { "▶ Active" }
                    );
                    println!(
                        "   Min: {}  Max: {}",
                        config.min_replicas, config.max_replicas
                    );
                    println!(
                        "   CPU target: {}%  Mem target: {}%",
                        config
                            .cpu_target_percent
                            .map_or("-".to_string(), |v| v.to_string()),
                        config
                            .memory_target_percent
                            .map_or("-".to_string(), |v| v.to_string())
                    );
                    println!("   Cooldown: {}s", config.cooldown_seconds);
                }
                None => println!("📭 No autoscale config for '{}'", svc.name),
            }
        }
        AutoscaleAction::History { service, last } => {
            let svc = match state.get_service(&service)? {
                Some(s) => s,
                None => {
                    error!("❌ Service '{service}' not found");
                    return Ok(());
                }
            };
            let limit: u32 = last.parse().unwrap_or(10);
            let events = state.list_autoscale_events(&svc.id, limit)?;
            if events.is_empty() {
                println!("📭 No autoscale events for '{}'", svc.name);
            } else {
                let rows: Vec<Vec<String>> = events
                    .iter()
                    .map(|e| {
                        vec![
                            e.created_at.clone(),
                            e.decision.clone(),
                            format!("{} → {}", e.replicas_from, e.replicas_to),
                            e.reason.clone(),
                        ]
                    })
                    .collect();
                print_table(&["TIME", "DECISION", "REPLICAS", "REASON"], rows);
            }
        }
        AutoscaleAction::Pause { service } => {
            let svc = match state.get_service(&service)? {
                Some(s) => s,
                None => {
                    error!("❌ Service '{service}' not found");
                    return Ok(());
                }
            };
            if let Some((config, _)) = state.get_autoscale(&svc.id)? {
                state.set_autoscale(&svc.id, &config, true)?;
                println!("⏸ Autoscale paused for '{}'", svc.name);
            } else {
                error!("❌ No autoscale config for '{}'", svc.name);
            }
        }
        AutoscaleAction::Resume { service } => {
            let svc = match state.get_service(&service)? {
                Some(s) => s,
                None => {
                    error!("❌ Service '{service}' not found");
                    return Ok(());
                }
            };
            if let Some((config, _)) = state.get_autoscale(&svc.id)? {
                state.set_autoscale(&svc.id, &config, false)?;
                println!("▶ Autoscale resumed for '{}'", svc.name);
            } else {
                error!("❌ No autoscale config for '{}'", svc.name);
            }
        }
    }
    Ok(())
}

// ── Alert Handler (Fase 4) ──

async fn handle_alert(action: AlertAction, state: &StateStore) -> anyhow::Result<()> {
    match action {
        AlertAction::Set {
            id,
            channel_type,
            name,
            bot_token,
            chat_id,
            smtp_host,
            smtp_port,
            smtp_username,
            smtp_password,
            from,
            to,
        } => {
            let config = match channel_type.as_str() {
                "telegram" => {
                    let bot_token = bot_token
                        .ok_or_else(|| anyhow::anyhow!("--bot_token required for telegram"))?;
                    let chat_id = chat_id
                        .ok_or_else(|| anyhow::anyhow!("--chat_id required for telegram"))?;
                    serde_json::json!({ "bot_token": bot_token, "chat_id": chat_id })
                }
                "smtp" | "email" => {
                    let smtp_host = smtp_host
                        .ok_or_else(|| anyhow::anyhow!("--smtp_host required for smtp"))?;
                    let smtp_username = smtp_username
                        .ok_or_else(|| anyhow::anyhow!("--smtp_username required for smtp"))?;
                    let smtp_password = smtp_password
                        .ok_or_else(|| anyhow::anyhow!("--smtp_password required for smtp"))?;
                    let from = from.ok_or_else(|| anyhow::anyhow!("--from required for smtp"))?;
                    let to = to.ok_or_else(|| anyhow::anyhow!("--to required for smtp"))?;
                    serde_json::json!({
                        "smtp_host": smtp_host,
                        "smtp_port": smtp_port.unwrap_or(587),
                        "username": smtp_username,
                        "password": smtp_password,
                        "from": from,
                        "to": to,
                    })
                }
                other => anyhow::bail!("unsupported channel type: {other} (use telegram or smtp)"),
            };
            state.record_alert_channel(&id, &channel_type, &name, &config.to_string(), true)?;
            println!("✅ Alert channel '{}' ({}) saved", id, channel_type);
        }
        AlertAction::List => {
            let rules = state.list_alert_rules()?;
            if rules.is_empty() {
                println!("📭 No alert rules configured");
            } else {
                let rows: Vec<Vec<String>> = rules
                    .iter()
                    .map(|r| {
                        vec![
                            r.id.clone(),
                            r.name.clone(),
                            r.metric.clone(),
                            format!("{} {}", r.operator, r.threshold),
                            format!("{}s", r.duration_secs),
                            if r.enabled { "yes" } else { "no" }.to_string(),
                        ]
                    })
                    .collect();
                print_table(
                    &["ID", "NAME", "METRIC", "CONDITION", "DURATION", "ENABLED"],
                    rows,
                );
            }
        }
        AlertAction::History => {
            let events = state.list_alert_events(50)?;
            if events.is_empty() {
                println!("📭 No alert events recorded");
            } else {
                let rows: Vec<Vec<String>> = events
                    .iter()
                    .map(|e| {
                        vec![
                            e.created_at.clone(),
                            e.severity.clone(),
                            e.channel_type.clone(),
                            e.message.clone(),
                        ]
                    })
                    .collect();
                print_table(&["TIME", "SEVERITY", "CHANNEL", "MESSAGE"], rows);
            }
        }
    }
    Ok(())
}

// ── Update Handler (Fase 4) ──

async fn handle_update(action: UpdateAction) -> anyhow::Result<()> {
    match action {
        UpdateAction::Check => {
            println!("🔍 Checking for updates...");
            match update::check().await {
                Ok(Some(info)) => {
                    println!("📦 Update available:");
                    println!("   Current:  {}", info.current_tag);
                    println!("   Latest:   {}", info.latest_tag);
                    println!("   Size:     {} bytes", info.download_size);
                    println!("   URL:      {}", info.html_url);
                    println!("\nRun `sparrow update install` to upgrade.");
                }
                Ok(None) => {
                    println!(
                        "✅ You are running the latest version ({}).",
                        env!("CARGO_PKG_VERSION")
                    );
                }
                Err(e) => {
                    error!("❌ Update check failed: {e}");
                }
            }
        }
        UpdateAction::Install => {
            println!("🔍 Checking for latest version...");
            match update::check().await {
                Ok(Some(info)) => {
                    println!(
                        "📦 Installing {} -> {} ...",
                        info.current_tag, info.latest_tag
                    );
                    if let Err(e) = update::install(&info.download_url).await {
                        error!("❌ Update failed: {e}");
                    }
                }
                Ok(None) => {
                    println!("✅ Already up-to-date ({}).", env!("CARGO_PKG_VERSION"));
                }
                Err(e) => {
                    error!("❌ Update check failed: {e}");
                }
            }
        }
        UpdateAction::Rollback => {
            if let Err(e) = update::rollback().await {
                error!("❌ Rollback failed: {e}");
            }
        }
    }
    Ok(())
}

// ── Helpers ──

async fn health_check_loop(
    state: Arc<StateStore>,
    runtime: Arc<PodmanRuntime>,
    data_dir: std::path::PathBuf,
) {
    loop {
        sleep(Duration::from_secs(30)).await;
        let services = match state.list_services() {
            Ok(s) => s,
            Err(e) => {
                tracing::error!("Health check: failed to list services: {e}");
                continue;
            }
        };

        for svc in &services {
            let containers = match runtime.list_containers(&svc.name).await {
                Ok(c) => c,
                Err(_) => continue,
            };

            // Check if we have the right number of running containers
            let running = containers
                .iter()
                .filter(|c| c.state == ContainerState::Running)
                .count();
            let desired = svc.desired_replicas as usize;

            // Restart failed containers
            for c in &containers {
                if c.state == ContainerState::Exited || c.state == ContainerState::Crashed {
                    tracing::warn!("Health: {} is {:?}, restarting...", c.name, c.state);
                    if let Err(e) = runtime.remove_container(&c.name).await {
                        tracing::error!("Health: failed to remove {}: {e}", c.name);
                        continue;
                    }
                    let port_refs: Vec<PortMapping> = svc.ports.clone();
                    let env_refs =
                        match sparrow_core::vault::resolve_secrets(&svc.env, &data_dir, &state) {
                            Ok(env) => env,
                            Err(e) => {
                                tracing::error!("Health: secret resolution failed: {e}");
                                continue;
                            }
                        };
                    match runtime
                        .run_container(
                            &c.name,
                            &svc.image,
                            &port_refs,
                            &env_refs,
                            &std::collections::HashMap::new(),
                            &svc.volumes,
                            &svc.networks,
                        )
                        .await
                    {
                        Ok(cid) => {
                            if let Err(e) = state.record_container_with_ip(
                                &c.name,
                                &svc.id,
                                &svc.image,
                                containers.len() as u32 + 1,
                                "Running",
                            ) {
                                tracing::error!("Health: failed to record {}: {e}", c.name);
                            }
                            tracing::info!("Health: restarted {} -> {:.12}", c.name, cid);
                        }
                        Err(e) => {
                            tracing::error!("Health: failed to restart {}: {e}", c.name);
                        }
                    }
                }
            }

            // Scale up if missing replicas
            if running < desired {
                tracing::warn!(
                    "Health: {} has {}/{} replicas, scaling up...",
                    svc.name,
                    running,
                    desired
                );
                for i in (running + 1)..=desired {
                    let cname = format!("{}-{}", svc.name, i);
                    let port_refs: Vec<PortMapping> = svc.ports.clone();
                    let env_refs =
                        match sparrow_core::vault::resolve_secrets(&svc.env, &data_dir, &state) {
                            Ok(env) => env,
                            Err(e) => {
                                tracing::error!("Health: secret resolution failed: {e}");
                                continue;
                            }
                        };
                    match runtime
                        .run_container(
                            &cname,
                            &svc.image,
                            &port_refs,
                            &env_refs,
                            &std::collections::HashMap::new(),
                            &svc.volumes,
                            &svc.networks,
                        )
                        .await
                    {
                        Ok(cid) => {
                            let _ = state.record_container_with_ip(
                                &cname, &svc.id, &svc.image, i as u32, "Running",
                            );
                            tracing::info!("Health: scaled up {} -> {:.12}", cname, cid);
                        }
                        Err(e) => tracing::error!("Health: scale up failed {}: {e}", cname),
                    }
                }
            }
        }
    }
}

fn should_start_legacy_maintenance(command: &Command, raft_port: Option<u16>) -> bool {
    raft_port.is_none() && matches!(command, Command::Mcp { .. })
}

fn format_cpu(cpu: f64) -> String {
    if cpu == 0.0 {
        "-".to_string()
    } else {
        format!("{:.1}%", cpu)
    }
}

fn format_bytes(bytes: u64) -> String {
    const UNITS: &[&str] = &["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = bytes as f64;
    for unit in UNITS {
        if v < 1024.0 {
            return format!("{:.1}{}", v, unit);
        }
        v /= 1024.0;
    }
    format!("{:.1}TiB", v * 1024.0)
}

fn print_box(title: &str, rows: &[(&str, &str)]) {
    let label_w = rows.iter().map(|r| r.0.len()).max().unwrap_or(8);
    let mut min_w = title.len() + 4;
    for (l, v) in rows {
        let line_w = l.len() + 2 + v.len();
        if line_w > min_w {
            min_w = line_w;
        }
    }
    let w = min_w.clamp(40, 72);
    let val_w = w.saturating_sub(label_w + 4); // 4 = "│ " (2) + "  " (2) before val; trailing " │" (2) included in w+2

    println!("┌{}┐", "─".repeat(w));
    println!("│{:^w$}│", format!(" {} ", title));
    println!("├{}┤", "─".repeat(w));
    for (label, val) in rows {
        println!("│ {:>label_w$}  {:<val_w$} │", label, val);
    }
    println!("└{}┘", "─".repeat(w));
}

fn print_table(headers: &[&str], rows: Vec<Vec<String>>) {
    let n = headers.len();
    let mut widths: Vec<usize> = headers.iter().map(|h| h.len()).collect();
    for row in &rows {
        for (i, cell) in row.iter().enumerate().take(n) {
            widths[i] = widths[i].max(cell.len());
        }
    }
    let render = |cells: &[String], align: fn(usize) -> char| -> String {
        cells
            .iter()
            .enumerate()
            .map(|(i, c)| {
                let w = widths[i];
                if align(i) == '^' {
                    format!(" {:^w$} ", c)
                } else {
                    format!(" {:<w$} ", c)
                }
            })
            .collect::<Vec<_>>()
            .join("│")
    };
    let top = format!(
        "┌{}┐",
        widths
            .iter()
            .map(|w| "─".repeat(w + 2))
            .collect::<Vec<_>>()
            .join("┬")
    );
    let sep = format!(
        "├{}┤",
        widths
            .iter()
            .map(|w| "─".repeat(w + 2))
            .collect::<Vec<_>>()
            .join("┼")
    );
    let bot = format!(
        "└{}┘",
        widths
            .iter()
            .map(|w| "─".repeat(w + 2))
            .collect::<Vec<_>>()
            .join("┴")
    );
    let hdr: Vec<String> = headers.iter().map(|h| h.to_string()).collect();

    println!("{top}");
    println!("│{}│", render(&hdr, |_| '^'));
    println!("{sep}");
    for row in &rows {
        println!("│{}│", render(row, |_| '<'));
    }
    println!("{bot}");
}

#[cfg(test)]
mod cluster_address_tests {
    use super::{
        acquire_cluster_data_dir_lock, address_with_port, complete_join_admission,
        ensure_data_directory, ensure_secure_join_protocol, init_cluster_with_vault,
        prepare_or_resume_join_progress, publish_local_overlay_peer_with_timeout,
        read_join_progress_state, resume_raft_member, run_cluster_daemon_until,
        should_start_legacy_maintenance, sleep, spawn_optional_proxy,
        try_publish_local_overlay_peer, Arc, Duration, JoinProgressPhase, JoinProgressState,
        OverlayPeer, StateStore, OVERLAY_BOOTSTRAP_LEADER_TIMEOUT,
    };
    #[cfg(unix)]
    use super::{
        ensure_private_directory, install_init_tls_directory, install_init_tls_directory_with_ops,
        install_join_tls_directory, issue_local_admission, load_or_install_join_tls,
        prepare_node_identity_files, read_existing_tls_file, read_private_file,
        send_local_admission_request, send_local_admit_authorize_request,
        send_local_admit_complete_request, send_local_promote_request,
        serve_local_admission_socket, write_private_file_new, LocalAdmissionCompleteRequest,
        LocalAdmissionRequest,
    };
    use sparrow_core::cli::{ClusterAction, Command, StackAction};
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn remote_join_and_token_mint_fail_closed_until_secure_admission_exists() {
        let error = ensure_secure_join_protocol().unwrap_err().to_string();
        assert!(error.contains("new-node admission is disabled"));
        assert!(error.contains("SPARJOIN2 embeds the permanent operational private key"));
    }

    #[cfg(unix)]
    #[test]
    fn cluster_data_dir_lock_excludes_a_second_process() {
        const CHILD_ENV: &str = "SPARROW_TEST_DATA_DIR_LOCK_CHILD";
        if let Some(path) = std::env::var_os(CHILD_ENV) {
            let error = acquire_cluster_data_dir_lock(std::path::Path::new(&path)).unwrap_err();
            assert!(error.to_string().contains("already owns data directory"));
            return;
        }

        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        ensure_data_directory(&data_dir).unwrap();
        let held_lock = acquire_cluster_data_dir_lock(&data_dir).unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("cluster_address_tests::cluster_data_dir_lock_excludes_a_second_process")
            .arg("--nocapture")
            .env(CHILD_ENV, &data_dir)
            .status()
            .unwrap();
        assert!(
            status.success(),
            "second process should fail to acquire daemon lock"
        );
        drop(held_lock);
        assert!(
            acquire_cluster_data_dir_lock(&data_dir).is_ok(),
            "lock is released on shutdown"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn resume_reopens_existing_founder_without_reinitializing_membership() {
        use std::net::TcpListener;

        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("resume-data");
        ensure_data_directory(&data_dir).unwrap();
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let addr = format!("127.0.0.1:{port}");
        let (ca_pem, ca_key, ca_cert, parsed_ca_key) =
            sparrow_raft::generate_ca("resume-test").unwrap();
        let leaf =
            sparrow_raft::generate_node_cert(&ca_cert, &parsed_ca_key, "node-1", &addr, &ca_pem)
                .unwrap();
        let raft = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr,
            sparrow_raft::TlsConfig {
                ca: ca_pem.as_bytes().to_vec(),
                cert: leaf.cert_pem.as_bytes().to_vec(),
                key: leaf.key_pem.as_bytes().to_vec(),
            },
            data_dir.to_str().unwrap(),
        ));
        raft.init().await.unwrap();
        raft.shutdown().await.unwrap();

        let resumed = resume_raft_member(
            1,
            &addr,
            data_dir.to_str().unwrap(),
            &leaf.cert_pem,
            &ca_pem,
            &leaf.key_pem,
        )
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if resumed.current_leader().await == Some(1)
                    && resumed.known_node_ids().await == vec![1]
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert!(
            sparrow_raft::RaftCluster::ensure_init_allowed(data_dir.to_str().unwrap(), 1).is_err()
        );
        resumed.shutdown().await.unwrap();
        drop(ca_key);
    }

    #[cfg(unix)]
    #[test]
    fn node_prepare_cli_material_is_private_idempotent_and_key_bound() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("private-data");
        let (fingerprint, key_path, csr_path) =
            prepare_node_identity_files(&data_dir, 41, "127.0.0.1:7444").unwrap();
        assert_eq!(
            std::fs::metadata(csr_path.parent().unwrap())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        assert_eq!(
            std::fs::metadata(&key_path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            std::fs::metadata(&csr_path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let key = read_private_file(&key_path).unwrap();
        let csr = read_private_file(&csr_path).unwrap();
        sparrow_raft::certs::validate_csr_private_key(&csr, &key).unwrap();
        // Simulate a crash after the private key was persisted but before the
        // CSR file became durable; retry must reconstruct the same request.
        std::fs::remove_file(&csr_path).unwrap();
        let (retry_fingerprint, retry_key, retry_csr) =
            prepare_node_identity_files(&data_dir, 41, "127.0.0.1:7444").unwrap();
        assert_eq!(fingerprint, retry_fingerprint);
        assert_eq!(key, read_private_file(&retry_key).unwrap());
        let recovered_csr = read_private_file(&retry_csr).unwrap();
        sparrow_raft::certs::validate_csr_private_key(&recovered_csr, &key).unwrap();
        assert_eq!(
            sparrow_raft::certs::csr_spki_sha256(&csr).unwrap(),
            sparrow_raft::certs::csr_spki_sha256(&recovered_csr).unwrap()
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_admin_admission_is_key_bound_idempotent_and_recoverable() {
        use std::net::TcpListener;
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("admin-data");
        ensure_data_directory(&data_dir).unwrap();
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let raft = Arc::new(sparrow_raft::RaftCluster::new(
            1,
            &format!("127.0.0.1:{port}"),
            data_dir.to_str().unwrap(),
        ));
        raft.init().await.unwrap();
        let (ca_pem, ca_key, _, _) = sparrow_raft::generate_ca("admin-test").unwrap();
        let (fingerprint, _, csr_path) =
            prepare_node_identity_files(&data_dir, 47, "127.0.0.1:7444").unwrap();
        let csr_pem = read_private_file(&csr_path).unwrap();
        let socket_dir = dir.path().join("socket-data");
        ensure_data_directory(&socket_dir).unwrap();
        let server = tokio::spawn(serve_local_admission_socket(
            socket_dir.clone(),
            Arc::clone(&raft),
            Some(ca_pem.clone()),
            Some(ca_key.clone()),
        ));
        let socket = socket_dir.join("node-admission.sock");
        tokio::time::timeout(Duration::from_secs(3), async {
            while !socket.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            std::fs::metadata(&socket).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let duplicate = serve_local_admission_socket(
            socket_dir.clone(),
            Arc::clone(&raft),
            Some(ca_pem.clone()),
            Some(ca_key.clone()),
        )
        .await;
        assert!(duplicate
            .unwrap_err()
            .to_string()
            .contains("already active"));
        let still_active = tokio::net::UnixStream::connect(&socket).await.unwrap();
        drop(still_active);

        let bad_approval = LocalAdmissionRequest {
            node_id: 47,
            generation: 1,
            address: "127.0.0.1:7444".into(),
            csr_pem: csr_pem.clone(),
            approved_fingerprint: "0".repeat(64),
        };
        assert!(send_local_admission_request(&socket_dir, &bad_approval)
            .await
            .is_err());
        let request = LocalAdmissionRequest {
            node_id: 47,
            generation: 1,
            address: "127.0.0.1:7444".into(),
            csr_pem: csr_pem.clone(),
            approved_fingerprint: fingerprint.clone(),
        };
        let (first, second) = tokio::join!(
            send_local_admission_request(&socket_dir, &request),
            send_local_admission_request(&socket_dir, &request),
        );
        let first = first.unwrap();
        let second = second.unwrap();
        assert_eq!(
            first, second,
            "concurrent retries must return the one committed certificate"
        );
        assert_eq!(
            send_local_admission_request(&socket_dir, &request)
                .await
                .unwrap(),
            first,
            "response-loss retry must recover the persisted certificate"
        );
        assert_eq!(
            raft.node_identity_state(47, 1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "active"
        );

        // Drop the local transport after sending the request and before reading
        // its response. The committed certificate must be returned on retry.
        use tokio::io::AsyncWriteExt;
        let dropped_response_node =
            sparrow_raft::certs::prepare_node_csr(49, "127.0.0.1:7444").unwrap();
        let dropped_response_request = LocalAdmissionRequest {
            node_id: 49,
            generation: 1,
            address: "127.0.0.1:7444".into(),
            csr_pem: dropped_response_node.csr_pem,
            approved_fingerprint: dropped_response_node.public_key_sha256,
        };
        let body = serde_json::to_vec(&dropped_response_request).unwrap();
        let mut abandoned = tokio::net::UnixStream::connect(&socket).await.unwrap();
        abandoned
            .write_all(&(body.len() as u32).to_be_bytes())
            .await
            .unwrap();
        abandoned.write_all(&body).await.unwrap();
        abandoned.flush().await.unwrap();
        drop(abandoned);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if raft
                    .node_identity_state(49, 1)
                    .await
                    .unwrap()
                    .is_some_and(|identity| {
                        identity.state == "active" && identity.certificate_pem.is_some()
                    })
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(
            !send_local_admission_request(&socket_dir, &dropped_response_request)
                .await
                .unwrap()
                .is_empty()
        );

        // Simulate a crash after certificate persistence but before activation.
        // The next local admin retry must finish the transition, not return a
        // certificate while leaving the identity only authorized.
        let prepared = sparrow_raft::certs::prepare_node_csr(48, "127.0.0.1:7444").unwrap();
        let authorize = sparrow_raft::storage::node_identity_request(
            48,
            sparrow_raft::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
            1,
            &prepared.public_key_sha256,
        )
        .unwrap();
        assert!(raft.propose(authorize).await.unwrap().success);
        let issued = sparrow_raft::certs::issue_node_certificate_from_csr(
            &prepared.csr_pem,
            48,
            1,
            "127.0.0.1:7444",
            &prepared.public_key_sha256,
            &ca_pem,
            &ca_key,
        )
        .unwrap();
        let record = sparrow_raft::storage::node_identity_certificate_request(
            48,
            1,
            &prepared.public_key_sha256,
            &issued.cert_pem,
        )
        .unwrap();
        assert!(raft.propose(record).await.unwrap().success);
        assert_eq!(
            raft.node_identity_state(48, 1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "authorized"
        );
        let recovered = issue_local_admission(
            &raft,
            &ca_pem,
            &ca_key,
            LocalAdmissionRequest {
                node_id: 48,
                generation: 1,
                address: "127.0.0.1:7444".into(),
                csr_pem: prepared.csr_pem,
                approved_fingerprint: prepared.public_key_sha256,
            },
        )
        .await
        .unwrap();
        assert_eq!(recovered, issued.cert_pem);
        assert_eq!(
            raft.node_identity_state(48, 1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "active"
        );

        let tampered = LocalAdmissionRequest {
            csr_pem: csr_pem.replacen("CERTIFICATE REQUEST", "CERTIFICATE REQUESX", 1),
            ..request.clone()
        };
        assert!(
            issue_local_admission(&raft, &"".to_string(), &"".to_string(), tampered)
                .await
                .is_err()
        );
        let different_key = sparrow_raft::certs::prepare_node_csr(47, "127.0.0.1:7444").unwrap();
        let mismatch = LocalAdmissionRequest {
            csr_pem: different_key.csr_pem,
            ..request
        };
        assert!(
            issue_local_admission(&raft, &"".to_string(), &"".to_string(), mismatch)
                .await
                .is_err(),
            "same generation cannot be rebound to a different key"
        );

        server.abort();
        raft.shutdown().await.unwrap();
    }

    #[test]
    fn legacy_maintenance_only_runs_for_single_node_mcp_server() {
        let mcp_command = Command::Mcp {
            port: 3000,
            host: "127.0.0.1".to_string(),
            stdio: false,
        };
        let cluster_status = Command::Cluster {
            action: ClusterAction::Status,
        };
        let stack_list = Command::Stack {
            action: StackAction::Ls,
        };

        assert!(should_start_legacy_maintenance(&mcp_command, None));
        assert!(!should_start_legacy_maintenance(&mcp_command, Some(7444)));
        assert!(!should_start_legacy_maintenance(&cluster_status, None));
        assert!(!should_start_legacy_maintenance(&stack_list, None));
    }

    #[test]
    fn address_with_port_supports_hostnames_and_ipv6() {
        assert_eq!(
            address_with_port("worker-1:7443", 7444).unwrap(),
            "worker-1:7444"
        );
        assert_eq!(
            address_with_port("[2001:db8::1]:7443", 7444).unwrap(),
            "[2001:db8::1]:7444"
        );
    }

    #[test]
    fn address_with_port_rejects_invalid_addresses() {
        assert!(address_with_port("worker-1", 7444).is_err());
        assert!(address_with_port("worker-1:invalid", 7444).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn private_ca_material_rejects_symlinks_and_tightens_legacy_modes() {
        use std::os::unix::fs::{symlink, PermissionsExt};

        let dir = tempfile::tempdir().unwrap();
        let private_dir = dir.path().join("certs");
        ensure_private_directory(&private_dir).unwrap();
        assert_eq!(
            std::fs::metadata(&private_dir)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );

        let key = private_dir.join("ca-key.pem");
        std::fs::write(&key, "private-key").unwrap();
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(read_private_file(&key).unwrap(), "private-key");
        assert_eq!(
            std::fs::metadata(&key).unwrap().permissions().mode() & 0o777,
            0o600
        );

        let target = dir.path().join("attacker-key");
        std::fs::write(&target, "attacker-controlled").unwrap();
        let link = private_dir.join("linked-key.pem");
        symlink(&target, &link).unwrap();
        assert!(read_private_file(&link).is_err());
        assert!(write_private_file_new(&link, b"replacement").is_err());
        assert_eq!(
            std::fs::read_to_string(target).unwrap(),
            "attacker-controlled"
        );
    }

    #[cfg(unix)]
    #[test]
    fn cluster_init_tls_write_failures_preserve_old_directory_and_retry_atomically() {
        use std::os::unix::fs::PermissionsExt;

        for fail_at in 1..=4 {
            let root = tempfile::tempdir().unwrap();
            let data_dir = root.path().join("sparrow");
            ensure_data_directory(&data_dir).unwrap();
            let certs = data_dir.join("certs");
            ensure_private_directory(&certs).unwrap();
            std::fs::write(certs.join("ca.pem"), "old-partial-ca").unwrap();

            let mut writes = 0;
            let failed = install_init_tls_directory(
                &certs,
                "new-ca-pem",
                "new-node-pem",
                "new-node-key",
                "new-ca-key",
                true,
                |path, contents| {
                    writes += 1;
                    if writes == fail_at {
                        let partial_len = (contents.len() / 2).max(1);
                        write_private_file_new(path, &contents[..partial_len])?;
                        anyhow::bail!("injected init TLS write interruption {fail_at}");
                    }
                    write_private_file_new(path, contents)
                },
            );
            assert!(failed.is_err(), "failure point {fail_at} should abort init");
            assert_eq!(
                std::fs::read_to_string(certs.join("ca.pem")).unwrap(),
                "old-partial-ca"
            );
            assert!(!certs.join("ca-key.pem").exists());
            assert_eq!(std::fs::read_dir(&data_dir).unwrap().count(), 1);

            install_init_tls_directory(
                &certs,
                "new-ca-pem",
                "new-node-pem",
                "new-node-key",
                "new-ca-key",
                true,
                write_private_file_new,
            )
            .unwrap();
            for (name, expected) in [
                ("ca.pem", "new-ca-pem"),
                ("node.pem", "new-node-pem"),
                ("node-key.pem", "new-node-key"),
                ("ca-key.pem", "new-ca-key"),
            ] {
                assert_eq!(std::fs::read_to_string(certs.join(name)).unwrap(), expected);
                assert_eq!(
                    std::fs::metadata(certs.join(name))
                        .unwrap()
                        .permissions()
                        .mode()
                        & 0o777,
                    0o600
                );
            }
            assert!(std::fs::read_dir(&data_dir)
                .unwrap()
                .filter_map(Result::ok)
                .any(|entry| entry.file_name().to_string_lossy().contains("init-backup-")));
        }
    }

    #[cfg(unix)]
    #[test]
    fn cluster_init_tls_rename_and_directory_sync_failures_restore_previous_identity() {
        for failure in ["publish-rename", "sync-1", "sync-2", "sync-3"] {
            let root = tempfile::tempdir().unwrap();
            let data_dir = root.path().join("sparrow");
            ensure_data_directory(&data_dir).unwrap();
            let certs = data_dir.join("certs");
            ensure_private_directory(&certs).unwrap();
            std::fs::write(certs.join("ca.pem"), "previous-ca").unwrap();
            std::fs::set_permissions(certs.join("ca.pem"), std::fs::Permissions::from_mode(0o600))
                .unwrap();
            let mut sync_count = 0;
            let mut rename_failure_injected = false;
            let result = install_init_tls_directory_with_ops(
                &certs,
                "new-ca",
                "new-node",
                "new-node-key",
                "new-ca-key",
                true,
                write_private_file_new,
                |from, to| {
                    if failure == "publish-rename"
                        && !rename_failure_injected
                        && from
                            .file_name()
                            .unwrap()
                            .to_string_lossy()
                            .contains(".init-")
                        && to == certs.as_path()
                    {
                        rename_failure_injected = true;
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::PermissionDenied,
                            "injected publish rename failure",
                        ));
                    }
                    std::fs::rename(from, to)
                },
                |_| {
                    sync_count += 1;
                    if failure == format!("sync-{sync_count}") {
                        return Err(std::io::Error::other("injected directory fsync failure"));
                    }
                    Ok(())
                },
            );
            assert!(
                result.is_err(),
                "failure {failure} should abort publication"
            );
            assert_eq!(
                std::fs::read_to_string(certs.join("ca.pem")).unwrap_or_else(|error| panic!(
                    "failure {failure} lost the prior CA file: {error}"
                )),
                "previous-ca",
                "failure {failure} must preserve the prior identity"
            );
            assert!(!certs.join("ca-key.pem").exists());
            assert_eq!(
                std::fs::read_dir(&data_dir)
                    .unwrap()
                    .filter_map(Result::ok)
                    .filter(|entry| entry.file_name().to_string_lossy().contains("init-backup"))
                    .count(),
                0,
                "failure {failure} must not leave a displaced identity"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn cluster_init_refuses_existing_raft_state_before_tls_replacement() {
        let root = tempfile::tempdir().unwrap();
        let data_dir = root.path().join("sparrow");
        ensure_data_directory(&data_dir).unwrap();
        let certs = data_dir.join("certs");
        ensure_private_directory(&certs).unwrap();
        std::fs::write(certs.join("ca.pem"), "old-partial-ca").unwrap();
        std::fs::set_permissions(certs.join("ca.pem"), std::fs::Permissions::from_mode(0o600))
            .unwrap();
        std::fs::write(
            data_dir.join("sparrow-1-raft-log.db"),
            b"existing raft state",
        )
        .unwrap();

        let err =
            sparrow_raft::RaftCluster::ensure_init_allowed(&data_dir.display().to_string(), 1)
                .unwrap_err();
        assert!(err.to_string().contains("already exists"));
        assert_eq!(
            std::fs::read_to_string(certs.join("ca.pem")).unwrap(),
            "old-partial-ca"
        );
        assert!(!certs.join("ca-key.pem").exists());
    }

    #[cfg(unix)]
    #[test]
    fn cluster_init_revalidates_tls_destination_after_staging() {
        let root = tempfile::tempdir().unwrap();
        let data_dir = root.path().join("sparrow");
        ensure_data_directory(&data_dir).unwrap();
        let certs = data_dir.join("certs");
        ensure_private_directory(&certs).unwrap();
        std::fs::write(certs.join("ca.pem"), "original-partial").unwrap();
        std::fs::set_permissions(certs.join("ca.pem"), std::fs::Permissions::from_mode(0o600))
            .unwrap();
        let displaced = data_dir.join("displaced-certs");
        let mut changed = false;
        let result = install_init_tls_directory_with_ops(
            &certs,
            "new-ca",
            "new-node",
            "new-node-key",
            "new-ca-key",
            true,
            |path, contents| {
                write_private_file_new(path, contents)?;
                if !changed && path.file_name().is_some_and(|name| name == "ca-key.pem") {
                    std::fs::rename(&certs, &displaced)?;
                    ensure_private_directory(&certs)?;
                    changed = true;
                }
                Ok(())
            },
            |from, to| std::fs::rename(from, to),
            |_| Ok(()),
        );
        assert!(result.is_err());
        assert!(changed);
        assert_eq!(
            std::fs::read_to_string(displaced.join("ca.pem")).unwrap(),
            "original-partial"
        );
        assert!(!certs.join("ca-key.pem").exists());
    }

    #[cfg(unix)]
    #[test]
    fn cluster_init_rejects_symlinked_or_permissive_existing_public_certificates() {
        use std::os::unix::fs::{symlink, PermissionsExt};

        for name in ["ca.pem", "node.pem"] {
            let root = tempfile::tempdir().unwrap();
            let certs = root.path().join("certs");
            ensure_private_directory(&certs).unwrap();
            let target = root.path().join(format!("outside-{name}"));
            std::fs::write(&target, "external certificate").unwrap();
            symlink(&target, certs.join(name)).unwrap();
            assert!(read_existing_tls_file(&certs.join(name)).is_err());
            assert_eq!(
                std::fs::read_to_string(target).unwrap(),
                "external certificate"
            );
        }

        let root = tempfile::tempdir().unwrap();
        let certs = root.path().join("certs");
        ensure_private_directory(&certs).unwrap();
        let ca = certs.join("ca.pem");
        std::fs::write(&ca, "existing-ca").unwrap();
        std::fs::set_permissions(&ca, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(read_existing_tls_file(&ca).is_err());
        assert_eq!(
            std::fs::metadata(ca).unwrap().permissions().mode() & 0o777,
            0o644
        );
    }

    #[cfg(unix)]
    #[test]
    fn cluster_join_rejects_symlinked_existing_node_key_without_touching_target() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let certs = dir.path().join("certs");
        ensure_private_directory(&certs).unwrap();
        let outside = dir.path().join("outside-key.pem");
        std::fs::write(&outside, "must-not-be-read-or-modified").unwrap();
        symlink(&outside, certs.join("node-key.pem")).unwrap();

        assert!(load_or_install_join_tls(&certs, "invalid-token", "127.0.0.1:7444").is_err());
        assert_eq!(
            std::fs::read_to_string(outside).unwrap(),
            "must-not-be-read-or-modified"
        );
        assert!(!certs.join("node-id").exists());
    }

    #[cfg(unix)]
    #[test]
    fn join_tls_install_failure_never_publishes_partial_credentials_and_retry_succeeds() {
        let root = tempfile::tempdir().unwrap();
        let data_dir = root.path().join("sparrow");
        ensure_data_directory(&data_dir).unwrap();
        let certs = data_dir.join("certs");
        let mut writes = 0;
        let failed = install_join_tls_directory(
            &certs,
            42,
            "ca-pem",
            "node-cert",
            "node-key",
            false,
            |path, contents| {
                writes += 1;
                if writes == 3 {
                    anyhow::bail!("injected write failure");
                }
                write_private_file_new(path, contents)
            },
        );
        assert!(failed.is_err());
        assert!(!certs.exists(), "destination must remain unpublished");
        assert_eq!(
            std::fs::read_dir(&data_dir)
                .unwrap()
                .filter_map(Result::ok)
                .count(),
            0,
            "caught failures must clean their staging directory"
        );

        install_join_tls_directory(
            &certs,
            42,
            "ca-pem",
            "node-cert",
            "node-key",
            false,
            write_private_file_new,
        )
        .unwrap();
        assert_eq!(
            std::fs::read_to_string(certs.join("ca.pem")).unwrap(),
            "ca-pem"
        );
        assert_eq!(
            std::fs::read_to_string(certs.join("node.pem")).unwrap(),
            "node-cert"
        );
        assert_eq!(
            std::fs::read_to_string(certs.join("node-key.pem")).unwrap(),
            "node-key"
        );
        assert_eq!(
            std::fs::read_to_string(certs.join("node-id")).unwrap(),
            "42"
        );
    }

    #[cfg(unix)]
    #[test]
    fn data_directory_is_created_private_and_existing_shared_directory_is_untouched() {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().unwrap();
        let fresh = root.path().join("state").join("sparrow");
        ensure_data_directory(&fresh).unwrap();
        assert_eq!(
            std::fs::metadata(&fresh).unwrap().permissions().mode() & 0o777,
            0o700
        );

        let shared = root.path().join("shared");
        std::fs::create_dir(&shared).unwrap();
        std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(ensure_data_directory(&shared).is_err());
        assert_eq!(
            std::fs::metadata(&shared).unwrap().permissions().mode() & 0o777,
            0o755
        );
    }

    #[cfg(unix)]
    #[test]
    fn join_recovers_matching_partial_credentials_and_preserves_backup() {
        let root = tempfile::tempdir().unwrap();
        let data_dir = root.path().join("sparrow");
        ensure_data_directory(&data_dir).unwrap();
        let certs = data_dir.join("certs");
        ensure_private_directory(&certs).unwrap();

        let (ca_pem, ca_key_pem, _, _) = sparrow_raft::generate_ca("join-recovery-test").unwrap();
        let token =
            sparrow_raft::mint_join_token(42, "127.0.0.1:7444", &ca_pem, &ca_key_pem).unwrap();
        let (_, token_ca, _, _) = sparrow_raft::parse_join_token(&token).unwrap();
        std::fs::write(certs.join("ca.pem"), &token_ca).unwrap();

        let mut writes = 0;
        let failed = install_join_tls_directory(
            &certs,
            42,
            &token_ca,
            "node-cert-from-token",
            "node-key-from-token",
            true,
            |path, contents| {
                writes += 1;
                if writes == 2 {
                    anyhow::bail!("injected interrupted recovery");
                }
                write_private_file_new(path, contents)
            },
        );
        assert!(failed.is_err());
        assert_eq!(
            std::fs::read_to_string(certs.join("ca.pem")).unwrap(),
            token_ca
        );
        assert!(!certs.join("node.pem").exists());

        let (node_id, installed_ca, _, _) =
            load_or_install_join_tls(&certs, &token, "127.0.0.1:7444").unwrap();
        assert_eq!(node_id, 42);
        assert_eq!(installed_ca, token_ca);
        assert!(certs.join("node.pem").exists());
        assert!(certs.join("node-key.pem").exists());
        assert_eq!(
            std::fs::read_to_string(certs.join("node-id")).unwrap(),
            "42"
        );
        assert!(std::fs::read_dir(&data_dir)
            .unwrap()
            .filter_map(Result::ok)
            .any(|entry| entry.file_name().to_string_lossy().contains("join-backup-")));
    }

    #[tokio::test]
    async fn publish_local_overlay_peer_succeeds_immediately_after_raft_init() {
        let root = tempfile::tempdir().unwrap();
        let data_dir = root.path().join("sparrow");
        ensure_data_directory(&data_dir).unwrap();
        let state = Arc::new(StateStore::new(":memory:").unwrap());
        let raft_cluster = Arc::new(sparrow_raft::RaftCluster::new(
            1,
            "127.0.0.1:17444",
            &data_dir.display().to_string(),
        ));
        raft_cluster.init().await.unwrap();
        if let Some(applied) = raft_cluster.subscribe_applied().await {
            sparrow_api::applier::spawn_applier(
                Arc::clone(&state),
                Arc::clone(&raft_cluster),
                applied,
            );
        }

        let peer = OverlayPeer {
            node_id: 1,
            public_key: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".to_string(),
            endpoint: "172.29.251.13:51820".to_string(),
        };
        publish_local_overlay_peer_with_timeout(
            &raft_cluster,
            &state,
            &peer,
            OVERLAY_BOOTSTRAP_LEADER_TIMEOUT,
        )
        .await
        .unwrap();

        assert_eq!(state.list_overlay_peers().unwrap(), vec![peer]);
    }

    #[tokio::test]
    async fn publish_local_overlay_peer_times_out_when_leader_not_ready() {
        let root = tempfile::tempdir().unwrap();
        let data_dir = root.path().join("sparrow");
        ensure_data_directory(&data_dir).unwrap();
        let state = Arc::new(StateStore::new(":memory:").unwrap());
        let raft_cluster = Arc::new(sparrow_raft::RaftCluster::new(
            2,
            "127.0.0.1:17445",
            &data_dir.display().to_string(),
        ));
        raft_cluster.start_joiner().await.unwrap();

        let peer = OverlayPeer {
            node_id: 2,
            public_key: "BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB=".to_string(),
            endpoint: "172.29.251.14:51820".to_string(),
        };
        let err = publish_local_overlay_peer_with_timeout(
            &raft_cluster,
            &state,
            &peer,
            Duration::from_millis(80),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("did not become ready"));
        assert!(state.list_overlay_peers().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cluster_daemon_stays_alive_when_proxy_port_is_zero() {
        let state = init_cluster_with_vault("t", "n", "127.0.0.1:7443", None, None, None, None);
        let proxy_handle = spawn_optional_proxy(state, 0);
        assert!(proxy_handle.is_none());

        let api_handle = tokio::spawn(std::future::pending::<()>());
        let raft_handle = tokio::spawn(std::future::pending::<()>());
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();

        let daemon = tokio::spawn(run_cluster_daemon_until(
            api_handle,
            proxy_handle,
            raft_handle,
            async {
                let _ = rx.await;
            },
        ));

        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            !daemon.is_finished(),
            "daemon must not exit early when proxy_port is 0"
        );

        let _ = tx.send(());
        tokio::time::timeout(Duration::from_secs(2), daemon)
            .await
            .expect("daemon should stop on shutdown signal")
            .unwrap();
    }

    fn test_reserve_loopback_addr() -> std::net::SocketAddr {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
    }

    async fn test_wait_listener(addr: std::net::SocketAddr) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if tokio::net::TcpStream::connect(addr).await.is_ok() {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "listener {addr} did not become ready"
            );
            sleep(Duration::from_millis(20)).await;
        }
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn founder_resumes_as_follower_with_other_leader_and_recovers_after_simultaneous_voter_restart(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let n1_dir = dir.path().join("node1");
        let n2_dir = dir.path().join("node2");
        let n3_dir = dir.path().join("node3");
        for d in [&n1_dir, &n2_dir, &n3_dir] {
            ensure_data_directory(d).unwrap();
        }

        let addr1 = test_reserve_loopback_addr();
        let addr2 = test_reserve_loopback_addr();
        let addr3 = test_reserve_loopback_addr();
        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("sparrow-founder-follower-test").unwrap();
        let n1_leaf = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();

        let p2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let p3 = sparrow_raft::certs::prepare_node_csr(3, &addr3.to_string()).unwrap();

        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: n1_leaf.cert_pem.as_bytes().to_vec(),
            key: n1_leaf.key_pem.as_bytes().to_vec(),
        };

        let n1 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1,
            n1_dir.to_str().unwrap(),
        ));
        n1.init().await.unwrap();
        let founder_id = n1.active_node_identity(1).await.unwrap().unwrap();
        let s1 = init_cluster_with_vault(
            "follower-resume",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&n1)),
            None,
            None,
            None,
        );
        let ca1 = ca_pem.clone();
        let cert1 = n1_leaf.cert_pem.clone();
        let key1 = n1_leaf.key_pem.clone();
        let h1 = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(s1, &addr1.to_string(), &ca1, &cert1, &key1)
                .await
                .unwrap();
        });
        test_wait_listener(addr1).await;

        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            n2_dir.to_str().unwrap(),
            founder_id.generation,
            &founder_id.public_key_sha256,
        )
        .unwrap();
        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            n3_dir.to_str().unwrap(),
            founder_id.generation,
            &founder_id.public_key_sha256,
        )
        .unwrap();
        let c2_cert_pem = issue_local_admission(
            &n1,
            &ca_pem,
            &ca_key_pem,
            LocalAdmissionRequest {
                node_id: 2,
                generation: 1,
                address: addr2.to_string(),
                csr_pem: p2.csr_pem.clone(),
                approved_fingerprint: p2.public_key_sha256.clone(),
            },
        )
        .await
        .unwrap();
        let c3_cert_pem = issue_local_admission(
            &n1,
            &ca_pem,
            &ca_key_pem,
            LocalAdmissionRequest {
                node_id: 3,
                generation: 1,
                address: addr3.to_string(),
                csr_pem: p3.csr_pem.clone(),
                approved_fingerprint: p3.public_key_sha256.clone(),
            },
        )
        .await
        .unwrap();
        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: c2_cert_pem.as_bytes().to_vec(),
            key: p2.private_key_pem.as_bytes().to_vec(),
        };
        let tls3 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: c3_cert_pem.as_bytes().to_vec(),
            key: p3.private_key_pem.as_bytes().to_vec(),
        };

        let n2 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2.clone(),
            n2_dir.to_str().unwrap(),
        ));
        n2.start_joiner().await.unwrap();
        let s2 = init_cluster_with_vault(
            "follower-resume",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&n2)),
            None,
            None,
            None,
        );
        let ca2 = ca_pem.clone();
        let c2_pem = c2_cert_pem.clone();
        let k2_pem = p2.private_key_pem.clone();
        let h2 = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(s2, &addr2.to_string(), &ca2, &c2_pem, &k2_pem)
                .await
                .unwrap();
        });
        test_wait_listener(addr2).await;

        let n3 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            3,
            &addr3.to_string(),
            tls3.clone(),
            n3_dir.to_str().unwrap(),
        ));
        n3.start_joiner().await.unwrap();
        let s3 = init_cluster_with_vault(
            "follower-resume",
            "node-3",
            &addr3.to_string(),
            Some(Arc::clone(&n3)),
            None,
            None,
            None,
        );
        let ca3 = ca_pem.clone();
        let c3_pem = c3_cert_pem.clone();
        let k3_pem = p3.private_key_pem.clone();
        let h3 = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(s3, &addr3.to_string(), &ca3, &c3_pem, &k3_pem)
                .await
                .unwrap();
        });
        test_wait_listener(addr3).await;

        n2.register_with_leader(&addr1.to_string()).await.unwrap();
        n3.register_with_leader(&addr1.to_string()).await.unwrap();
        n1.promote_learner(&[2, 3]).await.unwrap();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !n2.is_voter(2).await || !n3.is_voter(3).await {
            assert!(tokio::time::Instant::now() < deadline);
            sleep(Duration::from_millis(20)).await;
        }

        // Stop founder 1 while 2 and 3 keep quorum and elect another leader.
        h1.abort();
        let _ = h1.await;
        n1.shutdown().await.unwrap();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let other_leader = loop {
            if let Some(l) = n2.current_leader().await.filter(|l| *l == 2 || *l == 3) {
                break l;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "remaining voters 2 and 3 did not elect a leader"
            );
            sleep(Duration::from_millis(50)).await;
        };
        assert_ne!(other_leader, 1);

        // Resume founder 1 WITHOUT waiting for leadership before opening listeners.
        let n1_resumed = resume_raft_member(
            1,
            &addr1.to_string(),
            n1_dir.to_str().unwrap(),
            &n1_leaf.cert_pem,
            &ca_pem,
            &n1_leaf.key_pem,
        )
        .await
        .expect("founder must resume cleanly as follower when another node holds leadership");
        let s1_r = init_cluster_with_vault(
            "follower-resume",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&n1_resumed)),
            None,
            None,
            None,
        );
        let ca1_r = ca_pem.clone();
        let cert1_r = n1_leaf.cert_pem.clone();
        let key1_r = n1_leaf.key_pem.clone();
        let h1_r = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(
                s1_r,
                &addr1.to_string(),
                &ca1_r,
                &cert1_r,
                &key1_r,
            )
            .await
            .unwrap();
        });
        test_wait_listener(addr1).await;

        // While node 1 is follower, local `promote` must reject clearly, non-founder
        // leader without CA key must refuse `admit-node`, and follower node 1
        // with CA key forwards `admit-node` safely over mTLS to the active leader.
        let admin_sock_handle = tokio::spawn(serve_local_admission_socket(
            n1_dir.clone(),
            Arc::clone(&n1_resumed),
            Some(ca_pem.clone()),
            Some(ca_key_pem.clone()),
        ));
        let (leader_cluster, leader_dir) = if other_leader == 2 {
            (&n2, &n2_dir)
        } else {
            (&n3, &n3_dir)
        };
        let leader_sock_handle = tokio::spawn(serve_local_admission_socket(
            leader_dir.clone(),
            Arc::clone(leader_cluster),
            Some(ca_pem.clone()),
            None,
        ));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !n1_dir.join("node-admission.sock").exists()
            || !leader_dir.join("node-admission.sock").exists()
        {
            assert!(tokio::time::Instant::now() < deadline);
            sleep(Duration::from_millis(10)).await;
        }
        if n1_resumed.current_leader().await != Some(1) {
            let err = send_local_promote_request(&n1_dir, 2)
                .await
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("current Raft leader"),
                "follower admin socket must reject promote while non-leader, got: {err}"
            );

            let p4 = sparrow_raft::certs::prepare_node_csr(4, "127.0.0.1:17999").unwrap();
            let p4_req = LocalAdmissionRequest {
                node_id: 4,
                generation: 1,
                address: "127.0.0.1:17999".into(),
                csr_pem: p4.csr_pem,
                approved_fingerprint: p4.public_key_sha256,
            };
            let no_ca_err = send_local_admission_request(leader_dir, &p4_req)
                .await
                .unwrap_err()
                .to_string();
            assert!(
                no_ca_err.contains("CA signing key"),
                "non-issuer leader must refuse direct admission without ca-key.pem, got: {no_ca_err}"
            );

            let issued4 = send_local_admission_request(&n1_dir, &p4_req)
                .await
                .expect("follower issuer with ca-key.pem must forward admission over mTLS to current leader");
            sparrow_raft::certs::verify_certificate_signed_by_ca(&issued4, &ca_pem).unwrap();
        }

        // Shutdown all 3 voters and restart all 3 simultaneously.
        leader_sock_handle.abort();
        admin_sock_handle.abort();
        let _ = tokio::join!(leader_sock_handle, admin_sock_handle);
        h1_r.abort();
        h2.abort();
        h3.abort();
        let _ = tokio::join!(h1_r, h2, h3);
        let _ = tokio::join!(n1_resumed.shutdown(), n2.shutdown(), n3.shutdown());

        let (addr1_s, addr2_s, addr3_s) = (addr1.to_string(), addr2.to_string(), addr3.to_string());
        let (r1, r2, r3) = tokio::join!(
            resume_raft_member(
                1,
                &addr1_s,
                n1_dir.to_str().unwrap(),
                &n1_leaf.cert_pem,
                &ca_pem,
                &n1_leaf.key_pem,
            ),
            resume_raft_member(
                2,
                &addr2_s,
                n2_dir.to_str().unwrap(),
                &c2_cert_pem,
                &ca_pem,
                &p2.private_key_pem,
            ),
            resume_raft_member(
                3,
                &addr3_s,
                n3_dir.to_str().unwrap(),
                &c3_cert_pem,
                &ca_pem,
                &p3.private_key_pem,
            ),
        );
        let (r1, r2, r3) = (r1.unwrap(), r2.unwrap(), r3.unwrap());

        let sr1 = init_cluster_with_vault(
            "follower-resume",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&r1)),
            None,
            None,
            None,
        );
        let sr2 = init_cluster_with_vault(
            "follower-resume",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&r2)),
            None,
            None,
            None,
        );
        let sr3 = init_cluster_with_vault(
            "follower-resume",
            "node-3",
            &addr3.to_string(),
            Some(Arc::clone(&r3)),
            None,
            None,
            None,
        );
        let (ca_a, cert_a, key_a) = (
            ca_pem.clone(),
            n1_leaf.cert_pem.clone(),
            n1_leaf.key_pem.clone(),
        );
        let (ca_b, cert_b, key_b) = (ca_pem.clone(), c2_cert_pem, p2.private_key_pem.clone());
        let (ca_c, cert_c, key_c) = (ca_pem.clone(), c3_cert_pem, p3.private_key_pem.clone());
        let l1 = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(sr1, &addr1.to_string(), &ca_a, &cert_a, &key_a)
                .await
                .unwrap();
        });
        let l2 = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(sr2, &addr2.to_string(), &ca_b, &cert_b, &key_b)
                .await
                .unwrap();
        });
        let l3 = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(sr3, &addr3.to_string(), &ca_c, &cert_c, &key_c)
                .await
                .unwrap();
        });
        test_wait_listener(addr1).await;
        test_wait_listener(addr2).await;
        test_wait_listener(addr3).await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let elected = loop {
            let (l1, l2, l3) = (
                r1.current_leader().await,
                r2.current_leader().await,
                r3.current_leader().await,
            );
            if let Some(l) = l1 {
                if l2 == Some(l) && l3 == Some(l) {
                    break l;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "restarted 3-voter cluster did not elect a converged leader"
            );
            sleep(Duration::from_millis(50)).await;
        };
        let mut target_leader = elected;
        let proposed = loop {
            let leader_cluster = match target_leader {
                1 => &r1,
                2 => &r2,
                _ => &r3,
            };
            match leader_cluster
                .propose(sparrow_raft::RaftRequest {
                    service_id: "post-simultaneous-restart".into(),
                    operation: "scale".into(),
                    payload: br#"{"replicas":3}"#.to_vec(),
                })
                .await
            {
                Ok(resp) => break resp,
                Err(error)
                    if error.to_string().contains("has to forward request to:")
                        && tokio::time::Instant::now() < deadline =>
                {
                    target_leader = r1
                        .current_leader()
                        .await
                        .or(r2.current_leader().await)
                        .or(r3.current_leader().await)
                        .unwrap_or(target_leader);
                    sleep(Duration::from_millis(50)).await;
                }
                Err(error) => panic!("post-restart propose failed: {error:#}"),
            }
        };
        assert!(proposed.success);

        l1.abort();
        l2.abort();
        l3.abort();
        let _ = tokio::join!(l1, l2, l3);
        let _ = tokio::join!(r1.shutdown(), r2.shutdown(), r3.shutdown());
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn join_admitted_resumes_idempotently_on_pre_registration_failure_conflict_and_lost_response(
    ) {
        use tokio::io::AsyncWriteExt;

        let dir = tempfile::tempdir().unwrap();
        let n1_dir = dir.path().join("node1");
        let n2_dir = dir.path().join("node2");
        let n3_dir = dir.path().join("node3");
        for d in [&n1_dir, &n2_dir, &n3_dir] {
            ensure_data_directory(d).unwrap();
        }

        let addr1 = test_reserve_loopback_addr();
        let addr2 = test_reserve_loopback_addr();
        let addr3 = test_reserve_loopback_addr();
        let dead_leader_addr = test_reserve_loopback_addr();
        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("sparrow-join-resume-test").unwrap();
        let n1_leaf = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();

        let p2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let c2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &p2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let p3 = sparrow_raft::certs::prepare_node_csr(3, &addr3.to_string()).unwrap();
        let c3 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p3.csr_pem,
            3,
            1,
            &addr3.to_string(),
            &p3.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();

        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: n1_leaf.cert_pem.as_bytes().to_vec(),
            key: n1_leaf.key_pem.as_bytes().to_vec(),
        };
        let n1 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1,
            n1_dir.to_str().unwrap(),
        ));
        n1.init().await.unwrap();
        let founder_id = n1.active_node_identity(1).await.unwrap().unwrap();
        let founder_pin = sparrow_raft::certs::TlsNodeIdentity {
            node_id: 1,
            generation: founder_id.generation,
            public_key_sha256: founder_id.public_key_sha256.clone(),
        };
        let s1 = init_cluster_with_vault(
            "join-resume",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&n1)),
            None,
            None,
            None,
        );
        let ca1 = ca_pem.clone();
        let cert1 = n1_leaf.cert_pem.clone();
        let key1 = n1_leaf.key_pem.clone();
        let h1 = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(s1, &addr1.to_string(), &ca1, &cert1, &key1)
                .await
                .unwrap();
        });
        test_wait_listener(addr1).await;

        assert!(!issue_local_admission(
            &n1,
            &ca_pem,
            &ca_key_pem,
            LocalAdmissionRequest {
                node_id: 2,
                generation: 1,
                address: addr2.to_string(),
                csr_pem: p2.csr_pem.clone(),
                approved_fingerprint: p2.public_key_sha256.clone(),
            },
        )
        .await
        .unwrap()
        .is_empty());

        // --- Case A: Node 2 starts joiner DBs and fails before reaching leader ---
        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            n2_dir.to_str().unwrap(),
            founder_pin.generation,
            &founder_pin.public_key_sha256,
        )
        .unwrap();
        let cert_id2 =
            sparrow_raft::certs::tls_node_identity_from_pem(c2.cert_pem.as_bytes()).unwrap();
        let expected_prog2 = JoinProgressState {
            node_id: 2,
            leader_addr: addr1.to_string(),
            listen_addr: addr2.to_string(),
            generation: cert_id2.generation,
            public_key_sha256: cert_id2.public_key_sha256.clone(),
            ca_pem: ca_pem.clone(),
            founder_pin: founder_pin.clone(),
            phase: JoinProgressPhase::Prepared,
        };
        let mut prog2 = prepare_or_resume_join_progress(&n2_dir, expected_prog2.clone()).unwrap();
        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: c2.cert_pem.as_bytes().to_vec(),
            key: p2.private_key_pem.as_bytes().to_vec(),
        };
        let n2_fail = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2.clone(),
            n2_dir.to_str().unwrap(),
        ));
        n2_fail.start_joiner().await.unwrap();
        assert!(
            complete_join_admission(
                &n2_fail,
                &dead_leader_addr.to_string(),
                &n2_dir,
                2,
                &cert_id2,
                &mut prog2,
            )
            .await
            .is_err(),
            "dead leader must fail pre-registration"
        );
        n2_fail.shutdown().await.unwrap();
        assert_eq!(
            read_join_progress_state(&n2_dir, 2).unwrap().unwrap().phase,
            JoinProgressPhase::RegisterAttempted
        );

        // Conflicting retry (wrong pin / wrong fingerprint / wrong leader) must fail closed.
        let mut bad_pin = expected_prog2.clone();
        bad_pin.founder_pin.generation = 99;
        assert!(prepare_or_resume_join_progress(&n2_dir, bad_pin).is_err());
        let mut bad_key = expected_prog2.clone();
        bad_key.public_key_sha256 = "f".repeat(64);
        assert!(prepare_or_resume_join_progress(&n2_dir, bad_key).is_err());

        // Matching retry with existing Raft DBs succeeds.
        let mut prog2_retry =
            prepare_or_resume_join_progress(&n2_dir, expected_prog2.clone()).unwrap();
        let n2_ok = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2,
            n2_dir.to_str().unwrap(),
        ));
        n2_ok.start_joiner().await.unwrap();
        let s2 = init_cluster_with_vault(
            "join-resume",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&n2_ok)),
            None,
            None,
            None,
        );
        let ca2 = ca_pem.clone();
        let cert2 = c2.cert_pem.clone();
        let key2 = p2.private_key_pem.clone();
        let h2 = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(s2, &addr2.to_string(), &ca2, &cert2, &key2)
                .await
                .unwrap();
        });
        test_wait_listener(addr2).await;
        complete_join_admission(
            &n2_ok,
            &addr1.to_string(),
            &n2_dir,
            2,
            &cert_id2,
            &mut prog2_retry,
        )
        .await
        .unwrap();
        assert_eq!(
            read_join_progress_state(&n2_dir, 2).unwrap().unwrap().phase,
            JoinProgressPhase::Completed
        );
        assert!(prepare_or_resume_join_progress(&n2_dir, expected_prog2).is_err());
        h2.abort();
        let _ = h2.await;
        n2_ok.shutdown().await.unwrap();

        // --- Case B: Lost HTTP response AFTER leader consumed credential ---
        assert!(!issue_local_admission(
            &n1,
            &ca_pem,
            &ca_key_pem,
            LocalAdmissionRequest {
                node_id: 3,
                generation: 1,
                address: addr3.to_string(),
                csr_pem: p3.csr_pem.clone(),
                approved_fingerprint: p3.public_key_sha256.clone(),
            },
        )
        .await
        .unwrap()
        .is_empty());

        let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        let n1_proxy = Arc::clone(&n1);
        let proxy_task = tokio::spawn(async move {
            use tokio::io::AsyncReadExt;
            // Connection 1: forward TLS handshake and request bidirectionally until
            // the leader consumes cred 3, then drop the HTTP response before bytes
            // reach the joining client.
            let (mut c1, _) = proxy_listener.accept().await.unwrap();
            let mut s1 = tokio::net::TcpStream::connect(addr1).await.unwrap();
            let (mut cr1, mut cw1) = c1.split();
            let (mut sr1, mut sw1) = s1.split();
            let c_to_s = tokio::io::copy(&mut cr1, &mut sw1);
            let s_to_c = async {
                let mut buf = [0u8; 4096];
                loop {
                    let n = match sr1.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => n,
                    };
                    if n1_proxy
                        .has_consumed_join_credential(3)
                        .await
                        .unwrap_or(false)
                    {
                        // Drop HTTP response bytes after consumption on leader!
                        break;
                    }
                    if cw1.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
            };
            tokio::select! {
                _ = c_to_s => {},
                _ = s_to_c => {},
            }
            let _ = cw1.shutdown().await;
            drop(c1);
            drop(s1);

            // Subsequent connections: normal bidirectional proxy.
            loop {
                let Ok((mut c, _)) = proxy_listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    if let Ok(mut s) = tokio::net::TcpStream::connect(addr1).await {
                        let _ = tokio::io::copy_bidirectional(&mut c, &mut s).await;
                    }
                });
            }
        });

        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            n3_dir.to_str().unwrap(),
            founder_pin.generation,
            &founder_pin.public_key_sha256,
        )
        .unwrap();
        let cert_id3 =
            sparrow_raft::certs::tls_node_identity_from_pem(c3.cert_pem.as_bytes()).unwrap();
        let expected_prog3 = JoinProgressState {
            node_id: 3,
            leader_addr: proxy_addr.to_string(),
            listen_addr: addr3.to_string(),
            generation: cert_id3.generation,
            public_key_sha256: cert_id3.public_key_sha256.clone(),
            ca_pem: ca_pem.clone(),
            founder_pin,
            phase: JoinProgressPhase::Prepared,
        };
        let mut prog3 = prepare_or_resume_join_progress(&n3_dir, expected_prog3.clone()).unwrap();
        let tls3 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: c3.cert_pem.as_bytes().to_vec(),
            key: p3.private_key_pem.as_bytes().to_vec(),
        };
        let n3_first = Arc::new(sparrow_raft::RaftCluster::with_tls(
            3,
            &addr3.to_string(),
            tls3.clone(),
            n3_dir.to_str().unwrap(),
        ));
        n3_first.start_joiner().await.unwrap();
        let s3_first = init_cluster_with_vault(
            "join-resume",
            "node-3",
            &addr3.to_string(),
            Some(Arc::clone(&n3_first)),
            None,
            None,
            None,
        );
        let (ca3_a, cert3_a, key3_a) = (
            ca_pem.clone(),
            c3.cert_pem.clone(),
            p3.private_key_pem.clone(),
        );
        let h3_first = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(
                s3_first,
                &addr3.to_string(),
                &ca3_a,
                &cert3_a,
                &key3_a,
            )
            .await
            .unwrap();
        });
        test_wait_listener(addr3).await;

        assert!(
            complete_join_admission(
                &n3_first,
                &proxy_addr.to_string(),
                &n3_dir,
                3,
                &cert_id3,
                &mut prog3,
            )
            .await
            .is_err(),
            "first attempt must surface lost HTTP response error"
        );
        assert!(n1.has_consumed_join_credential(3).await.unwrap());
        h3_first.abort();
        let _ = h3_first.await;
        n3_first.shutdown().await.unwrap();

        // Retry with same node/key/pin recovers despite 409 already-consumed
        // once mTLS replication confirms (member, active identity, consumed).
        let mut prog3_retry =
            prepare_or_resume_join_progress(&n3_dir, expected_prog3.clone()).unwrap();
        assert_eq!(prog3_retry.phase, JoinProgressPhase::RegisterAttempted);
        let n3_retry = Arc::new(sparrow_raft::RaftCluster::with_tls(
            3,
            &addr3.to_string(),
            tls3,
            n3_dir.to_str().unwrap(),
        ));
        n3_retry.start_joiner().await.unwrap();
        let s3_retry = init_cluster_with_vault(
            "join-resume",
            "node-3",
            &addr3.to_string(),
            Some(Arc::clone(&n3_retry)),
            None,
            None,
            None,
        );
        let h3_retry = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(
                s3_retry,
                &addr3.to_string(),
                &ca_pem,
                &c3.cert_pem,
                &p3.private_key_pem,
            )
            .await
            .unwrap();
        });
        test_wait_listener(addr3).await;

        complete_join_admission(
            &n3_retry,
            &proxy_addr.to_string(),
            &n3_dir,
            3,
            &cert_id3,
            &mut prog3_retry,
        )
        .await
        .expect("idempotent retry must succeed after lost response");
        assert_eq!(
            read_join_progress_state(&n3_dir, 3).unwrap().unwrap().phase,
            JoinProgressPhase::Completed
        );
        assert!(prepare_or_resume_join_progress(&n3_dir, expected_prog3).is_err());

        proxy_task.abort();
        let _ = proxy_task.await;
        h3_retry.abort();
        let _ = h3_retry.await;
        n3_retry.shutdown().await.unwrap();
        h1.abort();
        let _ = h1.await;
        n1.shutdown().await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn learner_with_overlay_stays_alive_and_publishes_after_authorized_promotion() {
        let dir = tempfile::tempdir().unwrap();
        let n1_dir = dir.path().join("node1");
        let n2_dir = dir.path().join("node2");
        ensure_data_directory(&n1_dir).unwrap();
        ensure_data_directory(&n2_dir).unwrap();

        let addr1 = test_reserve_loopback_addr();
        let addr2 = test_reserve_loopback_addr();
        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("sparrow-learner-overlay-test").unwrap();
        let n1_leaf = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();
        let p2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let c2 = sparrow_raft::certs::issue_node_certificate_from_csr(
            &p2.csr_pem,
            2,
            1,
            &addr2.to_string(),
            &p2.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();

        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: n1_leaf.cert_pem.as_bytes().to_vec(),
            key: n1_leaf.key_pem.as_bytes().to_vec(),
        };
        let tls2 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: c2.cert_pem.as_bytes().to_vec(),
            key: p2.private_key_pem.as_bytes().to_vec(),
        };

        let store1 = Arc::new(StateStore::new(":memory:").unwrap());
        let n1 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1,
            n1_dir.to_str().unwrap(),
        ));
        n1.init().await.unwrap();
        if let Some(applied) = n1.subscribe_applied().await {
            sparrow_api::applier::spawn_applier(Arc::clone(&store1), Arc::clone(&n1), applied);
        }
        let s1 = init_cluster_with_vault(
            "overlay-learner",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&n1)),
            None,
            None,
            Some(Arc::clone(&store1)),
        );
        let ca1 = ca_pem.clone();
        let cert1 = n1_leaf.cert_pem.clone();
        let key1 = n1_leaf.key_pem.clone();
        let h1 = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(s1, &addr1.to_string(), &ca1, &cert1, &key1)
                .await
                .unwrap();
        });
        test_wait_listener(addr1).await;

        let founder_id = n1.active_node_identity(1).await.unwrap().unwrap();
        sparrow_raft::RaftCluster::pin_bootstrap_founder(
            n2_dir.to_str().unwrap(),
            founder_id.generation,
            &founder_id.public_key_sha256,
        )
        .unwrap();
        assert!(!issue_local_admission(
            &n1,
            &ca_pem,
            &ca_key_pem,
            LocalAdmissionRequest {
                node_id: 2,
                generation: 1,
                address: addr2.to_string(),
                csr_pem: p2.csr_pem.clone(),
                approved_fingerprint: p2.public_key_sha256.clone(),
            },
        )
        .await
        .unwrap()
        .is_empty());

        let store2 = Arc::new(StateStore::new(":memory:").unwrap());
        let n2 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            tls2,
            n2_dir.to_str().unwrap(),
        ));
        n2.start_joiner().await.unwrap();
        if let Some(applied) = n2.subscribe_applied().await {
            sparrow_api::applier::spawn_applier(Arc::clone(&store2), Arc::clone(&n2), applied);
        }
        let s2 = init_cluster_with_vault(
            "overlay-learner",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&n2)),
            None,
            None,
            Some(Arc::clone(&store2)),
        );
        let h2 = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(
                s2,
                &addr2.to_string(),
                &ca_pem,
                &c2.cert_pem,
                &p2.private_key_pem,
            )
            .await
            .unwrap();
        });
        test_wait_listener(addr2).await;

        n2.register_with_leader(&addr1.to_string()).await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !n2.known_node_ids().await.contains(&2)
            || n2.current_leader().await != Some(1)
            || n2.active_node_identity(1).await.unwrap().is_none()
        {
            assert!(tokio::time::Instant::now() < deadline);
            sleep(Duration::from_millis(20)).await;
        }
        assert!(!n2.is_voter(2).await);

        let peer2 = OverlayPeer {
            node_id: 2,
            public_key: "AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI=".to_string(),
            endpoint: "127.0.0.1:51822".to_string(),
        };
        // Direct learner publication MUST remain forbidden (403) by API role check.
        let payload = serde_json::to_value(&peer2).unwrap();
        let err = n2
            .register_overlay_peer_with_leader(&addr1.to_string(), &payload)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("403") || err.contains("voter"),
            "learner overlay publish must still fail closed on API, got: {err}"
        );

        // Deferred publisher keeps learner alive without publishing prematurely.
        assert!(!try_publish_local_overlay_peer(&n2, &store2, &peer2)
            .await
            .unwrap());
        assert!(store1.list_overlay_peers().unwrap().is_empty());

        // After authorized promotion to voter, publication succeeds and replicates.
        n1.promote_learner(&[2]).await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !n2.is_voter(2).await {
            assert!(tokio::time::Instant::now() < deadline);
            sleep(Duration::from_millis(20)).await;
        }
        assert!(try_publish_local_overlay_peer(&n2, &store2, &peer2)
            .await
            .unwrap());

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if store1.list_overlay_peers().unwrap().contains(&peer2)
                && store2.list_overlay_peers().unwrap().contains(&peer2)
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "promoted peer2 overlay did not replicate"
            );
            sleep(Duration::from_millis(20)).await;
        }

        h2.abort();
        h1.abort();
        let _ = tokio::join!(h1, h2);
        let _ = tokio::join!(n1.shutdown(), n2.shutdown());
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn failover_leader_2_allows_ca_free_promotion_and_safe_admission() {
        let root = tempfile::tempdir().unwrap();
        let n1_dir = root.path().join("n1");
        let n2_dir = root.path().join("n2");
        let n3_dir = root.path().join("n3");
        let n4_dir = root.path().join("n4");
        for d in [&n1_dir, &n2_dir, &n3_dir, &n4_dir] {
            ensure_data_directory(d).unwrap();
        }
        let addr1 = test_reserve_loopback_addr();
        let addr2 = test_reserve_loopback_addr();
        let addr3 = test_reserve_loopback_addr();
        let addr4 = test_reserve_loopback_addr();

        let (ca_pem, ca_key_pem, ca_cert, ca_key) =
            sparrow_raft::generate_ca("failover-l2").unwrap();
        let n1_leaf = sparrow_raft::generate_node_cert(
            &ca_cert,
            &ca_key,
            "node-1",
            &addr1.to_string(),
            &ca_pem,
        )
        .unwrap();
        let tls1 = sparrow_raft::TlsConfig {
            ca: ca_pem.as_bytes().to_vec(),
            cert: n1_leaf.cert_pem.as_bytes().to_vec(),
            key: n1_leaf.key_pem.as_bytes().to_vec(),
        };
        let n1 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            1,
            &addr1.to_string(),
            tls1,
            &n1_dir.display().to_string(),
        ));
        n1.init().await.unwrap();
        let founder_id = n1.active_node_identity(1).await.unwrap().unwrap();
        for d in [&n2_dir, &n3_dir, &n4_dir] {
            sparrow_raft::RaftCluster::pin_bootstrap_founder(
                &d.display().to_string(),
                founder_id.generation,
                &founder_id.public_key_sha256,
            )
            .unwrap();
        }
        let s1 = init_cluster_with_vault(
            "failover-l2",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&n1)),
            None,
            None,
            None,
        );
        let (ca1, cert1, key1) = (
            ca_pem.clone(),
            n1_leaf.cert_pem.clone(),
            n1_leaf.key_pem.clone(),
        );
        let h1 = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(s1, &addr1.to_string(), &ca1, &cert1, &key1)
                .await
                .unwrap();
        });
        test_wait_listener(addr1).await;

        let p2 = sparrow_raft::certs::prepare_node_csr(2, &addr2.to_string()).unwrap();
        let p3 = sparrow_raft::certs::prepare_node_csr(3, &addr3.to_string()).unwrap();
        let p4 = sparrow_raft::certs::prepare_node_csr(4, &addr4.to_string()).unwrap();
        let c2 = issue_local_admission(
            &n1,
            &ca_pem,
            &ca_key_pem,
            LocalAdmissionRequest {
                node_id: 2,
                generation: 1,
                address: addr2.to_string(),
                csr_pem: p2.csr_pem.clone(),
                approved_fingerprint: p2.public_key_sha256.clone(),
            },
        )
        .await
        .unwrap();
        let c3 = issue_local_admission(
            &n1,
            &ca_pem,
            &ca_key_pem,
            LocalAdmissionRequest {
                node_id: 3,
                generation: 1,
                address: addr3.to_string(),
                csr_pem: p3.csr_pem.clone(),
                approved_fingerprint: p3.public_key_sha256.clone(),
            },
        )
        .await
        .unwrap();

        let n2 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            2,
            &addr2.to_string(),
            sparrow_raft::TlsConfig {
                ca: ca_pem.as_bytes().to_vec(),
                cert: c2.as_bytes().to_vec(),
                key: p2.private_key_pem.as_bytes().to_vec(),
            },
            &n2_dir.display().to_string(),
        ));
        n2.start_joiner().await.unwrap();
        let s2 = init_cluster_with_vault(
            "failover-l2",
            "node-2",
            &addr2.to_string(),
            Some(Arc::clone(&n2)),
            None,
            None,
            None,
        );
        let (ca2, cert2, key2) = (ca_pem.clone(), c2.clone(), p2.private_key_pem.clone());
        let h2 = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(s2, &addr2.to_string(), &ca2, &cert2, &key2)
                .await
                .unwrap();
        });
        test_wait_listener(addr2).await;

        let n3 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            3,
            &addr3.to_string(),
            sparrow_raft::TlsConfig {
                ca: ca_pem.as_bytes().to_vec(),
                cert: c3.as_bytes().to_vec(),
                key: p3.private_key_pem.as_bytes().to_vec(),
            },
            &n3_dir.display().to_string(),
        ));
        n3.start_joiner().await.unwrap();
        let s3 = init_cluster_with_vault(
            "failover-l2",
            "node-3",
            &addr3.to_string(),
            Some(Arc::clone(&n3)),
            None,
            None,
            None,
        );
        let (ca3, cert3, key3) = (ca_pem.clone(), c3.clone(), p3.private_key_pem.clone());
        let h3 = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(s3, &addr3.to_string(), &ca3, &cert3, &key3)
                .await
                .unwrap();
        });
        test_wait_listener(addr3).await;

        n1.promote_learner(&[2]).await.unwrap();
        n1.promote_learner(&[3]).await.unwrap();
        let promo_applied = n1.last_applied_log_index().await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !n3.is_voter(3).await
            || !n3
                .last_applied_log_index()
                .await
                .is_some_and(|i| i >= promo_applied)
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "node 3 did not apply voter promotion before simulated stop"
            );
            sleep(Duration::from_millis(20)).await;
        }

        // Stop voter 3 and commit learner 4 admission on {1, 2}, leaving node 3's
        // log strictly behind node 2 so Raft deterministically elects node 2.
        h3.abort();
        let _ = h3.await;
        n3.shutdown().await.unwrap();

        let c4 = issue_local_admission(
            &n1,
            &ca_pem,
            &ca_key_pem,
            LocalAdmissionRequest {
                node_id: 4,
                generation: 1,
                address: addr4.to_string(),
                csr_pem: p4.csr_pem.clone(),
                approved_fingerprint: p4.public_key_sha256.clone(),
            },
        )
        .await
        .unwrap();
        let n4 = Arc::new(sparrow_raft::RaftCluster::with_tls(
            4,
            &addr4.to_string(),
            sparrow_raft::TlsConfig {
                ca: ca_pem.as_bytes().to_vec(),
                cert: c4.as_bytes().to_vec(),
                key: p4.private_key_pem.as_bytes().to_vec(),
            },
            &n4_dir.display().to_string(),
        ));
        n4.start_joiner().await.unwrap();
        let s4 = init_cluster_with_vault(
            "failover-l2",
            "node-4",
            &addr4.to_string(),
            Some(Arc::clone(&n4)),
            None,
            None,
            None,
        );
        let (ca4, cert4, key4) = (ca_pem.clone(), c4.clone(), p4.private_key_pem.clone());
        let h4 = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(s4, &addr4.to_string(), &ca4, &cert4, &key4)
                .await
                .unwrap();
        });
        test_wait_listener(addr4).await;

        // Wait for n2 to replicate up to n1's committed state, then shut down n1 and resume n3.
        let n1_applied = n1.last_applied_log_index().await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !n2
            .last_applied_log_index()
            .await
            .is_some_and(|i| i >= n1_applied)
        {
            assert!(tokio::time::Instant::now() < deadline);
            sleep(Duration::from_millis(20)).await;
        }
        h1.abort();
        let _ = h1.await;
        n1.shutdown().await.unwrap();

        let n3_r = resume_raft_member(
            3,
            &addr3.to_string(),
            n3_dir.to_str().unwrap(),
            &c3,
            &ca_pem,
            &p3.private_key_pem,
        )
        .await
        .unwrap();
        let s3_r = init_cluster_with_vault(
            "failover-l2",
            "node-3",
            &addr3.to_string(),
            Some(Arc::clone(&n3_r)),
            None,
            None,
            None,
        );
        let (ca3_r, cert3_r, key3_r) = (ca_pem.clone(), c3, p3.private_key_pem.clone());
        let h3_r = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(
                s3_r,
                &addr3.to_string(),
                &ca3_r,
                &cert3_r,
                &key3_r,
            )
            .await
            .unwrap();
        });
        test_wait_listener(addr3).await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while n2.current_leader().await != Some(2) || n3_r.current_leader().await != Some(2) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "expected node 2 to win deterministic failover election; n2={:?}, n3={:?}",
                n2.current_leader().await,
                n3_r.current_leader().await
            );
            sleep(Duration::from_millis(50)).await;
        }

        // Resume founder 1 as follower holding ca-key.pem, and open CA-free admin socket on leader 2.
        let n1_r = resume_raft_member(
            1,
            &addr1.to_string(),
            n1_dir.to_str().unwrap(),
            &n1_leaf.cert_pem,
            &ca_pem,
            &n1_leaf.key_pem,
        )
        .await
        .unwrap();
        let s1_r = init_cluster_with_vault(
            "failover-l2",
            "node-1",
            &addr1.to_string(),
            Some(Arc::clone(&n1_r)),
            None,
            None,
            None,
        );
        let (ca1_r, cert1_r, key1_r) = (
            ca_pem.clone(),
            n1_leaf.cert_pem.clone(),
            n1_leaf.key_pem.clone(),
        );
        let h1_r = tokio::spawn(async move {
            sparrow_api::start_mtls_raft_listener(
                s1_r,
                &addr1.to_string(),
                &ca1_r,
                &cert1_r,
                &key1_r,
            )
            .await
            .unwrap();
        });
        test_wait_listener(addr1).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        while n2.current_leader().await != Some(2) || n1_r.current_leader().await != Some(2) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "resumed follower node 1 did not observe leader 2; n1={:?}, n2={:?}",
                n1_r.current_leader().await,
                n2.current_leader().await
            );
            sleep(Duration::from_millis(50)).await;
        }

        let sock1 = tokio::spawn(serve_local_admission_socket(
            n1_dir.clone(),
            Arc::clone(&n1_r),
            Some(ca_pem.clone()),
            Some(ca_key_pem.clone()),
        ));
        let sock2 = tokio::spawn(serve_local_admission_socket(
            n2_dir.clone(),
            Arc::clone(&n2),
            Some(ca_pem.clone()),
            None,
        ));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !n1_dir.join("node-admission.sock").exists()
            || !n2_dir.join("node-admission.sock").exists()
        {
            assert!(tokio::time::Instant::now() < deadline);
            sleep(Duration::from_millis(10)).await;
        }

        // 1. Promote learner 4 locally on leader 2 WITHOUT any CA key present on node 2.
        assert!(send_local_promote_request(&n1_dir, 4)
            .await
            .unwrap_err()
            .to_string()
            .contains("current Raft leader"));
        send_local_promote_request(&n2_dir, 4)
            .await
            .expect("leader 2 must promote learner 4 without CA");
        assert!(n2.is_voter(4).await);

        // 2. Direct `admit-node` on leader 2 without CA key refuses clearly.
        let p5 = sparrow_raft::certs::prepare_node_csr(5, "127.0.0.1:18995").unwrap();
        let req5 = LocalAdmissionRequest {
            node_id: 5,
            generation: 1,
            address: "127.0.0.1:18995".into(),
            csr_pem: p5.csr_pem.clone(),
            approved_fingerprint: p5.public_key_sha256.clone(),
        };
        assert!(send_local_admission_request(&n2_dir, &req5)
            .await
            .unwrap_err()
            .to_string()
            .contains("CA signing key"));

        // 3. Founder 1 (follower with ca-key.pem) forwards admission of node 5 via mTLS to leader 2,
        // and idempotent follower retry after completion/lost-response recovers the same certificate.
        let cert5 = send_local_admission_request(&n1_dir, &req5).await.unwrap();
        sparrow_raft::certs::verify_certificate_signed_by_ca(&cert5, &ca_pem).unwrap();
        assert!(n2.known_node_ids().await.contains(&5));
        let cert5_retry = send_local_admission_request(&n1_dir, &req5).await.unwrap();
        assert_eq!(cert5_retry, cert5);
        assert!(!n2.is_node_admission_pending(5).await.unwrap());
        let bad_addr_retry = LocalAdmissionRequest {
            address: "127.0.0.1:18999".into(),
            ..req5.clone()
        };
        assert!(send_local_admission_request(&n1_dir, &bad_addr_retry)
            .await
            .is_err());

        // 4. Recoverable 2-phase CA flow on leader 2 rejects bad CA signature and accepts real CA.
        let p6 = sparrow_raft::certs::prepare_node_csr(6, "127.0.0.1:18996").unwrap();
        let req6 = LocalAdmissionRequest {
            node_id: 6,
            generation: 1,
            address: "127.0.0.1:18996".into(),
            csr_pem: p6.csr_pem.clone(),
            approved_fingerprint: p6.public_key_sha256.clone(),
        };
        let auth_proof6 = sparrow_raft::certs::sign_admission_approval_proof(
            sparrow_raft::certs::ADMISSION_OP_AUTHORIZE,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            6,
            1,
            &req6.approved_fingerprint,
            &req6.csr_pem,
            &req6.address,
            60,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        assert!(
            send_local_admit_authorize_request(&n2_dir, &req6, &auth_proof6)
                .await
                .unwrap()
                .is_none()
        );
        let (_other_ca, other_key, _, _) = sparrow_raft::generate_ca("wrong-ca").unwrap();
        let bad_signed = sparrow_raft::certs::issue_node_certificate_from_csr(
            &req6.csr_pem,
            6,
            1,
            &req6.address,
            &req6.approved_fingerprint,
            &_other_ca,
            &other_key,
        )
        .unwrap();
        let complete_proof6_bad = sparrow_raft::certs::sign_admission_approval_proof(
            sparrow_raft::certs::ADMISSION_OP_COMPLETE,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            6,
            1,
            &req6.approved_fingerprint,
            &req6.csr_pem,
            &req6.address,
            60,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        assert!(send_local_admit_complete_request(
            &n2_dir,
            &LocalAdmissionCompleteRequest {
                node_id: 6,
                generation: 1,
                address: req6.address.clone(),
                csr_pem: req6.csr_pem.clone(),
                approved_fingerprint: req6.approved_fingerprint.clone(),
                certificate_pem: bad_signed.cert_pem,
                proof: complete_proof6_bad,
            }
        )
        .await
        .is_err());
        let real_signed = sparrow_raft::certs::issue_node_certificate_from_csr(
            &req6.csr_pem,
            6,
            1,
            &req6.address,
            &req6.approved_fingerprint,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let complete_proof6_real = sparrow_raft::certs::sign_admission_approval_proof(
            sparrow_raft::certs::ADMISSION_OP_COMPLETE,
            sparrow_raft::certs::LOCAL_ADMIN_ISSUER_NODE_ID,
            6,
            1,
            &req6.approved_fingerprint,
            &req6.csr_pem,
            &req6.address,
            60,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let cert6 = send_local_admit_complete_request(
            &n2_dir,
            &LocalAdmissionCompleteRequest {
                node_id: 6,
                generation: 1,
                address: req6.address.clone(),
                csr_pem: req6.csr_pem.clone(),
                approved_fingerprint: req6.approved_fingerprint.clone(),
                certificate_pem: real_signed.cert_pem,
                proof: complete_proof6_real,
            },
        )
        .await
        .unwrap();
        assert!(n2.known_node_ids().await.contains(&6));
        assert!(n2.active_node_identity(6).await.unwrap().is_some());
        sparrow_raft::certs::verify_certificate_signed_by_ca(&cert6, &ca_pem).unwrap();

        assert_eq!(founder_id.node_id, 1);

        sock2.abort();
        sock1.abort();
        h4.abort();
        h3_r.abort();
        h2.abort();
        h1_r.abort();
        let _ = tokio::join!(sock2, sock1, h4, h3_r, h2, h1_r);
        let _ = tokio::join!(
            n4.shutdown(),
            n3_r.shutdown(),
            n2.shutdown(),
            n1_r.shutdown()
        );
    }
}
