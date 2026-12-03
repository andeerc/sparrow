use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::Arc;

use openraft::async_runtime::WatchReceiver;
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, SnapshotResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{SnapshotMetaOf, VoteOf};
use openraft::Instant;
use openraft::{BasicNode, Config, Raft};
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

use crate::network::{NetworkFactory, TlsConfig};
use crate::storage::{StoredRaftLog, StoredStateMachine, TypeConfig};
use crate::types::{RaftRequest, RaftResponse};

pub type RaftNode = Raft<TypeConfig, StoredStateMachine>;

#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemovalStage {
    AfterBegin,
    AfterDemote,
    AfterRevoke,
    AfterMembershipRemoval,
}

const INITIAL_LEADER_READY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

#[derive(Serialize, Deserialize)]
pub struct SnapshotWire {
    pub vote: VoteOf<TypeConfig>,
    pub meta: SnapshotMetaOf<TypeConfig>,
    pub data: Vec<u8>,
}

pub struct RaftCluster {
    raft: RwLock<Option<RaftNode>>,
    pub node_id: u64,
    pub listen_addr: String,
    data_dir: String,
    tls: Option<TlsConfig>,
    applier_source: tokio::sync::Mutex<Option<std::sync::Arc<StoredStateMachine>>>,
    active_leases: tokio::sync::Mutex<
        Option<(
            std::sync::Weak<sparrow_core::secure_fs::SqliteInodeLease>,
            std::sync::Weak<sparrow_core::secure_fs::SqliteInodeLease>,
        )>,
    >,
    membership_lock: tokio::sync::Mutex<()>,
}

impl RaftCluster {
    pub fn new(node_id: u64, listen_addr: &str, data_dir: &str) -> Self {
        Self {
            raft: RwLock::new(None),
            node_id,
            listen_addr: listen_addr.to_string(),
            data_dir: data_dir.to_string(),
            tls: None,
            applier_source: tokio::sync::Mutex::new(None),
            active_leases: tokio::sync::Mutex::new(None),
            membership_lock: tokio::sync::Mutex::new(()),
        }
    }

    pub fn with_tls(node_id: u64, listen_addr: &str, tls: TlsConfig, data_dir: &str) -> Self {
        Self {
            raft: RwLock::new(None),
            node_id,
            listen_addr: listen_addr.to_string(),
            data_dir: data_dir.to_string(),
            tls: Some(tls),
            applier_source: tokio::sync::Mutex::new(None),
            active_leases: tokio::sync::Mutex::new(None),
            membership_lock: tokio::sync::Mutex::new(()),
        }
    }

    fn raft_db_path(&self, suffix: &str) -> String {
        format!(
            "{}/sparrow-{}-raft-{}.db",
            self.data_dir, self.node_id, suffix
        )
    }

    /// Reject reinitializing any node whose Raft DB or SQLite sidecar already
    /// exists. This is also called by the CLI before it reads or publishes TLS.
    pub fn ensure_init_allowed(data_dir: &str, node_id: u64) -> anyhow::Result<()> {
        for suffix in ["log", "sm"] {
            let db = format!("{data_dir}/sparrow-{node_id}-raft-{suffix}.db");
            let paths = [db.clone(), format!("{db}-wal"), format!("{db}-shm")];
            for path in &paths {
                match std::fs::symlink_metadata(path) {
                    Ok(_) => anyhow::bail!(
                        "Raft DB state already exists at {}: refusing cluster init before changing TLS to avoid identity rotation or split-brain",
                        path
                    ),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
        }
        Ok(())
    }

    /// Resume only a node with both persisted Raft stores already present.
    /// This deliberately does not initialize membership or create a fresh log.
    pub fn ensure_resume_allowed(data_dir: &str, node_id: u64) -> anyhow::Result<()> {
        anyhow::ensure!(node_id > 0, "invalid Raft node ID");
        #[cfg(not(target_os = "linux"))]
        {
            let _ = data_dir;
            anyhow::bail!(
                "safe Raft resume metadata inspection without opening SQLite data is supported only on Linux"
            );
        }
        #[cfg(target_os = "linux")]
        {
            sparrow_core::secure_fs::ensure_private_directory(std::path::Path::new(data_dir))?;
            for suffix in ["log", "sm"] {
                let path = std::path::PathBuf::from(format!(
                    "{data_dir}/sparrow-{node_id}-raft-{suffix}.db"
                ));
                sparrow_core::secure_fs::inspect_private_regular_file_without_opening(&path)
                    .map_err(|error| {
                        anyhow::anyhow!(
                            "cannot safely resume {suffix} store {}: {error}",
                            path.display()
                        )
                    })?;
            }
            Ok(())
        }
    }

    async fn new_raft_node(&self) -> anyhow::Result<RaftNode> {
        let config = Arc::new(Config {
            heartbeat_interval: 500,
            election_timeout_min: 1500,
            election_timeout_max: 3000,
            install_snapshot_timeout: 10_000,
            ..Default::default()
        });

        sparrow_core::secure_fs::ensure_private_directory(std::path::Path::new(&self.data_dir))
            .map_err(|error| {
                anyhow::anyhow!("unsafe Raft data directory {}: {error}", self.data_dir)
            })?;
        let log_store = StoredRaftLog::new(&self.raft_db_path("log"))?;
        let state_machine = std::sync::Arc::new(StoredStateMachine::new(
            &self.raft_db_path("sm"),
            &self.data_dir,
        )?);
        *self.applier_source.lock().await = Some(std::sync::Arc::clone(&state_machine));
        *self.active_leases.lock().await =
            Some((log_store.weak_lease(), state_machine.weak_lease()));
        let founder_pin = read_founder_pin(&self.data_dir)?;
        let sm_for_raft = (*state_machine).clone();
        let network = NetworkFactory {
            tls: self.tls.clone(),
            identity_store: Some(std::sync::Arc::clone(&state_machine)),
            founder_pin,
        };
        drop(state_machine);

        match RaftNode::new(self.node_id, config, network, log_store, sm_for_raft).await {
            Ok(raft) => Ok(raft),
            Err(e) => {
                *self.applier_source.lock().await = None;
                *self.active_leases.lock().await = None;
                Err(anyhow::anyhow!("Raft::new failed: {e}"))
            }
        }
    }

    async fn wait_for_local_leader_ready(
        raft: &RaftNode,
        node_id: u64,
        timeout: std::time::Duration,
    ) -> anyhow::Result<()> {
        raft.wait(Some(timeout))
            .metrics(
                |m| {
                    m.state == openraft::ServerState::Leader
                        && m.current_leader == Some(node_id)
                        && m.current_term >= 1
                },
                "waiting for local Raft leader readiness",
            )
            .await
            .map_err(|e| {
                anyhow::anyhow!("Raft leader did not become ready within {timeout:?}: {e}")
            })?;
        Ok(())
    }

    /// Wait up to `timeout` for this node to hold committed local Raft leadership.
    pub async fn wait_until_leader(&self, timeout: std::time::Duration) -> anyhow::Result<()> {
        let raft = {
            let guard = self.raft.read().await;
            guard
                .clone()
                .ok_or_else(|| anyhow::anyhow!("Raft not initialized"))?
        };
        Self::wait_for_local_leader_ready(&raft, self.node_id, timeout).await
    }

    pub async fn init(&self) -> anyhow::Result<()> {
        self.init_with_leader_timeout(INITIAL_LEADER_READY_TIMEOUT)
            .await
    }

    pub async fn init_with_leader_timeout(
        &self,
        leader_timeout: std::time::Duration,
    ) -> anyhow::Result<()> {
        // Keep direct Raft callers on the same private-directory boundary as
        // the CLI. Existing broad-permission directories are refused, never
        // chmodded as a side effect.
        sparrow_core::secure_fs::ensure_private_directory(std::path::Path::new(&self.data_dir))
            .map_err(|error| {
                anyhow::anyhow!("unsafe Raft data directory {}: {error}", self.data_dir)
            })?;

        // NEVER wipe Raft DBs blindly: deleting committed vote + state machine
        // state here creates a divergent leader (split-brain). Recheck after
        // acquiring the CLI init lock in case a database appeared meanwhile.
        Self::ensure_init_allowed(&self.data_dir, self.node_id)?;
        let raft = self.new_raft_node().await?;

        let mut members = BTreeMap::new();
        members.insert(
            self.node_id,
            BasicNode {
                addr: self.listen_addr.clone(),
            },
        );
        if let Err(error) = raft.initialize(members).await {
            let _ = raft.shutdown().await;
            return Err(anyhow::anyhow!("Raft::initialize failed: {error}"));
        }

        if let Err(error) =
            Self::wait_for_local_leader_ready(&raft, self.node_id, leader_timeout).await
        {
            let _ = raft.shutdown().await;
            return Err(error);
        }

        *self.raft.write().await = Some(raft);
        self.ensure_founder_identity_pinned().await?;
        tracing::info!(node_id = self.node_id, addr = %self.listen_addr, "Raft initialized as leader");
        Ok(())
    }

    /// Persist the founder's TLS SPKI in Raft before exposing steady-state
    /// mTLS RPCs. This makes same-CA certificates with CN=node-1 but a
    /// different operational key insufficient to impersonate the founder.
    pub async fn ensure_founder_identity_pinned(&self) -> anyhow::Result<()> {
        if self.node_id != 1 {
            return Ok(());
        }
        let Some(tls) = self.tls.as_ref() else {
            return Ok(());
        };
        let cert = crate::certs::load_pem_cert(std::str::from_utf8(&tls.cert)?)?;
        let identity = crate::certs::tls_node_identity_from_der(cert.as_ref())?;
        anyhow::ensure!(
            identity.node_id == 1,
            "founder TLS certificate must identify node 1"
        );
        let existing = self.node_identity_state(1, identity.generation).await?;
        if let Some(record) = &existing {
            anyhow::ensure!(
                record.public_key_sha256 == identity.public_key_sha256,
                "founder TLS identity conflicts with the committed key/generation"
            );
            anyhow::ensure!(
                record.state == "active" || record.state == "authorized",
                "founder TLS identity is revoked or superseded"
            );
            if record.state == "active" {
                return Ok(());
            }
        } else {
            let authorize = crate::storage::node_identity_request(
                1,
                crate::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                identity.generation,
                &identity.public_key_sha256,
            )?;
            let response = self.propose(authorize).await?;
            anyhow::ensure!(
                response.success,
                "Raft refused founder TLS key pin: {}",
                response.error.unwrap_or_default()
            );
        }
        let activate = crate::storage::node_identity_request(
            1,
            crate::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
            identity.generation,
            &identity.public_key_sha256,
        )?;
        let response = self.propose(activate).await?;
        anyhow::ensure!(
            response.success,
            "Raft refused founder TLS key activation: {}",
            response.error.unwrap_or_default()
        );
        let issuer = crate::storage::admission_issuer_request(
            1,
            crate::storage::AUTHORIZE_ADMISSION_ISSUER_OPERATION,
        )?;
        let issuer_resp = self.propose(issuer).await?;
        anyhow::ensure!(
            issuer_resp.success,
            "Raft refused founder admission issuer authorization: {}",
            issuer_resp.error.unwrap_or_default()
        );
        Ok(())
    }

    /// Pin the expected founder on an empty node before it accepts bootstrap
    /// Raft traffic. This is an offline operator action; the fingerprint must
    /// be obtained through an authenticated administrative channel.
    pub fn pin_bootstrap_founder(
        data_dir: &str,
        generation: u64,
        fingerprint: &str,
    ) -> anyhow::Result<()> {
        validate_founder_pin(generation, fingerprint)?;
        let pin = crate::certs::TlsNodeIdentity {
            node_id: 1,
            generation,
            public_key_sha256: fingerprint.to_ascii_lowercase(),
        };
        write_immutable_bootstrap_pin(data_dir, "founder-pin.json", &pin, Some(1), "founder")
    }

    /// Record an immutable local bootstrap pin authorizing a non-founder Raft
    /// leader (`node_id > 1`) to deliver initial Raft logs/snapshot when joining
    /// after failover. Closes permanently once replicated state activates or
    /// tombstones `node_id` or installs a snapshot checkpoint.
    pub fn pin_bootstrap_leader(
        data_dir: &str,
        node_id: u64,
        generation: u64,
        fingerprint: &str,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            node_id > 1,
            "leader bootstrap pin must target non-founder node_id > 1"
        );
        validate_founder_pin(generation, fingerprint)?;
        let pin = crate::certs::TlsNodeIdentity {
            node_id,
            generation,
            public_key_sha256: fingerprint.to_ascii_lowercase(),
        };
        write_immutable_bootstrap_pin(data_dir, "leader-pin.json", &pin, None, "leader")
    }

    /// An empty or bootstrap-fragmented non-founder node only accepts node 1
    /// as bootstrap leader when this exact locally provisioned pin matches the
    /// authenticated leaf certificate and founder bootstrap has not completed
    /// or been tombstoned.
    pub async fn matches_pinned_founder(
        &self,
        peer: &crate::certs::TlsNodeIdentity,
    ) -> anyhow::Result<bool> {
        if self.node_id == 1 {
            return Ok(false);
        }
        let Some(pin) = read_founder_pin(&self.data_dir)? else {
            return Ok(false);
        };
        if &pin != peer {
            return Ok(false);
        }
        if let Ok(store) = self.identity_store().await {
            return store.is_founder_bootstrap_pin_allowed(Some(peer));
        }
        let sm_path = self.raft_db_path("sm");
        anyhow::ensure!(
            !std::path::Path::new(&sm_path).exists(),
            "Raft identity registry unavailable while state machine DB {} exists",
            sm_path
        );
        Ok(true)
    }

    /// Accept initial replication from a pinned non-founder bootstrap leader
    /// only before the leader's replicated identity or snapshot checkpoint is
    /// materialized in the local state machine.
    pub async fn matches_pinned_leader(
        &self,
        peer: &crate::certs::TlsNodeIdentity,
    ) -> anyhow::Result<bool> {
        if peer.node_id <= 1 || self.node_id == peer.node_id {
            return Ok(false);
        }
        let Some(pin) = read_leader_pin(&self.data_dir)? else {
            return Ok(false);
        };
        if &pin != peer {
            return Ok(false);
        }
        if let Ok(store) = self.identity_store().await {
            return store.is_leader_bootstrap_pin_allowed(Some(peer));
        }
        let sm_path = self.raft_db_path("sm");
        anyhow::ensure!(
            !std::path::Path::new(&sm_path).exists(),
            "Raft identity registry unavailable while state machine DB {} exists",
            sm_path
        );
        Ok(true)
    }

    pub async fn start_joiner(&self) -> anyhow::Result<()> {
        if self.is_initialized().await {
            anyhow::bail!("Raft node {} is already started", self.node_id);
        }
        let raft = self.new_raft_node().await?;
        *self.raft.write().await = Some(raft);
        tracing::info!(
            node_id = self.node_id,
            addr = %self.listen_addr,
            "Raft node started and ready for inbound replication"
        );
        Ok(())
    }

    /// Gracefully shut down the running OpenRaft instance on this node.
    pub async fn shutdown(&self) -> anyhow::Result<()> {
        self.shutdown_with_lease_timeout(std::time::Duration::from_secs(5))
            .await
    }

    async fn shutdown_with_lease_timeout(
        &self,
        lease_timeout: std::time::Duration,
    ) -> anyhow::Result<()> {
        let raft = self.raft.write().await.take();
        *self.applier_source.lock().await = None;
        // Keep weak leases in cluster state until both stores are confirmed
        // closed. A timeout must remain retryable instead of turning the next
        // shutdown call into a false success.
        let leases = self.active_leases.lock().await.clone();
        if let Some(raft) = raft {
            raft.shutdown()
                .await
                .map_err(|e| anyhow::anyhow!("Raft::shutdown failed: {e}"))?;
            drop(raft);
        }
        if let Some((weak_log, weak_sm)) = leases {
            for (label, lease) in [("log", &weak_log), ("state machine", &weak_sm)] {
                let deadline = tokio::time::Instant::now() + lease_timeout;
                let mut yields = 0u32;
                while lease.strong_count() > 0 {
                    if tokio::time::Instant::now() >= deadline {
                        anyhow::bail!(
                            "Raft {label} SQLite connection did not close during shutdown (leases={})",
                            lease.strong_count()
                        );
                    }
                    if yields < 16 {
                        yields += 1;
                        tokio::task::yield_now().await;
                    } else {
                        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                    }
                }
            }

            // Clear only the leases we actually drained; a concurrent start
            // may already have installed a new pair.
            let mut active = self.active_leases.lock().await;
            if let Some((active_log, active_sm)) = active.as_ref() {
                if active_log.ptr_eq(&weak_log) && active_sm.ptr_eq(&weak_sm) {
                    *active = None;
                }
            }
        }
        Ok(())
    }

    /// Publish this node's public WireGuard metadata through the leader's mTLS Raft listener.
    pub async fn register_overlay_peer_with_leader(
        &self,
        leader_addr: &str,
        peer: &serde_json::Value,
    ) -> anyhow::Result<()> {
        let tls = self
            .tls
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("overlay peer registration requires Raft mTLS"))?;
        let store = self.identity_store().await?;
        let expected_leader_id = self.current_leader().await.ok_or_else(|| {
            anyhow::anyhow!("cannot publish overlay metadata without a known leader")
        })?;
        let expected = self.expected_peer_identity(expected_leader_id).await?;
        let connection = crate::NetworkConnection::new_tls(leader_addr, expected, tls)?
            .with_identity_store(store);
        anyhow::ensure!(
            self.current_leader().await == Some(expected_leader_id),
            "Raft leader changed before sending overlay peer metadata"
        );
        let response = connection
            .post_json_checked(
                "/raft/overlay_peer",
                peer,
                std::time::Duration::from_secs(10),
            )
            .await
            .map_err(|e| {
                anyhow::anyhow!("could not publish overlay peer to leader {leader_addr}: {e}")
            })?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("leader {leader_addr} rejected overlay peer metadata ({status}): {body}");
        }
        Ok(())
    }

    pub async fn register_with_leader(&self, leader_addr: &str) -> anyhow::Result<()> {
        if !self.is_initialized().await {
            anyhow::bail!("Raft node must be started before registering with the leader");
        }
        let body = serde_json::json!({
            "node_id": self.node_id,
            "addr": self.listen_addr,
        });
        let resp = if let Some(tls) = &self.tls {
            // Join tokens currently identify the joining node but do not carry
            // a signed expected leader ID. Keep the bootstrap fallback strictly
            // pinned to founder node 1 while bootstrap is still pending, and
            // revalidate immediately before sending over HTTP/1.1.
            let store = self.identity_store().await?;
            let expected = self.expected_bootstrap_leader_identity().await?;
            let connection = crate::NetworkConnection::new_tls(leader_addr, expected, tls)?
                .with_identity_store(store);
            connection
                .post_json_checked(
                    "/raft/add_learner",
                    &body,
                    std::time::Duration::from_secs(10),
                )
                .await
        } else {
            anyhow::ensure!(
                crate::network::is_loopback_peer(leader_addr),
                "Raft join without mTLS is restricted to loopback"
            );
            anyhow::ensure!(
                !leader_addr.contains("://"),
                "Raft join address must be host:port"
            );
            let client = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()?;
            let join_url = format!("http://{leader_addr}/raft/add_learner");
            client
                .post(&join_url)
                .json(&body)
                .timeout(std::time::Duration::from_secs(10))
                .send()
                .await
                .map_err(anyhow::Error::from)
        };

        let response = resp.map_err(|e| {
            anyhow::anyhow!("could not register Raft node with leader {leader_addr}: {e}")
        })?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!(
                "leader {leader_addr} rejected Raft learner registration ({status}): {body}"
            );
        }

        tracing::info!(
            node_id = self.node_id,
            leader = %leader_addr,
            "Registered as learner with leader"
        );
        Ok(())
    }

    pub async fn join(&self, leader_addr: &str) -> anyhow::Result<()> {
        self.start_joiner().await?;
        self.register_with_leader(leader_addr).await
    }

    pub async fn add_learner(&self, node_id: u64, addr: &str) -> anyhow::Result<()> {
        self.add_learner_with_blocking(node_id, addr, true).await
    }

    /// Add a learner without blocking on replication catch-up (used when local
    /// admin admission registers a node before its daemon starts listening).
    pub async fn add_learner_nonblocking(&self, node_id: u64, addr: &str) -> anyhow::Result<()> {
        if let Some((_, existing_addr)) = self
            .known_node_addresses()
            .await
            .into_iter()
            .find(|(id, _)| *id == node_id)
        {
            anyhow::ensure!(
                existing_addr == addr,
                "Raft node {node_id} is already registered at {existing_addr}, refusing conflicting address {addr}"
            );
            return Ok(());
        }
        self.add_learner_with_blocking(node_id, addr, false).await
    }

    async fn add_learner_with_blocking(
        &self,
        node_id: u64,
        addr: &str,
        blocking: bool,
    ) -> anyhow::Result<()> {
        let _membership_guard = self.membership_lock.lock().await;
        anyhow::ensure!(self.is_initialized().await, "Raft not initialized");
        anyhow::ensure!(
            !self.has_consumed_join_credential(node_id).await?,
            "join credential for node {node_id} was already consumed; issue a fresh identity"
        );
        anyhow::ensure!(
            !self.is_node_removal_pending(node_id).await?,
            "node {node_id} has a pending removal in Raft"
        );
        if let Some(latest) = self.latest_node_identity(node_id).await? {
            anyhow::ensure!(
                latest.state != "revoked",
                "latest identity for node {node_id} is revoked; issue a fresh identity before adding learner"
            );
        }
        let guard = self.raft.read().await;
        match guard.as_ref() {
            Some(raft) => {
                raft.add_learner(
                    node_id,
                    BasicNode {
                        addr: addr.to_string(),
                    },
                    blocking,
                )
                .await
                .map_err(|e| anyhow::anyhow!("add_learner failed: {e}"))?;
                tracing::info!(node_id, addr = %addr, blocking, "Learner added to cluster");
                Ok(())
            }
            None => anyhow::bail!("Raft not initialized"),
        }
    }

    /// Add an admitted node into Raft membership only after confirming leadership,
    /// absence of removal barrier, matching active admission barrier, and active
    /// replicated identity at the exact point of membership change, then clear
    /// the admission barrier in consensus.
    pub async fn add_admitted_learner(
        &self,
        node_id: u64,
        generation: u64,
        addr: &str,
    ) -> anyhow::Result<()> {
        let _membership_guard = self.membership_lock.lock().await;
        anyhow::ensure!(self.is_initialized().await, "Raft not initialized");
        let leader = self.current_leader().await;
        anyhow::ensure!(
            leader == Some(self.node_id),
            "node {} is no longer Raft leader before membership change (current leader: {:?})",
            self.node_id,
            leader
        );
        anyhow::ensure!(
            !self.has_consumed_join_credential(node_id).await?,
            "join credential for node {node_id} was already consumed; issue a fresh identity"
        );
        anyhow::ensure!(
            !self.is_node_removal_pending(node_id).await?,
            "node {node_id} has a pending removal in Raft; refusing learner addition"
        );
        let active = self.active_node_identity(node_id).await?.ok_or_else(|| {
            anyhow::anyhow!("node {node_id} no longer has an active replicated identity")
        })?;
        anyhow::ensure!(
            active.generation == generation && active.state == "active",
            "node {node_id} active identity generation {} does not match admitted generation {generation}",
            active.generation
        );

        let already_member = if let Some((_, existing_addr)) = self
            .known_node_addresses()
            .await
            .into_iter()
            .find(|(id, _)| *id == node_id)
        {
            anyhow::ensure!(
                existing_addr == addr,
                "Raft node {node_id} is already registered at {existing_addr}, refusing conflicting address {addr}"
            );
            true
        } else {
            false
        };

        if !already_member {
            let barrier = self.pending_node_admission(node_id).await?.ok_or_else(|| {
                anyhow::anyhow!(
                    "node {node_id} lost its Raft admission barrier before membership addition"
                )
            })?;
            anyhow::ensure!(
                barrier.generation == generation && barrier.address == addr,
                "node {node_id} admission barrier does not match generation {generation} and address {addr}"
            );
            let raft = {
                let guard = self.raft.read().await;
                guard
                    .as_ref()
                    .cloned()
                    .ok_or_else(|| anyhow::anyhow!("Raft not initialized"))?
            };
            raft.add_learner(
                node_id,
                BasicNode {
                    addr: addr.to_string(),
                },
                false,
            )
            .await
            .map_err(|e| anyhow::anyhow!("add_learner failed: {e}"))?;
            tracing::info!(node_id, addr = %addr, "Admitted learner added to cluster");
        }

        let complete = crate::storage::node_admission_barrier_request(
            node_id,
            crate::storage::COMPLETE_NODE_ADMISSION_OPERATION,
            generation,
            addr,
        )?;
        let resp = self.propose(complete).await?;
        anyhow::ensure!(
            resp.success,
            "Raft rejected admission completion for node {node_id}: {}",
            resp.error.unwrap_or_default()
        );
        Ok(())
    }
    /// Replicate an application write through Raft consensus.
    /// Returns the client response once committed + applied (success=false
    /// with an error string when the state machine rejected the entry).
    /// On a non-leader this errors — callers fail over to the leader
    /// instead of writing SQLite directly.
    pub async fn propose(&self, req: RaftRequest) -> anyhow::Result<RaftResponse> {
        let guard = self.raft.read().await;
        match guard.as_ref() {
            Some(raft) => {
                let resp = raft
                    .client_write(req)
                    .await
                    .map_err(|e| anyhow::anyhow!("client_write failed: {e}"))?;
                Ok(resp.response().clone())
            }
            None => anyhow::bail!("Raft not initialized"),
        }
    }

    const JOINT_RECOVERY_COMMIT_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

    /// Finalize a joint Raft membership configuration (`[C_old, C_new]` -> `[C_new]`)
    /// using OpenRaft's public `AddVoterIds({})` second-phase transition.
    ///
    /// If an uncommitted membership change is still in flight, waits up to
    /// `wait_timeout` for the returning quorum to commit (or a new leader to
    /// truncate) it. Fails explicitly without writing identity tombstones or
    /// bypassing consensus if quorum remains absent.
    pub async fn recover_joint_membership(
        &self,
        wait_timeout: std::time::Duration,
    ) -> anyhow::Result<bool> {
        use std::collections::BTreeSet;
        let raft = {
            let guard = self.raft.read().await;
            guard
                .clone()
                .ok_or_else(|| anyhow::anyhow!("Raft not initialized"))?
        };
        let initial = raft.metrics().borrow_watched().clone();
        if initial.current_leader != Some(self.node_id) {
            anyhow::bail!(
                "cannot recover Raft membership on node {}: not the current Raft leader (current_leader={:?})",
                self.node_id,
                initial.current_leader
            );
        }
        if initial.membership_config.log_id() == initial.committed_membership_config.log_id()
            && initial
                .membership_config
                .membership()
                .get_joint_config()
                .len()
                <= 1
        {
            return Ok(false);
        }
        if initial.membership_config.log_id() != initial.committed_membership_config.log_id() {
            let wait_res = raft
                .wait(Some(wait_timeout))
                .metrics(
                    |m| {
                        m.membership_config.log_id() == m.committed_membership_config.log_id()
                            || m.current_leader != Some(self.node_id)
                    },
                    "waiting for in-flight Raft membership entry to commit",
                )
                .await;
            let metrics = match wait_res {
                Ok(metrics) => metrics,
                Err(error) => {
                    let latest = raft.metrics().borrow_watched().clone();
                    anyhow::bail!(
                        "cannot resolve pending Raft membership change: uncommitted configuration {:?} (effective log {:?}, committed log {:?}) did not commit within {:?} ({error}); restore quorum for every voter set {:?} so the in-flight entry can commit before retrying (if quorum is permanently lost, re-bootstrap from a surviving backup)",
                        latest.membership_config.membership().get_joint_config(),
                        latest.membership_config.log_id(),
                        latest.committed_membership_config.log_id(),
                        wait_timeout,
                        latest.membership_config.membership().get_joint_config(),
                    );
                }
            };
            anyhow::ensure!(
                metrics.current_leader == Some(self.node_id),
                "lost Raft leadership while waiting for in-flight membership entry to commit (current_leader={:?})",
                metrics.current_leader
            );
        }

        let current = raft.metrics().borrow_watched().clone();
        if current
            .membership_config
            .membership()
            .get_joint_config()
            .len()
            <= 1
        {
            return Ok(false);
        }
        anyhow::ensure!(
            current.membership_config.log_id() == current.committed_membership_config.log_id(),
            "pending joint Raft membership is still uncommitted (effective log {:?}, committed log {:?}); restore quorum before finalizing",
            current.membership_config.log_id(),
            current.committed_membership_config.log_id(),
        );
        // OpenRaft's `ChangeHandler::apply` permits `change_membership` once
        // `effective.log_id() == committed.log_id()`. An empty `AddVoterIds`
        // request executes the same second-phase flattening used by OpenRaft's
        // `ManagementApi::change_membership`, transitioning `[C_old, C_new]`
        // to uniform `[C_new]` while retaining any demoted voters as learners
        // until explicit revocation and removal finish.
        let resp = raft
            .change_membership(openraft::ChangeMembers::AddVoterIds(BTreeSet::new()), true)
            .await
            .map_err(|error| {
                anyhow::anyhow!("finalize committed joint Raft membership: {error}")
            })?;
        let final_len = resp
            .membership
            .as_ref()
            .map(|m| m.get_joint_config().len())
            .unwrap_or_else(|| {
                raft.metrics()
                    .borrow_watched()
                    .membership_config
                    .membership()
                    .get_joint_config()
                    .len()
            });
        anyhow::ensure!(
            final_len == 1,
            "joint Raft membership finalization left {final_len} configs instead of a uniform configuration"
        );
        tracing::info!(
            node_id = self.node_id,
            "Finalized committed joint Raft membership back to uniform configuration"
        );
        Ok(true)
    }

    /// Promote a caught-up learner to full voter via joint-consensus
    /// membership change. Without this, `add_learner` nodes never vote and
    /// the `(N-1)/2` fault-tolerance math never improves.
    pub async fn promote_learner(&self, node_ids: &[u64]) -> anyhow::Result<()> {
        use std::collections::BTreeSet;
        self.recover_joint_membership(Self::JOINT_RECOVERY_COMMIT_WAIT)
            .await?;
        let guard = self.raft.read().await;
        match guard.as_ref() {
            Some(raft) => {
                // AddVoterIds upgrades existing learners to voters — the only
                // safe promotion path (learners must already be present).
                let voters: BTreeSet<u64> = node_ids.iter().copied().collect();
                raft.change_membership(openraft::ChangeMembers::AddVoterIds(voters.clone()), true)
                    .await
                    .map_err(|e| anyhow::anyhow!("change_membership failed: {e}"))?;
                tracing::info!(?voters, "Membership changed, learner(s) promoted to voter");
                Ok(())
            }
            None => anyhow::bail!("Raft not initialized"),
        }
    }

    /// Persistently revoke a node identity by removing it from committed
    /// membership. Voters are first demoted through joint consensus, then
    /// removed as learners; an empty cluster is rejected by OpenRaft.
    pub async fn remove_node(&self, node_id: u64) -> anyhow::Result<()> {
        self.remove_node_with_hook(node_id, |_| async {}).await
    }

    #[doc(hidden)]
    pub async fn remove_node_with_hook<F, Fut>(
        &self,
        node_id: u64,
        mut on_stage: F,
    ) -> anyhow::Result<()>
    where
        F: FnMut(RemovalStage) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        use std::collections::BTreeSet;
        anyhow::ensure!(node_id != self.node_id, "cannot remove the local Raft node");
        // Finalize any committed joint configuration (or fail explicitly before
        // entering the removal barrier if an uncommitted change still lacks
        // quorum).
        self.recover_joint_membership(Self::JOINT_RECOVERY_COMMIT_WAIT)
            .await?;
        let guard = self.raft.read().await;
        let raft = guard
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Raft not initialized"))?;

        // 1. Serialize against concurrent rotation / join admission in Raft SM.
        let begin = crate::storage::node_removal_request(
            node_id,
            crate::storage::BEGIN_NODE_REMOVAL_OPERATION,
        )?;
        let begin_resp = raft
            .client_write(begin)
            .await
            .map_err(|error| anyhow::anyhow!("commit removal barrier before demotion: {error}"))?;
        anyhow::ensure!(
            begin_resp.response().success,
            "Raft rejected removal barrier for node {node_id}: {}",
            begin_resp.response().error.clone().unwrap_or_default()
        );
        on_stage(RemovalStage::AfterBegin).await;

        // 2. If the target is a voter, first commit its demotion while its key is
        // still active. Revoking a voter first can strand a two-voter cluster:
        // the leader then cannot replicate the membership change needed to
        // remove that voter.
        let before_revoke = raft.metrics().borrow_watched().membership_config.clone();
        if before_revoke
            .membership()
            .voter_ids()
            .any(|id| id == node_id)
        {
            raft.change_membership(
                openraft::ChangeMembers::RemoveVoters(BTreeSet::from([node_id])),
                true,
            )
            .await
            .map_err(|error| anyhow::anyhow!("demote voter before identity revocation: {error}"))?;
        }
        on_stage(RemovalStage::AfterDemote).await;

        // 3. Atomically tombstone all non-revoked generations for `node_id` in
        // consensus (authorized, recorded, or active) so retries after crash
        // remain idempotent and zero live generations can survive removal.
        let revoke = crate::storage::node_removal_request(
            node_id,
            crate::storage::REVOKE_CURRENT_NODE_IDENTITIES_OPERATION,
        )?;
        let revoke_resp = raft.client_write(revoke).await.map_err(|error| {
            anyhow::anyhow!("commit identity revocation before member removal: {error}")
        })?;
        anyhow::ensure!(
            revoke_resp.response().success,
            "Raft rejected identity revocation; membership was not changed: {}",
            revoke_resp.response().error.clone().unwrap_or_default()
        );
        on_stage(RemovalStage::AfterRevoke).await;

        // 4. Remove node from Raft membership (if still present), serialized
        // against local learner additions.
        {
            let _membership_guard = self.membership_lock.lock().await;
            let metrics = raft.metrics();
            let membership = metrics.borrow_watched().membership_config.clone();
            if membership
                .membership()
                .nodes()
                .any(|(id, _)| *id == node_id)
            {
                if membership.membership().voter_ids().any(|id| id == node_id) {
                    raft.change_membership(
                        openraft::ChangeMembers::RemoveVoters(BTreeSet::from([node_id])),
                        true,
                    )
                    .await
                    .map_err(|error| anyhow::anyhow!("demote revoked voter: {error}"))?;
                }
                raft.change_membership(
                    openraft::ChangeMembers::RemoveNodes(BTreeSet::from([node_id])),
                    true,
                )
                .await
                .map_err(|error| anyhow::anyhow!("remove revoked learner: {error}"))?;
            }
        }
        on_stage(RemovalStage::AfterMembershipRemoval).await;

        // 5. Clear the removal barrier only after all identities are revoked and
        // membership removal succeeded.
        let complete = crate::storage::node_removal_request(
            node_id,
            crate::storage::COMPLETE_NODE_REMOVAL_OPERATION,
        )?;
        let complete_resp = raft
            .client_write(complete)
            .await
            .map_err(|error| anyhow::anyhow!("commit removal completion: {error}"))?;
        anyhow::ensure!(
            complete_resp.response().success,
            "Raft rejected removal completion for node {node_id}: {}",
            complete_resp.response().error.clone().unwrap_or_default()
        );
        Ok(())
    }

    /// Subscribe to committed [`RaftRequest`]s applied by the local state
    /// machine. `None` when Raft is not running on this node (single-node
    /// mode) — callers then write `StateStore` directly.
    pub async fn subscribe_applied(
        &self,
    ) -> Option<tokio::sync::broadcast::Receiver<crate::types::RaftRequest>> {
        let guard = self.applier_source.lock().await;
        guard.as_ref().map(|sm| sm.subscribe_applied())
    }
    /// Recover committed state-machine writes after the local projection cursor.
    pub async fn applied_requests_after(
        &self,
        index: u64,
        limit: usize,
    ) -> anyhow::Result<Vec<(u64, crate::types::RaftRequest)>> {
        let guard = self.applier_source.lock().await;
        let source = guard
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Raft state-machine recovery source unavailable"))?;
        source.applied_requests_after(index, limit).await
    }

    /// Atomically consume the one-time admission for this node ID in the Raft
    /// state machine. The unique SQLite record is replicated through the log
    /// and restored from snapshots, so retries and leader restarts fail closed.
    pub async fn consume_join_credential(&self, node_id: u64) -> anyhow::Result<bool> {
        let response = self
            .propose(crate::types::RaftRequest {
                service_id: node_id.to_string(),
                operation: crate::storage::JOIN_CREDENTIAL_CONSUME_OPERATION.to_string(),
                payload: Vec::new(),
            })
            .await?;
        Ok(response.success)
    }

    pub async fn has_consumed_join_credential(&self, node_id: u64) -> anyhow::Result<bool> {
        let guard = self.applier_source.lock().await;
        let source = guard
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Raft state-machine admission registry unavailable"))?;
        source.has_consumed_join_credential(node_id)
    }

    /// Read the replicated identity record used by local admission tooling.
    /// Callers must still require the local node to be leader before mutating.
    pub async fn node_identity_state(
        &self,
        node_id: u64,
        generation: u64,
    ) -> anyhow::Result<Option<crate::storage::NodeIdentityState>> {
        let guard = self.applier_source.lock().await;
        let source = guard
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Raft identity registry unavailable"))?;
        source.node_identity(node_id, generation)
    }

    pub async fn active_node_identity(
        &self,
        node_id: u64,
    ) -> anyhow::Result<Option<crate::storage::NodeIdentityState>> {
        let guard = self.applier_source.lock().await;
        let source = guard
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Raft identity registry unavailable"))?;
        source.active_node_identity(node_id)
    }

    pub async fn latest_node_identity(
        &self,
        node_id: u64,
    ) -> anyhow::Result<Option<crate::storage::NodeIdentityState>> {
        let guard = self.applier_source.lock().await;
        let source = guard
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Raft identity registry unavailable"))?;
        source.latest_node_identity(node_id)
    }

    async fn identity_store(&self) -> anyhow::Result<std::sync::Arc<StoredStateMachine>> {
        let guard = self.applier_source.lock().await;
        guard
            .as_ref()
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("Raft identity registry unavailable"))
    }

    #[doc(hidden)]
    pub async fn identity_store_for_test(
        &self,
    ) -> anyhow::Result<std::sync::Arc<StoredStateMachine>> {
        self.identity_store().await
    }

    #[doc(hidden)]
    pub async fn build_snapshot_for_test(
        &self,
    ) -> anyhow::Result<openraft::type_config::alias::SnapshotOf<TypeConfig>> {
        use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
        let store = self.identity_store().await?;
        let mut sm = (*store).clone();
        let mut builder = sm.get_snapshot_builder().await;
        Ok(builder.build_snapshot().await?)
    }

    pub async fn is_node_removal_pending(&self, node_id: u64) -> anyhow::Result<bool> {
        let store = self.identity_store().await?;
        store.is_node_removal_pending(node_id)
    }

    pub async fn is_node_admission_pending(&self, node_id: u64) -> anyhow::Result<bool> {
        let store = self.identity_store().await?;
        store.is_node_admission_pending(node_id)
    }

    pub async fn pending_node_admission(
        &self,
        node_id: u64,
    ) -> anyhow::Result<Option<crate::storage::NodeAdmissionState>> {
        let store = self.identity_store().await?;
        store.pending_node_admission(node_id)
    }

    pub async fn is_admission_issuer(&self, node_id: u64) -> anyhow::Result<bool> {
        let store = self.identity_store().await?;
        store.is_admission_issuer(node_id)
    }

    pub async fn authorize_admission_issuer(&self, node_id: u64) -> anyhow::Result<()> {
        let req = crate::storage::admission_issuer_request(
            node_id,
            crate::storage::AUTHORIZE_ADMISSION_ISSUER_OPERATION,
        )?;
        let resp = self.propose(req).await?;
        anyhow::ensure!(
            resp.success,
            "Raft rejected admission issuer authorization for node {node_id}: {}",
            resp.error.unwrap_or_default()
        );
        Ok(())
    }

    pub async fn revoke_admission_issuer(&self, node_id: u64) -> anyhow::Result<()> {
        let req = crate::storage::admission_issuer_request(
            node_id,
            crate::storage::REVOKE_ADMISSION_ISSUER_OPERATION,
        )?;
        let resp = self.propose(req).await?;
        anyhow::ensure!(
            resp.success,
            "Raft rejected admission issuer revocation for node {node_id}: {}",
            resp.error.unwrap_or_default()
        );
        Ok(())
    }

    pub async fn abort_stalled_admission(
        &self,
        node_id: u64,
        generation: u64,
        address: &str,
    ) -> anyhow::Result<()> {
        let _membership_guard = self.membership_lock.lock().await;
        anyhow::ensure!(
            !self.known_node_ids().await.contains(&node_id),
            "cannot abort admission after node {node_id} entered Raft membership; remove_node instead"
        );
        let req = crate::storage::node_admission_barrier_request(
            node_id,
            crate::storage::ABORT_NODE_ADMISSION_OPERATION,
            generation,
            address,
        )?;
        let resp = self.propose(req).await?;
        anyhow::ensure!(
            resp.success,
            "Raft rejected stalled admission abort for node {node_id}: {}",
            resp.error.unwrap_or_default()
        );
        Ok(())
    }

    pub async fn revoke_admission_proof(
        &self,
        nonce: &str,
        record: &crate::storage::AdmissionProofRecord,
    ) -> anyhow::Result<()> {
        let req = crate::storage::admission_proof_request(
            nonce,
            crate::storage::REVOKE_ADMISSION_PROOF_OPERATION,
            record,
        )?;
        let resp = self.propose(req).await?;
        anyhow::ensure!(
            resp.success,
            "Raft rejected admission proof cancellation: {}",
            resp.error.unwrap_or_default()
        );
        Ok(())
    }

    pub async fn has_admission_proof_record(&self, nonce: &str) -> anyhow::Result<bool> {
        let store = self.identity_store().await?;
        store.has_admission_proof_record(nonce)
    }

    pub async fn admission_proof_record(
        &self,
        nonce: &str,
    ) -> anyhow::Result<Option<crate::storage::PersistedAdmissionProof>> {
        let store = self.identity_store().await?;
        store.admission_proof_record(nonce)
    }

    pub async fn completed_admission_proof_for_target(
        &self,
        target_node_id: u64,
        generation: u64,
    ) -> anyhow::Result<Option<crate::storage::PersistedAdmissionProof>> {
        let store = self.identity_store().await?;
        store.completed_admission_proof_for_target(target_node_id, generation)
    }

    pub async fn admission_audit_events(
        &self,
        target_node_id: Option<u64>,
    ) -> anyhow::Result<Vec<crate::storage::AdmissionAuditEvent>> {
        let store = self.identity_store().await?;
        store.admission_audit_events(target_node_id)
    }

    pub async fn is_founder_bootstrap_pin_allowed(
        &self,
        pin: Option<&crate::certs::TlsNodeIdentity>,
    ) -> anyhow::Result<bool> {
        let store = self.identity_store().await?;
        store.is_founder_bootstrap_pin_allowed(pin)
    }

    pub fn tls_ca_pem(&self) -> Option<String> {
        self.tls
            .as_ref()
            .and_then(|tls| String::from_utf8(tls.ca.clone()).ok())
    }

    pub async fn mtls_client_for_node(
        &self,
        target_node_id: u64,
    ) -> anyhow::Result<crate::NetworkConnection> {
        let tls = self
            .tls
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Raft mTLS credentials are not configured"))?;
        let addr = self
            .known_node_addresses()
            .await
            .into_iter()
            .find_map(|(id, addr)| (id == target_node_id).then_some(addr))
            .ok_or_else(|| {
                anyhow::anyhow!("Raft node {target_node_id} has no known advertised address")
            })?;
        let expected = self.expected_peer_identity(target_node_id).await?;
        let conn = crate::NetworkConnection::new_tls(&addr, expected, tls)?;
        let store = self.identity_store().await?;
        Ok(conn.with_identity_store(store))
    }

    pub async fn expected_peer_identity(
        &self,
        node_id: u64,
    ) -> anyhow::Result<crate::certs::TlsNodeIdentity> {
        if let Some(identity) = self.active_node_identity(node_id).await? {
            anyhow::ensure!(
                identity.state == "active",
                "Raft peer identity is not active"
            );
            return Ok(crate::certs::TlsNodeIdentity {
                node_id: identity.node_id,
                generation: identity.generation,
                public_key_sha256: identity.public_key_sha256,
            });
        }
        anyhow::bail!("Raft peer {node_id} has no active TLS identity")
    }

    pub async fn expected_bootstrap_leader_identity(
        &self,
    ) -> anyhow::Result<crate::certs::TlsNodeIdentity> {
        if let Some(pin) = read_leader_pin(&self.data_dir)? {
            let store = self.identity_store().await?;
            return store.bootstrap_peer_identity(pin.node_id, Some(&pin), false);
        }
        let pin = read_founder_pin(&self.data_dir)?;
        let store = self.identity_store().await?;
        // The founder itself may use only its replicated active identity;
        // a local pin is a joiner's one-time bootstrap fallback.
        let pin = if self.node_id == 1 {
            None
        } else {
            pin.as_ref()
        };
        store.bootstrap_peer_identity(1, pin, true)
    }

    pub async fn current_leader(&self) -> Option<u64> {
        let guard = self.raft.read().await;
        match guard.as_ref() {
            Some(raft) => raft.current_leader().await,
            None => None,
        }
    }

    /// Return the node IDs currently present in the committed Raft membership.
    pub async fn known_node_ids(&self) -> Vec<u64> {
        let guard = self.raft.read().await;
        let Some(raft) = guard.as_ref() else {
            return Vec::new();
        };
        let metrics_rx = raft.metrics();
        let metrics = metrics_rx.borrow_watched();
        let mut ids: Vec<u64> = metrics
            .membership_config
            .membership()
            .nodes()
            .map(|(id, _)| *id)
            .collect();
        ids.sort_unstable();
        ids
    }

    pub async fn joint_membership_configs(&self) -> Vec<Vec<u64>> {
        let guard = self.raft.read().await;
        let Some(raft) = guard.as_ref() else {
            return Vec::new();
        };
        raft.metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .get_joint_config()
            .iter()
            .map(|set| set.iter().copied().collect())
            .collect()
    }

    pub async fn has_pending_uncommitted_membership(&self) -> bool {
        let guard = self.raft.read().await;
        let Some(raft) = guard.as_ref() else {
            return false;
        };
        let metrics_rx = raft.metrics();
        let metrics = metrics_rx.borrow_watched();
        metrics.membership_config.log_id() != metrics.committed_membership_config.log_id()
    }

    pub async fn is_voter(&self, node_id: u64) -> bool {
        let guard = self.raft.read().await;
        let Some(raft) = guard.as_ref() else {
            return false;
        };
        let metrics = raft.metrics();
        let is_voter = metrics
            .borrow_watched()
            .membership_config
            .membership()
            .voter_ids()
            .any(|id| id == node_id);
        is_voter
    }

    /// Return the Raft-advertised address for every node in committed membership.
    pub async fn known_node_addresses(&self) -> Vec<(u64, String)> {
        let guard = self.raft.read().await;
        let Some(raft) = guard.as_ref() else {
            return Vec::new();
        };
        let metrics_rx = raft.metrics();
        let metrics = metrics_rx.borrow_watched();
        let mut nodes: Vec<_> = metrics
            .membership_config
            .membership()
            .nodes()
            .map(|(id, node)| (*id, node.addr.clone()))
            .collect();
        nodes.sort_unstable_by_key(|(id, _)| *id);
        nodes
    }

    /// Return members that have acknowledged the leader recently. The local
    /// node remains eligible while it is running; remote peers require a fresh
    /// Raft heartbeat (30 seconds).
    pub async fn healthy_node_ids(&self) -> Vec<u64> {
        let guard = self.raft.read().await;
        let Some(raft) = guard.as_ref() else {
            return Vec::new();
        };
        let metrics_rx = raft.metrics();
        let metrics = metrics_rx.borrow_watched();
        let members = metrics.membership_config.membership().nodes();
        let heartbeat = metrics.heartbeat.as_ref();
        let mut ids: Vec<u64> = members
            .map(|(id, _)| *id)
            .filter(|id| {
                *id == self.node_id
                    || heartbeat
                        .and_then(|acks| acks.get(id))
                        .and_then(|ack| ack.as_ref())
                        .is_some_and(|ack| ack.elapsed() < std::time::Duration::from_secs(30))
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    /// Explicit maintenance hook used by recovery tests and operators that need
    /// to exercise compaction before the automatic snapshot threshold.
    pub async fn snapshot_and_purge_through(&self, upto: u64) -> anyhow::Result<()> {
        let guard = self.raft.read().await;
        let raft = guard
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Raft not initialized"))?;
        raft.trigger()
            .snapshot()
            .await
            .map_err(|error| anyhow::anyhow!("trigger snapshot: {error}"))?;
        // OpenRaft acknowledges the trigger before the background snapshot
        // worker has published its metadata. Purge requests issued in that
        // interval are silently ignored because no snapshot covers the logs.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            if raft.metrics().borrow_watched().snapshot.is_some() {
                break;
            }
            anyhow::ensure!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for the snapshot to become purgeable"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        raft.trigger()
            .purge_log(upto)
            .await
            .map_err(|error| anyhow::anyhow!("trigger log purge: {error}"))?;
        Ok(())
    }

    pub async fn snapshot_and_purge_progress(&self) -> (Option<u64>, Option<u64>) {
        let guard = self.raft.read().await;
        let Some(raft) = guard.as_ref() else {
            return (None, None);
        };
        let metrics = raft.metrics();
        let metrics = metrics.borrow_watched();
        (
            metrics.snapshot.map(|log_id| log_id.index),
            metrics.purged.map(|log_id| log_id.index),
        )
    }

    pub async fn last_applied_log_index(&self) -> Option<u64> {
        let guard = self.raft.read().await;
        let raft = guard.as_ref()?;
        let metrics = raft.metrics();
        let last_applied = metrics
            .borrow_watched()
            .last_applied
            .map(|log_id| log_id.index);
        last_applied
    }

    pub async fn is_initialized(&self) -> bool {
        self.raft.read().await.is_some()
    }

    pub async fn handle_append_entries(
        &self,
        rpc: AppendEntriesRequest<TypeConfig>,
    ) -> anyhow::Result<AppendEntriesResponse<TypeConfig>> {
        let guard = self.raft.read().await;
        match guard.as_ref() {
            Some(raft) => Ok(raft.append_entries(rpc).await?),
            None => anyhow::bail!("Raft not initialized"),
        }
    }

    pub async fn handle_vote(
        &self,
        rpc: VoteRequest<TypeConfig>,
    ) -> anyhow::Result<VoteResponse<TypeConfig>> {
        let guard = self.raft.read().await;
        match guard.as_ref() {
            Some(raft) => Ok(raft.vote(rpc).await?),
            None => anyhow::bail!("Raft not initialized"),
        }
    }

    pub async fn handle_snapshot(
        &self,
        wire: SnapshotWire,
    ) -> anyhow::Result<SnapshotResponse<TypeConfig>> {
        let guard = self.raft.read().await;
        match guard.as_ref() {
            Some(raft) => {
                let snapshot = openraft::Snapshot {
                    meta: wire.meta,
                    snapshot: Cursor::new(wire.data),
                };
                let resp = raft.install_full_snapshot(wire.vote, snapshot).await?;
                Ok(resp)
            }
            None => anyhow::bail!("Raft not initialized"),
        }
    }
}

fn validate_founder_pin(generation: u64, fingerprint: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        generation > 0 && generation <= i64::MAX as u64,
        "founder generation must be within the SQLite signed integer range"
    );
    anyhow::ensure!(
        fingerprint.len() == 64 && fingerprint.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "founder fingerprint must be a SHA-256 hex digest"
    );
    Ok(())
}

fn write_immutable_bootstrap_pin(
    data_dir: &str,
    filename: &str,
    pin: &crate::certs::TlsNodeIdentity,
    expected_node_id: Option<u64>,
    label: &str,
) -> anyhow::Result<()> {
    let dir = std::path::Path::new(data_dir);
    sparrow_core::secure_fs::ensure_private_directory(dir)?;
    let path = dir.join(filename);
    if path.exists() {
        let existing = read_bootstrap_pin(data_dir, filename, expected_node_id, label)?
            .ok_or_else(|| anyhow::anyhow!("{label} pin file is unreadable"))?;
        anyhow::ensure!(
            existing == *pin,
            "a different {label} identity is already pinned"
        );
        return Ok(());
    }
    let temp = dir.join(format!(
        "{filename}.tmp.{}.{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos()
    ));
    let mut file = sparrow_core::secure_fs::create_private_file_new(&temp)?;
    serde_json::to_writer(&mut file, pin)?;
    file.sync_all()?;
    match std::fs::hard_link(&temp, &path) {
        Ok(()) => {}
        Err(_) if path.exists() => {
            let existing = read_bootstrap_pin(data_dir, filename, expected_node_id, label)?
                .ok_or_else(|| anyhow::anyhow!("{label} pin file is unreadable"))?;
            anyhow::ensure!(
                existing == *pin,
                "a different {label} identity is already pinned"
            );
        }
        Err(error) => return Err(error.into()),
    }
    std::fs::remove_file(&temp)?;
    #[cfg(unix)]
    std::fs::File::open(dir)?.sync_all()?;
    Ok(())
}

fn read_bootstrap_pin(
    data_dir: &str,
    filename: &str,
    expected_node_id: Option<u64>,
    label: &str,
) -> anyhow::Result<Option<crate::certs::TlsNodeIdentity>> {
    let path = std::path::Path::new(data_dir).join(filename);
    let Some(mut file) = sparrow_core::secure_fs::open_private_file_if_exists_strict(&path)? else {
        return Ok(None);
    };
    let mut bytes = Vec::new();
    use std::io::Read;
    file.read_to_end(&mut bytes)?;
    let pin: crate::certs::TlsNodeIdentity = serde_json::from_slice(&bytes)
        .map_err(|error| anyhow::anyhow!("invalid {label} pin file {}: {error}", path.display()))?;
    match expected_node_id {
        Some(expected) => anyhow::ensure!(
            pin.node_id == expected,
            "{label} pin must identify node {expected}"
        ),
        None => anyhow::ensure!(pin.node_id > 1, "{label} pin must identify node_id > 1"),
    }
    validate_founder_pin(pin.generation, &pin.public_key_sha256)?;
    Ok(Some(pin))
}

fn read_founder_pin(data_dir: &str) -> anyhow::Result<Option<crate::certs::TlsNodeIdentity>> {
    read_bootstrap_pin(data_dir, "founder-pin.json", Some(1), "founder")
}

fn read_leader_pin(data_dir: &str) -> anyhow::Result<Option<crate::certs::TlsNodeIdentity>> {
    read_bootstrap_pin(data_dir, "leader-pin.json", None, "leader")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn ensure_resume_lock_probe_child() {
        let Ok(db_path) = std::env::var("SPARROW_RESUME_LOCK_PROBE_DB") else {
            return;
        };
        let connection = rusqlite::Connection::open(db_path).unwrap();
        connection.busy_timeout(std::time::Duration::ZERO).unwrap();
        let result = connection.execute_batch("BEGIN IMMEDIATE");
        assert!(
            matches!(
                &result,
                Err(rusqlite::Error::SqliteFailure(error, _))
                    if error.code == rusqlite::ErrorCode::DatabaseBusy
                        || error.code == rusqlite::ErrorCode::DatabaseLocked
            ),
            "external SQLite process should observe the active writer lock; got {result:?}"
        );
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn ensure_resume_fails_explicitly_without_linux_lock_preserving_inspection() {
        let temp = tempfile::tempdir().unwrap();
        let data_dir = temp.path().join("must-not-be-created");
        let error = RaftCluster::ensure_resume_allowed(data_dir.to_str().unwrap(), 1).unwrap_err();
        assert!(error.to_string().contains("supported only on Linux"));
        assert!(
            !data_dir.exists(),
            "unsupported resume must not create directories"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn ensure_resume_metadata_inspection_preserves_external_sqlite_lock() {
        use std::os::unix::fs::PermissionsExt;
        use std::process::Command;

        fn external_writer_is_blocked(db_path: &std::path::Path) {
            let result = Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg("cluster::tests::ensure_resume_lock_probe_child")
                .arg("--nocapture")
                .env("SPARROW_RESUME_LOCK_PROBE_DB", db_path)
                .output()
                .expect("spawn external SQLite lock probe");
            assert!(
                result.status.success(),
                "external lock probe failed: {}{}",
                String::from_utf8_lossy(&result.stdout),
                String::from_utf8_lossy(&result.stderr)
            );
        }

        let temp = tempfile::tempdir().unwrap();
        let data_dir = temp.path().join("private-node");
        sparrow_core::secure_fs::ensure_private_directory(&data_dir).unwrap();
        let log_path = data_dir.join("sparrow-1-raft-log.db");
        let sm_path = data_dir.join("sparrow-1-raft-sm.db");
        for path in [&log_path, &sm_path] {
            let opened = sparrow_core::secure_fs::open_secured_sqlite_connection(path, |conn| {
                conn.execute_batch("CREATE TABLE lock_probe (value INTEGER NOT NULL);")?;
                Ok(())
            })
            .unwrap();
            drop(opened);
        }

        let active =
            sparrow_core::secure_fs::open_secured_sqlite_connection(&sm_path, |_| Ok(())).unwrap();
        active
            .conn
            .execute_batch("BEGIN IMMEDIATE; INSERT INTO lock_probe VALUES (7);")
            .unwrap();
        external_writer_is_blocked(&sm_path);

        RaftCluster::ensure_resume_allowed(data_dir.to_str().unwrap(), 1).unwrap();
        external_writer_is_blocked(&sm_path);

        assert_eq!(
            std::fs::metadata(&data_dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            std::fs::metadata(&sm_path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        active.conn.execute_batch("ROLLBACK").unwrap();
        drop(active);

        std::fs::set_permissions(&sm_path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let error = RaftCluster::ensure_resume_allowed(data_dir.to_str().unwrap(), 1).unwrap_err();
        assert!(error.to_string().contains("group or other permissions"));
        assert_eq!(
            std::fs::metadata(&sm_path).unwrap().permissions().mode() & 0o777,
            0o644,
            "resume validation must refuse unsafe metadata without repairing it"
        );
        std::fs::set_permissions(&sm_path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(RaftCluster::ensure_resume_allowed(data_dir.to_str().unwrap(), 1).is_ok());
    }

    #[tokio::test]
    async fn bootstrap_founder_pin_is_private_immutable_and_survives_restart() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("node2");
        let data_dir = data_dir.to_str().unwrap();
        let fingerprint = "ab".repeat(32);
        RaftCluster::pin_bootstrap_founder(data_dir, 7, &fingerprint).unwrap();
        RaftCluster::pin_bootstrap_founder(data_dir, 7, &fingerprint).unwrap();
        assert!(RaftCluster::pin_bootstrap_founder(data_dir, 8, &fingerprint).is_err());
        let pin = crate::certs::TlsNodeIdentity {
            node_id: 1,
            generation: 7,
            public_key_sha256: fingerprint.clone(),
        };
        let restarted = RaftCluster::new(2, "127.0.0.1:17444", data_dir);
        assert!(restarted.matches_pinned_founder(&pin).await.unwrap());
        assert!(!restarted
            .matches_pinned_founder(&crate::certs::TlsNodeIdentity {
                node_id: 1,
                generation: 8,
                public_key_sha256: fingerprint,
            })
            .await
            .unwrap());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(std::path::Path::new(data_dir).join("founder-pin.json"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
    }

    #[test]
    fn test_raft_cluster_new() {
        let c = RaftCluster::new(1, "0.0.0.0:7443", "/tmp/sparrow-test");
        assert_eq!(c.node_id, 1);
        assert_eq!(c.listen_addr, "0.0.0.0:7443");
        assert_eq!(c.data_dir, "/tmp/sparrow-test");
        assert!(c.tls.is_none());
    }

    #[test]
    fn test_raft_cluster_with_tls() {
        let tls = TlsConfig {
            ca: vec![1, 2, 3],
            cert: vec![4, 5, 6],
            key: vec![7, 8, 9],
        };
        let c = RaftCluster::with_tls(2, "10.0.0.1:7443", tls, "/var/lib/sparrow");
        assert_eq!(c.node_id, 2);
        assert_eq!(c.listen_addr, "10.0.0.1:7443");
        assert_eq!(c.data_dir, "/var/lib/sparrow");
        assert!(c.tls.is_some());
    }

    #[test]
    fn test_raft_db_path() {
        let c = RaftCluster::new(42, "0.0.0.0:7443", "/tmp/raft-data");
        let log_path = c.raft_db_path("log");
        assert_eq!(log_path, "/tmp/raft-data/sparrow-42-raft-log.db");

        let sm_path = c.raft_db_path("sm");
        assert_eq!(sm_path, "/tmp/raft-data/sparrow-42-raft-sm.db");
    }

    #[tokio::test]
    async fn test_is_initialized_false() {
        let c = RaftCluster::new(1, "0.0.0.0:7443", "/tmp/sparrow-test-init");
        assert!(!c.is_initialized().await);
    }

    #[tokio::test]
    async fn test_current_leader_none_when_uninitialized() {
        let c = RaftCluster::new(1, "0.0.0.0:7443", "/tmp/sparrow-test-leader");
        assert_eq!(c.current_leader().await, None);
    }

    #[tokio::test]
    async fn test_add_learner_uninitialized() {
        let c = RaftCluster::new(1, "0.0.0.0:7443", "/tmp/sparrow-test-learner");
        let result = c.add_learner(2, "10.0.0.2:7443").await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("not initialized"));
    }

    #[tokio::test]
    async fn test_register_with_leader_requires_started_raft() {
        let c = RaftCluster::new(2, "127.0.0.1:7444", "/tmp/sparrow-test-register");
        let result = c.register_with_leader("127.0.0.1:7444").await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("must be started"));
    }

    #[tokio::test]
    async fn test_propose_uninitialized() {
        let c = RaftCluster::new(1, "0.0.0.0:7443", "/tmp/sparrow-test-propose");
        let req = RaftRequest {
            service_id: "svc_x".to_string(),
            operation: "scale".to_string(),
            payload: vec![],
        };
        let result = c.propose(req).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("not initialized"));
    }

    #[tokio::test]
    async fn test_promote_uninitialized() {
        let c = RaftCluster::new(1, "0.0.0.0:7443", "/tmp/sparrow-test-promote");
        let result = c.promote_learner(&[2]).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("not initialized"));
    }

    #[tokio::test]
    async fn test_init_waits_for_leader_and_accepts_immediate_propose() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("raft-data");
        let c = RaftCluster::new(1, "127.0.0.1:17443", &data_dir.display().to_string());
        c.init().await.unwrap();
        assert_eq!(c.current_leader().await, Some(1));

        let req = RaftRequest {
            service_id: "1".to_string(),
            operation: "upsert_overlay_peer".to_string(),
            payload: br#"{"node_id":1,"public_key":"abc","endpoint":"127.0.0.1:51820"}"#.to_vec(),
        };
        let resp = c.propose(req).await.unwrap();
        assert!(resp.success);
    }

    #[tokio::test]
    async fn test_wait_until_leader_times_out_when_no_leader() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("raft-joiner");
        let c = RaftCluster::new(2, "127.0.0.1:17444", &data_dir.display().to_string());
        c.start_joiner().await.unwrap();

        let err = c
            .wait_until_leader(std::time::Duration::from_millis(60))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("did not become ready"));
    }

    #[tokio::test]
    async fn test_leader_restart_recovers_persisted_log_without_log_reversion() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("raft-restart");
        let data_dir_str = data_dir.display().to_string();

        // First boot: initialize leader and commit a proposal.
        {
            let first = RaftCluster::new(1, "127.0.0.1:17445", &data_dir_str);
            first.init().await.unwrap();
            let resp = first
                .propose(RaftRequest {
                    service_id: "1".to_string(),
                    operation: "upsert_overlay_peer".to_string(),
                    payload: br#"{"node_id":1,"public_key":"abc","endpoint":"127.0.0.1:51820"}"#
                        .to_vec(),
                })
                .await
                .unwrap();
            assert!(resp.success);
            first.shutdown().await.unwrap();
        }

        // Second boot on the same data_dir: recover from persisted log without re-init.
        let restarted = RaftCluster::new(1, "127.0.0.1:17445", &data_dir_str);
        restarted.start_joiner().await.unwrap();
        restarted
            .wait_until_leader(std::time::Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(restarted.current_leader().await, Some(1));

        let resp = restarted
            .propose(RaftRequest {
                service_id: "svc-after-restart".to_string(),
                operation: "scale".to_string(),
                payload: br#"{"replicas":2}"#.to_vec(),
            })
            .await
            .unwrap();
        assert!(resp.success);

        let applied = restarted.applied_requests_after(0, 10).await.unwrap();
        assert_eq!(applied.len(), 2);
        assert_eq!(applied[0].1.operation, "upsert_overlay_peer");
        assert_eq!(applied[1].1.operation, "scale");
        assert!(
            applied[1].0 > applied[0].0,
            "restarted node must advance log index strictly beyond recovered entries"
        );
        restarted.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn raft_identity_conflict_is_a_rejection_not_a_stuck_log_and_survives_restart() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("raft-identity-conflict");
        let data_dir_str = data_dir.display().to_string();
        let first = RaftCluster::new(1, "127.0.0.1:17446", &data_dir_str);
        first.init().await.unwrap();

        let key = "a".repeat(64);
        let wrong = "b".repeat(64);
        assert!(
            crate::storage::node_identity_request(
                32,
                crate::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                i64::MAX as u64 + 1,
                &key,
            )
            .is_err(),
            "public command constructor must reject out-of-range generations before proposal"
        );
        let malformed_generation = RaftRequest {
            service_id: "32".into(),
            operation: crate::storage::AUTHORIZE_NODE_IDENTITY_OPERATION.into(),
            payload: serde_json::to_vec(&crate::storage::NodeIdentityTransition {
                generation: u64::MAX,
                public_key_sha256: key.clone(),
            })
            .unwrap(),
        };
        let rejected_generation = first.propose(malformed_generation).await.unwrap();
        assert!(
            !rejected_generation.success,
            "committed out-of-range generation is a deterministic policy rejection"
        );
        assert!(
            first
                .propose(
                    crate::storage::node_identity_request(
                        33,
                        crate::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        1,
                        &key
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        let rejected = first
            .propose(
                crate::storage::node_identity_request(
                    33,
                    crate::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                    1,
                    &wrong,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert!(
            !rejected.success,
            "business conflict must be a normal deterministic rejection"
        );
        assert!(
            first
                .propose(
                    crate::storage::node_identity_request(
                        33,
                        crate::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        1,
                        &key
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success,
            "valid command after the rejection must commit and apply"
        );
        assert_eq!(
            first
                .node_identity_state(33, 1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "active"
        );
        first.shutdown().await.unwrap();

        // No snapshot threshold is reached. Restart must use the durable
        // applied cursor/state and continue from the committed log.
        let restarted = RaftCluster::new(1, "127.0.0.1:17446", &data_dir_str);
        restarted.start_joiner().await.unwrap();
        restarted
            .wait_until_leader(std::time::Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(
            restarted
                .node_identity_state(33, 1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "active"
        );
        let revoke = crate::storage::node_identity_request(
            33,
            crate::storage::REVOKE_NODE_IDENTITY_OPERATION,
            1,
            &key,
        )
        .unwrap();
        assert!(restarted.propose(revoke).await.unwrap().success);
        assert_eq!(
            restarted
                .node_identity_state(33, 1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "revoked"
        );
        let stale_activate = crate::storage::node_identity_request(
            33,
            crate::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
            1,
            &key,
        )
        .unwrap();
        assert!(!restarted.propose(stale_activate).await.unwrap().success);

        // A newer generation permanently supersedes an older pending one,
        // even when the newer generation is later tombstoned.
        let pending_key = "c".repeat(64);
        let rotated_key = "d".repeat(64);
        assert!(
            restarted
                .propose(
                    crate::storage::node_identity_request(
                        34,
                        crate::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        1,
                        &pending_key,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            restarted
                .propose(
                    crate::storage::node_identity_request(
                        34,
                        crate::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        2,
                        &rotated_key,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert_eq!(
            restarted
                .node_identity_state(34, 1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "revoked"
        );
        assert!(
            restarted
                .propose(
                    crate::storage::node_identity_request(
                        34,
                        crate::storage::REVOKE_NODE_IDENTITY_OPERATION,
                        2,
                        &rotated_key,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            !restarted
                .propose(
                    crate::storage::node_identity_request(
                        34,
                        crate::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        1,
                        &pending_key,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        restarted.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn remove_node_barrier_blocks_concurrent_rotation_and_recovers_after_crash() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("cluster-barrier");
        let data_dir_str = data_dir.display().to_string();
        let leader = Arc::new(RaftCluster::new(1, "127.0.0.1:17491", &data_dir_str));
        leader.init().await.unwrap();

        let key2_g1 = "2".repeat(64);
        let key2_g2 = "a".repeat(64);
        assert!(
            leader
                .propose(
                    crate::storage::node_identity_request(
                        2,
                        crate::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        1,
                        &key2_g1,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            leader
                .propose(
                    crate::storage::node_identity_request(
                        2,
                        crate::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        1,
                        &key2_g1,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        leader
            .add_learner_nonblocking(2, "127.0.0.1:17492")
            .await
            .unwrap();

        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let entered_hook = Arc::clone(&entered);
        let release_hook = Arc::clone(&release);
        let leader_task = Arc::clone(&leader);
        let remove_handle = tokio::spawn(async move {
            leader_task
                .remove_node_with_hook(2, move |stage| {
                    let entered_hook = Arc::clone(&entered_hook);
                    let release_hook = Arc::clone(&release_hook);
                    async move {
                        if stage == RemovalStage::AfterBegin {
                            entered_hook.notify_one();
                            release_hook.notified().await;
                        }
                    }
                })
                .await
        });

        entered.notified().await;
        assert!(leader.is_node_removal_pending(2).await.unwrap());
        assert!(
            !leader
                .propose(
                    crate::storage::node_identity_request(
                        2,
                        crate::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        2,
                        &key2_g2,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success,
            "rotation must fail while removal barrier is active"
        );
        assert!(
            !leader
                .propose(
                    crate::storage::node_identity_request(
                        2,
                        crate::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        1,
                        &key2_g1,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success,
            "activation must fail while removal barrier is active"
        );
        assert!(
            !leader.consume_join_credential(2).await.unwrap(),
            "join credential consume must fail during removal"
        );

        release.notify_one();
        remove_handle.await.unwrap().unwrap();
        assert!(!leader.is_node_removal_pending(2).await.unwrap());
        assert_eq!(
            leader
                .node_identity_state(2, 1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "revoked"
        );
        assert_eq!(leader.known_node_ids().await, vec![1]);

        // Simulate crash mid-removal for node 3 (BEGIN committed, before REVOKE/COMPLETE).
        let key3 = "3".repeat(64);
        assert!(
            leader
                .propose(
                    crate::storage::node_identity_request(
                        3,
                        crate::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        1,
                        &key3,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            leader
                .propose(
                    crate::storage::node_identity_request(
                        3,
                        crate::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        1,
                        &key3,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        leader
            .add_learner_nonblocking(3, "127.0.0.1:17493")
            .await
            .unwrap();
        assert!(
            leader
                .propose(
                    crate::storage::node_removal_request(
                        3,
                        crate::storage::BEGIN_NODE_REMOVAL_OPERATION,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        leader.shutdown().await.unwrap();

        let restarted = RaftCluster::new(1, "127.0.0.1:17491", &data_dir_str);
        restarted.start_joiner().await.unwrap();
        restarted
            .wait_until_leader(std::time::Duration::from_secs(5))
            .await
            .unwrap();
        assert!(restarted.is_node_removal_pending(3).await.unwrap());
        assert!(
            !restarted
                .propose(
                    crate::storage::node_identity_request(
                        3,
                        crate::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        2,
                        &key2_g2,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success,
            "persisted removal barrier must survive restart"
        );

        restarted.remove_node(3).await.unwrap();
        assert!(!restarted.is_node_removal_pending(3).await.unwrap());
        assert_eq!(
            restarted
                .node_identity_state(3, 1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "revoked"
        );
        assert_eq!(restarted.known_node_ids().await, vec![1]);
        restarted.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn pre_removal_authorized_generation_is_atomically_tombstoned_by_remove_node() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("cluster-multi-gen-revoke");
        let leader = RaftCluster::new(1, "127.0.0.1:17494", &data_dir.display().to_string());
        leader.init().await.unwrap();

        let g1 = "4".repeat(64);
        let g2 = "5".repeat(64);
        assert!(
            leader
                .propose(
                    crate::storage::node_identity_request(
                        2,
                        crate::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        1,
                        &g1,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            leader
                .propose(
                    crate::storage::node_identity_request(
                        2,
                        crate::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        1,
                        &g1,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        assert!(
            leader
                .propose(
                    crate::storage::node_identity_request(
                        2,
                        crate::storage::AUTHORIZE_NODE_IDENTITY_OPERATION,
                        2,
                        &g2,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        leader
            .add_learner_nonblocking(2, "127.0.0.1:17495")
            .await
            .unwrap();

        leader.remove_node(2).await.unwrap();
        assert_eq!(
            leader
                .node_identity_state(2, 1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "revoked"
        );
        assert_eq!(
            leader
                .node_identity_state(2, 2)
                .await
                .unwrap()
                .unwrap()
                .state,
            "revoked"
        );
        assert!(!leader.is_node_removal_pending(2).await.unwrap());
        assert_eq!(leader.known_node_ids().await, vec![1]);
        assert!(
            !leader
                .propose(
                    crate::storage::node_identity_request(
                        2,
                        crate::storage::ACTIVATE_NODE_IDENTITY_OPERATION,
                        2,
                        &g2,
                    )
                    .unwrap()
                )
                .await
                .unwrap()
                .success
        );
        leader.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_drains_sqlite_connections_across_repeated_immediate_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("rapid-restart");
        let data_dir_str = data_dir.display().to_string();

        let first = RaftCluster::new(1, "127.0.0.1:17496", &data_dir_str);
        first.init().await.unwrap();
        assert!(
            first
                .propose(crate::types::RaftRequest {
                    service_id: "svc-init".into(),
                    operation: "scale".into(),
                    payload: b"{}".to_vec(),
                })
                .await
                .unwrap()
                .success
        );
        first.shutdown().await.unwrap();

        for round in 0..8 {
            let node = RaftCluster::new(1, "127.0.0.1:17496", &data_dir_str);
            node.start_joiner().await.unwrap();
            node.wait_until_leader(std::time::Duration::from_secs(5))
                .await
                .unwrap();
            assert!(
                node.propose(crate::types::RaftRequest {
                    service_id: format!("svc-round-{round}"),
                    operation: "scale".into(),
                    payload: b"{}".to_vec(),
                })
                .await
                .unwrap()
                .success
            );
            node.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn shutdown_retains_leases_after_two_timeouts_then_releases_and_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("retained-state-machine");
        let data_dir_str = data_dir.display().to_string();
        let cluster = RaftCluster::new(1, "127.0.0.1:17497", &data_dir_str);
        cluster.init().await.unwrap();
        let retained_log = cluster
            .active_leases
            .lock()
            .await
            .as_ref()
            .expect("initialized log and state machine leases")
            .0
            .upgrade()
            .expect("initialized log lease");
        let retained_sm = cluster
            .applier_source
            .lock()
            .await
            .as_ref()
            .expect("initialized state machine")
            .clone();

        for attempt in 1..=2 {
            let error = cluster
                .shutdown_with_lease_timeout(std::time::Duration::from_millis(25))
                .await
                .expect_err(
                    "shutdown must not succeed while an external log or state-machine handle is alive",
                );
            assert!(
                error
                    .to_string()
                    .contains("log SQLite connection did not close"),
                "attempt {attempt} should report the retained log lease: {error}"
            );
            assert!(cluster.active_leases.lock().await.is_some());
        }

        drop(retained_log);
        for attempt in 1..=2 {
            let error = cluster
                .shutdown_with_lease_timeout(std::time::Duration::from_millis(25))
                .await
                .expect_err("shutdown must remain retryable while the state machine is retained");
            assert!(
                error
                    .to_string()
                    .contains("state machine SQLite connection did not close"),
                "attempt {attempt} should report the retained state-machine lease: {error}"
            );
            assert!(cluster.active_leases.lock().await.is_some());
        }

        drop(retained_sm);
        cluster
            .shutdown_with_lease_timeout(std::time::Duration::from_secs(5))
            .await
            .expect("shutdown should succeed after releasing the retained handle");

        let restarted = RaftCluster::new(1, "127.0.0.1:17497", &data_dir_str);
        restarted.start_joiner().await.unwrap();
        restarted
            .wait_until_leader(std::time::Duration::from_secs(5))
            .await
            .unwrap();
        restarted.shutdown().await.unwrap();
    }
}
