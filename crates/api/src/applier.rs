//! Raft→SQLite applier: mirrors committed [`RaftRequest`]s into the local
//! [`StateStore`] so every node converges on the same desired state.
//!
//! Wire-up: after `RaftCluster::init`/`join`, the daemon subscribes via
//! `StoredStateMachine::subscribe_applied` (broadcast channel) and spawns
//! [`spawn_applier`]. Single-node mode (no Raft) skips this entirely —
//! handlers write SQLite directly as before.

use std::sync::Arc;

use sparrow_core::state::{ProjectionRequest, StateStore};
use sparrow_core::{AutoscalingConfig, ServiceSpec};
use sparrow_raft::RaftRequest;

/// Operations understood by [`apply_request`]. Unknown ops WARN and skip —
/// never poison the applier loop.
pub const OP_UPSERT_SERVICE: &str = "upsert_service";
pub const OP_DELETE_SERVICE: &str = "delete_service";
pub const OP_UPSERT_STACK: &str = "upsert_stack";
pub const OP_DELETE_STACK: &str = "delete_stack";
pub const OP_SCALE: &str = "scale";
pub const OP_SET_SECRET: &str = "set_secret";
pub const OP_DELETE_SECRET: &str = "delete_secret";
pub const OP_SET_AUTOSCALE: &str = "set_autoscale";
pub const OP_DELETE_AUTOSCALE: &str = "delete_autoscale";
pub const OP_SET_PLACEMENTS: &str = "set_placements";
pub const OP_SAVE_PROXY_ROUTE: &str = "save_proxy_route";
pub const OP_DELETE_PROXY_ROUTE: &str = "delete_proxy_route";
pub const OP_UPSERT_OVERLAY_PEER: &str = "upsert_overlay_peer";
pub const OP_DELETE_OVERLAY_PEER: &str = "delete_overlay_peer";
pub const OP_RESTORE_OVERLAY_PEER: &str = "restore_overlay_peer";
pub const OP_RESTORE_PROJECTION: &str = "restore_projection";
// These are Raft-only admission/identity/removal records persisted by
// StoredStateMachine. They are intentionally excluded from the application
// StateStore projection during snapshot restore.
use sparrow_raft::storage::INTERNAL_RAFT_OPERATIONS;

/// Build a [`RaftRequest`] with a JSON payload for the given op.
pub fn request(service_id: &str, operation: &str, payload: serde_json::Value) -> RaftRequest {
    RaftRequest {
        service_id: service_id.to_string(),
        operation: operation.to_string(),
        payload: serde_json::to_vec(&payload).unwrap_or_default(),
    }
}

pub fn upsert_service_request(spec: &ServiceSpec) -> RaftRequest {
    let payload = serde_json::to_value(spec).unwrap_or(serde_json::Value::Null);
    request(&spec.id, OP_UPSERT_SERVICE, payload)
}
pub fn scale_request(service_id: &str, replicas: u32) -> RaftRequest {
    request(
        service_id,
        OP_SCALE,
        serde_json::json!({ "replicas": replicas }),
    )
}

/// Apply one committed request to the local store. Idempotent by
/// construction: replays converge (`upsert_service`, conditional deletes).
pub fn apply_request(store: &StateStore, req: &RaftRequest) -> anyhow::Result<()> {
    apply_request_at(store, 0, req)
}

fn apply_request_at(store: &StateStore, log_index: u64, req: &RaftRequest) -> anyhow::Result<()> {
    if req.operation == OP_RESTORE_PROJECTION {
        let projection: Vec<(u64, RaftRequest)> = serde_json::from_slice(&req.payload)?;
        let projection = projection
            .into_iter()
            .filter(|(_, request)| !INTERNAL_RAFT_OPERATIONS.contains(&request.operation.as_str()))
            .map(|(index, request)| {
                (
                    index,
                    ProjectionRequest {
                        service_id: request.service_id,
                        operation: request.operation,
                        payload: request.payload,
                    },
                )
            })
            .collect::<Vec<_>>();
        let cursor = if log_index == 0 {
            projection
                .iter()
                .map(|(index, _)| *index)
                .max()
                .unwrap_or(0)
        } else {
            log_index
        };
        store.restore_raft_projection(cursor, &projection)?;
        return Ok(());
    }
    apply_request_inner(store, req)?;
    if log_index != 0 {
        store.set_raft_applier_cursor(log_index)?;
    }
    Ok(())
}

fn apply_request_inner(store: &StateStore, req: &RaftRequest) -> anyhow::Result<()> {
    match req.operation.as_str() {
        OP_UPSERT_SERVICE => {
            let spec: ServiceSpec = serde_json::from_slice(&req.payload)?;
            store.upsert_service(&spec)?;
        }
        OP_DELETE_SERVICE => {
            store.delete_service(&req.service_id)?;
        }
        OP_UPSERT_STACK => {
            let services: Vec<ServiceSpec> = serde_json::from_slice(&req.payload)?;
            store.upsert_services_atomic(&services)?;
        }
        OP_DELETE_STACK => {
            let payload: serde_json::Value = serde_json::from_slice(&req.payload)?;
            let stack_name = payload
                .get("stack_name")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| anyhow::anyhow!("delete_stack payload missing stack_name"))?;
            store.delete_stack_services(stack_name)?;
        }
        OP_SCALE => {
            let v: serde_json::Value = serde_json::from_slice(&req.payload)?;
            let replicas = v
                .get("replicas")
                .and_then(|r| r.as_u64())
                .ok_or_else(|| anyhow::anyhow!("scale payload missing replicas"))?
                as u32;
            store.update_replicas(&req.service_id, replicas)?;
        }
        OP_SET_PLACEMENTS => {
            let placements: Vec<sparrow_core::TaskPlacement> =
                serde_json::from_slice(&req.payload)?;
            store.replace_task_placements(&placements)?;
        }
        OP_SET_SECRET => {
            let v: serde_json::Value = serde_json::from_slice(&req.payload)?;
            let encrypted = v
                .get("encrypted_value")
                .and_then(|e| e.as_str())
                .ok_or_else(|| anyhow::anyhow!("set_secret payload missing encrypted_value"))?;
            store.set_secret(&req.service_id, encrypted)?;
        }
        OP_DELETE_SECRET => {
            store.delete_secret(&req.service_id)?;
        }
        OP_SET_AUTOSCALE => {
            let v: serde_json::Value = serde_json::from_slice(&req.payload)?;
            let config: AutoscalingConfig = serde_json::from_value(
                v.get("config").cloned().unwrap_or(serde_json::Value::Null),
            )?;
            let paused = v.get("paused").and_then(|p| p.as_bool()).unwrap_or(false);
            store.set_autoscale(&req.service_id, &config, paused)?;
        }
        OP_DELETE_AUTOSCALE => {
            store.delete_autoscale(&req.service_id)?;
        }
        OP_SAVE_PROXY_ROUTE => {
            let v: serde_json::Value = serde_json::from_slice(&req.payload)?;
            let domain = v
                .get("domain")
                .and_then(|d| d.as_str())
                .ok_or_else(|| anyhow::anyhow!("save_proxy_route payload missing domain"))?;
            let target_port = v
                .get("target_port")
                .and_then(|p| p.as_u64())
                .ok_or_else(|| anyhow::anyhow!("save_proxy_route payload missing target_port"))?
                as u16;
            let service_name = v
                .get("service_name")
                .and_then(|s| s.as_str())
                .unwrap_or(&req.service_id);
            let tls = v.get("tls").and_then(|t| t.as_bool()).unwrap_or(false);
            store.save_proxy_route(domain, target_port, service_name, tls)?;
        }
        OP_UPSERT_OVERLAY_PEER => {
            let peer: sparrow_core::network::OverlayPeer = serde_json::from_slice(&req.payload)?;
            store.upsert_overlay_peer(&peer)?;
        }
        OP_DELETE_OVERLAY_PEER => {
            let node_id = req.service_id.parse::<u8>()?;
            store.delete_overlay_peer(node_id)?;
        }
        OP_RESTORE_OVERLAY_PEER => {
            let peer: sparrow_core::network::OverlayPeer = serde_json::from_slice(&req.payload)?;
            store.restore_overlay_peer(&peer)?;
        }
        OP_DELETE_PROXY_ROUTE => {
            let v: serde_json::Value = serde_json::from_slice(&req.payload)?;
            let domain = v
                .get("domain")
                .and_then(|d| d.as_str())
                .ok_or_else(|| anyhow::anyhow!("delete_proxy_route payload missing domain"))?;
            store.delete_proxy_route(domain)?;
        }
        other => {
            tracing::warn!(operation = %other, service_id = %req.service_id, "applier: unknown operation, skipping");
        }
    }
    Ok(())
}

/// Drain the state machine's applied queue and mirror each entry locally.
/// Runs until the sender is dropped (node shutdown). Unknown ops and
/// poisoned payloads log and continue — the loop NEVER dies on bad data.
pub fn spawn_applier(
    store: Arc<StateStore>,
    raft: Arc<sparrow_raft::RaftCluster>,
    mut rx: tokio::sync::broadcast::Receiver<RaftRequest>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        // Replay from the durable committed-entry journal on startup. The
        // broadcast is only a wake-up signal and may legitimately lose events.
        replay_pending(&store, &raft).await;
        let mut retry = tokio::time::interval(std::time::Duration::from_secs(2));
        loop {
            tokio::select! {
                result = rx.recv() => match result {
                    Ok(_req) => replay_pending(&store, &raft).await,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                        tracing::warn!(skipped = n, "applier: lagged behind Raft notifications; replaying durable entries");
                        replay_pending(&store, &raft).await;
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                },
                _ = retry.tick() => {
                    // Also recover from transient SQLite errors when no new
                    // Raft notification arrives to wake the applier.
                    replay_pending(&store, &raft).await;
                }
            }
        }
    })
}
async fn replay_pending(store: &StateStore, raft: &sparrow_raft::RaftCluster) {
    let mut cursor = match store.raft_applier_cursor() {
        Ok(cursor) => cursor,
        Err(error) => {
            tracing::error!(%error, "applier: cannot read durable replay cursor");
            return;
        }
    };
    loop {
        let pending = match raft.applied_requests_after(cursor, 256).await {
            Ok(entries) => entries,
            Err(error) => {
                tracing::error!(%error, "applier: cannot replay durable Raft entries");
                return;
            }
        };
        if pending.is_empty() {
            return;
        }
        let Some(last_index) = pending.last().map(|(index, _)| *index) else {
            return;
        };
        if let Err(error) = replay_entries(store, pending) {
            tracing::error!(%error, "applier: durable replay stopped; will retry");
            return;
        }
        cursor = last_index;
    }
}
fn replay_entries(store: &StateStore, entries: Vec<(u64, RaftRequest)>) -> anyhow::Result<()> {
    for (index, req) in entries {
        apply_request_at(store, index, &req)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn setup() -> StateStore {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("test.db");
        let store = StateStore::new(db.to_str().unwrap()).unwrap();
        std::mem::forget(dir);
        store
    }

    fn spec(name: &str) -> ServiceSpec {
        let mut s = ServiceSpec::new(name, "nginx");
        s.desired_replicas = 2;
        s
    }

    #[test]
    fn snapshot_restore_replaces_stale_projection_and_restores_peer_revocations() {
        let store = setup();
        let stale = spec("stale");
        store.upsert_service(&stale).unwrap();
        let current = spec("current");
        let revoke = RaftRequest {
            service_id: "9".to_string(),
            operation: OP_DELETE_OVERLAY_PEER.to_string(),
            payload: Vec::new(),
        };
        let projection = vec![(15, upsert_service_request(&current)), (16, revoke)];
        apply_request(
            &store,
            &RaftRequest {
                service_id: "__snapshot__".to_string(),
                operation: OP_RESTORE_PROJECTION.to_string(),
                payload: serde_json::to_vec(&projection).unwrap(),
            },
        )
        .unwrap();
        assert!(store.get_service(&stale.id).unwrap().is_none());
        assert_eq!(store.list_services().unwrap().len(), 1);
        assert_eq!(
            store.get_service(&current.id).unwrap().unwrap().name,
            "current"
        );
        assert!(store.is_overlay_peer_revoked(9).unwrap());
    }

    #[test]
    fn failed_snapshot_restore_keeps_projection_and_cursor_unchanged() {
        let store = setup();
        let existing = spec("existing");
        store.upsert_service(&existing).unwrap();
        store.set_raft_applier_cursor(7).unwrap();

        let incoming = spec("incoming");
        let projection = vec![
            (8, upsert_service_request(&incoming)),
            (
                9,
                RaftRequest {
                    service_id: "invalid".to_string(),
                    operation: "unknown_snapshot_operation".to_string(),
                    payload: Vec::new(),
                },
            ),
        ];
        let restore = RaftRequest {
            service_id: "__snapshot__".to_string(),
            operation: OP_RESTORE_PROJECTION.to_string(),
            payload: serde_json::to_vec(&projection).unwrap(),
        };

        assert!(apply_request_at(&store, 10, &restore).is_err());
        assert_eq!(store.raft_applier_cursor().unwrap(), 7);
        assert_eq!(store.list_services().unwrap().len(), 1);
        assert!(store.get_service(&existing.id).unwrap().is_some());
        assert!(store.get_service(&incoming.id).unwrap().is_none());
    }

    #[test]
    fn snapshot_with_internal_join_state_restores_state_store_cursor_and_later_command() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("state.db");
        let store = StateStore::new(db.to_str().unwrap()).unwrap();
        let current = spec("restored");
        let projection = vec![
            (
                11,
                RaftRequest {
                    service_id: "2".into(),
                    operation: sparrow_raft::storage::JOIN_CREDENTIAL_CONSUME_OPERATION.into(),
                    payload: Vec::new(),
                },
            ),
            (
                12,
                RaftRequest {
                    service_id: "3".into(),
                    operation: sparrow_raft::storage::BEGIN_NODE_REMOVAL_OPERATION.into(),
                    payload: Vec::new(),
                },
            ),
            (
                13,
                RaftRequest {
                    service_id: "3".into(),
                    operation: sparrow_raft::storage::REVOKE_CURRENT_NODE_IDENTITIES_OPERATION
                        .into(),
                    payload: Vec::new(),
                },
            ),
            (
                14,
                RaftRequest {
                    service_id: "3".into(),
                    operation: sparrow_raft::storage::COMPLETE_NODE_REMOVAL_OPERATION.into(),
                    payload: Vec::new(),
                },
            ),
            (19, upsert_service_request(&current)),
        ];
        let restore = RaftRequest {
            service_id: "__snapshot__".into(),
            operation: OP_RESTORE_PROJECTION.into(),
            payload: serde_json::to_vec(&projection).unwrap(),
        };

        // The Raft-only admission record is recovered by the Raft state
        // machine, while the real StateStore restores only materialized app
        // state and atomically advances its snapshot cursor.
        apply_request_at(&store, 20, &restore).unwrap();
        assert_eq!(store.raft_applier_cursor().unwrap(), 20);
        assert_eq!(
            store.get_service(&current.id).unwrap().unwrap().name,
            "restored"
        );

        let later_scale = scale_request(&current.id, 7);
        apply_request_at(&store, 21, &later_scale).unwrap();
        assert_eq!(store.raft_applier_cursor().unwrap(), 21);
        assert_eq!(
            store
                .get_service(&current.id)
                .unwrap()
                .unwrap()
                .desired_replicas,
            7
        );
        drop(store);

        let reopened = StateStore::new(db.to_str().unwrap()).unwrap();
        assert_eq!(reopened.raft_applier_cursor().unwrap(), 21);
        assert_eq!(
            reopened
                .get_service(&current.id)
                .unwrap()
                .unwrap()
                .desired_replicas,
            7
        );
    }

    #[test]
    fn upsert_then_scale_then_delete_converge() {
        let store = setup();
        let s = spec("web");
        apply_request(&store, &upsert_service_request(&s)).unwrap();
        assert_eq!(
            store.get_service(&s.id).unwrap().unwrap().desired_replicas,
            2
        );
        // Replay is idempotent.
        apply_request(&store, &upsert_service_request(&s)).unwrap();
        apply_request(&store, &scale_request(&s.id, 5)).unwrap();
        assert_eq!(
            store.get_service(&s.id).unwrap().unwrap().desired_replicas,
            5
        );
        apply_request(
            &store,
            &request(&s.id, OP_DELETE_SERVICE, serde_json::Value::Null),
        )
        .unwrap();
        assert!(store.get_service(&s.id).unwrap().is_none());
    }

    #[test]
    fn stack_commands_apply_as_single_raft_operations() {
        let store = setup();
        let mut web = spec("demo_web");
        web.labels
            .insert("sparrow.stack".to_string(), "demo".to_string());
        let mut db = spec("demo_db");
        db.labels
            .insert("sparrow.stack".to_string(), "demo".to_string());
        apply_request(
            &store,
            &request("demo", OP_UPSERT_STACK, serde_json::json!([web, db])),
        )
        .unwrap();
        assert_eq!(store.list_services().unwrap().len(), 2);
        assert_eq!(
            store
                .get_service("demo_web")
                .unwrap()
                .unwrap()
                .labels
                .get("sparrow.stack")
                .map(String::as_str),
            Some("demo")
        );

        apply_request(
            &store,
            &request(
                "demo",
                OP_DELETE_STACK,
                serde_json::json!({ "stack_name": "demo" }),
            ),
        )
        .unwrap();
        assert!(store.list_services().unwrap().is_empty());
    }

    #[test]
    fn secret_and_autoscale_roundtrip() {
        let store = setup();
        let s = spec("api");
        store.upsert_service(&s).unwrap();
        apply_request(
            &store,
            &request(
                "tok/name",
                OP_SET_SECRET,
                serde_json::json!({ "encrypted_value": "enc123" }),
            ),
        )
        .unwrap();
        assert_eq!(
            store.get_secret("tok/name").unwrap().as_deref(),
            Some("enc123")
        );
        let cfg = AutoscalingConfig {
            min_replicas: 1,
            max_replicas: 4,
            cpu_target_percent: Some(70.0),
            memory_target_percent: None,
            cooldown_seconds: 30,
        };
        apply_request(
            &store,
            &request(
                &s.id,
                OP_SET_AUTOSCALE,
                serde_json::json!({ "config": cfg, "paused": false }),
            ),
        )
        .unwrap();
        let (got, paused) = store.get_autoscale(&s.id).unwrap().unwrap();
        assert_eq!(got.max_replicas, 4);
        assert!(!paused);
    }

    #[test]
    fn placements_are_materialized_from_committed_raft_request() {
        let store = setup();
        let service = spec("placed-service");
        store.create_service(&service).unwrap();
        let placement = sparrow_core::TaskPlacement {
            service_id: service.id.clone(),
            replica_seq: 1,
            node_id: 4,
        };
        let req = request("", OP_SET_PLACEMENTS, serde_json::json!([placement]));

        apply_request(&store, &req).unwrap();
        assert_eq!(store.task_placements_for_node(4).unwrap().len(), 1);
        assert!(store.task_placements_for_node(3).unwrap().is_empty());
    }

    #[test]
    fn unknown_op_skips_without_error() {
        let store = setup();
        apply_request(&store, &request("x", "frobnicate", serde_json::Value::Null)).unwrap();
    }

    #[test]
    fn overlay_peer_metadata_is_applied_from_raft_request() {
        let store = setup();
        let peer = sparrow_core::network::OverlayPeer {
            node_id: 3,
            public_key: "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=".into(),
            endpoint: "node3.example:51820".into(),
        };
        let upsert_request = request(
            "3",
            OP_UPSERT_OVERLAY_PEER,
            serde_json::to_value(&peer).unwrap(),
        );
        apply_request(&store, &upsert_request).unwrap();
        assert_eq!(store.list_overlay_peers().unwrap(), vec![peer.clone()]);
        apply_request(
            &store,
            &request("3", OP_DELETE_OVERLAY_PEER, serde_json::Value::Null),
        )
        .unwrap();
        assert!(store.list_overlay_peers().unwrap().is_empty());
        // A delayed self-announcement cannot resurrect the committed tombstone.
        apply_request(
            &store,
            &request(
                "3",
                OP_UPSERT_OVERLAY_PEER,
                serde_json::to_value(&peer).unwrap(),
            ),
        )
        .unwrap();
        assert!(store.list_overlay_peers().unwrap().is_empty());
        apply_request(
            &store,
            &request(
                "3",
                OP_RESTORE_OVERLAY_PEER,
                serde_json::to_value(&peer).unwrap(),
            ),
        )
        .unwrap();
        assert_eq!(store.list_overlay_peers().unwrap(), vec![peer]);
    }
    #[test]
    fn durable_replay_recovers_more_than_broadcast_capacity_and_is_idempotent() {
        let store = setup();
        let entries = (1..=300)
            .map(|index| {
                let service = spec(&format!("replay-{index}"));
                (index, upsert_service_request(&service))
            })
            .collect::<Vec<_>>();
        replay_entries(&store, entries.clone()).unwrap();
        assert_eq!(store.raft_applier_cursor().unwrap(), 300);
        assert_eq!(store.list_services().unwrap().len(), 300);
        replay_entries(&store, entries).unwrap();
        assert_eq!(store.raft_applier_cursor().unwrap(), 300);
        assert_eq!(store.list_services().unwrap().len(), 300);
    }
    #[test]
    fn replay_does_not_advance_cursor_when_projection_apply_fails() {
        let store = setup();
        let bad = request("node-x", OP_DELETE_OVERLAY_PEER, serde_json::Value::Null);
        assert!(replay_entries(&store, vec![(9, bad)]).is_err());
        assert_eq!(store.raft_applier_cursor().unwrap(), 0);
    }
}
