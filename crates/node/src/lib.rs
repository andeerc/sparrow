//! Distributed placement and local desired-state reconciliation.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use sparrow_core::state::StateStore;
use sparrow_podman::{ManagedContainer, PodmanRuntime};
use sparrow_proto::{ServiceSpec, TaskPlacement};
use sparrow_raft::{RaftCluster, RaftRequest};

const OP_SET_PLACEMENTS: &str = "set_placements";

#[async_trait]
pub trait ContainerDriver: Send + Sync {
    async fn list_managed(&self, node_id: u64) -> anyhow::Result<Vec<ManagedContainer>>;
    async fn remove(&self, name: &str) -> anyhow::Result<()>;
    async fn start_replica(
        &self,
        service: &ServiceSpec,
        node_id: u64,
        replica_seq: u32,
    ) -> anyhow::Result<()>;
}

#[async_trait]
impl ContainerDriver for PodmanRuntime {
    async fn list_managed(&self, node_id: u64) -> anyhow::Result<Vec<ManagedContainer>> {
        self.list_managed_containers(node_id).await
    }

    async fn remove(&self, name: &str) -> anyhow::Result<()> {
        self.remove_container(name).await
    }

    async fn start_replica(
        &self,
        service: &ServiceSpec,
        node_id: u64,
        replica_seq: u32,
    ) -> anyhow::Result<()> {
        let name = format!("{}-{replica_seq}", service.name);
        let env: Vec<_> = service
            .env
            .iter()
            .map(|entry| (entry.key.clone(), entry.value.clone()))
            .collect();
        let mut labels = service.labels.clone();
        labels.insert("sparrow.managed-by".into(), "sparrow".into());
        labels.insert("sparrow.service-id".into(), service.id.clone());
        labels.insert("sparrow.node-id".into(), node_id.to_string());
        labels.insert("sparrow.replica".into(), replica_seq.to_string());
        labels.insert("sparrow.service".into(), service.name.clone());
        self.run_container(
            &name,
            &service.image,
            &service.ports,
            &env,
            &labels,
            &service.volumes,
            &service.networks,
        )
        .await?;
        Ok(())
    }
}

#[async_trait]
pub trait ClusterScheduler: Send + Sync {
    async fn leader_id(&self) -> Option<u64>;
    async fn healthy_node_ids(&self) -> Vec<u64>;
    async fn commit_placements(&self, placements: &[TaskPlacement]) -> anyhow::Result<()>;
}

#[async_trait]
impl ClusterScheduler for RaftCluster {
    async fn leader_id(&self) -> Option<u64> {
        self.current_leader().await
    }

    async fn healthy_node_ids(&self) -> Vec<u64> {
        RaftCluster::healthy_node_ids(self).await
    }

    async fn commit_placements(&self, placements: &[TaskPlacement]) -> anyhow::Result<()> {
        let req = RaftRequest {
            service_id: String::new(),
            operation: OP_SET_PLACEMENTS.to_string(),
            payload: serde_json::to_vec(placements)?,
        };
        self.propose(req).await?;
        Ok(())
    }
}

/// Plan placements with least-loaded assignment. Existing healthy assignments
/// are retained to avoid moving replicas on every scheduler pass.
pub fn plan_placements(
    services: &[ServiceSpec],
    healthy_nodes: &[u64],
    current: &[TaskPlacement],
) -> Vec<TaskPlacement> {
    let nodes: Vec<u64> = healthy_nodes
        .iter()
        .copied()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    if nodes.is_empty() {
        return Vec::new();
    }

    let node_set: HashSet<_> = nodes.iter().copied().collect();
    let service_map: HashMap<_, _> = services.iter().map(|s| (s.id.as_str(), s)).collect();
    let mut retained = BTreeMap::new();
    let mut load: HashMap<u64, usize> = nodes.iter().map(|id| (*id, 0)).collect();
    for placement in current {
        let Some(service) = service_map.get(placement.service_id.as_str()) else {
            continue;
        };
        if placement.replica_seq == 0
            || placement.replica_seq > service.desired_replicas
            || !node_set.contains(&placement.node_id)
        {
            continue;
        }
        let key = (placement.service_id.clone(), placement.replica_seq);
        if retained.contains_key(&key) {
            continue;
        }
        retained.insert(key, placement.node_id);
        *load.entry(placement.node_id).or_default() += 1;
    }

    let mut result = Vec::new();
    for service in services {
        for replica_seq in 1..=service.desired_replicas {
            let key = (service.id.clone(), replica_seq);
            let node_id = if let Some(node_id) = retained.get(&key) {
                *node_id
            } else {
                let node_id = nodes
                    .iter()
                    .copied()
                    .min_by_key(|id| (load.get(id).copied().unwrap_or(0), *id))
                    .expect("nodes was checked non-empty");
                *load.entry(node_id).or_default() += 1;
                node_id
            };
            result.push(TaskPlacement {
                service_id: service.id.clone(),
                replica_seq,
                node_id,
            });
        }
    }
    result.sort();
    result
}

/// Reconcile one node against the Raft-materialized desired state.
pub async fn reconcile_once(
    store: &StateStore,
    runtime: &dyn ContainerDriver,
    node_id: u64,
) -> anyhow::Result<()> {
    let services: HashMap<_, _> = store
        .list_services()?
        .into_iter()
        .map(|service| (service.id.clone(), service))
        .collect();
    let placements = store.task_placements_for_node(node_id)?;
    let desired: BTreeMap<_, _> = placements
        .into_iter()
        .filter_map(|placement| {
            let service = services.get(&placement.service_id)?;
            (placement.replica_seq > 0 && placement.replica_seq <= service.desired_replicas).then(
                || {
                    (
                        (placement.service_id, placement.replica_seq),
                        service.clone(),
                    )
                },
            )
        })
        .collect();
    let desired_names: HashSet<_> = desired
        .iter()
        .map(|((_, seq), service)| format!("{}-{seq}", service.name))
        .collect();
    let actual = runtime.list_managed(node_id).await?;
    let mut running = HashSet::new();

    for container in actual {
        if !desired_names.contains(&container.name) || !container.running {
            runtime.remove(&container.name).await?;
        } else {
            running.insert(container.name);
        }
    }

    for ((_, replica_seq), service) in desired {
        let name = format!("{}-{replica_seq}", service.name);
        if !running.contains(&name) {
            runtime
                .start_replica(&service, node_id, replica_seq)
                .await?;
        }
    }
    Ok(())
}

/// One leader pass. The Raft operation is committed only when placements change.
pub async fn schedule_once<C: ClusterScheduler>(
    store: &StateStore,
    cluster: &C,
    local_node_id: u64,
) -> anyhow::Result<bool> {
    if cluster.leader_id().await != Some(local_node_id) {
        return Ok(false);
    }
    let nodes = cluster.healthy_node_ids().await;
    if nodes.is_empty() {
        return Ok(false);
    }
    let desired = plan_placements(
        &store.list_services()?,
        &nodes,
        &store.list_task_placements()?,
    );
    if desired == store.list_task_placements()? {
        return Ok(false);
    }
    cluster.commit_placements(&desired).await?;
    Ok(true)
}

pub fn spawn_reconciler(
    store: Arc<StateStore>,
    runtime: Arc<dyn ContainerDriver>,
    node_id: u64,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        loop {
            interval.tick().await;
            if let Err(error) = reconcile_once(&store, runtime.as_ref(), node_id).await {
                tracing::warn!(node_id, %error, "node reconciler pass failed; will retry");
            }
        }
    })
}

pub fn spawn_scheduler(
    store: Arc<StateStore>,
    cluster: Arc<RaftCluster>,
) -> tokio::task::JoinHandle<()> {
    let local_node_id = cluster.node_id;
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        loop {
            interval.tick().await;
            if let Err(error) = schedule_once(&store, cluster.as_ref(), local_node_id).await {
                tracing::warn!(node_id = local_node_id, %error, "scheduler pass failed; will retry");
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use sparrow_proto::ServiceSpec;
    use std::sync::Mutex;

    #[derive(Default)]
    struct FakeRuntime {
        containers: Mutex<HashMap<String, ManagedContainer>>,
        starts: Mutex<Vec<String>>,
        removals: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl ContainerDriver for FakeRuntime {
        async fn list_managed(&self, _node_id: u64) -> anyhow::Result<Vec<ManagedContainer>> {
            Ok(self.containers.lock().unwrap().values().cloned().collect())
        }
        async fn remove(&self, name: &str) -> anyhow::Result<()> {
            self.removals.lock().unwrap().push(name.to_string());
            self.containers.lock().unwrap().remove(name);
            Ok(())
        }
        async fn start_replica(
            &self,
            service: &ServiceSpec,
            _node_id: u64,
            seq: u32,
        ) -> anyhow::Result<()> {
            let name = format!("{}-{seq}", service.name);
            self.starts.lock().unwrap().push(name.clone());
            self.containers.lock().unwrap().insert(
                name.clone(),
                ManagedContainer {
                    id: name.clone(),
                    name,
                    service_id: service.id.clone(),
                    replica_seq: seq,
                    image: service.image.clone(),
                    running: true,
                },
            );
            Ok(())
        }
    }

    fn setup() -> (tempfile::TempDir, StateStore, ServiceSpec) {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("state.db");
        let store = StateStore::new(db.to_str().unwrap()).unwrap();
        let mut service = ServiceSpec::new("web", "nginx");
        service.desired_replicas = 1;
        store.create_service(&service).unwrap();
        (dir, store, service)
    }

    #[test]
    fn least_allocated_placement_spreads_and_retains_healthy_tasks() {
        let mut a = ServiceSpec::new("a", "nginx");
        a.desired_replicas = 3;
        let current = vec![TaskPlacement {
            service_id: a.id.clone(),
            replica_seq: 1,
            node_id: 2,
        }];
        let plan = plan_placements(&[a.clone()], &[3, 2], &current);
        assert_eq!(plan[0].node_id, 2);
        assert_eq!(
            plan.iter().map(|p| p.node_id).collect::<HashSet<_>>().len(),
            2
        );
    }

    #[tokio::test]
    async fn reconciler_recovers_crash_and_removes_stale_assignments() {
        let (_dir, store, service) = setup();
        store
            .replace_task_placements(&[TaskPlacement {
                service_id: service.id.clone(),
                replica_seq: 1,
                node_id: 7,
            }])
            .unwrap();
        let runtime = FakeRuntime::default();
        reconcile_once(&store, &runtime, 7).await.unwrap();
        assert_eq!(runtime.starts.lock().unwrap().len(), 1);
        let name = format!("{}-1", service.name);
        runtime
            .containers
            .lock()
            .unwrap()
            .get_mut(&name)
            .unwrap()
            .running = false;
        reconcile_once(&store, &runtime, 7).await.unwrap();
        assert_eq!(runtime.starts.lock().unwrap().len(), 2);
        store.replace_task_placements(&[]).unwrap();
        reconcile_once(&store, &runtime, 7).await.unwrap();
        assert!(runtime.containers.lock().unwrap().is_empty());
    }

    struct FakeCluster {
        leader: u64,
        nodes: Vec<u64>,
        store: Arc<StateStore>,
    }
    #[async_trait]
    impl ClusterScheduler for FakeCluster {
        async fn leader_id(&self) -> Option<u64> {
            Some(self.leader)
        }
        async fn healthy_node_ids(&self) -> Vec<u64> {
            self.nodes.clone()
        }
        async fn commit_placements(&self, p: &[TaskPlacement]) -> anyhow::Result<()> {
            self.store.replace_task_placements(p)?;
            Ok(())
        }
    }

    #[tokio::test]
    async fn scheduler_commits_only_from_leader_and_persists_placement() {
        let (_dir, store, _service) = setup();
        let store = Arc::new(store);
        let follower = FakeCluster {
            leader: 2,
            nodes: vec![1, 2],
            store: store.clone(),
        };
        assert!(!schedule_once(&store, &follower, 1).await.unwrap());
        let leader = FakeCluster {
            leader: 1,
            nodes: vec![1, 2],
            store: store.clone(),
        };
        assert!(schedule_once(&store, &leader, 1).await.unwrap());
        assert_eq!(store.list_task_placements().unwrap().len(), 1);
        assert!(!schedule_once(&store, &leader, 1).await.unwrap());
    }
}
