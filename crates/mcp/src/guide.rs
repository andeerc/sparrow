//! Actionable operating guides exposed to MCP clients.

pub const GUIDE_TOPICS: &[&str] = &[
    "overview",
    "architecture",
    "stack_deploy",
    "cluster_ops",
    "monitoring",
    "troubleshooting",
    "manifest_syntax",
];

const SUMMARY: &str = r#"Sparrow is a lightweight container orchestrator built on Podman and Raft. Use `sparrow_get_guide` with one topic for an actionable procedure. Available topics: overview, architecture, stack_deploy, cluster_ops, monitoring, troubleshooting, manifest_syntax. Read the relevant guide before changing cluster state; inspect health and placements before attempting remediation."#;

pub fn get_guide(topic: Option<&str>) -> Result<(String, &'static str), String> {
    let topic = topic.unwrap_or("summary");
    let guide = match topic {
        "summary" => SUMMARY,
        "overview" => {
            r#"# Sparrow overview
Purpose: run container workloads across small clusters without Kubernetes complexity. Sparrow orchestrates Podman containers and replicates desired state with Raft. It is designed as a lightweight alternative to Docker Swarm/Nomad for small teams, VPS and edge deployments.
Operating model: services express desired state; the Raft leader schedules replicas; every worker reconciles its assigned replicas against its local Podman runtime. Do not assume a container is remote-controllable through the local Podman socket.
Safe agent flow: 1) call `sparrow_cluster_health`; 2) inspect affected replicas with `sparrow_inspect_placements`; 3) read `sparrow_get_guide` for the operation; 4) propose or perform one explicit change; 5) inspect health and placements again."#
        }
        "architecture" => {
            r#"# Architecture and roles
Control plane: Raft stores replicated service and placement state; the elected leader runs scheduling. Worker nodes host an API, an mTLS Raft listener and a Podman runtime. Scheduler and reconciler loops converge desired placement to local containers.
Roles: leader = propose replicated changes and schedule; worker = replicate state and reconcile only its placements. Raft membership and runtime health are different signals: use cluster health for both and do not infer remote container status from local Podman.
Ports in the testbed defaults: API 7443, Raft mTLS 7444, proxy 7445. Use configured addresses and never expose Raft mTLS publicly without network controls."#
        }
        "stack_deploy" => {
            r#"# Deploy a stack
Use `sparrow stack deploy -c sparrow.yml <stack_name>`. The command validates the manifest and submits the stack as a cluster operation. Services receive names `<stack_name>_<service_name>` and the reserved label `sparrow.stack=<stack_name>`.
After deploy, call `sparrow_cluster_health` and `sparrow_inspect_placements`; allow scheduler/reconciler intervals before diagnosing missing containers. Remove a stack with `sparrow stack rm <stack_name>`; list stacks with `sparrow stack ls`.
For HTTP ingress, set `sparrow.http.host` and optionally `sparrow.http.port`. Select `sparrow.http.balance=round_robin` (default) or `least_workload`. `least_workload` uses each healthy node's number of scheduled placements as a lightweight load estimate; it is not a CPU or memory measurement. Set `sparrow.http.preferred-node` to a node ID or advertised hostname/IP; a comma-separated list defines preference order. The first preferred node with a healthy backend is used, then the selected balancing policy applies among its matching backends. If none of the preferred nodes is healthy, routing falls back to all healthy backends.
Do not use fixed host ports for multiple replicas: every replica would try to bind the same host port. Use a single replica or a proxy route."#
        }
        "cluster_ops" => {
            r#"# Cluster operations
Initialize the first node with `sparrow cluster init --name <cluster> --listen <api-bind> --advertise <raft-host:port>`. Join workers with `sparrow cluster join <leader-host:raft-port> --listen <worker-host:raft-port> --token <join-token>`.
Keep each daemon running. Check `sparrow_cluster_health` for leader, membership, healthy nodes and alerts. A Raft quorum is a majority of voting members; never force-remove nodes based only on a missed heartbeat. After a node failure, wait for Raft health detection and scheduler reconciliation, then verify placements and active replicas."#
        }
        "monitoring" => {
            r#"# Monitoring
1) Call `sparrow_cluster_health` for leader, known/healthy nodes, desired counts and drift alerts.
2) Call `sparrow_inspect_placements` for service allocations and local container observations (node, ID, image, running state). Remote runtime observations may be unavailable; `unobserved` is not equivalent to stopped.
3) Call `sparrow_service_logs` with `name` and optional `replica`/`tail` for local Podman logs.
Do not claim a remote replica is active unless a remote runtime observation is present. Recheck after one reconciliation interval."#
        }
        "troubleshooting" => {
            r#"# Troubleshooting
Replica missing or drift alert: inspect health and placements first; distinguish unhealthy Raft node, pending placement and local container failure. Check `sparrow_service_logs` on the node that hosts the replica.
Image error: verify the image name/tag and registry access on the worker; logs alone may not include pull errors, so inspect daemon logs too.
Port error: check for host-port collisions; multiple replicas cannot bind the same published host port.
Network partition: compare known and healthy Raft nodes, preserve quorum, and do not repeatedly redeploy. Restore connectivity, then wait for reconciliation and verify placements."#
        }
        "manifest_syntax" => {
            r#"# Manifest subset
Accepted structure: top-level `services`; each service requires `image` and may set `replicas` or `deploy.replicas` (default 1), `ports`, `environment`, and `labels`.
```yaml
services:
  web:
    image: nginx:alpine
    deploy:
      replicas: 3
    ports: []
    environment:
      MODE: production
    labels:
      team: platform
      sparrow.http.host: app.example.com
      sparrow.http.balance: least_workload
      sparrow.http.preferred-node: "1,node-2"
```
`environment` may be a mapping or `KEY=value` list. Ports use `HOST:CONTAINER` strings. Use no published ports for horizontally replicated services. Sparrow adds the reserved `sparrow.stack` label during stack deploy. For ingress policy labels, see `stack_deploy`."#
        }
        _ => {
            return Err(format!(
                "Unknown guide topic '{topic}'. Available topics: {}",
                GUIDE_TOPICS.join(", ")
            ))
        }
    };
    Ok((topic.to_string(), guide))
}

#[cfg(test)]
mod tests {
    use super::{get_guide, GUIDE_TOPICS};

    #[test]
    fn returns_summary_when_topic_is_omitted() {
        let (topic, content) = get_guide(None).unwrap();
        assert_eq!(topic, "summary");
        assert!(content.contains("Available topics"));
    }

    #[test]
    fn returns_actionable_content_for_each_topic() {
        for topic in GUIDE_TOPICS {
            let (returned_topic, content) = get_guide(Some(topic)).unwrap();
            assert_eq!(returned_topic, *topic);
            assert!(!content.is_empty());
        }
    }

    #[test]
    fn rejects_unknown_topics_with_supported_values() {
        let error = get_guide(Some("unknown")).unwrap_err();
        assert!(error.contains("overview"));
        assert!(error.contains("manifest_syntax"));
    }
}
