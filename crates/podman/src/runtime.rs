use std::collections::HashMap;

use sparrow_proto::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedContainer {
    pub id: String,
    pub name: String,
    pub service_id: String,
    pub replica_seq: u32,
    pub image: String,
    pub running: bool,
}

/// Abstraction over container runtime (Podman CLI).
/// In Fase 1 this will have full Podman command execution.
pub struct PodmanRuntime {
    rootless: bool,
    socket_path: Option<String>,
    default_network: Option<String>,
}

impl PodmanRuntime {
    pub fn new(rootless: bool) -> Self {
        Self {
            rootless,
            socket_path: None,
            default_network: None,
        }
    }

    pub fn with_socket(mut self, path: &str) -> Self {
        self.socket_path = Some(path.to_string());
        self
    }

    /// Attach managed containers to an additional daemon-managed network.
    pub fn with_default_network(mut self, network: Option<&str>) -> Self {
        self.default_network = network.map(str::to_owned);
        self
    }

    /// Check if Podman is available
    pub async fn check_available(&self) -> anyhow::Result<bool> {
        let output = tokio::process::Command::new("podman")
            .arg("--version")
            .output()
            .await?;

        Ok(output.status.success())
    }

    /// Run a container
    #[allow(clippy::too_many_arguments)]
    pub async fn run_container(
        &self,
        name: &str,
        image: &str,
        ports: &[PortMapping],
        env: &[(String, String)],
        labels: &HashMap<String, String>,
        volumes: &[VolumeMount],
        networks: &[String],
    ) -> anyhow::Result<String> {
        let image = ensure_registry(image);
        let mut cmd = tokio::process::Command::new("podman");

        if self.rootless {
            // Rootless is default behavior
        }

        cmd.arg("run").arg("-d").arg("--name").arg(name);

        for label in build_podman_labels(name, labels) {
            cmd.arg("--label").arg(label);
        }

        for port in ports {
            cmd.arg("-p").arg(format!(
                "{}:{}/{}",
                port.published,
                port.target,
                match port.protocol {
                    Protocol::Tcp => "tcp",
                    Protocol::Udp => "udp",
                }
            ));
        }

        for (k, v) in env {
            cmd.arg("-e").arg(format!("{}={}", k, v));
        }

        for vol in volumes {
            let mode = if vol.read_only { ":ro" } else { "" };
            cmd.arg("-v")
                .arg(format!("{}:{}{}", vol.source, vol.target, mode));
        }

        for net in container_networks(networks, self.default_network.as_deref()) {
            cmd.arg("--network").arg(net);
        }

        cmd.arg("--restart").arg(match name.contains("test") {
            true => "no",
            false => "always",
        });

        cmd.arg(image);

        let output = cmd.output().await?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(anyhow::anyhow!("Podman run failed: {}", stderr));
        }

        let container_id = String::from_utf8_lossy(&output.stdout).trim().to_string();
        Ok(container_id)
    }

    /// Stop and remove a container
    pub async fn remove_container(&self, name: &str) -> anyhow::Result<()> {
        let output = tokio::process::Command::new("podman")
            .args(["rm", "-f", name])
            .output()
            .await?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            if !stderr.contains("no such container") {
                return Err(anyhow::anyhow!("Podman rm failed: {}", stderr));
            }
        }

        Ok(())
    }

    /// Get container logs (non-following, returns all lines)
    pub async fn logs(&self, name: &str, tail: u32) -> anyhow::Result<Vec<String>> {
        let output = tokio::process::Command::new("podman")
            .args(["logs", "--tail", &tail.to_string(), name])
            .output()
            .await?;

        if !output.status.success() {
            return Ok(vec![]);
        }

        let logs = String::from_utf8_lossy(&output.stdout);
        Ok(logs.lines().map(|l| l.to_string()).collect())
    }

    /// Stream container logs in real-time (follow mode).
    /// Spawns podman logs --follow and sends each line through the sender.
    /// Caller should cancel via the child handle when done.
    pub async fn logs_follow(
        &self,
        name: &str,
        tail: u32,
        tx: tokio::sync::mpsc::UnboundedSender<String>,
    ) -> anyhow::Result<tokio::process::Child> {
        let mut child = tokio::process::Command::new("podman")
            .args(["logs", "--follow", "--tail", &tail.to_string(), name])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()?;

        let stdout = child.stdout.take().unwrap();
        let stderr = child.stderr.take().unwrap();

        // Read stdout
        let tx1 = tx.clone();
        tokio::spawn(async move {
            let reader = tokio::io::BufReader::new(stdout);
            use tokio::io::AsyncBufReadExt;
            let mut lines = reader.lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if tx1.send(line).is_err() {
                    break;
                }
            }
        });

        // Read stderr
        tokio::spawn(async move {
            let reader = tokio::io::BufReader::new(stderr);
            use tokio::io::AsyncBufReadExt;
            let mut lines = reader.lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if tx.send(format!("[stderr] {line}")).is_err() {
                    break;
                }
            }
        });

        Ok(child)
    }

    /// Inspect container status
    pub async fn inspect_container(&self, name: &str) -> anyhow::Result<ContainerStatus> {
        let output = tokio::process::Command::new("podman")
            .args(["inspect", name])
            .output()
            .await?;

        if !output.status.success() {
            return Err(anyhow::anyhow!("Container '{}' not found", name));
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        let inspect: serde_json::Value = serde_json::from_str(&stdout)?;

        let state = inspect[0]["State"]["Status"].as_str().unwrap_or("unknown");

        let container_state = match state {
            "running" => ContainerState::Running,
            "exited" => ContainerState::Exited,
            "paused" => ContainerState::Paused,
            "created" => ContainerState::Created,
            _ => ContainerState::Unknown,
        };

        Ok(ContainerStatus {
            id: inspect[0]["Id"].as_str().unwrap_or("").to_string(),
            service_id: String::new(),
            node_id: String::new(),
            name: name.to_string(),
            image: inspect[0]["Config"]["Image"]
                .as_str()
                .unwrap_or("")
                .to_string(),
            state: container_state,
            exit_code: inspect[0]["State"]["ExitCode"].as_i64().map(|c| c as i32),
            cpu_percent: None,
            mem_bytes: None,
            started_at: None,
            ip_address: inspect[0]["NetworkSettings"]["IPAddress"]
                .as_str()
                .map(|s| s.to_string()),
        })
    }

    /// List containers for a service
    pub async fn list_containers(
        &self,
        service_name: &str,
    ) -> anyhow::Result<Vec<ContainerStatus>> {
        let output = tokio::process::Command::new("podman")
            .args([
                "ps",
                "-a",
                "--filter",
                &format!("label=sparrow.service={}", service_name),
                "--format",
                "{{.Names}}\t{{.Status}}\t{{.Image}}\t{{.Ports}}",
            ])
            .output()
            .await?;

        if !output.status.success() {
            return Ok(vec![]);
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        let mut containers = vec![];

        for line in stdout.lines() {
            if line.trim().is_empty() {
                continue;
            }
            let parts: Vec<&str> = line.split('\t').collect();
            if parts.len() >= 2 {
                let state = if parts[1].starts_with("Up") {
                    ContainerState::Running
                } else if parts[1].starts_with("Exited") {
                    ContainerState::Exited
                } else {
                    ContainerState::Unknown
                };

                containers.push(ContainerStatus {
                    id: parts[0].to_string(),
                    service_id: service_name.to_string(),
                    node_id: String::new(),
                    name: parts[0].to_string(),
                    image: parts.get(2).unwrap_or(&"").to_string(),
                    state,
                    exit_code: None,
                    cpu_percent: None,
                    mem_bytes: None,
                    started_at: None,
                    ip_address: None,
                });
            }
        }

        Ok(containers)
    }

    /// List containers owned by the distributed reconciler on one node.
    pub async fn list_managed_containers(
        &self,
        node_id: u64,
    ) -> anyhow::Result<Vec<ManagedContainer>> {
        let node_label = format!("label=sparrow.node-id={node_id}");
        let output = tokio::process::Command::new("podman")
            .args([
                "ps",
                "-a",
                "--filter",
                "label=sparrow.managed-by=sparrow",
                "--filter",
                node_label.as_str(),
                "--format",
                "{{.ID}}\t{{.Names}}\t{{index .Labels \"sparrow.service-id\"}}\t{{index .Labels \"sparrow.replica\"}}\t{{.Image}}\t{{.Status}}",
            ])
            .output()
            .await?;

        if !output.status.success() {
            anyhow::bail!(
                "podman ps failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        Ok(parse_managed_containers(&stdout))
    }

    /// Get stats (CPU, memory) for a container.
    /// Returns `(cpu_percent, mem_used_bytes, mem_limit_bytes)`.
    pub async fn stats(&self, name: &str) -> anyhow::Result<(f64, u64, u64)> {
        let output = tokio::process::Command::new("podman")
            .args([
                "stats",
                "--no-stream",
                "--format",
                "{{.CPUPerc}}\t{{.MemUsage}}",
                name,
            ])
            .output()
            .await?;

        if !output.status.success() {
            return Ok((0.0, 0, 0));
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        let parts: Vec<&str> = stdout.trim().split('\t').collect();

        let cpu = parts
            .first()
            .and_then(|s| s.trim_end_matches('%').parse::<f64>().ok())
            .unwrap_or(0.0);

        // MemUsage format: "123.4MB / 1.0GB" (used / limit).
        let (mem_used, mem_limit) = parts.get(1).map(|s| parse_mem_usage(s)).unwrap_or((0, 0));

        Ok((cpu, mem_used, mem_limit))
    }

    /// Get the internal IP address of a running container via podman inspect.
    pub async fn inspect_ip(&self, name: &str) -> Option<String> {
        let output = tokio::process::Command::new("podman")
            .args([
                "inspect",
                "--format",
                "{{.NetworkSettings.IPAddress}}",
                name,
            ])
            .output()
            .await
            .ok()?;
        if !output.status.success() {
            return None;
        }
        let ip = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if ip.is_empty() || ip == "<nil>" {
            None
        } else {
            Some(ip)
        }
    }
}

fn container_networks<'a>(
    networks: &'a [String],
    default_network: Option<&'a str>,
) -> Vec<&'a str> {
    let mut selected: Vec<&str> = networks.iter().map(String::as_str).collect();
    if let Some(default) = default_network {
        if !selected.contains(&default) {
            selected.push(default);
        }
    }
    selected
}

/// Parse the tab-separated output returned by `list_managed_containers`.
fn parse_managed_containers(output: &str) -> Vec<ManagedContainer> {
    output
        .lines()
        .filter_map(|line| {
            let parts: Vec<_> = line.split('\t').collect();
            if parts.len() < 6 || parts[0].is_empty() || parts[1].is_empty() || parts[2].is_empty()
            {
                return None;
            }
            let replica_seq = parts[3].parse().ok()?;
            Some(ManagedContainer {
                id: parts[0].to_string(),
                name: parts[1].to_string(),
                service_id: parts[2].to_string(),
                replica_seq,
                image: parts[4].to_string(),
                running: parts[5].starts_with("Up"),
            })
        })
        .collect()
}

/// Parse `podman stats` MemUsage (`"123.4MB / 1.0GB"`) into
/// `(used_bytes, limit_bytes)`. Missing/unknown sides become 0.
fn parse_mem_usage(s: &str) -> (u64, u64) {
    let mut sides = s.split('/');
    let used = sides.next().and_then(parse_sized).unwrap_or(0);
    let limit = sides.next().and_then(parse_sized).unwrap_or(0);
    (used, limit)
}

fn parse_sized(s: &str) -> Option<u64> {
    let (num, unit) = parse_number_unit(s.trim())?;

    let bytes = match unit.as_str() {
        "B" => num as u64,
        "KiB" | "KB" | "K" => (num * 1024.0) as u64,
        "MiB" | "MB" | "M" => (num * 1024.0 * 1024.0) as u64,
        "GiB" | "GB" | "G" => (num * 1024.0 * 1024.0 * 1024.0) as u64,
        _ => return None,
    };

    Some(bytes)
}

fn parse_number_unit(s: &str) -> Option<(f64, String)> {
    let s = s.trim();
    let num_end = s
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(s.len());
    let num: f64 = s[..num_end].parse().ok()?;
    let unit = s[num_end..].trim().to_string();
    Some((num, unit))
}

fn build_podman_labels(name: &str, labels: &HashMap<String, String>) -> Vec<String> {
    let has_service_label = labels
        .keys()
        .any(|key| podman_label_name(key) == "sparrow.service");
    let mut podman_labels =
        Vec::with_capacity(labels.len() + if has_service_label { 0 } else { 1 });

    if !has_service_label {
        let service_name = name.split('-').next().unwrap_or(name);
        podman_labels.push(format!("sparrow.service={service_name}"));
    }

    podman_labels.extend(
        labels
            .iter()
            .map(|(key, value)| format!("{}={value}", podman_label_name(key))),
    );
    podman_labels
}

fn podman_label_name(key: &str) -> String {
    if key.starts_with("sparrow.") {
        key.to_string()
    } else {
        format!("sparrow.{key}")
    }
}

#[cfg(test)]
mod label_tests {
    use std::collections::HashMap;

    use super::{build_podman_labels, container_networks, parse_managed_containers};

    #[test]
    fn adds_default_overlay_network_without_duplicate_attachment() {
        let declared = vec!["backend-net".to_string(), "sparrow-overlay".to_string()];
        assert_eq!(
            container_networks(&declared, Some("sparrow-overlay")),
            vec!["backend-net", "sparrow-overlay"]
        );
        assert_eq!(
            container_networks(&["backend-net".to_string()], Some("sparrow-overlay")),
            vec!["backend-net", "sparrow-overlay"]
        );
        assert_eq!(
            container_networks(&declared, None),
            vec!["backend-net", "sparrow-overlay"]
        );
    }

    #[test]
    fn parses_managed_container_rows_from_podman_output() {
        let output = concat!(
            "abcd1234\tdemo_web-1\tsvc_cc9cdc95\t1\tdocker.io/library/nginx:alpine\tUp About a minute ago\n",
            "efgh5678\tdemo_web-2\tsvc_cc9cdc95\t2\tdocker.io/library/nginx:alpine\tExited (137) 2 seconds ago\n"
        );

        let containers = parse_managed_containers(output);

        assert_eq!(containers.len(), 2);
        assert_eq!(containers[0].id, "abcd1234");
        assert_eq!(containers[0].name, "demo_web-1");
        assert_eq!(containers[0].service_id, "svc_cc9cdc95");
        assert_eq!(containers[0].replica_seq, 1);
        assert_eq!(containers[0].image, "docker.io/library/nginx:alpine");
        assert!(containers[0].running);
        assert_eq!(containers[1].replica_seq, 2);
        assert!(!containers[1].running);
    }

    #[test]
    fn skips_incomplete_managed_container_rows() {
        let output = concat!(
            "\n",
            "incomplete\tbad\t\t1\tnginx\tUp\n",
            "abcd1234\tvalid\tsvc-1\t1\tnginx\tUp 5 seconds\n"
        );

        let containers = parse_managed_containers(output);

        assert_eq!(containers.len(), 1);
        assert_eq!(containers[0].name, "valid");
        assert_eq!(containers[0].id, "abcd1234");
    }

    #[test]
    fn preserves_sparrow_prefix_and_prefixes_user_labels_once() {
        let labels = HashMap::from([
            ("sparrow.managed-by".to_string(), "sparrow".to_string()),
            ("sparrow.node-id".to_string(), "1".to_string()),
            ("team".to_string(), "platform".to_string()),
        ]);

        let podman_labels = build_podman_labels("demo_web-1", &labels);

        assert!(podman_labels.contains(&"sparrow.managed-by=sparrow".to_string()));
        assert!(podman_labels.contains(&"sparrow.node-id=1".to_string()));
        assert!(podman_labels.contains(&"sparrow.team=platform".to_string()));
        assert!(!podman_labels
            .iter()
            .any(|label| label.starts_with("sparrow.sparrow.")));
    }

    #[test]
    fn user_service_label_is_not_overwritten_by_generated_label() {
        let labels = HashMap::from([("service".to_string(), "custom-service".to_string())]);

        let podman_labels = build_podman_labels("demo_web-1", &labels);

        assert_eq!(podman_labels, vec!["sparrow.service=custom-service"]);
    }

    #[test]
    fn generates_default_service_label_when_missing() {
        let labels = HashMap::new();

        let podman_labels = build_podman_labels("demo_web-1", &labels);

        assert_eq!(podman_labels, vec!["sparrow.service=demo_web"]);
    }
}
