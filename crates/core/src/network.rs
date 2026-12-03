use std::fs::{self, OpenOptions};
use std::io::Write;
use std::net::IpAddr;
use std::path::Path;
use std::process::Stdio;
use tokio::process::Command;

use base64::Engine as _;

/// One statically configured peer for the experimental host-level overlay.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OverlayPeer {
    pub node_id: u8,
    pub public_key: String,
    pub endpoint: String,
}

/// Render a WireGuard `wg-quick` configuration for the documented 10.42.0.0/16 mesh.
///
/// This helper only builds the host tunnel configuration. It does not create interfaces,
/// routes, firewall rules, Podman networks, or Raft metadata.
pub fn render_overlay_config(
    node_id: u8,
    private_key: &str,
    listen_port: u16,
    peers: &[OverlayPeer],
) -> anyhow::Result<String> {
    if !(1..=254).contains(&node_id) {
        anyhow::bail!("overlay node ID must be in 1..=254");
    }
    if listen_port == 0 {
        anyhow::bail!("WireGuard listen port must be in 1..=65535");
    }
    let private_key = private_key.trim();
    validate_wireguard_key(private_key, "private")?;

    let mut seen_node_ids = std::collections::HashSet::new();
    let mut seen_public_keys = std::collections::HashSet::new();
    for peer in peers {
        validate_overlay_peer_metadata(peer)?;
        if peer.node_id == node_id {
            anyhow::bail!("peer node ID must differ from the local node ID");
        }
        if !seen_node_ids.insert(peer.node_id) {
            anyhow::bail!("duplicate overlay peer node ID {}", peer.node_id);
        }
        if !seen_public_keys.insert(peer.public_key.as_str()) {
            anyhow::bail!("duplicate WireGuard peer public key");
        }
    }

    let mut config = format!(
        "[Interface]\nPrivateKey = {private_key}\nAddress = 10.42.0.{node_id}/32\nListenPort = {listen_port}\nMTU = 1420\n"
    );
    for peer in peers {
        config.push_str(&format!(
            "\n[Peer]\nPublicKey = {}\nEndpoint = {}\nAllowedIPs = 10.42.0.{}/32, 10.42.{}.0/24\nPersistentKeepalive = 25\n",
            peer.public_key, peer.endpoint, peer.node_id, peer.node_id
        ));
    }
    Ok(config)
}

pub fn validate_overlay_peer_metadata(peer: &OverlayPeer) -> anyhow::Result<()> {
    if !(1..=254).contains(&peer.node_id) {
        anyhow::bail!("overlay node ID must be in 1..=254");
    }
    validate_wireguard_key(&peer.public_key, "public")?;
    validate_overlay_endpoint(&peer.endpoint)
}

fn validate_wireguard_key(key: &str, kind: &str) -> anyhow::Result<()> {
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(key.trim())
        .map_err(|_| anyhow::anyhow!("invalid WireGuard {kind} key: expected base64"))?;
    if decoded.len() != 32 {
        anyhow::bail!("invalid WireGuard {kind} key: expected 32 decoded bytes");
    }
    Ok(())
}

pub fn validate_overlay_endpoint(endpoint: &str) -> anyhow::Result<()> {
    let port = if let Some(rest) = endpoint.strip_prefix('[') {
        let (host, rest) = rest
            .split_once(']')
            .ok_or_else(|| anyhow::anyhow!("invalid bracketed WireGuard endpoint"))?;
        let port = rest
            .strip_prefix(':')
            .ok_or_else(|| anyhow::anyhow!("WireGuard endpoint must include a port"))?;
        if host.parse::<IpAddr>().is_err() || !host.contains(':') {
            anyhow::bail!("invalid IPv6 WireGuard endpoint host");
        }
        port
    } else {
        let (host, port) = endpoint
            .rsplit_once(':')
            .ok_or_else(|| anyhow::anyhow!("WireGuard endpoint must be host:port"))?;
        let valid_dns = !host.is_empty()
            && host.len() <= 253
            && host.split('.').all(|label| {
                !label.is_empty()
                    && label.len() <= 63
                    && label.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
                    && label
                        .chars()
                        .next()
                        .is_some_and(|c| c.is_ascii_alphanumeric())
                    && label
                        .chars()
                        .last()
                        .is_some_and(|c| c.is_ascii_alphanumeric())
            });
        if !valid_dns {
            anyhow::bail!("invalid WireGuard endpoint host");
        }
        port
    };

    let port = port
        .parse::<u16>()
        .map_err(|_| anyhow::anyhow!("invalid WireGuard endpoint port"))?;
    if port == 0 {
        anyhow::bail!("WireGuard endpoint port must be in 1..=65535");
    }
    Ok(())
}

/// Return only registered peers that belong to the current Raft membership.
pub fn peers_in_membership(
    local_node_id: u8,
    known_node_ids: &[u64],
    peers: &[OverlayPeer],
) -> Vec<OverlayPeer> {
    peers
        .iter()
        .filter(|peer| {
            peer.node_id != local_node_id && known_node_ids.contains(&(peer.node_id as u64))
        })
        .cloned()
        .collect()
}

fn overlay_routes(peers: &[OverlayPeer]) -> std::collections::BTreeSet<String> {
    peers
        .iter()
        .flat_map(|peer| {
            [
                format!("10.42.0.{}/32", peer.node_id),
                format!("10.42.{}.0/24", peer.node_id),
            ]
        })
        .collect()
}
fn is_overlay_ipv4_cidr(route: &str) -> bool {
    let Some((ip, prefix)) = route.split_once('/') else {
        return false;
    };
    let Ok(addr) = ip.parse::<std::net::Ipv4Addr>() else {
        return false;
    };
    let Ok(prefix_len) = prefix.parse::<u8>() else {
        return false;
    };
    let octets = addr.octets();
    octets[0] == 10 && octets[1] == 42 && prefix_len <= 32
}
fn routes_from_allowed_ips(output: &str) -> std::collections::BTreeSet<String> {
    output
        .lines()
        .filter_map(|line| line.split_once('\t').map(|(_, routes)| routes))
        .flat_map(|routes| {
            routes
                .split(|c: char| c.is_whitespace() || c == ',')
                .filter(|route| !route.is_empty())
        })
        .filter(|route| is_overlay_ipv4_cidr(route))
        .map(str::to_owned)
        .collect()
}
fn routes_from_kernel_show(output: &str) -> std::collections::BTreeSet<String> {
    output
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .filter(|route| is_overlay_ipv4_cidr(route))
        .map(str::to_owned)
        .collect()
}
fn stale_overlay_routes(
    managed: &std::collections::BTreeSet<String>,
    allowed_ips: &std::collections::BTreeSet<String>,
    desired: &std::collections::BTreeSet<String>,
) -> std::collections::BTreeSet<String> {
    managed
        .union(allowed_ips)
        .filter(|route| !desired.contains(*route))
        .cloned()
        .collect()
}
fn route_absence_verified(show_succeeded: bool, show_output: &[u8]) -> bool {
    show_succeeded && show_output.is_empty()
}
fn read_managed_routes(path: &Path) -> anyhow::Result<std::collections::BTreeSet<String>> {
    if !path.exists() {
        return Ok(std::collections::BTreeSet::new());
    }
    Ok(fs::read_to_string(path)?
        .lines()
        .map(str::trim)
        .filter(|route| route.starts_with("10.42.") && route.contains('/'))
        .map(str::to_owned)
        .collect())
}
fn persist_managed_routes(
    path: &Path,
    routes: &std::collections::BTreeSet<String>,
) -> anyhow::Result<()> {
    let content = routes.iter().cloned().collect::<Vec<_>>().join("\n");
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let temporary =
        path.with_file_name(format!("managed-routes-{}-{nonce}.tmp", std::process::id()));
    write_private_file(&temporary, format!("{content}\n").as_bytes())?;
    if let Err(error) = fs::rename(&temporary, path) {
        let _ = fs::remove_file(&temporary);
        return Err(error.into());
    }
    Ok(())
}
/// Wireguard Config generator and setup helpers.
pub struct WireguardManager;

impl WireguardManager {
    /// Start the explicitly configured host overlay and its per-node Podman bridge.
    ///
    /// This is opt-in and Linux/rootful only. Peers are currently supplied in config;
    /// Raft-driven peer discovery and teardown are not implemented yet.
    pub async fn start_node_overlay(
        node_id: u64,
        data_dir: &Path,
        listen_port: u16,
        peers: &[OverlayPeer],
    ) -> anyhow::Result<String> {
        if !cfg!(target_os = "linux") {
            anyhow::bail!("the WireGuard overlay requires Linux");
        }
        let node_id = u8::try_from(node_id)
            .map_err(|_| anyhow::anyhow!("overlay node ID must be in 1..=254"))?;
        let dir = data_dir.join("wireguard");
        fs::create_dir_all(&dir)?;
        set_directory_permissions(&dir)?;

        let private_key_path = dir.join("private.key");
        let private_key = load_or_create_private_key(&private_key_path).await?;
        let public_key = derive_public_key(&private_key).await?;
        let config = render_overlay_config(node_id, &private_key, listen_port, peers)?;
        let config_path = dir.join("sparrow0.conf");
        write_replace_private_file(&config_path, config.as_bytes())?;

        ensure_podman_overlay_network(node_id).await?;
        ensure_forwarding_rules(node_id, &dir).await?;
        let interface_marker = dir.join("interface-managed");
        if interface_exists().await? {
            if !interface_marker.is_file() {
                anyhow::bail!("sparrow0 exists but is not marked as managed by Sparrow");
            }
            Self::down(&config_path).await?;
        }
        Self::up(&config_path).await?;
        if !interface_marker.exists() {
            write_private_file(&interface_marker, b"sparrow-managed\n")?;
        }
        Ok(public_key)
    }

    /// Reconcile WireGuard peers from committed Raft metadata without restarting the interface.
    pub async fn sync_node_overlay_peers(
        node_id: u64,
        data_dir: &Path,
        listen_port: u16,
        peers: &[OverlayPeer],
    ) -> anyhow::Result<()> {
        if !cfg!(target_os = "linux") {
            anyhow::bail!("the WireGuard overlay requires Linux");
        }
        let node_id = u8::try_from(node_id)
            .map_err(|_| anyhow::anyhow!("overlay node ID must be in 1..=254"))?;
        let dir = data_dir.join("wireguard");
        let marker = dir.join("interface-managed");
        if !marker.is_file() {
            anyhow::bail!("sparrow0 is not marked as managed by Sparrow");
        }
        if !interface_exists().await? {
            anyhow::bail!("sparrow0 is not running");
        }
        let private_key = fs::read_to_string(dir.join("private.key"))?;
        let config = render_overlay_config(node_id, &private_key, listen_port, peers)?;
        let config_path = dir.join("sparrow0.conf");
        write_replace_private_file(&config_path, config.as_bytes())?;

        let old = Command::new("wg")
            .args(["show", "sparrow0", "allowed-ips"])
            .output()
            .await?;
        if !old.status.success() {
            anyhow::bail!(
                "wg show peers failed: {}",
                String::from_utf8_lossy(&old.stderr)
            );
        }
        let desired_routes = overlay_routes(peers);
        let routes_path = dir.join("managed-routes.txt");
        let mut previously_managed = read_managed_routes(&routes_path)?;
        previously_managed.extend(routes_from_allowed_ips(&String::from_utf8_lossy(
            &old.stdout,
        )));
        let installed_routes = Command::new("ip")
            .args(["-4", "route", "show", "table", "all", "dev", "sparrow0"])
            .output()
            .await?;
        if !installed_routes.status.success() {
            anyhow::bail!(
                "listing existing overlay routes failed: {}",
                String::from_utf8_lossy(&installed_routes.stderr)
            );
        }
        previously_managed.extend(routes_from_kernel_show(&String::from_utf8_lossy(
            &installed_routes.stdout,
        )));

        let stripped = Command::new("wg-quick")
            .args(["strip", &config_path.to_string_lossy()])
            .output()
            .await?;
        if !stripped.status.success() {
            anyhow::bail!(
                "wg-quick strip failed: {}",
                String::from_utf8_lossy(&stripped.stderr)
            );
        }
        let mut child = Command::new("wg")
            .args(["setconf", "sparrow0", "/dev/stdin"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .spawn()?;
        if let Some(mut stdin) = child.stdin.take() {
            use tokio::io::AsyncWriteExt;
            stdin.write_all(&stripped.stdout).await?;
        }
        let applied = child.wait_with_output().await?;
        if !applied.status.success() {
            anyhow::bail!(
                "wg setconf failed: {}",
                String::from_utf8_lossy(&applied.stderr)
            );
        }

        for route in &desired_routes {
            let output = Command::new("ip")
                .args(["route", "replace", route, "dev", "sparrow0"])
                .output()
                .await?;
            if !output.status.success() {
                anyhow::bail!(
                    "installing overlay route {route} failed: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
        }
        for route in stale_overlay_routes(
            &previously_managed,
            &routes_from_allowed_ips(&String::from_utf8_lossy(&old.stdout)),
            &desired_routes,
        ) {
            let deleted = Command::new("ip")
                .args(["route", "del", route.as_str(), "dev", "sparrow0"])
                .output()
                .await?;
            let current = Command::new("ip")
                .args([
                    "-4",
                    "route",
                    "show",
                    "table",
                    "all",
                    "exact",
                    route.as_str(),
                    "dev",
                    "sparrow0",
                ])
                .output()
                .await?;
            if !route_absence_verified(current.status.success(), &current.stdout) {
                anyhow::bail!(
                    "stale overlay route {route} remains or its absence could not be verified; delete returned {}: {}",
                    deleted.status,
                    String::from_utf8_lossy(&deleted.stderr)
                );
            }
        }
        persist_managed_routes(&routes_path, &desired_routes)?;
        Ok(())
    }

    /// Generate public and private wireguard keys using `wg genkey` and `wg pubkey` commands.
    pub async fn generate_keys() -> anyhow::Result<(String, String)> {
        let private_out = Command::new("wg").arg("genkey").output().await?;
        if !private_out.status.success() {
            anyhow::bail!(
                "Failed to generate private key: {}",
                String::from_utf8_lossy(&private_out.stderr)
            );
        }
        let private_key = String::from_utf8(private_out.stdout)?.trim().to_string();

        let mut child = Command::new("wg")
            .arg("pubkey")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()?;

        let mut stdin = child.stdin.take().unwrap();
        use tokio::io::AsyncWriteExt;
        stdin.write_all(private_key.as_bytes()).await?;
        drop(stdin);

        let public_out = child.wait_with_output().await?;
        if !public_out.status.success() {
            anyhow::bail!(
                "Failed to generate public key: {}",
                String::from_utf8_lossy(&public_out.stderr)
            );
        }
        let public_key = String::from_utf8(public_out.stdout)?.trim().to_string();

        Ok((private_key, public_key))
    }

    /// Write wireguard wg0 config file.
    pub fn write_config(
        config_path: &Path,
        private_key: &str,
        address: &str,
        listen_port: u16,
        peers: &[(String, String, String)], // (public_key, endpoint_addr, allowed_ips)
    ) -> anyhow::Result<()> {
        let mut content = format!(
            "[Interface]\nPrivateKey = {}\nAddress = {}\nListenPort = {}\n\n",
            private_key, address, listen_port
        );

        for (pub_key, endpoint, allowed_ips) in peers {
            content.push_str(&format!(
                "[Peer]\nPublicKey = {}\nEndpoint = {}\nAllowedIPs = {}\nPersistentKeepalive = 25\n\n",
                pub_key, endpoint, allowed_ips
            ));
        }

        fs::write(config_path, content)?;
        Ok(())
    }

    /// Up the interface using wg-quick (needs root access or appropriate privileges).
    pub async fn up(config_path: &Path) -> anyhow::Result<()> {
        let out = Command::new("wg-quick")
            .args(["up", &config_path.to_string_lossy()])
            .output()
            .await?;
        if !out.status.success() {
            anyhow::bail!(
                "wg-quick up failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        Ok(())
    }

    /// Down the interface.
    pub async fn down(config_path: &Path) -> anyhow::Result<()> {
        let out = Command::new("wg-quick")
            .args(["down", &config_path.to_string_lossy()])
            .output()
            .await?;
        if !out.status.success() {
            anyhow::bail!(
                "wg-quick down failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        Ok(())
    }
}

async fn load_or_create_private_key(path: &Path) -> anyhow::Result<String> {
    if fs::symlink_metadata(path)
        .map(|metadata| metadata.file_type().is_symlink())
        .unwrap_or(false)
    {
        anyhow::bail!("refusing symlink WireGuard private-key path");
    }
    if path.exists() {
        let key = fs::read_to_string(path)?;
        set_file_permissions(path)?;
        validate_wireguard_key(&key, "private")?;
        return Ok(key.trim().to_string());
    }

    let (private_key, _) = WireguardManager::generate_keys().await?;
    match write_private_file(path, private_key.as_bytes()) {
        Ok(()) => Ok(private_key),
        Err(_error) if path.exists() => {
            let key = fs::read_to_string(path)?;
            validate_wireguard_key(&key, "private")?;
            Ok(key.trim().to_string())
        }
        Err(error) => Err(error.context("persisting WireGuard private key")),
    }
}

async fn derive_public_key(private_key: &str) -> anyhow::Result<String> {
    let mut child = Command::new("wg")
        .arg("pubkey")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| anyhow::anyhow!("could not open wg pubkey stdin"))?;
    use tokio::io::AsyncWriteExt;
    stdin.write_all(private_key.as_bytes()).await?;
    drop(stdin);
    let output = child.wait_with_output().await?;
    if !output.status.success() {
        anyhow::bail!(
            "wg pubkey failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let key = String::from_utf8(output.stdout)?.trim().to_string();
    validate_wireguard_key(&key, "public")?;
    Ok(key)
}

fn write_private_file(path: &Path, contents: &[u8]) -> anyhow::Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(contents)?;
    file.sync_all()?;
    set_file_permissions(path)
}

fn write_replace_private_file(path: &Path, contents: &[u8]) -> anyhow::Result<()> {
    if fs::symlink_metadata(path)
        .map(|metadata| metadata.file_type().is_symlink())
        .unwrap_or(false)
    {
        anyhow::bail!("refusing symlink at {}", path.display());
    }
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(contents)?;
    file.sync_all()?;
    set_file_permissions(path)
}

fn set_directory_permissions(path: &Path) -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn set_file_permissions(path: &Path) -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

async fn ensure_podman_overlay_network(node_id: u8) -> anyhow::Result<()> {
    let subnet = format!("10.42.{node_id}.0/24");
    let gateway = format!("10.42.{node_id}.1");
    let inspect = Command::new("podman")
        .args(["network", "inspect", "--format", "json", "sparrow-overlay"])
        .output()
        .await?;
    if inspect.status.success() {
        let output = String::from_utf8_lossy(&inspect.stdout);
        if !output.contains(&subnet) {
            anyhow::bail!("Podman network sparrow-overlay exists but does not use {subnet}");
        }
        return Ok(());
    }
    let output = Command::new("podman")
        .args([
            "network",
            "create",
            "--driver",
            "bridge",
            "--subnet",
            &subnet,
            "--gateway",
            &gateway,
            "sparrow-overlay",
        ])
        .output()
        .await?;
    if !output.status.success() {
        anyhow::bail!(
            "creating Podman overlay network failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}

async fn interface_exists() -> anyhow::Result<bool> {
    Ok(Command::new("ip")
        .args(["link", "show", "sparrow0"])
        .output()
        .await?
        .status
        .success())
}

const OVERLAY_SUPERNET: &str = "10.42.0.0/16";

fn overlay_nft_rules(node_id: u8) -> Vec<Vec<String>> {
    let subnet = format!("10.42.{node_id}.0/24");
    vec![
        vec![
            "add".into(),
            "chain".into(),
            "inet".into(),
            "sparrow_overlay".into(),
            "forward".into(),
            "{ type filter hook forward priority -5; policy accept; }".into(),
        ],
        vec![
            "flush".into(),
            "chain".into(),
            "inet".into(),
            "sparrow_overlay".into(),
            "forward".into(),
        ],
        vec![
            "add".into(),
            "rule".into(),
            "inet".into(),
            "sparrow_overlay".into(),
            "forward".into(),
            "iifname".into(),
            "sparrow0".into(),
            "ip".into(),
            "daddr".into(),
            subnet.clone(),
            "accept".into(),
        ],
        vec![
            "add".into(),
            "rule".into(),
            "inet".into(),
            "sparrow_overlay".into(),
            "forward".into(),
            "oifname".into(),
            "sparrow0".into(),
            "ip".into(),
            "saddr".into(),
            subnet.clone(),
            "accept".into(),
        ],
        // Bypass Netavark's default srcnat/masquerade for inter-node overlay traffic
        // by applying an identity SNAT (preserving the real container source IP) at
        // priority srcnat - 10, which marks IPS_SRC_NAT_DONE in conntrack before
        // Netavark's postrouting chain runs.
        vec![
            "add".into(),
            "chain".into(),
            "inet".into(),
            "sparrow_overlay".into(),
            "postrouting".into(),
            "{ type nat hook postrouting priority srcnat - 10; policy accept; }".into(),
        ],
        vec![
            "flush".into(),
            "chain".into(),
            "inet".into(),
            "sparrow_overlay".into(),
            "postrouting".into(),
        ],
        vec![
            "add".into(),
            "rule".into(),
            "inet".into(),
            "sparrow_overlay".into(),
            "postrouting".into(),
            "oifname".into(),
            "sparrow0".into(),
            "ip".into(),
            "saddr".into(),
            subnet,
            "ip".into(),
            "daddr".into(),
            OVERLAY_SUPERNET.into(),
            "snat".into(),
            "ip".into(),
            "to".into(),
            "ip".into(),
            "saddr".into(),
        ],
    ]
}

async fn ensure_forwarding_rules(node_id: u8, dir: &Path) -> anyhow::Result<()> {
    let table = Command::new("nft")
        .args(["list", "table", "inet", "sparrow_overlay"])
        .output()
        .await?;
    let marker = dir.join("firewall-managed");
    let table_exists = table.status.success();
    if table_exists {
        if !marker.is_file() {
            anyhow::bail!(
                "nft table inet sparrow_overlay exists but is not marked as Sparrow-managed"
            );
        }
    }
    let forward_exists = table_exists
        && Command::new("nft")
            .args(["list", "chain", "inet", "sparrow_overlay", "forward"])
            .output()
            .await?
            .status
            .success();
    let postrouting_exists = table_exists
        && Command::new("nft")
            .args(["list", "chain", "inet", "sparrow_overlay", "postrouting"])
            .output()
            .await?
            .status
            .success();
    let batch = overlay_nft_transaction(node_id, table_exists, forward_exists, postrouting_exists);
    run_nft_batch(&batch).await?;
    if !table_exists && !marker.exists() {
        write_private_file(&marker, b"sparrow-managed\n")?;
    }
    let output = Command::new("sysctl")
        .args(["-w", "net.ipv4.ip_forward=1"])
        .output()
        .await?;
    if !output.status.success() {
        anyhow::bail!(
            "enabling IPv4 forwarding failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}

fn overlay_nft_batch(node_id: u8, forward_exists: bool, postrouting_exists: bool) -> String {
    let mut batch = String::new();
    for command in overlay_nft_rules(node_id) {
        if command.first().is_some_and(|arg| arg == "add")
            && command.get(1).is_some_and(|arg| arg == "chain")
        {
            let chain_exists = match command.get(4).map(String::as_str) {
                Some("forward") => forward_exists,
                Some("postrouting") => postrouting_exists,
                _ => false,
            };
            if chain_exists {
                continue;
            }
        }
        batch.push_str(&command.join(" "));
        batch.push('\n');
    }
    batch
}

fn overlay_nft_transaction(
    node_id: u8,
    table_exists: bool,
    forward_exists: bool,
    postrouting_exists: bool,
) -> String {
    let mut batch = overlay_nft_batch(node_id, forward_exists, postrouting_exists);
    if !table_exists {
        batch.insert_str(0, "add table inet sparrow_overlay\n");
    }
    batch
}

async fn run_nft_batch(script: &str) -> anyhow::Result<()> {
    run_nft_batch_with(Path::new("nft"), script).await
}

async fn run_nft_batch_with(program: &Path, script: &str) -> anyhow::Result<()> {
    use tokio::io::AsyncWriteExt;

    let mut child = Command::new(program)
        .args(["-f", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    child
        .stdin
        .take()
        .ok_or_else(|| anyhow::anyhow!("nft batch stdin unavailable"))?
        .write_all(script.as_bytes())
        .await?;
    let output = child.wait_with_output().await?;
    if !output.status.success() {
        anyhow::bail!(
            "nft transaction failed atomically: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}

async fn run_nft(args: &[&str]) -> anyhow::Result<()> {
    let output = Command::new("nft").args(args).output().await?;
    if !output.status.success() {
        anyhow::bail!(
            "nft {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        overlay_nft_batch, overlay_nft_rules, overlay_nft_transaction, peers_in_membership,
        render_overlay_config, route_absence_verified, routes_from_allowed_ips,
        routes_from_kernel_show, run_nft_batch_with, stale_overlay_routes,
        validate_overlay_peer_metadata, OverlayPeer,
    };

    const TEST_KEY: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";

    #[test]
    fn peer_sync_filters_self_and_removed_raft_members() {
        let peers = vec![
            OverlayPeer {
                node_id: 1,
                public_key: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into(),
                endpoint: "node1.example:51820".into(),
            },
            OverlayPeer {
                node_id: 2,
                public_key: "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=".into(),
                endpoint: "node2.example:51820".into(),
            },
            OverlayPeer {
                node_id: 3,
                public_key: "AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI=".into(),
                endpoint: "node3.example:51820".into(),
            },
        ];
        let active = peers_in_membership(1, &[1, 2], &peers);
        assert_eq!(
            active.iter().map(|peer| peer.node_id).collect::<Vec<_>>(),
            vec![2]
        );
    }

    #[test]
    fn renders_local_address_and_remote_routes() {
        let peers = [OverlayPeer {
            node_id: 2,
            public_key: TEST_KEY.into(),
            endpoint: "node-2.example:51820".into(),
        }];

        let config = render_overlay_config(1, TEST_KEY, 51820, &peers).unwrap();

        assert!(config.contains("Address = 10.42.0.1/32"));
        assert!(config.contains("ListenPort = 51820"));
        assert!(config.contains("AllowedIPs = 10.42.0.2/32, 10.42.2.0/24"));
        assert!(config.contains("PersistentKeepalive = 25"));
    }

    #[test]
    fn accepts_bracketed_ipv6_peer_endpoint() {
        let peer = OverlayPeer {
            node_id: 2,
            public_key: TEST_KEY.into(),
            endpoint: "[2001:db8::2]:51820".into(),
        };

        assert!(render_overlay_config(1, TEST_KEY, 51820, &[peer]).is_ok());
    }

    #[test]
    fn rejects_invalid_node_ids_keys_and_endpoints() {
        assert!(render_overlay_config(0, TEST_KEY, 51820, &[]).is_err());
        assert!(render_overlay_config(1, "not-a-key", 51820, &[]).is_err());

        let peer = OverlayPeer {
            node_id: 2,
            public_key: TEST_KEY.into(),
            endpoint: "node-2.example:0".into(),
        };
        assert!(render_overlay_config(1, TEST_KEY, 51820, &[peer]).is_err());
    }

    #[test]
    fn validates_ipv6_peer_address_with_ip_parser() {
        let invalid = OverlayPeer {
            node_id: 2,
            public_key: TEST_KEY.into(),
            endpoint: "[::::]:51820".into(),
        };
        assert!(validate_overlay_peer_metadata(&invalid).is_err());
        let valid = OverlayPeer {
            endpoint: "[2001:db8::2]:51820".into(),
            ..invalid
        };
        assert!(validate_overlay_peer_metadata(&valid).is_ok());
    }

    #[test]
    fn rejects_duplicate_peer_ids_and_local_peer() {
        let peers = [
            OverlayPeer {
                node_id: 2,
                public_key: TEST_KEY.into(),
                endpoint: "node-2.example:51820".into(),
            },
            OverlayPeer {
                node_id: 2,
                public_key: "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=".into(),
                endpoint: "node-2-alt.example:51820".into(),
            },
        ];
        assert!(render_overlay_config(1, TEST_KEY, 51820, &peers).is_err());

        let local_peer = OverlayPeer {
            node_id: 1,
            public_key: TEST_KEY.into(),
            endpoint: "node-1.example:51820".into(),
        };
        assert!(render_overlay_config(1, TEST_KEY, 51820, &[local_peer]).is_err());
    }
    #[test]
    fn stale_routes_remain_retryable_after_wireguard_peer_disappears() {
        let previously_managed = ["10.42.0.2/32".to_string(), "10.42.2.0/24".to_string()]
            .into_iter()
            .collect();
        let desired = std::collections::BTreeSet::new();
        let after_peer_removal = routes_from_allowed_ips("");
        assert_eq!(
            stale_overlay_routes(&previously_managed, &after_peer_removal, &desired),
            previously_managed
        );
    }
    #[test]
    fn route_cleanup_preserves_current_routes_and_prunes_revoked_routes() {
        let managed = ["10.42.0.2/32".to_string(), "10.42.2.0/24".to_string()]
            .into_iter()
            .collect();
        let allowed = routes_from_allowed_ips("peer-key\t10.42.0.3/32, 10.42.3.0/24");
        let desired = ["10.42.0.3/32".to_string(), "10.42.3.0/24".to_string()]
            .into_iter()
            .collect();
        assert_eq!(
            stale_overlay_routes(&managed, &allowed, &desired),
            ["10.42.0.2/32".to_string(), "10.42.2.0/24".to_string()]
                .into_iter()
                .collect()
        );
    }
    #[test]
    fn cleanup_discovers_orphaned_routes_after_old_peer_config_was_lost() {
        let managed = std::collections::BTreeSet::new();
        let allowed = routes_from_allowed_ips("");
        let installed = routes_from_kernel_show(
            "10.42.9.0/24 dev sparrow0 proto static scope link\n10.0.0.0/24 dev eth0 proto kernel",
        );
        let previously_present = allowed.union(&installed).cloned().collect();
        let desired = std::collections::BTreeSet::new();
        assert_eq!(
            stale_overlay_routes(&managed, &previously_present, &desired),
            ["10.42.9.0/24".to_string()].into_iter().collect()
        );
    }
    #[test]
    fn route_deletion_is_successful_only_after_kernel_readback_confirms_absence() {
        assert!(route_absence_verified(true, b""));
        assert!(!route_absence_verified(
            true,
            b"10.42.2.0/24 dev sparrow0\n"
        ));
        assert!(!route_absence_verified(false, b""));
    }

    #[test]
    fn routes_from_allowed_ips_parses_wireguard_space_separated_output() {
        let wg_output = "\
flBf5ryGo1O1q6mMC1m/OHMVXDQVtxsQdnSy2LPmPm8=\t10.42.0.1/32 10.42.1.0/24\n\
oxFO3SABSoE381Q066xPW6sOG7nRyPWN+o+Idnu0TiI=\t(none)\n\
AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI=\t10.42.0.3/32   10.42.3.0/24 192.168.1.0/24\n";
        let parsed = routes_from_allowed_ips(wg_output);
        assert_eq!(
            parsed,
            [
                "10.42.0.1/32".to_string(),
                "10.42.1.0/24".to_string(),
                "10.42.0.3/32".to_string(),
                "10.42.3.0/24".to_string(),
            ]
            .into_iter()
            .collect()
        );
        // Revoking peer 1 while keeping peer 3 produces individual valid prefixes,
        // never a concatenated space-separated string.
        let desired = ["10.42.0.3/32".to_string(), "10.42.3.0/24".to_string()]
            .into_iter()
            .collect();
        let stale = stale_overlay_routes(&std::collections::BTreeSet::new(), &parsed, &desired);
        assert_eq!(
            stale,
            ["10.42.0.1/32".to_string(), "10.42.1.0/24".to_string()]
                .into_iter()
                .collect()
        );
    }

    #[test]
    fn overlay_nft_rules_preserve_source_ip_before_netavark_masquerade() {
        let commands = overlay_nft_rules(2);
        let rendered: Vec<String> = commands.iter().map(|args| args.join(" ")).collect();
        assert!(rendered.iter().any(|cmd| {
            cmd == "add chain inet sparrow_overlay postrouting { type nat hook postrouting priority srcnat - 10; policy accept; }"
        }));
        assert!(rendered.iter().any(|cmd| {
            cmd == "add rule inet sparrow_overlay postrouting oifname sparrow0 ip saddr 10.42.2.0/24 ip daddr 10.42.0.0/16 snat ip to ip saddr"
        }));
    }

    #[test]
    fn overlay_firewall_refresh_is_one_atomic_batch_for_existing_chains() {
        let batch = overlay_nft_batch(2, true, true);
        assert_eq!(batch.lines().count(), 5);
        assert!(batch.contains("flush chain inet sparrow_overlay forward\n"));
        assert!(batch.contains("flush chain inet sparrow_overlay postrouting\n"));
        assert!(batch.contains(
            "add rule inet sparrow_overlay postrouting oifname sparrow0 ip saddr 10.42.2.0/24 ip daddr 10.42.0.0/16 snat ip to ip saddr\n"
        ));
        assert!(!batch.contains("add chain"));
    }

    #[test]
    fn first_firewall_install_creates_table_and_chains_in_same_batch() {
        let batch = overlay_nft_transaction(2, false, false, false);
        assert!(batch.starts_with("add table inet sparrow_overlay\n"));
        assert!(batch.contains("add chain inet sparrow_overlay forward"));
        assert!(batch.contains("add chain inet sparrow_overlay postrouting"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn nft_batch_failure_is_reported_without_retrying_partial_commands() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let fake_nft = dir.path().join("nft-fail");
        let captured = dir.path().join("captured.nft");
        std::fs::write(
            &fake_nft,
            format!(
                "#!/bin/sh\ncat > '{}'\nprintf 'injected nft transaction failure' >&2\nexit 23\n",
                captured.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_nft, std::fs::Permissions::from_mode(0o700)).unwrap();
        let batch = overlay_nft_batch(2, true, true);
        let error = run_nft_batch_with(&fake_nft, &batch).await.unwrap_err();
        assert!(error
            .to_string()
            .contains("nft transaction failed atomically"));
        assert_eq!(std::fs::read_to_string(captured).unwrap(), batch);
    }
}
