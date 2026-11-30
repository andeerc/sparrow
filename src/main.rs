use std::path::Path;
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
use sparrow_core::state::StateStore;
use sparrow_podman::PodmanRuntime;
use sparrow_proto::*;

mod update;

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

    // Create data dir, fall back to user-local if permission denied
    let data_dir = match std::fs::create_dir_all(&data_dir) {
        Ok(_) => data_dir,
        Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
            let fallback = dirs::data_dir()
                .unwrap_or_else(|| Path::new("/tmp").to_path_buf())
                .join("sparrow");
            tracing::warn!(
                "Cannot write to {}, falling back to {}: {e}",
                data_dir.display(),
                fallback.display()
            );
            std::fs::create_dir_all(&fallback)?;
            fallback
        }
        Err(e) => {
            return Err(anyhow::anyhow!(
                "Failed to create data dir {}: {e}",
                data_dir.display()
            ))
        }
    };

    let db_path = data_dir.join("sparrow.db");
    let db_path_str = db_path
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("Data path is not valid UTF-8: {}", db_path.display()))?;
    let state = Arc::new(StateStore::new(db_path_str)?);

    let runtime = Arc::new(PodmanRuntime::new(config.runtime.rootless));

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
        Command::Node { action } => handle_node(action, &state, &cluster_state).await?,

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
) -> anyhow::Result<()> {
    let raft_data_dir = data_dir.display().to_string();
    match action {
        ClusterAction::Init {
            name,
            listen,
            advertise,
        } => {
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
                    std::fs::read_to_string(ca)?,
                    std::fs::read_to_string(cert)?,
                    std::fs::read_to_string(key)?,
                ),
                _ => {
                    let cert_dir = data_dir.join("certs");
                    std::fs::create_dir_all(&cert_dir)?;
                    let ca_path = cert_dir.join("ca.pem");
                    let node_cert_path = cert_dir.join("node.pem");
                    let node_key_path = cert_dir.join("node-key.pem");

                    if ca_path.exists() && node_cert_path.exists() && node_key_path.exists() {
                        (
                            std::fs::read_to_string(&ca_path)?,
                            std::fs::read_to_string(&node_cert_path)?,
                            std::fs::read_to_string(&node_key_path)?,
                        )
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
                        std::fs::write(&ca_path, &bundle.ca_pem)?;
                        std::fs::write(&node_cert_path, &bundle.cert_pem)?;
                        std::fs::write(&node_key_path, &bundle.key_pem)?;
                        // Also save CA key for signing new node certs
                        std::fs::write(cert_dir.join("ca-key.pem"), &ca_key_pem)?;
                        (bundle.ca_pem, bundle.cert_pem, bundle.key_pem)
                    }
                }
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
            raft_cluster.init().await?;
            if let Some(applied) = raft_cluster.subscribe_applied().await {
                sparrow_api::applier::spawn_applier(Arc::clone(state), applied);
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

            let proxy_state = app_state.clone();
            let proxy_port = config.cluster.proxy_port;
            let proxy_handle = tokio::spawn(async move {
                if let Err(e) = sparrow_api::start_proxy(proxy_state, proxy_port).await {
                    tracing::error!("Proxy server failed: {e}");
                }
            });

            println!(
                "✅ Cluster '{name}' initialized. API on {addr}, proxy on {proxy_port}, Raft mTLS on {raft_port}"
            );
            println!("   Dashboard: http://{addr}/");
            println!("   Certificates in {}/certs", data_dir.display());
            println!("   Press Ctrl+C to stop.");
            *cluster_state = Some(app_state);

            // Keep process alive until servers stop or ctrl+c
            tokio::select! {
                _ = api_handle => {},
                _ = proxy_handle => {},
                _ = raft_handle => {},
                _ = tokio::signal::ctrl_c() => {
                    println!("\n⏹ Shutting down...");
                }
            }
        }
        ClusterAction::JoinToken { node_id, addr } => {
            // Leader-side: mint a join token embedding CA cert + key.
            // Requires the leader's certs on disk (cluster init first).
            let cert_dir = data_dir.join("certs");
            let ca_pem = std::fs::read_to_string(cert_dir.join("ca.pem")).map_err(|_| {
                anyhow::anyhow!(
                    "no CA at {}/certs/ca.pem — run 'sparrow cluster init' first",
                    data_dir.display()
                )
            })?;
            let ca_key_pem =
                std::fs::read_to_string(cert_dir.join("ca-key.pem")).map_err(|_| {
                    anyhow::anyhow!(
                        "no CA key at {}/certs/ca-key.pem — cannot mint join tokens",
                        data_dir.display()
                    )
                })?;
            // node_id 1 is the founder; refuse to mint a colliding token.
            if node_id <= 1 {
                anyhow::bail!("node_id must be >= 2 (1 is the founder)");
            }
            let token = sparrow_raft::mint_join_token(node_id, &ca_pem, &ca_key_pem);
            println!("🔑 Join token for node {node_id} (addr {addr}):");
            println!("{token}");
            println!();
            println!("On the new node, run:");
            println!("  sparrow cluster join {addr} --token <token-acima>");
            println!();
            println!("⚠️  The token embeds the CA key — transmit over a secure channel.");
        }
        ClusterAction::Join {
            addr,
            token,
            listen,
        } => {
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
            std::fs::create_dir_all(&cert_dir)?;

            // Load or generate mTLS certs for this node
            let (ca_pem, cert_pem, key_pem) = {
                let ca_path = cert_dir.join("ca.pem");
                let node_cert_path = cert_dir.join("node.pem");
                let node_key_path = cert_dir.join("node-key.pem");

                if ca_path.exists() && node_cert_path.exists() && node_key_path.exists() {
                    (
                        std::fs::read_to_string(&ca_path)?,
                        std::fs::read_to_string(&node_cert_path)?,
                        std::fs::read_to_string(&node_key_path)?,
                    )
                } else {
                    // Token carries the leader CA (cert + key): parse it, reload the
                    // CA objects, and mint this node's cert locally. The leader
                    // trusts it because it chains to the same CA.

                    let (token_node_id, ca_pem_str, ca_key_pem) =
                        sparrow_raft::parse_join_token(&token).map_err(|e| {
                            anyhow::anyhow!(
                                "{e} — copy a fresh 'cluster join-token' from the leader"
                            )
                        })?;
                    let (bundle, _id) = sparrow_raft::mint_node_cert_from_ca_pem(
                        &ca_pem_str,
                        &ca_key_pem,
                        &format!("node-{token_node_id}"),
                        &listen_addr,
                    )?;
                    std::fs::write(&ca_path, &bundle.ca_pem)?;
                    std::fs::write(&node_cert_path, &bundle.cert_pem)?;
                    std::fs::write(&node_key_path, &bundle.key_pem)?;
                    // Persist the token node id so the Raft id matches the cert name.
                    std::fs::write(cert_dir.join("node-id"), token_node_id.to_string())?;
                    (bundle.ca_pem, bundle.cert_pem, bundle.key_pem)
                }
            };

            let tls = sparrow_raft::TlsConfig {
                ca: ca_pem.as_bytes().to_vec(),
                cert: cert_pem.as_bytes().to_vec(),
                key: key_pem.as_bytes().to_vec(),
            };
            // Raft id comes from the join token (node-id file) when present,
            // else the legacy default 2 for pre-token joins.
            let raft_id: u64 = cert_dir
                .join("node-id")
                .exists()
                .then(|| {
                    std::fs::read_to_string(cert_dir.join("node-id"))
                        .ok()
                        .and_then(|s| s.trim().parse().ok())
                })
                .flatten()
                .unwrap_or(2);
            let raft_cluster = std::sync::Arc::new(sparrow_raft::RaftCluster::with_tls(
                raft_id,
                &listen_addr,
                tls,
                &raft_data_dir,
            ));
            raft_cluster.start_joiner().await?;
            if let Some(applied) = raft_cluster.subscribe_applied().await {
                sparrow_api::applier::spawn_applier(Arc::clone(state), applied);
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
            raft_cluster.register_with_leader(&addr).await?;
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

            let proxy_state = app_state.clone();
            let proxy_port = config.cluster.proxy_port;
            let proxy_handle = tokio::spawn(async move {
                if let Err(e) = sparrow_api::start_proxy(proxy_state, proxy_port).await {
                    tracing::error!("Proxy server failed: {e}");
                }
            });

            *cluster_state = Some(app_state);
            println!(
                "✅ Joined cluster at {addr}. API on {}, proxy on {proxy_port}, Raft mTLS on {raft_port}",
                config.api.listen
            );
            println!("   Press Ctrl+C to stop.");
            tokio::select! {
                _ = api_handle => {},
                _ = proxy_handle => {},
                _ = raft_handle => {},
                _ = tokio::signal::ctrl_c() => {
                    println!("\n⏹ Shutting down...");
                }
            }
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
) -> anyhow::Result<()> {
    match action {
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
    use super::{address_with_port, should_start_legacy_maintenance};
    use sparrow_core::cli::{ClusterAction, Command, StackAction};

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
}
