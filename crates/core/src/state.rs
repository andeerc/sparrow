use crate::crypto;
use chrono::Utc;
use rusqlite::{params, Connection};
use sparrow_proto::*;
use std::path::Path;
use std::sync::Mutex;

pub struct StateStore {
    conn: Mutex<Connection>,
    db_path: String,
    _inode_lease: crate::secure_fs::SqliteInodeLease,
}

/// Raft-owned command fields needed to rebuild the local materialized projection.
/// Kept in core so the state layer does not depend on the Raft crate.
#[derive(Debug, Clone)]
pub struct ProjectionRequest {
    pub service_id: String,
    pub operation: String,
    pub payload: Vec<u8>,
}

impl StateStore {
    pub fn new(path: &str) -> anyhow::Result<Self> {
        let is_memory = path == ":memory:";
        let path_ref = Path::new(path);
        let (conn, pre_open_ids, inode_lease) = if !is_memory {
            let secured = crate::secure_fs::open_secured_sqlite_connection(path_ref, |conn| {
                conn.execute_batch(
                    "PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON; PRAGMA wal_autocheckpoint=1000;",
                )?;
                Ok(())
            })?;
            (secured.conn, Some(secured.pre_open_ids), secured.lease)
        } else {
            let conn = Connection::open(path_ref)?;
            conn.execute_batch(
                "PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON; PRAGMA wal_autocheckpoint=1000;",
            )?;
            (
                conn,
                None,
                crate::secure_fs::SqliteInodeLease::noop_memory(),
            )
        };

        let store = Self {
            conn: Mutex::new(conn),
            db_path: path_ref.to_string_lossy().to_string(),
            _inode_lease: inode_lease,
        };
        store.migrate()?;
        store.wal_checkpoint();
        if let Some(ref ids) = pre_open_ids {
            crate::secure_fs::secure_sqlite_files_post_open_with_identity(path_ref, Some(ids))?;
        }
        Ok(store)
    }

    fn wal_checkpoint(&self) {
        if let Ok(conn) = self.conn() {
            let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
        }
    }

    fn conn(&self) -> anyhow::Result<std::sync::MutexGuard<'_, Connection>> {
        self.conn
            .lock()
            .map_err(|e| anyhow::anyhow!("Mutex poisoned: {}", e))
    }

    pub fn backup(&self, dest: &str) -> anyhow::Result<()> {
        // Flush WAL then copy the database file
        let conn = self.conn()?;
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
        drop(conn);
        std::fs::copy(&self.db_path, dest)?;
        Ok(())
    }

    pub fn vacuum(&self) -> anyhow::Result<()> {
        let conn = self.conn()?;
        conn.execute_batch("VACUUM;")?;
        Ok(())
    }

    fn migrate(&self) -> anyhow::Result<()> {
        let conn = self.conn()?;
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS schema_version (
                version INTEGER PRIMARY KEY
            );

            CREATE TABLE IF NOT EXISTS services (
                id          TEXT PRIMARY KEY,
                name        TEXT NOT NULL UNIQUE,
                image       TEXT NOT NULL,
                desired_replicas INTEGER NOT NULL DEFAULT 1,
                restart_policy  TEXT NOT NULL DEFAULT 'Always',
                created_at  TEXT NOT NULL,
                updated_at  TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS service_ports (
                service_id  TEXT NOT NULL REFERENCES services(id) ON DELETE CASCADE,
                published   INTEGER NOT NULL,
                target      INTEGER NOT NULL,
                protocol    TEXT NOT NULL DEFAULT 'Tcp'
            );

            CREATE TABLE IF NOT EXISTS service_env (
                service_id  TEXT NOT NULL REFERENCES services(id) ON DELETE CASCADE,
                key         TEXT NOT NULL,
                value       TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS service_volumes (
                service_id  TEXT NOT NULL REFERENCES services(id) ON DELETE CASCADE,
                source      TEXT NOT NULL,
                target      TEXT NOT NULL,
                read_only   INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS service_networks (
                service_id  TEXT NOT NULL REFERENCES services(id) ON DELETE CASCADE,
                network     TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS service_labels (
                service_id  TEXT NOT NULL REFERENCES services(id) ON DELETE CASCADE,
                key         TEXT NOT NULL,
                value       TEXT NOT NULL,
                PRIMARY KEY (service_id, key)
            );

            CREATE TABLE IF NOT EXISTS containers (
                container_name TEXT PRIMARY KEY,
                service_id  TEXT NOT NULL REFERENCES services(id) ON DELETE CASCADE,
                image       TEXT NOT NULL,
                replica_seq INTEGER NOT NULL,
                state       TEXT NOT NULL DEFAULT 'Created',
                created_at  TEXT NOT NULL,
                node_id     TEXT NOT NULL DEFAULT '',
                ip_address  TEXT NOT NULL DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS task_placements (
                service_id  TEXT NOT NULL REFERENCES services(id) ON DELETE CASCADE,
                replica_seq INTEGER NOT NULL,
                node_id     INTEGER NOT NULL,
                PRIMARY KEY (service_id, replica_seq)
            );

            CREATE TABLE IF NOT EXISTS deployments (
                id          TEXT PRIMARY KEY,
                service_id  TEXT NOT NULL REFERENCES services(id) ON DELETE CASCADE,
                image       TEXT NOT NULL,
                replicas    INTEGER NOT NULL,
                strategy    TEXT NOT NULL DEFAULT 'rolling',
                status      TEXT NOT NULL DEFAULT 'pending',
                created_at  TEXT NOT NULL,
                finished_at TEXT
            );

            CREATE TABLE IF NOT EXISTS autoscale_config (
                service_id          TEXT PRIMARY KEY REFERENCES services(id) ON DELETE CASCADE,
                min_replicas        INTEGER NOT NULL DEFAULT 1,
                max_replicas        INTEGER NOT NULL DEFAULT 10,
                cpu_target_percent  REAL,
                mem_target_percent  REAL,
                cooldown_seconds    INTEGER NOT NULL DEFAULT 60,
                paused              INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS alert_rules (
                id          TEXT PRIMARY KEY,
                name        TEXT NOT NULL,
                metric      TEXT NOT NULL,
                operator    TEXT NOT NULL,
                threshold   REAL NOT NULL,
                duration_secs INTEGER NOT NULL DEFAULT 0,
                enabled     INTEGER NOT NULL DEFAULT 1,
                created_at  TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS overlay_peers (
                node_id INTEGER PRIMARY KEY,
                public_key TEXT NOT NULL UNIQUE,
                endpoint TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS overlay_peer_revocations (
                node_id INTEGER PRIMARY KEY,
                revoked_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE IF NOT EXISTS raft_applier_cursor (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                log_index INTEGER NOT NULL DEFAULT 0
            );
            INSERT OR IGNORE INTO raft_applier_cursor (id, log_index) VALUES (1, 0);
            INSERT OR IGNORE INTO schema_version (version) VALUES (9);

            INSERT OR IGNORE INTO schema_version (version) VALUES (1);

            CREATE TABLE IF NOT EXISTS autoscale_events (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                service_id  TEXT NOT NULL REFERENCES services(id) ON DELETE CASCADE,
                decision    TEXT NOT NULL,
                replicas_from INTEGER NOT NULL,
                replicas_to INTEGER NOT NULL,
                reason      TEXT NOT NULL DEFAULT '',
                created_at  TEXT NOT NULL
            );
            INSERT OR IGNORE INTO schema_version (version) VALUES (2);

            CREATE TABLE IF NOT EXISTS alert_events (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                channel_id  TEXT NOT NULL,
                channel_type TEXT NOT NULL DEFAULT '',
                metric      TEXT NOT NULL DEFAULT '',
                value       REAL NOT NULL DEFAULT 0,
                threshold   REAL NOT NULL DEFAULT 0,
                message     TEXT NOT NULL DEFAULT '',
                severity    TEXT NOT NULL DEFAULT 'info',
                status      TEXT NOT NULL DEFAULT 'sent',
                created_at  TEXT NOT NULL
            );
            INSERT OR IGNORE INTO schema_version (version) VALUES (3);

            CREATE TABLE IF NOT EXISTS alert_channels (
                id           TEXT PRIMARY KEY,
                channel_type TEXT NOT NULL,
                name         TEXT NOT NULL DEFAULT '',
                config_json  TEXT NOT NULL DEFAULT '{}',
                enabled      INTEGER NOT NULL DEFAULT 1,
                created_at   TEXT NOT NULL
            );
            INSERT OR IGNORE INTO schema_version (version) VALUES (4);
            ",
        )?;

        // Migration v5: add ip_address column to containers table (if not exists)
        let has_ip = conn
            .prepare("SELECT ip_address FROM containers LIMIT 1")
            .is_ok();
        if !has_ip {
            conn.execute_batch(
                "ALTER TABLE containers ADD COLUMN ip_address TEXT NOT NULL DEFAULT '';
                 INSERT OR IGNORE INTO schema_version (version) VALUES (5);",
            )?;
        }

        // Migration v6: add secrets vault
        let has_secrets = conn.prepare("SELECT name FROM secrets LIMIT 1").is_ok();
        if !has_secrets {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS secrets (
                    name            TEXT PRIMARY KEY,
                    encrypted_value TEXT NOT NULL,
                    created_at      TEXT NOT NULL,
                    updated_at      TEXT NOT NULL
                );
                INSERT OR IGNORE INTO schema_version (version) VALUES (6);",
            )?;
        }

        // Migration v7: add proxy_routes table
        let has_proxy_routes = conn
            .prepare("SELECT domain FROM proxy_routes LIMIT 1")
            .is_ok();
        if !has_proxy_routes {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS proxy_routes (
                    domain       TEXT PRIMARY KEY,
                    target_port  INTEGER NOT NULL,
                    service_name TEXT NOT NULL,
                    tls          INTEGER NOT NULL DEFAULT 0
                );
                INSERT OR IGNORE INTO schema_version (version) VALUES (7);",
            )?;
        }

        // Migration v8: autoscale metrics history for predictive scaling
        let has_metrics = conn
            .prepare("SELECT service_id FROM autoscale_metrics LIMIT 1")
            .is_ok();
        if !has_metrics {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS autoscale_metrics (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    service_id  TEXT NOT NULL REFERENCES services(id) ON DELETE CASCADE,
                    avg_cpu     REAL NOT NULL,
                    max_mem_pct REAL NOT NULL DEFAULT 0,
                    replicas    INTEGER NOT NULL DEFAULT 0,
                    collected_at TEXT NOT NULL DEFAULT (datetime('now'))
                );
                CREATE INDEX IF NOT EXISTS idx_autoscale_metrics_svc_time
                    ON autoscale_metrics(service_id, collected_at);
                INSERT OR IGNORE INTO schema_version (version) VALUES (8);",
            )?;
        }

        Ok(())
    }

    fn load_ports(&self, conn: &Connection, service_id: &str) -> anyhow::Result<Vec<PortMapping>> {
        let mut stmt = conn.prepare(
            "SELECT published, target, protocol FROM service_ports WHERE service_id = ?1",
        )?;
        let ports = stmt
            .query_map(params![service_id], |row| {
                Ok(PortMapping {
                    published: row.get(0)?,
                    target: row.get(1)?,
                    protocol: {
                        let p: String = row.get(2)?;
                        serde_json::from_str(&format!("\"{p}\"")).unwrap_or_default()
                    },
                })
            })?
            .filter_map(|r| r.ok())
            .collect();
        Ok(ports)
    }

    fn load_env(&self, conn: &Connection, service_id: &str) -> anyhow::Result<Vec<EnvVar>> {
        let mut stmt = conn.prepare("SELECT key, value FROM service_env WHERE service_id = ?1")?;
        let env = stmt
            .query_map(params![service_id], |row| {
                Ok(EnvVar {
                    key: row.get(0)?,
                    value: row.get(1)?,
                })
            })?
            .filter_map(|r| r.ok())
            .collect();
        Ok(env)
    }

    fn load_volumes(
        &self,
        conn: &Connection,
        service_id: &str,
    ) -> anyhow::Result<Vec<VolumeMount>> {
        let mut stmt = conn.prepare(
            "SELECT source, target, read_only FROM service_volumes WHERE service_id = ?1",
        )?;
        let volumes = stmt
            .query_map(params![service_id], |row| {
                let read_only: i32 = row.get(2)?;
                Ok(VolumeMount {
                    source: row.get(0)?,
                    target: row.get(1)?,
                    read_only: read_only != 0,
                })
            })?
            .filter_map(|r| r.ok())
            .collect();
        Ok(volumes)
    }

    fn load_networks(&self, conn: &Connection, service_id: &str) -> anyhow::Result<Vec<String>> {
        let mut stmt =
            conn.prepare("SELECT network FROM service_networks WHERE service_id = ?1")?;
        let networks = stmt
            .query_map(params![service_id], |row| row.get::<_, String>(0))?
            .filter_map(|r| r.ok())
            .collect();
        Ok(networks)
    }

    fn load_labels(
        &self,
        conn: &Connection,
        service_id: &str,
    ) -> anyhow::Result<std::collections::HashMap<String, String>> {
        let mut stmt = conn
            .prepare("SELECT key, value FROM service_labels WHERE service_id = ?1 ORDER BY key")?;
        let labels = stmt
            .query_map(params![service_id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<std::collections::HashMap<_, _>>>()?;
        Ok(labels)
    }

    pub fn create_service(&self, spec: &ServiceSpec) -> anyhow::Result<()> {
        let conn = self.conn()?;
        conn.execute(
            "INSERT INTO services (id, name, image, desired_replicas, restart_policy, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                spec.id,
                spec.name,
                spec.image,
                spec.desired_replicas,
                format!("{:?}", spec.restart_policy),
                spec.created_at.to_rfc3339(),
                spec.updated_at.to_rfc3339(),
            ],
        )?;

        // Ports
        let mut stmt = conn.prepare(
            "INSERT INTO service_ports (service_id, published, target, protocol) VALUES (?1, ?2, ?3, ?4)",
        )?;
        for p in &spec.ports {
            stmt.execute(params![
                spec.id,
                p.published,
                p.target,
                format!("{:?}", p.protocol)
            ])?;
        }

        // Env vars
        let mut stmt =
            conn.prepare("INSERT INTO service_env (service_id, key, value) VALUES (?1, ?2, ?3)")?;
        for e in &spec.env {
            stmt.execute(params![spec.id, e.key, e.value])?;
        }

        // Volumes
        let mut stmt = conn.prepare(
            "INSERT INTO service_volumes (service_id, source, target, read_only) VALUES (?1, ?2, ?3, ?4)",
        )?;
        for v in &spec.volumes {
            stmt.execute(params![spec.id, v.source, v.target, v.read_only as i32])?;
        }

        // Networks
        let mut stmt =
            conn.prepare("INSERT INTO service_networks (service_id, network) VALUES (?1, ?2)")?;
        for n in &spec.networks {
            stmt.execute(params![spec.id, n])?;
        }

        for (key, value) in &spec.labels {
            conn.execute(
                "INSERT INTO service_labels (service_id, key, value) VALUES (?1, ?2, ?3)",
                params![spec.id, key, value],
            )?;
        }

        Ok(())
    }
    /// Idempotent create used by the Raft applier: replays of the same
    /// committed entry converge instead of failing on UNIQUE(name).
    pub fn upsert_service(&self, spec: &ServiceSpec) -> anyhow::Result<()> {
        self.upsert_services_atomic(std::slice::from_ref(spec))
    }

    /// Atomically insert or replace a set of desired services. Existing IDs
    /// are retained by name so placements and container foreign keys remain stable.
    pub fn upsert_services_atomic(&self, specs: &[ServiceSpec]) -> anyhow::Result<()> {
        if specs.is_empty() {
            anyhow::bail!("stack must contain at least one service");
        }
        let mut names = std::collections::HashSet::new();
        let mut ids = std::collections::HashSet::new();
        for spec in specs {
            if spec.name.trim().is_empty() || spec.image.trim().is_empty() {
                anyhow::bail!("service name and image must not be empty");
            }
            if !names.insert(spec.name.as_str()) {
                anyhow::bail!("duplicate service name '{}' in stack request", spec.name);
            }
            if !ids.insert(spec.id.as_str()) {
                anyhow::bail!("duplicate service id '{}' in stack request", spec.id);
            }
        }

        let conn = self.conn()?;
        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> anyhow::Result<()> {
            for requested in specs {
                let existing = {
                    let mut stmt =
                        conn.prepare("SELECT id FROM services WHERE id = ?1 OR name = ?2 LIMIT 1")?;
                    let mut rows = stmt.query(params![requested.id, requested.name])?;
                    rows.next()?
                        .map(|row| row.get::<_, String>(0))
                        .transpose()?
                };
                let mut spec = requested.clone();
                if let Some(id) = existing.as_ref() {
                    spec.id.clone_from(id);
                    conn.execute(
                        "UPDATE services SET name = ?1, image = ?2, desired_replicas = ?3, restart_policy = ?4, updated_at = ?5 WHERE id = ?6",
                        params![
                            spec.name,
                            spec.image,
                            spec.desired_replicas,
                            format!("{:?}", spec.restart_policy),
                            spec.updated_at.to_rfc3339(),
                            spec.id,
                        ],
                    )?;
                    for table in [
                        "service_ports",
                        "service_env",
                        "service_volumes",
                        "service_networks",
                        "service_labels",
                    ] {
                        conn.execute(
                            &format!("DELETE FROM {table} WHERE service_id = ?1"),
                            params![spec.id],
                        )?;
                    }
                } else {
                    conn.execute(
                        "INSERT INTO services (id, name, image, desired_replicas, restart_policy, created_at, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                        params![
                            spec.id,
                            spec.name,
                            spec.image,
                            spec.desired_replicas,
                            format!("{:?}", spec.restart_policy),
                            spec.created_at.to_rfc3339(),
                            spec.updated_at.to_rfc3339(),
                        ],
                    )?;
                }

                for port in &spec.ports {
                    conn.execute(
                        "INSERT INTO service_ports (service_id, published, target, protocol) VALUES (?1, ?2, ?3, ?4)",
                        params![spec.id, port.published, port.target, format!("{:?}", port.protocol)],
                    )?;
                }
                for env in &spec.env {
                    conn.execute(
                        "INSERT INTO service_env (service_id, key, value) VALUES (?1, ?2, ?3)",
                        params![spec.id, env.key, env.value],
                    )?;
                }
                for volume in &spec.volumes {
                    conn.execute(
                        "INSERT INTO service_volumes (service_id, source, target, read_only) VALUES (?1, ?2, ?3, ?4)",
                        params![spec.id, volume.source, volume.target, volume.read_only as i32],
                    )?;
                }
                for network in &spec.networks {
                    conn.execute(
                        "INSERT INTO service_networks (service_id, network) VALUES (?1, ?2)",
                        params![spec.id, network],
                    )?;
                }
                for (key, value) in &spec.labels {
                    conn.execute(
                        "INSERT INTO service_labels (service_id, key, value) VALUES (?1, ?2, ?3)",
                        params![spec.id, key, value],
                    )?;
                }
            }
            Ok(())
        })();

        if let Err(error) = result {
            let _ = conn.execute_batch("ROLLBACK");
            return Err(error);
        }
        conn.execute_batch("COMMIT")?;
        Ok(())
    }

    /// Remove all services belonging to a stack in one local transaction.
    pub fn delete_stack_services(&self, stack_name: &str) -> anyhow::Result<usize> {
        let conn = self.conn()?;
        let tx = conn.unchecked_transaction()?;
        let removed = tx.execute(
            "DELETE FROM services WHERE id IN (SELECT service_id FROM service_labels WHERE key = 'sparrow.stack' AND value = ?1)",
            params![stack_name],
        )?;
        tx.commit()?;
        Ok(removed)
    }

    pub fn list_services(&self) -> anyhow::Result<Vec<ServiceSpec>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare(
            "SELECT id, name, image, desired_replicas, restart_policy, created_at, updated_at FROM services ORDER BY created_at DESC",
        )?;

        let services = stmt
            .query_map([], |row| {
                let created: String = row.get(5)?;
                let updated: String = row.get(6)?;
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, u32>(3)?,
                    row.get::<_, String>(4)?,
                    created,
                    updated,
                ))
            })?
            .filter_map(|r| r.ok())
            .map(|(id, name, image, desired, rp, created, updated)| {
                let ports = self.load_ports(&conn, &id).unwrap_or_default();
                let env = self.load_env(&conn, &id).unwrap_or_default();
                let volumes = self.load_volumes(&conn, &id).unwrap_or_default();
                let networks = self.load_networks(&conn, &id).unwrap_or_default();
                let labels = self.load_labels(&conn, &id).unwrap_or_default();
                Ok(ServiceSpec {
                    id,
                    name,
                    image,
                    desired_replicas: desired,
                    ports,
                    env,
                    volumes,
                    networks,
                    labels,
                    resources: None,
                    restart_policy: match rp.as_str() {
                        "Always" => RestartPolicy::Always,
                        "OnFailure" => RestartPolicy::OnFailure,
                        "No" => RestartPolicy::No,
                        _ => RestartPolicy::Always,
                    },
                    command: None,
                    autoscaling: None,
                    created_at: created.parse().unwrap_or_else(|_| Utc::now()),
                    updated_at: updated.parse().unwrap_or_else(|_| Utc::now()),
                })
            })
            .filter_map(|r: anyhow::Result<ServiceSpec>| r.ok())
            .collect();

        Ok(services)
    }

    pub fn get_service_with_conn(
        &self,
        conn: &Connection,
        id_or_name: &str,
    ) -> anyhow::Result<Option<ServiceSpec>> {
        let mut stmt = conn.prepare(
            "SELECT id, name, image, desired_replicas, restart_policy, created_at, updated_at
             FROM services WHERE id = ?1 OR name = ?1",
        )?;

        let mut rows = stmt.query_map(params![id_or_name], |row| {
            let created: String = row.get(5)?;
            let updated: String = row.get(6)?;
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, u32>(3)?,
                row.get::<_, String>(4)?,
                created,
                updated,
            ))
        })?;

        match rows.next() {
            Some(Ok((id, name, image, desired, rp, created, updated))) => {
                let ports = self.load_ports(conn, &id).unwrap_or_default();
                let env = self.load_env(conn, &id).unwrap_or_default();
                let volumes = self.load_volumes(conn, &id).unwrap_or_default();
                let networks = self.load_networks(conn, &id).unwrap_or_default();
                let labels = self.load_labels(conn, &id).unwrap_or_default();
                Ok(Some(ServiceSpec {
                    id,
                    name,
                    image,
                    desired_replicas: desired,
                    ports,
                    env,
                    volumes,
                    networks,
                    labels,
                    resources: None,
                    restart_policy: match rp.as_str() {
                        "Always" => RestartPolicy::Always,
                        "OnFailure" => RestartPolicy::OnFailure,
                        "No" => RestartPolicy::No,
                        _ => RestartPolicy::Always,
                    },
                    command: None,
                    autoscaling: None,
                    created_at: created.parse().unwrap_or_else(|_| Utc::now()),
                    updated_at: updated.parse().unwrap_or_else(|_| Utc::now()),
                }))
            }
            _ => Ok(None),
        }
    }

    pub fn get_service(&self, id_or_name: &str) -> anyhow::Result<Option<ServiceSpec>> {
        let conn = self.conn()?;
        self.get_service_with_conn(&conn, id_or_name)
    }

    pub fn delete_service(&self, id_or_name: &str) -> anyhow::Result<bool> {
        let conn = self.conn()?;
        let svc = {
            let mut stmt = conn.prepare("SELECT id FROM services WHERE id = ?1 OR name = ?1")?;
            let mut rows = stmt.query_map(params![id_or_name], |row| row.get::<_, String>(0))?;
            rows.next().transpose()?
        };

        if let Some(svc_id) = svc {
            conn.execute(
                "DELETE FROM service_ports WHERE service_id = ?1",
                params![svc_id],
            )?;
            conn.execute(
                "DELETE FROM service_env WHERE service_id = ?1",
                params![svc_id],
            )?;
            conn.execute(
                "DELETE FROM service_volumes WHERE service_id = ?1",
                params![svc_id],
            )?;
            conn.execute(
                "DELETE FROM service_networks WHERE service_id = ?1",
                params![svc_id],
            )?;
            conn.execute("DELETE FROM services WHERE id = ?1", params![svc_id])?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub fn update_replicas(&self, id_or_name: &str, replicas: u32) -> anyhow::Result<bool> {
        let conn = self.conn()?;
        let now = Utc::now().to_rfc3339();
        let affected = conn.execute(
            "UPDATE services SET desired_replicas = ?1, updated_at = ?2 WHERE id = ?3 OR name = ?3",
            params![replicas, now, id_or_name],
        )?;
        Ok(affected > 0)
    }

    /// Atomically replace the Raft-materialized replica assignments.
    pub fn replace_task_placements(&self, placements: &[TaskPlacement]) -> anyhow::Result<()> {
        let mut conn = self.conn()?;
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM task_placements", [])?;
        for placement in placements {
            let node_id = i64::try_from(placement.node_id)
                .map_err(|_| anyhow::anyhow!("node id is out of range"))?;
            tx.execute(
                "INSERT INTO task_placements (service_id, replica_seq, node_id) VALUES (?1, ?2, ?3)",
                params![placement.service_id, placement.replica_seq, node_id],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn list_task_placements(&self) -> anyhow::Result<Vec<TaskPlacement>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare(
            "SELECT service_id, replica_seq, node_id FROM task_placements ORDER BY service_id, replica_seq",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(TaskPlacement {
                service_id: row.get(0)?,
                replica_seq: row.get(1)?,
                node_id: row.get::<_, i64>(2)? as u64,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    pub fn task_placements_for_node(&self, node_id: u64) -> anyhow::Result<Vec<TaskPlacement>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare(
            "SELECT service_id, replica_seq, node_id FROM task_placements WHERE node_id = ?1 ORDER BY service_id, replica_seq",
        )?;
        let rows = stmt.query_map(params![i64::try_from(node_id)?], |row| {
            Ok(TaskPlacement {
                service_id: row.get(0)?,
                replica_seq: row.get(1)?,
                node_id: row.get::<_, i64>(2)? as u64,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    // ── Container tracking ──

    pub fn record_container(
        &self,
        container_name: &str,
        service_id: &str,
        image: &str,
        replica_seq: u32,
        state: &str,
        ip_address: &str,
    ) -> anyhow::Result<()> {
        let conn = self.conn()?;
        let now = Utc::now().to_rfc3339();
        conn.execute(
            "INSERT OR REPLACE INTO containers (container_name, service_id, image, replica_seq, state, created_at, ip_address)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![container_name, service_id, image, replica_seq, state, now, ip_address],
        )?;
        Ok(())
    }

    pub fn record_container_with_ip(
        &self,
        container_name: &str,
        service_id: &str,
        image: &str,
        replica_seq: u32,
        state: &str,
    ) -> anyhow::Result<()> {
        self.record_container(container_name, service_id, image, replica_seq, state, "")
    }

    pub fn update_container_state(
        &self,
        container_name: &str,
        state: &str,
    ) -> anyhow::Result<bool> {
        let conn = self.conn()?;
        let affected = conn.execute(
            "UPDATE containers SET state = ?1 WHERE container_name = ?2",
            params![state, container_name],
        )?;
        Ok(affected > 0)
    }

    pub fn get_service_containers(&self, service_id: &str) -> anyhow::Result<Vec<ContainerStatus>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare(
            "SELECT container_name, service_id, image, replica_seq, state, created_at, node_id, ip_address
             FROM containers WHERE service_id = ?1 ORDER BY replica_seq",
        )?;

        let containers = stmt
            .query_map(params![service_id], |row| {
                let state_str: String = row.get(4)?;
                let created: String = row.get(5)?;
                let ip: String = row.get(7)?;
                let container_state = match state_str.as_str() {
                    "Running" => ContainerState::Running,
                    "Exited" => ContainerState::Exited,
                    "Paused" => ContainerState::Paused,
                    "Created" => ContainerState::Created,
                    _ => ContainerState::Unknown,
                };
                Ok(ContainerStatus {
                    id: row.get(0)?,
                    service_id: row.get(1)?,
                    node_id: row.get(6)?,
                    name: row.get(0)?,
                    image: row.get(2)?,
                    state: container_state,
                    exit_code: None,
                    cpu_percent: None,
                    mem_bytes: None,
                    started_at: created.parse().ok(),
                    ip_address: if ip.is_empty() { None } else { Some(ip) },
                })
            })?
            .filter_map(|r| r.ok())
            .collect();

        Ok(containers)
    }

    // ── Autoscaling config ──

    pub fn set_autoscale(
        &self,
        service_id: &str,
        config: &AutoscalingConfig,
        paused: bool,
    ) -> anyhow::Result<()> {
        let conn = self.conn()?;
        let cooldown_seconds = i64::try_from(config.cooldown_seconds)?;
        conn.execute(
            "INSERT OR REPLACE INTO autoscale_config
             (service_id, min_replicas, max_replicas, cpu_target_percent, mem_target_percent, cooldown_seconds, paused)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                service_id,
                config.min_replicas,
                config.max_replicas,
                config.cpu_target_percent,
                config.memory_target_percent,
                cooldown_seconds,
                paused as i32,
            ],
        )?;
        Ok(())
    }

    pub fn get_autoscale(
        &self,
        service_id: &str,
    ) -> anyhow::Result<Option<(AutoscalingConfig, bool)>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare(
            "SELECT min_replicas, max_replicas, cpu_target_percent, mem_target_percent, cooldown_seconds, paused
             FROM autoscale_config WHERE service_id = ?1",
        )?;

        let mut rows = stmt.query_map(params![service_id], |row| {
            let paused: i32 = row.get(5)?;
            let cooldown_seconds: i64 = row.get(4)?;
            let cooldown_seconds = u64::try_from(cooldown_seconds)
                .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(4, cooldown_seconds))?;
            Ok((
                AutoscalingConfig {
                    min_replicas: row.get(0)?,
                    max_replicas: row.get(1)?,
                    cpu_target_percent: row.get(2)?,
                    memory_target_percent: row.get(3)?,
                    cooldown_seconds,
                },
                paused != 0,
            ))
        })?;

        Ok(rows.next().transpose()?)
    }

    /// Delete an autoscale policy. Returns true if one existed.
    pub fn delete_autoscale(&self, service_id: &str) -> anyhow::Result<bool> {
        let conn = self.conn()?;
        let affected = conn.execute(
            "DELETE FROM autoscale_config WHERE service_id = ?1",
            params![service_id],
        )?;
        Ok(affected > 0)
    }

    pub fn record_autoscale_event(
        &self,
        service_id: &str,
        decision: &str,
        replicas_from: u32,
        replicas_to: u32,
        reason: &str,
    ) -> anyhow::Result<()> {
        let conn = self.conn()?;
        conn.execute(
            "INSERT INTO autoscale_events (service_id, decision, replicas_from, replicas_to, reason, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![service_id, decision, replicas_from, replicas_to, reason, Utc::now().to_rfc3339()],
        )?;
        Ok(())
    }

    pub fn list_autoscale_events(
        &self,
        service_id: &str,
        limit: u32,
    ) -> anyhow::Result<Vec<AutoscaleEvent>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare(
            "SELECT decision, replicas_from, replicas_to, reason, created_at
             FROM autoscale_events WHERE service_id = ?1 ORDER BY created_at DESC LIMIT ?2",
        )?;
        let events = stmt
            .query_map(params![service_id, limit], |row| {
                Ok(AutoscaleEvent {
                    decision: row.get(0)?,
                    replicas_from: row.get(1)?,
                    replicas_to: row.get(2)?,
                    reason: row.get(3)?,
                    created_at: row.get(4)?,
                })
            })?
            .filter_map(|r| r.ok())
            .collect();
        Ok(events)
    }

    pub fn list_alert_rules(&self) -> anyhow::Result<Vec<AlertRule>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare(
            "SELECT id, name, metric, operator, threshold, duration_secs, enabled, created_at
             FROM alert_rules ORDER BY created_at DESC",
        )?;
        let rules = stmt
            .query_map([], |row| {
                Ok(AlertRule {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    metric: row.get(2)?,
                    operator: row.get(3)?,
                    threshold: row.get(4)?,
                    duration_secs: row.get(5)?,
                    enabled: row.get::<_, i32>(6)? != 0,
                    created_at: row.get(7)?,
                })
            })?
            .filter_map(|r| r.ok())
            .collect();
        Ok(rules)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_alert_event(
        &self,
        channel_id: &str,
        channel_type: &str,
        metric: &str,
        value: f64,
        threshold: f64,
        message: &str,
        severity: &str,
    ) -> anyhow::Result<()> {
        let conn = self.conn()?;
        conn.execute(
            "INSERT INTO alert_events (channel_id, channel_type, metric, value, threshold, message, severity, status, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'sent', ?8)",
            params![
                channel_id,
                channel_type,
                metric,
                value,
                threshold,
                message,
                severity,
                Utc::now().to_rfc3339(),
            ],
        )?;
        Ok(())
    }

    pub fn list_alert_events(&self, limit: u32) -> anyhow::Result<Vec<AlertEventRecord>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare(
            "SELECT channel_id, channel_type, metric, value, threshold, message, severity, status, created_at
             FROM alert_events ORDER BY created_at DESC LIMIT ?1",
        )?;
        let events = stmt
            .query_map(params![limit], |row| {
                Ok(AlertEventRecord {
                    channel_id: row.get(0)?,
                    channel_type: row.get(1)?,
                    metric: row.get(2)?,
                    value: row.get(3)?,
                    threshold: row.get(4)?,
                    message: row.get(5)?,
                    severity: row.get(6)?,
                    status: row.get(7)?,
                    created_at: row.get(8)?,
                })
            })?
            .filter_map(|r| r.ok())
            .collect();
        Ok(events)
    }

    pub fn record_alert_channel(
        &self,
        id: &str,
        channel_type: &str,
        name: &str,
        config_json: &str,
        enabled: bool,
    ) -> anyhow::Result<()> {
        let conn = self.conn()?;
        let encrypted = crypto::encrypt(config_json, "sparrow-alert-key");
        conn.execute(
            "INSERT INTO alert_channels (id, channel_type, name, config_json, enabled, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                id,
                channel_type,
                name,
                encrypted,
                enabled as i32,
                Utc::now().to_rfc3339(),
            ],
        )?;
        Ok(())
    }

    pub fn list_alert_channels(&self) -> anyhow::Result<Vec<AlertChannelRecord>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare(
            "SELECT id, channel_type, name, config_json, enabled, created_at
             FROM alert_channels ORDER BY created_at DESC",
        )?;
        let channels = stmt
            .query_map([], |row| {
                let encrypted: String = row.get(3)?;
                let decrypted = crypto::decrypt(&encrypted, "sparrow-alert-key")
                    .unwrap_or_else(|| encrypted.clone());
                Ok(AlertChannelRecord {
                    id: row.get(0)?,
                    channel_type: row.get(1)?,
                    name: row.get(2)?,
                    config_json: decrypted,
                    enabled: row.get::<_, i32>(4)? != 0,
                    created_at: row.get(5)?,
                })
            })?
            .filter_map(|r| r.ok())
            .collect();
        Ok(channels)
    }

    // ── Secrets Vault ──

    /// Store an encrypted secret value (upsert).
    pub fn set_secret(&self, name: &str, encrypted_value: &str) -> anyhow::Result<()> {
        let conn = self.conn()?;
        conn.execute(
            "INSERT INTO secrets (name, encrypted_value, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(name) DO UPDATE SET encrypted_value = ?2, updated_at = ?4",
            params![
                name,
                encrypted_value,
                Utc::now().to_rfc3339(),
                Utc::now().to_rfc3339()
            ],
        )?;
        Ok(())
    }

    /// Retrieve encrypted secret by name.
    pub fn get_secret(&self, name: &str) -> anyhow::Result<Option<String>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare("SELECT encrypted_value FROM secrets WHERE name = ?1")?;
        let result = stmt
            .query_map(params![name], |row| row.get::<_, String>(0))?
            .next()
            .transpose()?;
        Ok(result)
    }

    /// List all secret names (never decrypts).
    pub fn list_secrets(&self) -> anyhow::Result<Vec<String>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare("SELECT name FROM secrets ORDER BY name")?;
        let names = stmt
            .query_map([], |row| row.get::<_, String>(0))?
            .filter_map(|r| r.ok())
            .collect();
        Ok(names)
    }

    /// Delete a secret by name. Returns true if existed.
    pub fn delete_secret(&self, name: &str) -> anyhow::Result<bool> {
        let conn = self.conn()?;
        let affected = conn.execute("DELETE FROM secrets WHERE name = ?1", params![name])?;
        Ok(affected > 0)
    }

    pub fn save_proxy_route(
        &self,
        domain: &str,
        target_port: u16,
        service_name: &str,
        tls: bool,
    ) -> anyhow::Result<()> {
        let conn = self.conn()?;
        conn.execute(
            "INSERT OR REPLACE INTO proxy_routes (domain, target_port, service_name, tls) VALUES (?1, ?2, ?3, ?4)",
            params![domain, target_port, service_name, tls as i32],
        )?;
        Ok(())
    }

    pub fn delete_proxy_route(&self, domain: &str) -> anyhow::Result<bool> {
        let conn = self.conn()?;
        let affected = conn.execute(
            "DELETE FROM proxy_routes WHERE domain = ?1",
            params![domain],
        )?;
        Ok(affected > 0)
    }

    pub fn list_proxy_routes(&self) -> anyhow::Result<Vec<(String, u16, String, bool)>> {
        let conn = self.conn()?;
        let mut stmt =
            conn.prepare("SELECT domain, target_port, service_name, tls FROM proxy_routes")?;
        let rows = stmt.query_map([], |row| {
            let tls_val: i32 = row.get(3)?;
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, u16>(1)?,
                row.get::<_, String>(2)?,
                tls_val != 0,
            ))
        })?;
        let mut routes = vec![];
        for val in rows.flatten() {
            routes.push(val);
        }
        Ok(routes)
    }

    pub fn get_active_container_ips(
        &self,
    ) -> anyhow::Result<std::collections::HashMap<String, Vec<String>>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare(
            "SELECT s.name, c.ip_address 
             FROM containers c 
             JOIN services s ON c.service_id = s.id 
             WHERE c.state = 'Running' AND c.ip_address != ''",
        )?;

        let mut map: std::collections::HashMap<String, Vec<String>> =
            std::collections::HashMap::new();
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;

        for (service_name, ip) in rows.flatten() {
            map.entry(service_name).or_default().push(ip);
        }
        Ok(map)
    }

    /// `service_id` MUST be `ServiceSpec::id` (`svc_*`), not the service name:
    /// `autoscale_metrics.service_id` has `REFERENCES services(id) ON DELETE CASCADE`.
    pub fn record_autoscale_metric(
        &self,
        service_id: &str,
        avg_cpu: f64,
        max_mem_pct: f64,
        replicas: u32,
    ) -> anyhow::Result<()> {
        let conn = self.conn()?;
        conn.execute(
            "INSERT INTO autoscale_metrics (service_id, avg_cpu, max_mem_pct, replicas)
             VALUES (?1, ?2, ?3, ?4)",
            params![service_id, avg_cpu, max_mem_pct, replicas],
        )?;
        Ok(())
    }

    /// Load recent metric history for predictive scaling (last N data points).
    /// Returns Vec of (avg_cpu, max_mem_pct) ordered oldest-first.
    pub fn load_recent_metrics(
        &self,
        service_id: &str,
        limit: u32,
    ) -> anyhow::Result<Vec<(f64, f64)>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare(
            "SELECT avg_cpu, max_mem_pct FROM autoscale_metrics
             WHERE service_id = ?1 ORDER BY collected_at DESC LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![service_id, limit], |row| {
            Ok((row.get::<_, f64>(0)?, row.get::<_, f64>(1)?))
        })?;
        let mut points: Vec<(f64, f64)> = rows.flatten().collect();
        points.reverse();
        Ok(points)
    }

    /// Prune old metric data older than the given number of hours.
    pub fn prune_autoscale_metrics(&self, older_than_hours: u32) -> anyhow::Result<()> {
        let conn = self.conn()?;
        conn.execute(
            "DELETE FROM autoscale_metrics WHERE collected_at < datetime('now', ?1)",
            params![format!("-{older_than_hours} hours")],
        )?;
        Ok(())
    }
}

impl StateStore {
    /// Replicate a node's public WireGuard metadata; the private key is never stored here.
    pub fn upsert_overlay_peer(&self, peer: &crate::network::OverlayPeer) -> anyhow::Result<()> {
        crate::network::validate_overlay_peer_metadata(peer)?;
        let conn = self.conn()?;
        let revoked: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM overlay_peer_revocations WHERE node_id = ?1)",
            params![peer.node_id],
            |row| row.get(0),
        )?;
        if revoked {
            // A replayed or delayed self-registration must never clear an
            // administrative tombstone. Only OP_RESTORE_OVERLAY_PEER may do so.
            return Ok(());
        }
        conn.execute(
            "INSERT INTO overlay_peers (node_id, public_key, endpoint) VALUES (?1, ?2, ?3) ON CONFLICT(node_id) DO UPDATE SET public_key=excluded.public_key, endpoint=excluded.endpoint",
            params![peer.node_id, peer.public_key, peer.endpoint],
        )?;
        Ok(())
    }

    pub fn delete_overlay_peer(&self, node_id: u8) -> anyhow::Result<bool> {
        let mut conn = self.conn()?;
        let tx = conn.transaction()?;
        let deleted = tx.execute(
            "DELETE FROM overlay_peers WHERE node_id = ?1",
            params![node_id],
        )? > 0;
        tx.execute(
            "INSERT OR IGNORE INTO overlay_peer_revocations(node_id) VALUES (?1)",
            params![node_id],
        )?;
        tx.commit()?;
        Ok(deleted)
    }
    pub fn restore_overlay_peer(&self, peer: &crate::network::OverlayPeer) -> anyhow::Result<()> {
        crate::network::validate_overlay_peer_metadata(peer)?;
        let mut conn = self.conn()?;
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM overlay_peer_revocations WHERE node_id = ?1",
            params![peer.node_id],
        )?;
        tx.execute(
            "INSERT INTO overlay_peers(node_id, public_key, endpoint) VALUES (?1, ?2, ?3) ON CONFLICT(node_id) DO UPDATE SET public_key=excluded.public_key, endpoint=excluded.endpoint",
            params![peer.node_id, peer.public_key, peer.endpoint],
        )?;
        tx.commit()?;
        Ok(())
    }
    pub fn is_overlay_peer_revoked(&self, node_id: u8) -> anyhow::Result<bool> {
        let conn = self.conn()?;
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM overlay_peer_revocations WHERE node_id = ?1)",
            params![node_id],
            |row| row.get(0),
        )?)
    }
    pub fn list_revoked_overlay_peer_ids(&self) -> anyhow::Result<std::collections::HashSet<u8>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare("SELECT node_id FROM overlay_peer_revocations")?;
        let ids = stmt.query_map([], |row| row.get(0))?;
        ids.collect::<Result<std::collections::HashSet<_>, _>>()
            .map_err(Into::into)
    }
    pub fn raft_applier_cursor(&self) -> anyhow::Result<u64> {
        let conn = self.conn()?;
        let index: i64 = conn.query_row(
            "SELECT log_index FROM raft_applier_cursor WHERE id = 1",
            [],
            |row| row.get(0),
        )?;
        u64::try_from(index).map_err(Into::into)
    }
    pub fn set_raft_applier_cursor(&self, index: u64) -> anyhow::Result<()> {
        let index = i64::try_from(index)?;
        let conn = self.conn()?;
        conn.execute(
            "UPDATE raft_applier_cursor SET log_index = MAX(log_index, ?1) WHERE id = 1",
            params![index],
        )?;
        Ok(())
    }

    /// Clear only tables whose state is materialized from committed Raft
    /// commands. The caller advances the projection cursor after replay ends.
    pub fn reset_raft_projection(&self) -> anyhow::Result<()> {
        let mut conn = self.conn()?;
        let tx = conn.transaction()?;
        tx.execute_batch(
            "DELETE FROM task_placements;
             DELETE FROM secrets;
             DELETE FROM autoscale_config;
             DELETE FROM proxy_routes;
             DELETE FROM overlay_peers;
             DELETE FROM overlay_peer_revocations;
             DELETE FROM service_ports;
             DELETE FROM service_env;
             DELETE FROM service_volumes;
             DELETE FROM service_networks;
             DELETE FROM service_labels;
             DELETE FROM services;",
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Atomically replace all Raft-materialized state and its replay cursor.
    /// The supplied requests must be a validated materialized projection.
    pub fn restore_raft_projection(
        &self,
        cursor: u64,
        projection: &[(u64, ProjectionRequest)],
    ) -> anyhow::Result<()> {
        use rusqlite::Transaction;

        fn insert_service(tx: &Transaction<'_>, spec: &ServiceSpec) -> anyhow::Result<()> {
            if spec.name.trim().is_empty() || spec.image.trim().is_empty() {
                anyhow::bail!("snapshot service name and image must not be empty");
            }
            tx.execute(
                "INSERT INTO services (id, name, image, desired_replicas, restart_policy, created_at, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![spec.id, spec.name, spec.image, spec.desired_replicas, format!("{:?}", spec.restart_policy), spec.created_at.to_rfc3339(), spec.updated_at.to_rfc3339()],
            )?;
            for port in &spec.ports {
                tx.execute(
                    "INSERT INTO service_ports (service_id, published, target, protocol) VALUES (?1, ?2, ?3, ?4)",
                    params![spec.id, port.published, port.target, format!("{:?}", port.protocol)],
                )?;
            }
            for env in &spec.env {
                tx.execute(
                    "INSERT INTO service_env (service_id, key, value) VALUES (?1, ?2, ?3)",
                    params![spec.id, env.key, env.value],
                )?;
            }
            for volume in &spec.volumes {
                tx.execute(
                    "INSERT INTO service_volumes (service_id, source, target, read_only) VALUES (?1, ?2, ?3, ?4)",
                    params![spec.id, volume.source, volume.target, volume.read_only as i32],
                )?;
            }
            for network in &spec.networks {
                tx.execute(
                    "INSERT INTO service_networks (service_id, network) VALUES (?1, ?2)",
                    params![spec.id, network],
                )?;
            }
            for (key, value) in &spec.labels {
                tx.execute(
                    "INSERT INTO service_labels (service_id, key, value) VALUES (?1, ?2, ?3)",
                    params![spec.id, key, value],
                )?;
            }
            Ok(())
        }

        fn upsert_peer(
            tx: &Transaction<'_>,
            peer: &crate::network::OverlayPeer,
            restore: bool,
        ) -> anyhow::Result<()> {
            crate::network::validate_overlay_peer_metadata(peer)?;
            let node_id = i64::from(peer.node_id);
            if restore {
                tx.execute(
                    "DELETE FROM overlay_peer_revocations WHERE node_id = ?1",
                    params![node_id],
                )?;
            } else {
                let revoked: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM overlay_peer_revocations WHERE node_id = ?1)",
                    params![node_id],
                    |row| row.get(0),
                )?;
                if revoked {
                    return Ok(());
                }
            }
            tx.execute(
                "INSERT INTO overlay_peers (node_id, public_key, endpoint) VALUES (?1, ?2, ?3) ON CONFLICT(node_id) DO UPDATE SET public_key=excluded.public_key, endpoint=excluded.endpoint",
                params![node_id, peer.public_key, peer.endpoint],
            )?;
            Ok(())
        }

        let mut conn = self.conn()?;
        let tx = conn.transaction()?;
        tx.execute_batch(
            "DELETE FROM task_placements;
             DELETE FROM secrets;
             DELETE FROM autoscale_config;
             DELETE FROM proxy_routes;
             DELETE FROM overlay_peers;
             DELETE FROM overlay_peer_revocations;
             DELETE FROM services;",
        )?;
        let mut pending_placements = None;
        for (_, req) in projection {
            match req.operation.as_str() {
                "restore_projection" => anyhow::bail!("nested snapshot projection is invalid"),
                "upsert_service" => insert_service(&tx, &serde_json::from_slice(&req.payload)?)?,
                "upsert_stack" => {
                    let specs: Vec<ServiceSpec> = serde_json::from_slice(&req.payload)?;
                    anyhow::ensure!(!specs.is_empty(), "snapshot stack must not be empty");
                    for spec in &specs {
                        insert_service(&tx, spec)?;
                    }
                }
                "delete_service" => {
                    tx.execute(
                        "DELETE FROM services WHERE id = ?1 OR name = ?1",
                        params![req.service_id],
                    )?;
                }
                "scale" => {
                    let value: serde_json::Value = serde_json::from_slice(&req.payload)?;
                    let replicas = value
                        .get("replicas")
                        .and_then(serde_json::Value::as_u64)
                        .ok_or_else(|| {
                            anyhow::anyhow!("snapshot scale payload missing replicas")
                        })?;
                    let replicas = i64::try_from(replicas)?;
                    tx.execute(
                        "UPDATE services SET desired_replicas = ?1 WHERE id = ?2 OR name = ?2",
                        params![replicas, req.service_id],
                    )?;
                }
                "set_placements" => {
                    pending_placements =
                        Some(serde_json::from_slice::<Vec<TaskPlacement>>(&req.payload)?);
                }
                "set_secret" => {
                    let value: serde_json::Value = serde_json::from_slice(&req.payload)?;
                    let encrypted = value
                        .get("encrypted_value")
                        .and_then(serde_json::Value::as_str)
                        .ok_or_else(|| {
                            anyhow::anyhow!("snapshot secret payload missing encrypted_value")
                        })?;
                    let now = Utc::now().to_rfc3339();
                    tx.execute(
                        "INSERT INTO secrets (name, encrypted_value, created_at, updated_at) VALUES (?1, ?2, ?3, ?4)",
                        params![req.service_id, encrypted, now, now],
                    )?;
                }
                "set_autoscale" => {
                    let value: serde_json::Value = serde_json::from_slice(&req.payload)?;
                    let config: AutoscalingConfig = serde_json::from_value(
                        value
                            .get("config")
                            .cloned()
                            .unwrap_or(serde_json::Value::Null),
                    )?;
                    let paused = value
                        .get("paused")
                        .and_then(serde_json::Value::as_bool)
                        .unwrap_or(false);
                    let cooldown_seconds = i64::try_from(config.cooldown_seconds)?;
                    tx.execute(
                        "INSERT INTO autoscale_config (service_id, min_replicas, max_replicas, cpu_target_percent, mem_target_percent, cooldown_seconds, paused) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                        params![req.service_id, config.min_replicas, config.max_replicas, config.cpu_target_percent, config.memory_target_percent, cooldown_seconds, paused as i32],
                    )?;
                }
                "save_proxy_route" => {
                    let value: serde_json::Value = serde_json::from_slice(&req.payload)?;
                    let domain = value
                        .get("domain")
                        .and_then(serde_json::Value::as_str)
                        .ok_or_else(|| anyhow::anyhow!("snapshot route missing domain"))?;
                    let port = value
                        .get("target_port")
                        .and_then(serde_json::Value::as_u64)
                        .filter(|port| *port <= u16::MAX as u64)
                        .ok_or_else(|| anyhow::anyhow!("snapshot route has invalid target_port"))?;
                    let port = i64::try_from(port)?;
                    let service = value
                        .get("service_name")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or(&req.service_id);
                    let tls = value
                        .get("tls")
                        .and_then(serde_json::Value::as_bool)
                        .unwrap_or(false);
                    tx.execute(
                        "INSERT INTO proxy_routes (domain, target_port, service_name, tls) VALUES (?1, ?2, ?3, ?4)",
                        params![domain, port, service, tls as i32],
                    )?;
                }
                "upsert_overlay_peer" | "restore_overlay_peer" => {
                    let peer: crate::network::OverlayPeer = serde_json::from_slice(&req.payload)?;
                    upsert_peer(&tx, &peer, req.operation == "restore_overlay_peer")?;
                }
                "delete_overlay_peer" => {
                    let node_id = req.service_id.parse::<u8>()?;
                    tx.execute(
                        "DELETE FROM overlay_peers WHERE node_id = ?1",
                        params![node_id],
                    )?;
                    tx.execute(
                        "INSERT OR IGNORE INTO overlay_peer_revocations (node_id) VALUES (?1)",
                        params![node_id],
                    )?;
                }
                other => anyhow::bail!("unsupported snapshot projection operation: {other}"),
            }
        }
        if let Some(placements) = pending_placements {
            for placement in placements {
                let node_id = i64::try_from(placement.node_id)
                    .map_err(|_| anyhow::anyhow!("snapshot node ID is out of range"))?;
                tx.execute(
                    "INSERT INTO task_placements (service_id, replica_seq, node_id) VALUES (?1, ?2, ?3)",
                    params![placement.service_id, placement.replica_seq, node_id],
                )?;
            }
        }
        let cursor =
            i64::try_from(cursor).map_err(|_| anyhow::anyhow!("snapshot cursor out of range"))?;
        tx.execute(
            "UPDATE raft_applier_cursor SET log_index = ?1 WHERE id = 1",
            params![cursor],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn list_overlay_peers(&self) -> anyhow::Result<Vec<crate::network::OverlayPeer>> {
        let conn = self.conn()?;
        let mut stmt = conn
            .prepare("SELECT node_id, public_key, endpoint FROM overlay_peers ORDER BY node_id")?;
        let rows = stmt.query_map([], |row| {
            Ok(crate::network::OverlayPeer {
                node_id: row.get(0)?,
                public_key: row.get(1)?,
                endpoint: row.get(2)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sparrow_proto::ContainerState;

    fn setup_store() -> (StateStore, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("test.db");
        let store = StateStore::new(db.to_str().unwrap()).unwrap();
        (store, dir.keep())
    }

    #[cfg(unix)]
    #[test]
    fn sqlite_database_and_sidecars_are_owner_only_and_database_symlinks_are_rejected() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        let db = dir.path().join("state.db");
        let store = StateStore::new(db.to_str().unwrap()).unwrap();
        store
            .create_service(&make_spec("secure", "nginx", 1))
            .unwrap();
        crate::secure_fs::secure_sqlite_files(&db).unwrap();
        assert_eq!(
            std::fs::metadata(dir.path()).unwrap().permissions().mode() & 0o777,
            0o755,
            "SQLite hardening must not chmod a caller-owned parent directory"
        );
        let metadata = std::fs::metadata(&db).unwrap();
        assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
        assert_eq!(metadata.uid(), unsafe { libc::geteuid() });
        for suffix in ["-wal", "-shm"] {
            let sidecar = std::path::PathBuf::from(format!("{}{}", db.display(), suffix));
            if sidecar.exists() {
                let metadata = std::fs::metadata(sidecar).unwrap();
                assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
                assert_eq!(metadata.uid(), unsafe { libc::geteuid() });
            }
        }
        drop(store);

        let target = dir.path().join("target.db");
        std::fs::write(&target, b"keep").unwrap();
        let alias = dir.path().join("alias.db");
        std::os::unix::fs::symlink(&target, &alias).unwrap();
        assert!(StateStore::new(alias.to_str().unwrap()).is_err());
        assert_eq!(std::fs::read(target).unwrap(), b"keep");

        let wal_target = dir.path().join("wal-target");
        std::fs::write(&wal_target, b"untouched").unwrap();
        let wal_db = dir.path().join("preflight.db");
        std::os::unix::fs::symlink(&wal_target, dir.path().join("preflight.db-wal")).unwrap();
        assert!(StateStore::new(wal_db.to_str().unwrap()).is_err());
        assert_eq!(std::fs::read(wal_target).unwrap(), b"untouched");
    }

    fn make_spec(name: &str, image: &str, replicas: u32) -> ServiceSpec {
        let mut spec = ServiceSpec::new(name, image);
        spec.desired_replicas = replicas;
        spec
    }

    #[test]
    fn test_create_service() {
        let (store, dir) = setup_store();
        let spec = make_spec("test-svc", "nginx:alpine", 2);
        store.create_service(&spec).unwrap();

        let services = store.list_services().unwrap();
        assert_eq!(services.len(), 1);
        assert_eq!(services[0].name, "test-svc");
        assert_eq!(services[0].image, "nginx:alpine");
        assert_eq!(services[0].desired_replicas, 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_get_service_by_id() {
        let (store, dir) = setup_store();
        let spec = make_spec("get-by-id", "redis:7", 1);
        store.create_service(&spec).unwrap();

        let found = store.get_service(&spec.id).unwrap().unwrap();
        assert_eq!(found.name, "get-by-id");
        assert_eq!(found.id, spec.id);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_get_service_by_name() {
        let (store, dir) = setup_store();
        let spec = make_spec("get-by-name", "postgres:16", 1);
        store.create_service(&spec).unwrap();

        let found = store.get_service("get-by-name").unwrap().unwrap();
        assert_eq!(found.id, spec.id);
        assert_eq!(found.image, "postgres:16");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_update_replicas() {
        let (store, dir) = setup_store();
        let spec = make_spec("scale-test", "nginx", 1);
        store.create_service(&spec).unwrap();

        store.update_replicas(&spec.id, 5).unwrap();
        let updated = store.get_service(&spec.id).unwrap().unwrap();
        assert_eq!(updated.desired_replicas, 5);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_delete_service() {
        let (store, dir) = setup_store();
        let spec = make_spec("del-svc", "alpine", 1);
        store.create_service(&spec).unwrap();

        store.delete_service(&spec.id).unwrap();
        let services = store.list_services().unwrap();
        assert_eq!(services.len(), 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_service_not_found() {
        let (store, dir) = setup_store();
        let result = store.get_service("nonexistent-id").unwrap();
        assert!(result.is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_record_container() {
        let (store, dir) = setup_store();
        let spec = make_spec("container-test", "nginx", 1);
        store.create_service(&spec).unwrap();

        store
            .record_container("web-1", &spec.id, "nginx", 1, "Running", "")
            .unwrap();
        let containers = store.get_service_containers(&spec.id).unwrap();
        assert_eq!(containers.len(), 1);
        assert_eq!(containers[0].name, "web-1");
        assert_eq!(containers[0].state, ContainerState::Running);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_get_service_containers_multiple() {
        let (store, dir) = setup_store();
        let spec = make_spec("multi-container", "nginx", 3);
        store.create_service(&spec).unwrap();

        store
            .record_container("svc-1", &spec.id, "nginx", 1, "Running", "")
            .unwrap();
        store
            .record_container("svc-2", &spec.id, "nginx", 2, "Running", "")
            .unwrap();
        store
            .record_container("svc-3", &spec.id, "nginx", 3, "Failed", "")
            .unwrap();

        let containers = store.get_service_containers(&spec.id).unwrap();
        assert_eq!(containers.len(), 3);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_update_container_state() {
        let (store, dir) = setup_store();
        let spec = make_spec("state-test", "nginx", 1);
        store.create_service(&spec).unwrap();
        store
            .record_container("c1", &spec.id, "nginx", 1, "Running", "")
            .unwrap();
        store.update_container_state("c1", "Stopped").unwrap();

        let containers = store.get_service_containers(&spec.id).unwrap();
        // "Stopped" is not a known variant, maps to ContainerState::Unknown
        assert_eq!(containers[0].state, ContainerState::Unknown);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_set_autoscale() {
        let (store, dir) = setup_store();
        let spec = make_spec("as-test", "nginx", 1);
        store.create_service(&spec).unwrap();

        let config = AutoscalingConfig {
            min_replicas: 2,
            max_replicas: 10,
            cpu_target_percent: Some(70.0),
            memory_target_percent: None,
            cooldown_seconds: 60,
        };
        store.set_autoscale(&spec.id, &config, false).unwrap();

        let (loaded, paused) = store.get_autoscale(&spec.id).unwrap().unwrap();
        assert_eq!(loaded.min_replicas, 2);
        assert_eq!(loaded.max_replicas, 10);
        assert_eq!(loaded.cpu_target_percent, Some(70.0));
        assert!(!paused);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn autoscale_cooldown_rejects_negative_and_checks_sqlite_integer_bounds() {
        let (store, dir) = setup_store();
        let spec = make_spec("autoscale-bounds", "nginx", 1);
        store.create_service(&spec).unwrap();

        let config = |cooldown_seconds| AutoscalingConfig {
            min_replicas: 0,
            max_replicas: 1,
            cpu_target_percent: None,
            memory_target_percent: None,
            cooldown_seconds,
        };

        for value in [0, i64::MAX as u64] {
            store
                .set_autoscale(&spec.id, &config(value), false)
                .unwrap();
            assert_eq!(
                store
                    .get_autoscale(&spec.id)
                    .unwrap()
                    .unwrap()
                    .0
                    .cooldown_seconds,
                value
            );
        }
        assert!(store
            .set_autoscale(&spec.id, &config((i64::MAX as u64) + 1), false)
            .is_err());

        let conn = store.conn().unwrap();
        conn.execute(
            "UPDATE autoscale_config SET cooldown_seconds = -1 WHERE service_id = ?1",
            params![spec.id],
        )
        .unwrap();
        drop(conn);
        assert!(store.get_autoscale(&spec.id).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_pause_autoscale() {
        let (store, dir) = setup_store();
        let spec = make_spec("pause-test", "nginx", 1);
        store.create_service(&spec).unwrap();

        let config = AutoscalingConfig {
            min_replicas: 1,
            max_replicas: 5,
            cpu_target_percent: None,
            memory_target_percent: None,
            cooldown_seconds: 30,
        };
        store.set_autoscale(&spec.id, &config, true).unwrap();

        let (_, paused) = store.get_autoscale(&spec.id).unwrap().unwrap();
        assert!(paused);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_autoscale_not_found() {
        let (store, dir) = setup_store();
        let result = store.get_autoscale("no-such-service").unwrap();
        assert!(result.is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_duplicate_service_name() {
        let (store, dir) = setup_store();
        let spec1 = make_spec("unique-svc", "nginx", 1);
        store.create_service(&spec1).unwrap();

        let spec2 = make_spec("unique-svc", "alpine", 1);
        let result = store.create_service(&spec2);
        assert!(result.is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_list_services_empty() {
        let (store, dir) = setup_store();
        let services = store.list_services().unwrap();
        assert!(services.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_multiple_services() {
        let (store, dir) = setup_store();
        store
            .create_service(&make_spec("svc-a", "nginx", 1))
            .unwrap();
        store
            .create_service(&make_spec("svc-b", "redis", 1))
            .unwrap();
        store
            .create_service(&make_spec("svc-c", "postgres", 1))
            .unwrap();

        let services = store.list_services().unwrap();
        assert_eq!(services.len(), 3);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_stack_upsert_persists_labels_and_delete_is_scoped() {
        let (store, dir) = setup_store();
        let mut web = make_spec("demo_web", "nginx:alpine", 2);
        web.labels
            .insert("sparrow.stack".to_string(), "demo".to_string());
        let mut db = make_spec("demo_db", "postgres:16", 1);
        db.labels
            .insert("sparrow.stack".to_string(), "demo".to_string());
        let unrelated = make_spec("other_api", "example/api:1", 1);

        store
            .upsert_services_atomic(&[web.clone(), db, unrelated])
            .unwrap();
        let found = store.get_service(&web.name).unwrap().unwrap();
        let original_id = found.id.clone();
        assert_eq!(
            found.labels.get("sparrow.stack").map(String::as_str),
            Some("demo")
        );

        let mut updated_web = make_spec("demo_web", "nginx:1.27", 3);
        updated_web
            .labels
            .insert("sparrow.stack".to_string(), "demo".to_string());
        store
            .upsert_services_atomic(std::slice::from_ref(&updated_web))
            .unwrap();
        let updated = store.get_service("demo_web").unwrap().unwrap();
        assert_eq!(updated.id, original_id);
        assert_eq!(updated.image, "nginx:1.27");
        assert_eq!(updated.desired_replicas, 3);

        assert_eq!(store.delete_stack_services("demo").unwrap(), 2);
        let remaining = store.list_services().unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].name, "other_api");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_stack_upsert_rejects_duplicate_names_without_partial_write() {
        let (store, dir) = setup_store();
        let first = make_spec("duplicate", "nginx", 1);
        let second = make_spec("duplicate", "redis", 1);
        assert!(store.upsert_services_atomic(&[first, second]).is_err());
        assert!(store.list_services().unwrap().is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn overlay_peer_metadata_is_upserted_sorted_and_deleted_idempotently() {
        let (store, dir) = setup_store();
        let peer = crate::network::OverlayPeer {
            node_id: 2,
            public_key: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into(),
            endpoint: "[2001:db8::2]:51820".into(),
        };
        store.upsert_overlay_peer(&peer).unwrap();
        store.upsert_overlay_peer(&peer).unwrap();
        assert_eq!(store.list_overlay_peers().unwrap(), vec![peer.clone()]);
        assert!(store.delete_overlay_peer(2).unwrap());
        assert!(!store.delete_overlay_peer(2).unwrap());
        assert!(store.list_overlay_peers().unwrap().is_empty());
        assert!(store.is_overlay_peer_revoked(2).unwrap());
        // Delayed bootstrap/self-registration cannot undo a revocation.
        store.upsert_overlay_peer(&peer).unwrap();
        assert!(store.list_overlay_peers().unwrap().is_empty());
        assert!(store.is_overlay_peer_revoked(2).unwrap());
        store.restore_overlay_peer(&peer).unwrap();
        assert!(!store.is_overlay_peer_revoked(2).unwrap());
        assert_eq!(store.list_overlay_peers().unwrap(), vec![peer]);
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[test]
    fn raft_applier_cursor_is_durable_and_monotonic() {
        let (store, dir) = setup_store();
        assert_eq!(store.raft_applier_cursor().unwrap(), 0);
        store.set_raft_applier_cursor(12).unwrap();
        store.set_raft_applier_cursor(7).unwrap();
        assert_eq!(store.raft_applier_cursor().unwrap(), 12);
        drop(store);
        let db = dir.join("test.db");
        let reopened = StateStore::new(db.to_str().unwrap()).unwrap();
        assert_eq!(reopened.raft_applier_cursor().unwrap(), 12);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn post_open_hardening_preserves_wal_shm_mapping_and_locks_with_readonly_reader() {
        use rusqlite::OpenFlags;
        use std::os::unix::fs::PermissionsExt;

        if let Ok(child_db) = std::env::var("SPARROW_TEST_WAL_RO_DB") {
            let expected_svc = std::env::var("SPARROW_TEST_WAL_RO_SVC").unwrap();
            let conn = Connection::open_with_flags(
                &child_db,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )
            .unwrap();
            let n: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM services WHERE name=?1",
                    [&expected_svc],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(n, 1);
            return;
        }

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("state.db");
        let shm_path = dir.path().join("state.db-shm");

        let store = StateStore::new(db_path.to_str().unwrap()).unwrap();
        store
            .upsert_service(&make_spec("wal-lock-test", "nginx", 1))
            .unwrap();

        assert!(
            shm_path.exists(),
            "WAL -shm sidecar must exist while DB is open"
        );
        let shm_len_before = std::fs::metadata(&shm_path).unwrap().len();
        assert!(
            shm_len_before >= 32_768,
            "expected full SQLite WAL -shm index mapping, got {shm_len_before} bytes"
        );

        // Widen permissions transiently to verify post-open hardening restores 0600
        // without opening/closing the live SQLite FDs or dropping POSIX fcntl locks.
        std::fs::set_permissions(&shm_path, std::fs::Permissions::from_mode(0o644)).unwrap();
        crate::secure_fs::secure_sqlite_files_post_open(&db_path).unwrap();
        let mode = std::fs::metadata(&shm_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        let ro_conn = Connection::open_with_flags(
            &db_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .unwrap();
        let count: i64 = ro_conn
            .query_row(
                "SELECT COUNT(*) FROM services WHERE name='wal-lock-test'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
        drop(ro_conn);

        // Also test from a distinct child OS process so POSIX fcntl DMS lock contention is exercised.
        let child_status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "state::tests::post_open_hardening_preserves_wal_shm_mapping_and_locks_with_readonly_reader",
            ])
            .env("SPARROW_TEST_WAL_RO_DB", &db_path)
            .env("SPARROW_TEST_WAL_RO_SVC", "wal-lock-test")
            .status()
            .unwrap();
        assert!(child_status.success());

        let shm_len_after = std::fs::metadata(&shm_path).unwrap().len();
        assert!(
            shm_len_after >= 32_768,
            "WAL -shm index must not be truncated while primary connection holds locks (got {shm_len_after} bytes)"
        );
        store
            .upsert_service(&make_spec("wal-lock-test-2", "redis", 1))
            .unwrap();
        assert_eq!(store.list_services().unwrap().len(), 2);
    }

    #[cfg(unix)]
    #[test]
    fn state_store_rejects_hardlinks_and_unattached_sidecar_swap_and_survives_restart() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let priv_dir = dir.path().join("private");
        crate::secure_fs::ensure_private_directory(&priv_dir).unwrap();
        let db_path = priv_dir.join("state.db");
        let victim = dir.path().join("victim");
        std::fs::write(&victim, b"victim-data").unwrap();
        std::fs::set_permissions(&victim, std::fs::Permissions::from_mode(0o644)).unwrap();

        // 1. Live StateStore creates DB + WAL + SHM cleanly; swapping -wal on disk with an unrelated
        // 1-link file or hardlink is refused by inode verification without touching victim permissions.
        {
            let store = StateStore::new(db_path.to_str().unwrap()).unwrap();
            store
                .upsert_service(&make_spec("svc-restart", "nginx", 1))
                .unwrap();

            let pre_ids = crate::secure_fs::secure_sqlite_files_with_identity(&db_path).unwrap();
            let wal_path = priv_dir.join("state.db-wal");
            let saved_wal = std::fs::read(&wal_path).unwrap();
            let rogue_wal = dir.path().join("rogue-wal");
            std::fs::write(&rogue_wal, b"rogue-1link-wal").unwrap();
            std::fs::set_permissions(&rogue_wal, std::fs::Permissions::from_mode(0o644)).unwrap();
            std::fs::rename(&rogue_wal, &wal_path).unwrap();
            assert!(
                crate::secure_fs::secure_sqlite_files_post_open_with_identity(
                    &db_path,
                    Some(&pre_ids)
                )
                .is_err(),
                "replaced -wal inode must be rejected cleanly"
            );
            assert_eq!(
                std::fs::metadata(&wal_path).unwrap().permissions().mode() & 0o777,
                0o644
            );
            // Restore original WAL so clean drop checkpoints safely.
            std::fs::write(&wal_path, saved_wal).unwrap();
            crate::secure_fs::secure_sqlite_files(&db_path).unwrap();
        }

        // 2. Hardlinked sidecar on disk prevents restart without modifying victim permissions.
        let shm_path = priv_dir.join("state.db-shm");
        let _ = std::fs::remove_file(&shm_path);
        std::fs::hard_link(&victim, &shm_path).unwrap();
        assert!(StateStore::new(db_path.to_str().unwrap()).is_err());
        assert_eq!(
            std::fs::metadata(&victim).unwrap().permissions().mode() & 0o777,
            0o644
        );
        std::fs::remove_file(&shm_path).unwrap();

        // 3. Clean restart succeeds, keeps 0600 on all SQLite files, and retains WAL locks against child reader.
        let restarted = StateStore::new(db_path.to_str().unwrap()).unwrap();
        assert_eq!(restarted.list_services().unwrap().len(), 1);
        for suffix in ["", "-wal", "-shm"] {
            let p = priv_dir.join(format!("state.db{suffix}"));
            assert!(p.exists());
            assert_eq!(
                std::fs::metadata(&p).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        let child_status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "state::tests::post_open_hardening_preserves_wal_shm_mapping_and_locks_with_readonly_reader",
            ])
            .env("SPARROW_TEST_WAL_RO_DB", &db_path)
            .env("SPARROW_TEST_WAL_RO_SVC", "svc-restart")
            .status()
            .unwrap();
        assert!(child_status.success());
        assert!(std::fs::metadata(&shm_path).unwrap().len() >= 32_768);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn state_store_rejects_duplicate_in_process_open_without_dropping_wal_locks() {
        let dir = tempfile::tempdir().unwrap();
        let priv_dir = dir.path().join("private");
        crate::secure_fs::ensure_private_directory(&priv_dir).unwrap();
        let db_path = priv_dir.join("state.db");
        let shm_path = priv_dir.join("state.db-shm");

        let store = StateStore::new(db_path.to_str().unwrap()).unwrap();
        store
            .upsert_service(&make_spec("wal-lock-test", "nginx", 1))
            .unwrap();
        assert!(std::fs::metadata(&shm_path).unwrap().len() >= 32_768);

        assert!(StateStore::new(db_path.to_str().unwrap()).is_err());

        let child_status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "state::tests::post_open_hardening_preserves_wal_shm_mapping_and_locks_with_readonly_reader",
            ])
            .env("SPARROW_TEST_WAL_RO_DB", &db_path)
            .env("SPARROW_TEST_WAL_RO_SVC", "wal-lock-test")
            .status()
            .unwrap();
        assert!(child_status.success());
        assert!(std::fs::metadata(&shm_path).unwrap().len() >= 32_768);
        store
            .upsert_service(&make_spec("svc-after-dup", "redis", 1))
            .unwrap();
        assert_eq!(store.list_services().unwrap().len(), 2);
    }
}
