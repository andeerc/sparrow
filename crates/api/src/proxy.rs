use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use axum::{
    body::Body,
    extract::{ConnectInfo, Request, State},
    http::{header, HeaderMap, HeaderValue, StatusCode, Uri},
    response::{IntoResponse, Json, Response},
};
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use sparrow_core::ServiceSpec;

use crate::{AppState, ProxyRoute};

#[derive(Debug, Clone, PartialEq, Eq)]
struct Backend {
    host: String,
    port: u16,
    node_id: Option<u64>,
}

#[derive(Clone)]
pub struct ProxyService {
    state: Arc<AppState>,
    client: Client<HttpConnector, Body>,
}

impl ProxyService {
    pub fn new(state: Arc<AppState>) -> Self {
        let connector = HttpConnector::new();
        let client = Client::builder(hyper_util::rt::TokioExecutor::new()).build(connector);
        Self { state, client }
    }

    pub async fn find_route(&self, host: &str) -> Option<ProxyRoute> {
        let host = normalize_host(host)?;
        let routes = active_routes(&self.state).await;
        routes
            .into_iter()
            .find(|route| normalize_host(&route.domain).as_deref() == Some(host.as_str()))
    }

    async fn resolve_targets(&self, route: &ProxyRoute) -> Vec<Backend> {
        let Some(store) = self.state.state_store.as_ref() else {
            return self
                .local_targets(&route.service_name, route.target_port)
                .await;
        };
        let Ok(Some(service)) = store.get_service(&route.service_name) else {
            return self
                .local_targets(&route.service_name, route.target_port)
                .await;
        };

        let raft = self.state.raft_cluster.read().await.clone();
        if let Some(raft) = raft {
            let healthy: HashSet<_> = raft.healthy_node_ids().await.into_iter().collect();
            let addresses: HashMap<_, _> = raft
                .known_node_addresses()
                .await
                .into_iter()
                .filter(|(node_id, _)| healthy.contains(node_id))
                .collect();
            let placements = store.list_task_placements().unwrap_or_default();
            let mut targets: Vec<_> = placements
                .into_iter()
                .filter(|placement| placement.service_id == service.id)
                .filter_map(|placement| {
                    let address = addresses.get(&placement.node_id)?;
                    Some(Backend {
                        host: node_host(address)?,
                        port: route.target_port,
                        node_id: Some(placement.node_id),
                    })
                })
                .collect();
            targets.sort_by(|left, right| {
                left.node_id
                    .cmp(&right.node_id)
                    .then_with(|| left.host.cmp(&right.host))
            });
            targets.dedup();
            if !targets.is_empty() {
                return targets;
            }
        }

        self.local_targets(&service.name, route.target_port).await
    }

    async fn local_targets(&self, service_name: &str, target_port: u16) -> Vec<Backend> {
        let mut ips = self
            .state
            .state_store
            .as_ref()
            .and_then(|store| store.get_active_container_ips().ok())
            .and_then(|map| map.get(service_name).cloned())
            .unwrap_or_default();
        if ips.is_empty() {
            ips = self
                .state
                .container_ips
                .read()
                .await
                .get(service_name)
                .cloned()
                .unwrap_or_default();
        }
        ips.sort();
        ips.dedup();
        ips.into_iter()
            .map(|host| Backend {
                host,
                port: target_port,
                node_id: None,
            })
            .collect()
    }

    async fn choose_target(&self, route: &ProxyRoute) -> Option<Backend> {
        let targets = self.resolve_targets(route).await;
        let service = self
            .state
            .state_store
            .as_ref()
            .and_then(|store| store.get_service(&route.service_name).ok().flatten());
        let (policy, preferred_nodes) = service
            .as_ref()
            .map(|service| {
                (
                    service
                        .labels
                        .get("sparrow.http.balance")
                        .map(String::as_str)
                        .unwrap_or("round_robin"),
                    service
                        .labels
                        .get("sparrow.http.preferred-node")
                        .map(String::as_str),
                )
            })
            .unwrap_or(("round_robin", None));
        let placement_loads = self
            .state
            .state_store
            .as_ref()
            .and_then(|store| store.list_task_placements().ok())
            .map(|placements| {
                let mut loads = HashMap::new();
                for placement in placements {
                    *loads.entry(placement.node_id).or_insert(0usize) += 1;
                }
                loads
            })
            .unwrap_or_default();
        let mut cursors = self.state.round_robin.write().await;
        select_backend(
            &targets,
            policy,
            preferred_nodes,
            &placement_loads,
            &mut cursors,
            &route.domain,
        )
    }

    pub async fn forward(&self, req: Request) -> Result<Response, StatusCode> {
        let is_ws = req
            .headers()
            .get(header::UPGRADE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.to_ascii_lowercase().contains("websocket"));
        let host = req
            .headers()
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .ok_or(StatusCode::BAD_REQUEST)?
            .to_string();
        let route = self.find_route(&host).await.ok_or(StatusCode::NOT_FOUND)?;
        let target = self
            .choose_target(&route)
            .await
            .ok_or(StatusCode::BAD_GATEWAY)?;

        if is_ws {
            return self.forward_ws(req, &host, target).await;
        }

        let target_uri: Uri = format!(
            "http://{}:{}{}",
            uri_host(&target.host),
            target.port,
            req.uri()
        )
        .parse()
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
        let (parts, body) = req.into_parts();
        let peer_ip = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|peer| peer.0.ip().to_string());
        let headers_fwd = forwarded_headers(parts.headers, &host, peer_ip.as_deref(), "http");
        let mut req_builder = hyper::Request::builder()
            .method(&parts.method)
            .uri(target_uri);
        if let Some(headers) = req_builder.headers_mut() {
            *headers = headers_fwd;
        }
        let forward_req = req_builder
            .body(body)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let resp = self
            .client
            .request(forward_req)
            .await
            .map_err(|_| StatusCode::BAD_GATEWAY)?;
        let (resp_parts, resp_body) = resp.into_parts();
        Ok(Response::from_parts(resp_parts, Body::new(resp_body)))
    }

    async fn forward_ws(
        &self,
        req: Request,
        host: &str,
        target: Backend,
    ) -> Result<Response, StatusCode> {
        let target_url = format!(
            "ws://{}:{}{}",
            uri_host(&target.host),
            target.port,
            req.uri()
        );
        let (parts, _body) = req.into_parts();
        let mut ws_req =
            tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(
                &target_url,
            )
            .map_err(|_| StatusCode::BAD_GATEWAY)?;
        for (name, value) in &parts.headers {
            ws_req.headers_mut().insert(name.clone(), value.clone());
        }
        if let Some(peer) = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|peer| peer.0.ip().to_string())
        {
            ws_req.headers_mut().insert(
                "x-real-ip",
                HeaderValue::from_str(&peer).map_err(|_| StatusCode::BAD_REQUEST)?,
            );
        }
        ws_req.headers_mut().insert(
            "x-forwarded-host",
            HeaderValue::from_str(host).map_err(|_| StatusCode::BAD_REQUEST)?,
        );
        let (_ws_stream, _) = tokio_tungstenite::connect_async(ws_req)
            .await
            .map_err(|_| StatusCode::BAD_GATEWAY)?;
        Ok((
            StatusCode::SWITCHING_PROTOCOLS,
            [(header::UPGRADE, HeaderValue::from_static("websocket"))],
        )
            .into_response())
    }
}

/// Build the live route table from persisted manual routes and service labels.
/// Service labels win on duplicate domains; each request reads the materialized
/// catalog, so stack deploy/remove and scaling are visible without a stale cache.
pub async fn active_routes(state: &AppState) -> Vec<ProxyRoute> {
    let mut routes = state.proxy_routes.read().await.clone();
    if let Some(store) = state.state_store.as_ref() {
        if let Ok(saved) = store.list_proxy_routes() {
            for (domain, target_port, service_name, tls) in saved {
                upsert_route(
                    &mut routes,
                    ProxyRoute {
                        domain,
                        target_port,
                        service_name,
                        tls,
                    },
                );
            }
        }
        if let Ok(services) = store.list_services() {
            for service in services {
                if let Some(route) = route_from_service(&service) {
                    upsert_route(&mut routes, route);
                }
            }
        }
    }
    routes.sort_by(|left, right| left.domain.cmp(&right.domain));
    routes
}

fn route_from_service(service: &ServiceSpec) -> Option<ProxyRoute> {
    let domain = service.labels.get("sparrow.http.host")?.trim();
    if domain.is_empty() {
        return None;
    }
    let target_port = match service.labels.get("sparrow.http.port") {
        Some(value) => value.parse::<u16>().ok().filter(|port| *port > 0)?,
        None => 80,
    };
    let published_port = service
        .ports
        .iter()
        .find(|mapping| mapping.target == target_port)
        .map(|mapping| mapping.published)
        .unwrap_or(target_port);
    Some(ProxyRoute {
        domain: normalize_host(domain)?,
        target_port: published_port,
        service_name: service.name.clone(),
        tls: false,
    })
}

fn upsert_route(routes: &mut Vec<ProxyRoute>, route: ProxyRoute) {
    routes.retain(|current| !current.domain.eq_ignore_ascii_case(&route.domain));
    routes.push(route);
}

fn normalize_host(host: &str) -> Option<String> {
    let host = host.trim();
    let host = if let Some(rest) = host.strip_prefix('[') {
        let (ip, suffix) = rest.split_once(']')?;
        if !suffix.is_empty() && !suffix.starts_with(':') {
            return None;
        }
        ip
    } else if host.parse::<IpAddr>().is_ok() {
        host
    } else if let Some((name, _port)) = host.rsplit_once(':') {
        if _port.parse::<u16>().is_ok() {
            name
        } else {
            host
        }
    } else {
        host
    };
    let normalized = host.trim_end_matches('.').to_ascii_lowercase();
    (!normalized.is_empty()).then_some(normalized)
}

fn node_host(address: &str) -> Option<String> {
    let address = address.trim();
    if let Ok(socket) = address.parse::<SocketAddr>() {
        return Some(socket.ip().to_string());
    }
    if address.parse::<IpAddr>().is_ok() {
        return Some(address.to_string());
    }
    if address.starts_with('[') {
        let end = address.find(']')?;
        return Some(address[1..end].to_string());
    }
    let (host, port) = address.rsplit_once(':')?;
    port.parse::<u16>().ok().map(|_| host.to_string())
}

fn uri_host(host: &str) -> String {
    if host.parse::<std::net::Ipv6Addr>().is_ok() {
        format!("[{host}]")
    } else {
        host.to_string()
    }
}

fn select_backend(
    targets: &[Backend],
    policy: &str,
    preferred_nodes: Option<&str>,
    placement_loads: &HashMap<u64, usize>,
    cursors: &mut HashMap<String, usize>,
    key: &str,
) -> Option<Backend> {
    if targets.is_empty() {
        return None;
    }

    let preferred_targets = preferred_nodes.and_then(|preferences| {
        preferences
            .split(',')
            .map(str::trim)
            .filter(|preference| !preference.is_empty())
            .find_map(|preference| {
                let matches: Vec<_> = targets
                    .iter()
                    .filter(|target| backend_matches_node(target, preference))
                    .cloned()
                    .collect();
                (!matches.is_empty()).then_some(matches)
            })
    });
    let candidates = preferred_targets.as_deref().unwrap_or(targets);

    if policy.eq_ignore_ascii_case("least_workload") {
        let minimum_load = candidates
            .iter()
            .map(|target| backend_workload(target, placement_loads))
            .min()?;
        let least_loaded: Vec<_> = candidates
            .iter()
            .filter(|target| backend_workload(target, placement_loads) == minimum_load)
            .cloned()
            .collect();
        return pick_round_robin(&least_loaded, cursors, key);
    }

    // Unknown policy names fall back to the safe default.
    pick_round_robin(candidates, cursors, key)
}

fn backend_workload(target: &Backend, placement_loads: &HashMap<u64, usize>) -> usize {
    target
        .node_id
        .and_then(|id| placement_loads.get(&id).copied())
        .unwrap_or(0)
}

fn backend_matches_node(target: &Backend, preference: &str) -> bool {
    target
        .node_id
        .is_some_and(|node_id| node_id.to_string().eq_ignore_ascii_case(preference))
        || target.host.eq_ignore_ascii_case(preference)
}

fn pick_round_robin(
    targets: &[Backend],
    cursors: &mut HashMap<String, usize>,
    key: &str,
) -> Option<Backend> {
    let index = next_round_robin_index(cursors, key, targets.len())?;
    targets.get(index).cloned()
}

fn next_round_robin_index(
    cursors: &mut HashMap<String, usize>,
    key: &str,
    target_count: usize,
) -> Option<usize> {
    if target_count == 0 {
        return None;
    }
    let cursor = cursors.entry(key.to_string()).or_insert(0);
    let selected = *cursor % target_count;
    *cursor = cursor.wrapping_add(1);
    Some(selected)
}

fn forwarded_headers(
    mut headers: HeaderMap,
    original_host: &str,
    peer_ip: Option<&str>,
    scheme: &str,
) -> HeaderMap {
    if let Ok(value) = HeaderValue::from_str(original_host) {
        headers.insert(header::HOST, value);
    } else {
        headers.remove(header::HOST);
    }
    if let Ok(value) = HeaderValue::from_str(original_host) {
        headers.insert("x-forwarded-host", value);
    }
    if let Ok(value) = HeaderValue::from_str(scheme) {
        headers.insert("x-forwarded-proto", value);
    }
    if let Some(peer_ip) = peer_ip {
        if let Ok(real_ip) = HeaderValue::from_str(peer_ip) {
            let forwarded_for = headers
                .get("x-forwarded-for")
                .and_then(|v| v.to_str().ok())
                .map(|existing| format!("{existing}, {peer_ip}"))
                .unwrap_or_else(|| peer_ip.to_string());
            if let Ok(value) = HeaderValue::from_str(&forwarded_for) {
                headers.insert("x-forwarded-for", value);
            }
            headers.insert("x-real-ip", real_ip);
        }
    }
    headers
}

pub async fn handle_proxy(State(state): State<Arc<AppState>>, req: Request) -> Response {
    let proxy = ProxyService::new(state);
    match proxy.forward(req).await {
        Ok(resp) => resp,
        Err(status) => {
            let body = match status {
                StatusCode::BAD_GATEWAY => {
                    serde_json::json!({"error": "bad_gateway", "message": "target unreachable"})
                }
                StatusCode::NOT_FOUND => {
                    serde_json::json!({"error": "not_found", "message": "no route for host"})
                }
                _ => serde_json::json!({"error": "proxy_error", "message": "proxy request failed"}),
            };
            (status, Json(body)).into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sparrow_core::{state::StateStore, PortMapping, Protocol};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn service_labels_create_route_and_map_published_port() {
        let mut service = ServiceSpec::new("demo_web", "nginx");
        service
            .labels
            .insert("sparrow.http.host".into(), "App.Example.com".into());
        service
            .labels
            .insert("sparrow.http.port".into(), "8080".into());
        service.ports.push(PortMapping {
            published: 18080,
            target: 8080,
            protocol: Protocol::Tcp,
        });
        let route = route_from_service(&service).unwrap();
        assert_eq!(route.domain, "app.example.com");
        assert_eq!(route.target_port, 18080);
        assert_eq!(route.service_name, "demo_web");
    }

    #[test]
    fn invalid_http_port_does_not_create_a_route() {
        let mut service = ServiceSpec::new("demo_web", "nginx");
        service
            .labels
            .insert("sparrow.http.host".into(), "app.example.com".into());
        service
            .labels
            .insert("sparrow.http.port".into(), "not-a-port".into());
        assert!(route_from_service(&service).is_none());
    }

    #[test]
    fn host_matching_ignores_port_and_normalizes_case() {
        assert_eq!(
            normalize_host("APP.Example.com:7445").as_deref(),
            Some("app.example.com")
        );
        assert_eq!(normalize_host("[::1]:8080").as_deref(), Some("::1"));
    }

    #[test]
    fn round_robin_cycles_across_all_targets() {
        let mut cursors = HashMap::new();
        let selections: Vec<_> = (0..5)
            .filter_map(|_| next_round_robin_index(&mut cursors, "app.example.com", 3))
            .collect();
        assert_eq!(selections, vec![0, 1, 2, 0, 1]);
        assert_eq!(next_round_robin_index(&mut cursors, "empty", 0), None);
    }

    fn backend(node_id: u64, host: &str) -> Backend {
        Backend {
            host: host.to_string(),
            port: 8080,
            node_id: Some(node_id),
        }
    }

    #[test]
    fn least_workload_selects_node_with_fewest_placements() {
        let targets = vec![
            backend(1, "node-1"),
            backend(2, "node-2"),
            backend(3, "node-3"),
        ];
        let loads = HashMap::from([(1, 4), (2, 1), (3, 3)]);
        let selected = select_backend(
            &targets,
            "least_workload",
            None,
            &loads,
            &mut HashMap::new(),
            "app.example.com",
        )
        .unwrap();
        assert_eq!(selected.node_id, Some(2));
    }

    #[test]
    fn preferred_node_is_used_when_available_and_falls_back_when_missing() {
        let targets = vec![backend(1, "node-1"), backend(2, "node-2")];
        let loads = HashMap::new();
        let mut cursors = HashMap::new();
        let preferred = select_backend(
            &targets,
            "round_robin",
            Some("node-2,node-1"),
            &loads,
            &mut cursors,
            "preferred.example.com",
        )
        .unwrap();
        assert_eq!(preferred.node_id, Some(2));

        let fallback = select_backend(
            &targets,
            "round_robin",
            Some("node-unavailable"),
            &loads,
            &mut cursors,
            "fallback.example.com",
        )
        .unwrap();
        assert_eq!(fallback.node_id, Some(1));
    }

    #[test]
    fn forwarded_headers_preserve_proxy_chain_and_set_client_headers() {
        let mut headers = HeaderMap::new();
        headers.insert("x-forwarded-for", HeaderValue::from_static("192.0.2.1"));
        let result = forwarded_headers(headers, "app.example.com", Some("198.51.100.2"), "http");
        assert_eq!(result["x-forwarded-for"], "192.0.2.1, 198.51.100.2");
        assert_eq!(result["x-forwarded-proto"], "http");
        assert_eq!(result["x-forwarded-host"], "app.example.com");
        assert_eq!(result["x-real-ip"], "198.51.100.2");
    }

    #[tokio::test]
    async fn unknown_host_returns_no_route() {
        let state = crate::init_cluster("test", "node", "127.0.0.1:7443", None);
        let proxy = ProxyService::new(state);
        assert!(proxy.find_route("missing.example.com").await.is_none());
        let request = Request::builder()
            .header(header::HOST, "missing.example.com")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            proxy.forward(request).await.unwrap_err(),
            StatusCode::NOT_FOUND
        );
    }

    #[tokio::test]
    async fn route_without_active_backends_returns_bad_gateway() {
        let state = crate::init_cluster("test", "node", "127.0.0.1:7443", None);
        state.proxy_routes.write().await.push(ProxyRoute {
            domain: "app.example.com".into(),
            target_port: 8080,
            service_name: "web".into(),
            tls: false,
        });
        let proxy = ProxyService::new(state);
        let request = Request::builder()
            .header(header::HOST, "app.example.com")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            proxy.forward(request).await.unwrap_err(),
            StatusCode::BAD_GATEWAY
        );
    }

    #[tokio::test]
    async fn dynamic_routes_follow_service_catalog_updates() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(StateStore::new(dir.path().join("api.db").to_str().unwrap()).unwrap());
        let state = crate::init_cluster_with_vault(
            "test",
            "node",
            "127.0.0.1:7443",
            None,
            None,
            None,
            Some(store.clone()),
        );
        let mut service = ServiceSpec::new("demo_web", "nginx");
        service
            .labels
            .insert("sparrow.http.host".into(), "app.example.com".into());
        store.upsert_service(&service).unwrap();
        assert_eq!(active_routes(&state).await[0].domain, "app.example.com");
        store.delete_service(&service.id).unwrap();
        assert!(active_routes(&state).await.is_empty());
    }

    #[tokio::test]
    async fn forwards_request_and_proxy_headers_to_backend() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let backend = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 4096];
            let length = stream.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..length]).to_ascii_lowercase();
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await
                .unwrap();
            request
        });

        let state = crate::init_cluster("test", "node", "127.0.0.1:7443", None);
        state.proxy_routes.write().await.push(ProxyRoute {
            domain: "app.example.com".into(),
            target_port: address.port(),
            service_name: "web".into(),
            tls: false,
        });
        state
            .container_ips
            .write()
            .await
            .insert("web".into(), vec!["127.0.0.1".into()]);
        let proxy = ProxyService::new(state);
        let mut request = Request::builder()
            .uri("/health")
            .header(header::HOST, "app.example.com")
            .header("x-forwarded-for", "192.0.2.10")
            .body(Body::empty())
            .unwrap();
        request.extensions_mut().insert(ConnectInfo(
            "198.51.100.20:4567".parse::<SocketAddr>().unwrap(),
        ));
        let response = proxy.forward(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let request = backend.await.unwrap();
        assert!(request.contains("host: app.example.com"));
        assert!(request.contains("x-forwarded-for: 192.0.2.10, 198.51.100.20"));
        assert!(request.contains("x-forwarded-proto: http"));
        assert!(request.contains("x-forwarded-host: app.example.com"));
        assert!(request.contains("x-real-ip: 198.51.100.20"));
    }
}
