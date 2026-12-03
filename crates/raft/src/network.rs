use std::future::Future;
use std::sync::Arc;

use openraft::{
    errors::{RPCError, ReplicationClosed, StreamingError, Unreachable},
    network::RPCOption,
    raft::{
        AppendEntriesRequest, AppendEntriesResponse, SnapshotResponse, VoteRequest, VoteResponse,
    },
    type_config::alias::{SnapshotOf, VoteOf},
    BasicNode, OptionalSend, RaftNetworkFactory, RaftNetworkV2,
};

use crate::cluster::SnapshotWire;
use crate::storage::TypeConfig;

#[derive(Clone)]
pub struct TlsConfig {
    pub ca: Vec<u8>,
    pub cert: Vec<u8>,
    pub key: Vec<u8>,
}

pub struct NetworkConnection {
    peer_url: String,
    client: reqwest::Client,
    expected_server_identity: Option<crate::certs::TlsNodeIdentity>,
    identity_store: Option<Arc<crate::storage::StoredStateMachine>>,
}

impl NetworkConnection {
    pub fn new(peer_addr: &str) -> Self {
        let base_url = if peer_addr.contains("://") {
            peer_addr.to_string()
        } else {
            format!("http://{peer_addr}")
        };
        Self {
            peer_url: base_url,
            client: reqwest::Client::new(),
            expected_server_identity: None,
            identity_store: None,
        }
    }

    /// Connection that always fails closed: used when mTLS setup fails so we
    /// NEVER silently downgrade to plaintext. Points at an unroutable address
    /// so every RPC surfaces `Unreachable` instead of leaking Raft traffic.
    pub fn new_unreachable(peer_addr: &str) -> Self {
        let _ = peer_addr;
        Self {
            peer_url: "http://127.0.0.1:9".to_string(),
            client: reqwest::Client::new(),
            expected_server_identity: None,
            identity_store: None,
        }
    }

    /// Clone the validated HTTP client for node-scoped control requests.
    /// The client retains this connection's CA, hostname, and node-ID checks.
    pub fn reqwest_client(&self) -> reqwest::Client {
        self.client.clone()
    }

    pub fn new_tls(
        peer_addr: &str,
        expected_server_identity: crate::certs::TlsNodeIdentity,
        tls: &TlsConfig,
    ) -> anyhow::Result<Self> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let base_url = validate_tls_peer_addr(peer_addr)?;
        let mut ca_reader = std::io::BufReader::new(tls.ca.as_slice());
        let ca_certs: Vec<_> = rustls_pemfile::certs(&mut ca_reader).collect::<Result<_, _>>()?;
        anyhow::ensure!(!ca_certs.is_empty(), "Raft CA contains no certificates");
        let mut roots = rustls::RootCertStore::empty();
        for cert in ca_certs {
            roots.add(cert)?;
        }
        let verifier =
            rustls::client::WebPkiServerVerifier::builder(Arc::new(roots.clone())).build()?;
        let verifier = Arc::new(ExpectedNodeServerVerifier {
            inner: verifier,
            expected_server_identity: expected_server_identity.clone(),
        });
        let mut cert_reader = std::io::BufReader::new(tls.cert.as_slice());
        let client_certs: Vec<_> =
            rustls_pemfile::certs(&mut cert_reader).collect::<Result<_, _>>()?;
        anyhow::ensure!(
            !client_certs.is_empty(),
            "Raft client identity contains no certificates"
        );
        let mut key_reader = std::io::BufReader::new(tls.key.as_slice());
        let client_key = rustls_pemfile::private_key(&mut key_reader)?
            .ok_or_else(|| anyhow::anyhow!("Raft client identity contains no private key"))?;
        let client_tls = rustls::ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(verifier)
            .with_client_auth_cert(client_certs, client_key)?;
        let client = reqwest::Client::builder()
            .use_preconfigured_tls(client_tls)
            // Raft RPC bodies must never follow a peer supplied redirect. In
            // particular, redirects must not move replicated data to another
            // authority or downgrade an HTTPS request.
            .redirect(reqwest::redirect::Policy::none())
            .https_only(true)
            .connect_timeout(std::time::Duration::from_secs(2))
            // Never send a second Raft RPC over a previously authenticated
            // TLS channel. The remote key can be revoked between requests, and
            // HTTP/1.1 disables HTTP/2 stream multiplexing across a single socket.
            .pool_max_idle_per_host(0)
            .http1_only()
            .build()?;
        Ok(Self {
            peer_url: base_url,
            client,
            expected_server_identity: Some(expected_server_identity),
            identity_store: None,
        })
    }

    pub fn with_identity_store(mut self, store: Arc<crate::storage::StoredStateMachine>) -> Self {
        self.identity_store = Some(store);
        self
    }

    pub fn ensure_server_identity_active(&self) -> anyhow::Result<()> {
        self.server_identity_is_still_active()
    }

    pub async fn post_json_checked<T: serde::Serialize + ?Sized>(
        &self,
        path: &str,
        body: &T,
        timeout: std::time::Duration,
    ) -> anyhow::Result<reqwest::Response> {
        self.server_identity_is_still_active()?;
        let normalized_path = if path.starts_with('/') {
            path.to_string()
        } else {
            format!("/{path}")
        };
        let url = format!("{}{}", self.peer_url.trim_end_matches('/'), normalized_path);
        let response = self
            .client
            .post(&url)
            .json(body)
            .timeout(timeout)
            .send()
            .await?;
        Ok(response)
    }

    fn server_identity_is_still_active(&self) -> anyhow::Result<()> {
        let Some(expected) = &self.expected_server_identity else {
            return Ok(());
        };
        let Some(store) = &self.identity_store else {
            return Ok(());
        };
        let active = store.active_node_identity(expected.node_id)?;
        // On a bootstrap-pending store the founder is authorized only while
        // the immutable local pin is still explicitly permitted (before node 1
        // completion/tombstone or any non-founder identity exists).
        if active.is_none()
            && ((expected.node_id == 1
                && store.is_founder_bootstrap_pin_allowed(Some(expected))?)
                || (expected.node_id > 1
                    && store.is_leader_bootstrap_pin_allowed(Some(expected))?))
        {
            return Ok(());
        }
        anyhow::ensure!(
            active.as_ref().is_some_and(|identity| {
                identity.state == "active"
                    && identity.generation == expected.generation
                    && identity
                        .public_key_sha256
                        .eq_ignore_ascii_case(&expected.public_key_sha256)
            }),
            "Raft peer identity was revoked, rotated, or is not active"
        );
        Ok(())
    }
}

#[derive(Debug)]
struct ExpectedNodeServerVerifier {
    inner: Arc<rustls::client::WebPkiServerVerifier>,
    expected_server_identity: crate::certs::TlsNodeIdentity,
}

impl rustls::client::danger::ServerCertVerifier for ExpectedNodeServerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &rustls::pki_types::CertificateDer<'_>,
        intermediates: &[rustls::pki_types::CertificateDer<'_>],
        server_name: &rustls::pki_types::ServerName<'_>,
        ocsp_response: &[u8],
        now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        )?;
        let actual =
            crate::certs::tls_node_identity_from_der(end_entity.as_ref()).map_err(|_| {
                rustls::Error::InvalidCertificate(
                    rustls::CertificateError::ApplicationVerificationFailure,
                )
            })?;
        if actual != self.expected_server_identity {
            return Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::ApplicationVerificationFailure,
            ));
        }
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

pub fn validate_tls_peer_addr(peer_addr: &str) -> anyhow::Result<String> {
    use reqwest::Url;

    let candidate = if peer_addr.contains("://") {
        peer_addr.to_string()
    } else {
        format!("https://{peer_addr}")
    };
    let url = Url::parse(&candidate)?;
    anyhow::ensure!(
        url.scheme() == "https",
        "Raft mTLS peer address must use HTTPS"
    );
    anyhow::ensure!(
        url.host_str().is_some(),
        "Raft mTLS peer address must include a host"
    );
    anyhow::ensure!(
        url.username().is_empty() && url.password().is_none(),
        "Raft peer address must not contain credentials"
    );
    anyhow::ensure!(
        url.query().is_none() && url.fragment().is_none(),
        "Raft peer address must not contain query or fragment"
    );
    anyhow::ensure!(
        url.path().is_empty() || url.path() == "/",
        "Raft peer address must not contain a path"
    );
    Ok(url.as_str().trim_end_matches('/').to_string())
}

impl RaftNetworkV2<TypeConfig> for NetworkConnection {
    fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> impl Future<Output = Result<AppendEntriesResponse<TypeConfig>, RPCError<TypeConfig>>> + Send
    {
        let url = format!("{}/raft/append_entries", self.peer_url);
        let client = self.client.clone();
        let identity_check = self
            .server_identity_is_still_active()
            .map_err(|e| RPCError::Unreachable(Unreachable::from_string(e.to_string())));
        async move {
            identity_check?;
            let body = bincode::serialize(&rpc).map_err(|e| {
                RPCError::Unreachable(Unreachable::from_string(format!("serialize: {e}")))
            })?;
            let resp = client
                .post(&url)
                .header("content-type", "application/octet-stream")
                .body(body)
                .timeout(std::time::Duration::from_secs(3))
                .send()
                .await
                .map_err(|e| {
                    RPCError::Unreachable(Unreachable::from_string(format!("request: {e}")))
                })?;
            let bytes = resp.bytes().await.map_err(|e| {
                RPCError::Unreachable(Unreachable::from_string(format!("read: {e}")))
            })?;
            bincode::deserialize(&bytes).map_err(|e| {
                RPCError::Unreachable(Unreachable::from_string(format!("deserialize: {e}")))
            })
        }
    }

    fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> impl Future<Output = Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>>> + Send {
        let url = format!("{}/raft/vote", self.peer_url);
        let client = self.client.clone();
        let identity_check = self
            .server_identity_is_still_active()
            .map_err(|e| RPCError::Unreachable(Unreachable::from_string(e.to_string())));
        async move {
            identity_check?;
            let body = bincode::serialize(&rpc).map_err(|e| {
                RPCError::Unreachable(Unreachable::from_string(format!("serialize: {e}")))
            })?;
            let resp = client
                .post(&url)
                .header("content-type", "application/octet-stream")
                .body(body)
                .timeout(std::time::Duration::from_secs(3))
                .send()
                .await
                .map_err(|e| {
                    RPCError::Unreachable(Unreachable::from_string(format!("request: {e}")))
                })?;
            let bytes = resp.bytes().await.map_err(|e| {
                RPCError::Unreachable(Unreachable::from_string(format!("read: {e}")))
            })?;
            bincode::deserialize(&bytes).map_err(|e| {
                RPCError::Unreachable(Unreachable::from_string(format!("deserialize: {e}")))
            })
        }
    }

    fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig>,
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> impl Future<Output = Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>>> + Send
    {
        let url = format!("{}/raft/snapshot", self.peer_url);
        let client = self.client.clone();
        let identity_check = self
            .server_identity_is_still_active()
            .map_err(|e| StreamingError::Unreachable(Unreachable::from_string(e.to_string())));
        let full = SnapshotWire {
            vote,
            meta: snapshot.meta,
            data: snapshot.snapshot.into_inner(),
        };

        async move {
            identity_check?;
            let body = bincode::serialize(&full).map_err(|e| {
                StreamingError::Unreachable(Unreachable::from_string(format!("serialize: {e}")))
            })?;
            let resp = client
                .post(&url)
                .header("content-type", "application/octet-stream")
                .body(body)
                .timeout(std::time::Duration::from_secs(30))
                .send()
                .await
                .map_err(|e| {
                    StreamingError::Unreachable(Unreachable::from_string(format!(
                        "snapshot to {url}: {e}"
                    )))
                })?;

            let resp_bytes = resp.bytes().await.map_err(|e| {
                StreamingError::Unreachable(Unreachable::from_string(format!(
                    "snapshot response: {e}"
                )))
            })?;

            bincode::deserialize(&resp_bytes).map_err(|e| {
                StreamingError::Unreachable(Unreachable::from_string(format!(
                    "deserialize snapshot response: {e}"
                )))
            })
        }
    }
}

/// Factory that creates network connections to peer Raft nodes.
#[derive(Default)]
pub struct NetworkFactory {
    pub tls: Option<TlsConfig>,
    pub identity_store: Option<Arc<crate::storage::StoredStateMachine>>,
    pub founder_pin: Option<crate::certs::TlsNodeIdentity>,
}

impl RaftNetworkFactory<TypeConfig> for NetworkFactory {
    type Network = NetworkConnection;

    fn new_client(
        &mut self,
        target: u64,
        node: &BasicNode,
    ) -> impl Future<Output = Self::Network> + Send {
        let addr = node.addr.clone();
        let tls = self.tls.clone();
        let identity_store = self.identity_store.clone();
        let founder_pin = self.founder_pin.clone();
        async move {
            match &tls {
                Some(cfg) => {
                    let identity = match identity_store.as_ref() {
                        Some(store) => match store.active_node_identity(target) {
                            Ok(Some(identity)) if identity.state == "active" => {
                                Some(crate::certs::TlsNodeIdentity {
                                    node_id: identity.node_id,
                                    generation: identity.generation,
                                    public_key_sha256: identity.public_key_sha256,
                                })
                            }
                            Ok(None)
                                if target == 1
                                    && matches!(
                                        store
                                            .is_founder_bootstrap_pin_allowed(founder_pin.as_ref()),
                                        Ok(true)
                                    ) =>
                            {
                                founder_pin.clone()
                            }
                            _ => None,
                        },
                        None => None,
                    };
                    let Some(identity) = identity else {
                        tracing::warn!(peer = %addr, target, "Raft peer has no active or pinned TLS identity; refusing connection");
                        return NetworkConnection::new_unreachable(&addr);
                    };
                    match NetworkConnection::new_tls(&addr, identity, cfg) {
                        Ok(conn) => match identity_store {
                            Some(store) => conn.with_identity_store(store),
                            None => conn,
                        },
                        Err(e) => {
                            tracing::warn!(peer = %addr, error = %e, "mTLS setup failed, refusing plaintext downgrade");
                            NetworkConnection::new_unreachable(&addr)
                        }
                    }
                }
                // Preserve the no-TLS test/local single-host mode only for a
                // loopback peer. Remote consensus traffic must use mTLS.
                None if is_loopback_peer(&addr) => NetworkConnection::new(&addr),
                None => NetworkConnection::new_unreachable(&addr),
            }
        }
    }
}

pub(crate) fn is_loopback_peer(addr: &str) -> bool {
    let candidate = if addr.contains("://") {
        addr.to_string()
    } else {
        format!("http://{addr}")
    };
    reqwest::Url::parse(&candidate)
        .ok()
        .and_then(|url| url.host_str().map(str::to_owned))
        .is_some_and(|host| {
            host.eq_ignore_ascii_case("localhost")
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_network_connection_new() {
        let nc = NetworkConnection::new("10.0.0.1:7443");
        assert_eq!(nc.peer_url, "http://10.0.0.1:7443");
    }

    #[test]
    fn test_network_connection_new_with_https() {
        let nc = NetworkConnection::new("https://10.0.0.1:7443");
        assert_eq!(nc.peer_url, "https://10.0.0.1:7443");
    }

    #[test]
    fn test_network_connection_new_with_http_prefix() {
        let nc = NetworkConnection::new("http://10.0.0.1:7443");
        assert_eq!(nc.peer_url, "http://10.0.0.1:7443");
    }

    #[test]
    fn tls_peer_url_rejects_plaintext_and_ambiguous_urls() {
        assert!(validate_tls_peer_addr("http://10.0.0.1:7443").is_err());
        assert!(validate_tls_peer_addr("https://user@10.0.0.1:7443").is_err());
        assert!(validate_tls_peer_addr("https://10.0.0.1:7443/redirect").is_err());
        assert_eq!(
            validate_tls_peer_addr("10.0.0.1:7443").unwrap(),
            "https://10.0.0.1:7443"
        );
    }

    #[test]
    fn tls_server_identity_must_match_expected_node_generation_and_spki() {
        use rustls::client::danger::ServerCertVerifier;
        let _ = rustls::crypto::ring::default_provider().install_default();

        let (ca_pem, _, _ca, ca_key) = crate::certs::generate_ca("test").unwrap();
        let prepared = crate::certs::prepare_node_csr(2, "node-2.example:7443").unwrap();
        let bundle = crate::certs::issue_node_certificate_from_csr(
            &prepared.csr_pem,
            2,
            1,
            "node-2.example:7443",
            &prepared.public_key_sha256,
            &ca_pem,
            &ca_key.serialize_pem(),
        )
        .unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(crate::certs::load_pem_cert(&ca_pem).unwrap())
            .unwrap();
        let inner = rustls::client::WebPkiServerVerifier::builder(Arc::new(roots))
            .build()
            .unwrap();
        let cert = crate::certs::load_pem_cert(&bundle.cert_pem).unwrap();
        let server_name = rustls::pki_types::ServerName::try_from("node-2.example").unwrap();
        let actual = crate::certs::tls_node_identity_from_pem(bundle.cert_pem.as_bytes()).unwrap();
        let verify = |expected_server_identity| ExpectedNodeServerVerifier {
            inner: inner.clone(),
            expected_server_identity,
        };
        let accepted = verify(actual.clone()).verify_server_cert(
            &cert,
            &[],
            &server_name,
            &[],
            rustls::pki_types::UnixTime::now(),
        );
        assert!(accepted.is_ok());
        let mut wrong_id = actual.clone();
        wrong_id.node_id = 3;
        let impersonation = verify(wrong_id).verify_server_cert(
            &cert,
            &[],
            &server_name,
            &[],
            rustls::pki_types::UnixTime::now(),
        );
        assert!(impersonation.is_err());
        let mut wrong_spki = actual.clone();
        wrong_spki.public_key_sha256 = "00".repeat(32);
        assert!(verify(wrong_spki)
            .verify_server_cert(
                &cert,
                &[],
                &server_name,
                &[],
                rustls::pki_types::UnixTime::now(),
            )
            .is_err());
        let mut wrong_generation = actual.clone();
        wrong_generation.generation += 1;
        assert!(verify(wrong_generation)
            .verify_server_cert(
                &cert,
                &[],
                &server_name,
                &[],
                rustls::pki_types::UnixTime::now(),
            )
            .is_err());
    }

    #[test]
    fn test_tls_config() {
        let tls = TlsConfig {
            ca: vec![1, 2, 3],
            cert: vec![4, 5, 6],
            key: vec![7, 8, 9],
        };
        assert_eq!(tls.ca, vec![1, 2, 3]);
        assert_eq!(tls.cert, vec![4, 5, 6]);
        assert_eq!(tls.key, vec![7, 8, 9]);
    }

    #[test]
    fn test_tls_config_clone() {
        let tls = TlsConfig {
            ca: vec![1],
            cert: vec![2],
            key: vec![3],
        };
        let cloned = tls.clone();
        assert_eq!(tls.ca, cloned.ca);
        assert_eq!(tls.cert, cloned.cert);
        assert_eq!(tls.key, cloned.key);
    }

    #[test]
    fn test_network_factory_default() {
        let nf = NetworkFactory::default();
        assert!(nf.tls.is_none());
    }
}
