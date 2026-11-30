use std::net::IpAddr;
use std::sync::Arc;

use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose, PKCS_ECDSA_P256_SHA256,
};

/// Generated certificate bundle for a cluster node.
pub struct NodeCertBundle {
    pub ca_pem: String,
    pub cert_pem: String,
    pub key_pem: String,
}

fn certificate_host(addr: &str) -> anyhow::Result<(String, Option<IpAddr>)> {
    let addr = addr.trim();
    if let Ok(socket_addr) = addr.parse::<std::net::SocketAddr>() {
        let ip = socket_addr.ip();
        return Ok((ip.to_string(), Some(ip)));
    }

    if let Ok(ip) = addr.parse::<IpAddr>() {
        return Ok((ip.to_string(), Some(ip)));
    }

    if let Some(bracketed) = addr.strip_prefix('[') {
        let (host, suffix) = bracketed
            .split_once(']')
            .ok_or_else(|| anyhow::anyhow!("invalid bracketed address '{addr}'"))?;
        if !suffix.is_empty() {
            let port = suffix
                .strip_prefix(':')
                .ok_or_else(|| anyhow::anyhow!("invalid bracketed address '{addr}'"))?;
            port.parse::<u16>()
                .map_err(|_| anyhow::anyhow!("invalid port in address '{addr}'"))?;
        }
        let ip = host
            .parse::<IpAddr>()
            .map_err(|_| anyhow::anyhow!("bracketed host in '{addr}' is not an IP address"))?;
        return Ok((ip.to_string(), Some(ip)));
    }

    if let Some((host, port)) = addr.rsplit_once(':') {
        port.parse::<u16>()
            .map_err(|_| anyhow::anyhow!("invalid port in address '{addr}'"))?;
        if host.is_empty() {
            anyhow::bail!("invalid address '{addr}': host cannot be empty");
        }
        if let Ok(ip) = host.parse::<IpAddr>() {
            return Ok((ip.to_string(), Some(ip)));
        }
        return Ok((host.to_string(), None));
    }

    if addr.is_empty() {
        anyhow::bail!("node address cannot be empty");
    }
    Ok((addr.to_string(), None))
}

fn node_subject_alt_names(node_name: &str, addr: &str) -> anyhow::Result<Vec<rcgen::SanType>> {
    let (host, ip) = certificate_host(addr)?;
    let mut sans = Vec::with_capacity(2);
    if let Some(ip) = ip {
        sans.push(rcgen::SanType::IpAddress(ip));
    } else if host != node_name {
        sans.push(rcgen::SanType::DnsName(host.try_into()?));
    }
    sans.push(rcgen::SanType::DnsName(node_name.try_into()?));
    Ok(sans)
}

/// Generate a self-signed CA certificate and key, returning both the PEM strings
/// and the rcgen objects for reuse in signing node certs.
pub fn generate_ca(org: &str) -> anyhow::Result<(String, String, rcgen::Certificate, KeyPair)> {
    let mut params = CertificateParams::default();
    params.distinguished_name = DistinguishedName::new();
    params
        .distinguished_name
        .push(DnType::OrganizationName, org);
    params
        .distinguished_name
        .push(DnType::CommonName, format!("{org} CA"));
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];

    let key_pair = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let cert = params.self_signed(&key_pair)?;

    Ok((cert.pem(), key_pair.serialize_pem(), cert, key_pair))
}

/// Generate a node certificate signed by the CA.
pub fn generate_node_cert(
    ca_cert: &rcgen::Certificate,
    ca_key: &KeyPair,
    node_name: &str,
    addr: &str,
    ca_pem: &str,
) -> anyhow::Result<NodeCertBundle> {
    let mut params = CertificateParams::default();
    params.distinguished_name = DistinguishedName::new();
    params
        .distinguished_name
        .push(DnType::CommonName, node_name);
    params
        .distinguished_name
        .push(DnType::OrganizationName, "sparrow");

    params.subject_alt_names = node_subject_alt_names(node_name, addr)?;

    params.is_ca = IsCa::NoCa;
    params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyEncipherment,
    ];
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];

    let node_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let cert = params.signed_by(&node_key, ca_cert, ca_key)?;

    Ok(NodeCertBundle {
        ca_pem: ca_pem.to_string(),
        cert_pem: cert.pem(),
        key_pem: node_key.serialize_pem(),
    })
}

/// Mint a join token embedding everything a new node needs to join:
/// node id, CA cert PEM, and CA key PEM (base64, dot-separated).
/// Format: `SPARJOIN.<node-id>.<ca-cert-b64url>.<ca-key-b64url>`.
/// The leader prints it via `cluster join-token`; the joiner parses it,
/// mints its own node cert locally, and registers — no manual ca.pem copy.
/// SECURITY: the CA key signs arbitrary node certs — transmit over a secure
/// channel and rotate the CA if a token leaks.
pub fn mint_join_token(node_id: u64, ca_pem: &str, ca_key_pem: &str) -> String {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    format!(
        "SPARJOIN.{node_id}.{}.{}",
        URL_SAFE_NO_PAD.encode(ca_pem.as_bytes()),
        URL_SAFE_NO_PAD.encode(ca_key_pem.as_bytes())
    )
}

/// Parse a token from []. Errors name the broken segment —
/// never silently mint against the wrong CA.
pub fn parse_join_token(token: &str) -> anyhow::Result<(u64, String, String)> {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    let rest = token
        .strip_prefix("SPARJOIN.")
        .ok_or_else(|| anyhow::anyhow!("join token must start with SPARJOIN."))?;
    let mut parts = rest.splitn(3, '.');
    let (id_s, ca_b64, key_b64) = match (parts.next(), parts.next(), parts.next()) {
        (Some(a), Some(b), Some(c)) => (a, b, c),
        _ => anyhow::bail!("join token needs 3 dot-separated parts: SPARJOIN.<node-id>.<ca>.<key>"),
    };
    let node_id: u64 = id_s
        .parse()
        .map_err(|_| anyhow::anyhow!("join token node id '{id_s}' is not a number"))?;
    if node_id == 0 {
        anyhow::bail!("join token node id must be non-zero (1 is the founder)");
    }
    let ca_pem = String::from_utf8(
        URL_SAFE_NO_PAD
            .decode(ca_b64)
            .map_err(|e| anyhow::anyhow!("join token CA cert is not valid base64: {e}"))?,
    )
    .map_err(|_| anyhow::anyhow!("join token CA cert is not valid UTF-8"))?;
    let ca_key_pem = String::from_utf8(
        URL_SAFE_NO_PAD
            .decode(key_b64)
            .map_err(|e| anyhow::anyhow!("join token CA key is not valid base64: {e}"))?,
    )
    .map_err(|_| anyhow::anyhow!("join token CA key is not valid UTF-8"))?;
    if !ca_pem.contains("BEGIN CERTIFICATE") {
        anyhow::bail!("join token CA cert is not a PEM certificate");
    }
    Ok((node_id, ca_pem, ca_key_pem))
}

/// Mint a node cert from serialized CA PEMs (cert + key), without needing the
/// original rcgen objects. Used by joiners holding a SPARJOIN token: reloads
/// the CA signing key via `KeyPair::from_pem` and re-creates an equivalent CA
/// `Certificate` object by self-signing the SAME key with the SAME subject
/// params parsed from the CA PEM (CN/Organization). The issued node cert is
/// then signed by that key — rustls verifies the chain by signature bytes
/// against the CA cert, so it validates against the real leader CA.
/// Returns the bundle (ca_pem echoed back for storage on the joiner).
pub fn mint_node_cert_from_ca_pem(
    ca_pem: &str,
    ca_key_pem: &str,
    node_name: &str,
    addr: &str,
) -> anyhow::Result<(NodeCertBundle, usize)> {
    use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
    // Reload the CA signing key.
    let ca_key = KeyPair::from_pem(ca_key_pem)
        .map_err(|e| anyhow::anyhow!("join token CA key invalid: {e}"))?;
    // Parse the CA PEM to recover subject params (CN/Org) for the shadow CA.
    let ca_der =
        pem::parse(ca_pem).map_err(|e| anyhow::anyhow!("join token CA cert invalid PEM: {e}"))?;
    let (_rem, x509) = {
        use x509_parser::prelude::FromDer;
        x509_parser::certificate::X509Certificate::from_der(ca_der.contents())
            .map_err(|e| anyhow::anyhow!("join token CA cert invalid DER: {e}"))?
    };
    // Rebuild the subject in its original RDN/attribute order. The original CA
    // cert is generated by Sparrow with OrganizationName before CommonName;
    // preserving the encoded order is required for issuer/subject DER matching.
    let mut ca_params = CertificateParams::default();
    ca_params.distinguished_name = DistinguishedName::new();
    for rdn in x509.subject().iter() {
        for attr in rdn.iter() {
            let dn_type = if attr.attr_type() == &x509_parser::oid_registry::OID_X509_COMMON_NAME {
                DnType::CommonName
            } else if attr.attr_type()
                == &x509_parser::oid_registry::OID_X509_ORGANIZATION_NAME
            {
                DnType::OrganizationName
            } else {
                anyhow::bail!("unsupported CA subject attribute");
            };
            let value = attr
                .as_str()
                .map_err(|e| anyhow::anyhow!("invalid CA subject attribute: {e}"))?;
            ca_params
                .distinguished_name
                .push(dn_type, value.to_string());
        }
    }
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    let shadow_ca = ca_params
        .self_signed(&ca_key)
        .map_err(|e| anyhow::anyhow!("failed to reload CA signer: {e}"))?;
    // Now mint the node cert exactly like generate_node_cert, but against the shadow CA.
    let bundle = generate_node_cert(&shadow_ca, &ca_key, node_name, addr, ca_pem)?;
    let fp_len = B64.encode(shadow_ca.der()).len();
    Ok((bundle, fp_len))
}

/// Build a `rustls::ServerConfig` for mTLS (requires client certs signed by CA).
pub fn server_config_from_pem(
    ca_pem: &str,
    cert_pem: &str,
    key_pem: &str,
) -> anyhow::Result<Arc<rustls::ServerConfig>> {
    install_crypto_provider();

    use rustls::server::WebPkiClientVerifier;
    use rustls::RootCertStore;

    let mut root_store = RootCertStore::empty();
    let ca_der = load_pem_cert(ca_pem)?;
    root_store.add(ca_der)?;

    let certs = vec![load_pem_cert(cert_pem)?];
    let key = load_pem_private_key(key_pem)?;

    let verifier = WebPkiClientVerifier::builder(Arc::new(root_store)).build()?;

    let config = rustls::ServerConfig::builder()
        .with_client_cert_verifier(verifier)
        .with_single_cert(certs, key)?;

    Ok(Arc::new(config))
}

/// Build a `reqwest::Client` that uses mTLS for outbound Raft connections.
pub fn mtls_client_from_pem(
    ca_pem: &str,
    cert_pem: &str,
    key_pem: &str,
) -> anyhow::Result<reqwest::Client> {
    install_crypto_provider();

    let ca = reqwest::tls::Certificate::from_pem(ca_pem.as_bytes())?;
    let identity = reqwest::tls::Identity::from_pem(format!("{cert_pem}\n{key_pem}").as_bytes())?;

    Ok(reqwest::Client::builder()
        .add_root_certificate(ca)
        .identity(identity)
        .build()?)
}

fn install_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

pub fn load_pem_cert(pem: &str) -> anyhow::Result<rustls_pki_types::CertificateDer<'static>> {
    let mut reader = std::io::BufReader::new(pem.as_bytes());
    let mut iter = rustls_pemfile::certs(&mut reader);
    match iter.next() {
        Some(Ok(cert)) => Ok(cert),
        Some(Err(e)) => anyhow::bail!("Failed to parse PEM cert: {e}"),
        None => anyhow::bail!("No certificate found in PEM"),
    }
}

pub fn load_pem_private_key(pem: &str) -> anyhow::Result<rustls_pki_types::PrivateKeyDer<'static>> {
    let mut reader = std::io::BufReader::new(pem.as_bytes());
    match rustls_pemfile::private_key(&mut reader)? {
        Some(key) => Ok(key),
        None => anyhow::bail!("No private key found in PEM"),
    }
}

#[cfg(test)]
mod token_tests {
    use super::*;

    fn assert_node_cert_for_address(addr: &str, node_name: &str) {
        let (ca_pem, _, ca_cert, ca_key) = generate_ca("test").unwrap();
        let bundle = generate_node_cert(&ca_cert, &ca_key, node_name, addr, &ca_pem).unwrap();
        assert!(bundle.cert_pem.contains("BEGIN CERTIFICATE"));
    }

    #[test]
    fn tls_configs_install_crypto_provider_and_accept_generated_certificates() {
        let (ca_pem, _, ca_cert, ca_key) = generate_ca("test").unwrap();
        let bundle =
            generate_node_cert(&ca_cert, &ca_key, "node-1", "node-1:7444", &ca_pem).unwrap();

        let _server = server_config_from_pem(&ca_pem, &bundle.cert_pem, &bundle.key_pem).unwrap();
        let _client = mtls_client_from_pem(&ca_pem, &bundle.cert_pem, &bundle.key_pem).unwrap();
    }

    #[test]
    fn joiner_certificate_preserves_ca_subject_and_completes_mtls_handshake() {
        use rustls::pki_types::ServerName;
        use rustls::{ClientConfig, ClientConnection, RootCertStore};
        use x509_parser::prelude::FromDer;

        let (ca_pem, ca_key_pem, ca_cert, ca_key) = generate_ca("testbed").unwrap();
        let leader_bundle =
            generate_node_cert(&ca_cert, &ca_key, "node-1", "node-1:7444", &ca_pem).unwrap();
        let token = mint_join_token(2, &ca_pem, &ca_key_pem);
        let (_, token_ca_pem, token_ca_key) = parse_join_token(&token).unwrap();
        let (joiner_bundle, _) =
            mint_node_cert_from_ca_pem(&token_ca_pem, &token_ca_key, "node-2", "node-2:7444")
                .unwrap();

        let ca_der = load_pem_cert(&ca_pem).unwrap();
        let (_, ca_x509) = x509_parser::certificate::X509Certificate::from_der(ca_der.as_ref())
            .expect("generated CA certificate should parse");
        let joiner_der = load_pem_cert(&joiner_bundle.cert_pem).unwrap();
        let (_, joiner_x509) =
            x509_parser::certificate::X509Certificate::from_der(joiner_der.as_ref())
                .expect("generated joiner certificate should parse");
        assert_eq!(joiner_x509.issuer().as_raw(), ca_x509.subject().as_raw());

        let server_config = server_config_from_pem(
            &ca_pem,
            &leader_bundle.cert_pem,
            &leader_bundle.key_pem,
        )
        .unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(load_pem_cert(&ca_pem).unwrap()).unwrap();
        let client_cert = vec![load_pem_cert(&joiner_bundle.cert_pem).unwrap()];
        let client_key = load_pem_private_key(&joiner_bundle.key_pem).unwrap();
        let client_config = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_client_auth_cert(client_cert, client_key)
            .unwrap();

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut connection = rustls::ServerConnection::new(server_config).unwrap();
            while connection.is_handshaking() {
                connection.complete_io(&mut stream).unwrap();
            }
        });

        let mut stream = std::net::TcpStream::connect(address).unwrap();
        let server_name = ServerName::try_from("node-1").unwrap();
        let mut connection = ClientConnection::new(Arc::new(client_config), server_name).unwrap();
        while connection.is_handshaking() {
            connection.complete_io(&mut stream).unwrap();
        }
        server.join().unwrap();
    }

    #[test]
    fn generate_node_cert_accepts_hostname_with_port_without_duplicate_dns_san() {
        let (host, ip) = certificate_host("node-1:7444").unwrap();
        assert_eq!(host, "node-1");
        assert_eq!(ip, None);
        let sans = node_subject_alt_names("node-1", "node-1:7444").unwrap();
        assert_eq!(
            sans.iter()
                .filter(|san| matches!(san, rcgen::SanType::DnsName(_)))
                .count(),
            1
        );
        assert_node_cert_for_address("node-1:7444", "node-1");
    }

    #[test]
    fn generate_node_cert_accepts_ipv4_with_port() {
        let (host, ip) = certificate_host("172.28.0.11:7444").unwrap();
        assert_eq!(host, "172.28.0.11");
        assert_eq!(ip, Some("172.28.0.11".parse().unwrap()));
        let sans = node_subject_alt_names("node-1", "172.28.0.11:7444").unwrap();
        assert!(sans
            .iter()
            .any(|san| matches!(san, rcgen::SanType::IpAddress(_))));
        assert_node_cert_for_address("172.28.0.11:7444", "node-1");
    }

    #[test]
    fn generate_node_cert_accepts_bracketed_ipv6_with_port() {
        let (host, ip) = certificate_host("[::1]:7444").unwrap();
        assert_eq!(host, "::1");
        assert_eq!(ip, Some("::1".parse().unwrap()));
        let sans = node_subject_alt_names("node-1", "[::1]:7444").unwrap();
        assert!(sans
            .iter()
            .any(|san| matches!(san, rcgen::SanType::IpAddress(_))));
        assert_node_cert_for_address("[::1]:7444", "node-1");
    }

    #[test]
    fn certificate_host_accepts_unported_ip_and_hostname() {
        assert_eq!(
            certificate_host("172.28.0.11").unwrap(),
            (
                "172.28.0.11".to_string(),
                Some("172.28.0.11".parse().unwrap())
            )
        );
        assert_eq!(
            certificate_host("node-1").unwrap(),
            ("node-1".to_string(), None)
        );
        assert_eq!(
            certificate_host("::1").unwrap(),
            ("::1".to_string(), Some("::1".parse().unwrap()))
        );
    }

    #[test]
    fn roundtrip_token() {
        let (ca_pem, ca_key, _, _) = generate_ca("test").unwrap();
        let tok = mint_join_token(3, &ca_pem, &ca_key);
        assert!(tok.starts_with("SPARJOIN.3."));
        let (id, ca2, key2) = parse_join_token(&tok).unwrap();
        assert_eq!(id, 3);
        assert_eq!(ca2, ca_pem);
        assert_eq!(key2, ca_key);
    }

    #[test]
    fn reject_bad_tokens() {
        assert!(parse_join_token("garbage").is_err());
        assert!(parse_join_token("SPARJOIN.abc.eG9.eyJ9").is_err());
        assert!(parse_join_token("SPARJOIN.1.eG9.eyJ9").is_err());
        assert!(parse_join_token("SPARJOIN.0.eG9.eyJ9").is_err());
    }
}
