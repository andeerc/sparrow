use std::net::IpAddr;
use std::sync::Arc;

use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose, PKCS_ECDSA_P256_SHA256,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedNodeCsr {
    pub private_key_pem: String,
    pub csr_pem: String,
    /// SHA-256 of the CSR's DER SubjectPublicKeyInfo, lowercase hex.
    pub public_key_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IssuedNodeCertificate {
    pub cert_pem: String,
    pub public_key_sha256: String,
    pub generation: u64,
}

/// Generate an operational key and a PKCS#10 CSR locally. The private key is
/// returned only to the local caller so it can persist it with owner-only
/// permissions; it is never embedded in the CSR or returned by the issuer.
pub fn prepare_node_csr(node_id: u64, address: &str) -> anyhow::Result<PreparedNodeCsr> {
    anyhow::ensure!(node_id > 1, "join node ID must be greater than 1");
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    prepare_node_csr_with_private_key(node_id, address, &key.serialize_pem())
}

/// Create or recreate a CSR from the node's persisted private key. This makes
/// preparation retryable after a crash between writing the key and CSR.
pub fn prepare_node_csr_with_private_key(
    node_id: u64,
    address: &str,
    private_key_pem: &str,
) -> anyhow::Result<PreparedNodeCsr> {
    anyhow::ensure!(node_id > 1, "join node ID must be greater than 1");
    let name = format!("node-{node_id}");
    let key = KeyPair::from_pem(private_key_pem)?;
    anyhow::ensure!(
        key.algorithm() == &PKCS_ECDSA_P256_SHA256,
        "operational key must use ECDSA P-256 with SHA-256"
    );
    let mut params = CertificateParams::default();
    params.distinguished_name = DistinguishedName::new();
    params.distinguished_name.push(DnType::CommonName, &name);
    params
        .distinguished_name
        .push(DnType::OrganizationName, "sparrow");
    params.subject_alt_names = node_subject_alt_names(&name, address)?;
    let csr = params.serialize_request(&key)?;
    let csr_pem = csr.pem()?;
    let public_key_sha256 = csr_spki_sha256(&csr_pem)?;
    Ok(PreparedNodeCsr {
        private_key_pem: private_key_pem.to_owned(),
        csr_pem,
        public_key_sha256,
    })
}

/// Refuse a CSR/key pair that does not refer to the same public key.
pub fn validate_csr_private_key(csr_pem: &str, private_key_pem: &str) -> anyhow::Result<()> {
    let csr = rcgen::CertificateSigningRequestParams::from_pem(csr_pem).map_err(|error| {
        anyhow::anyhow!("invalid CSR or proof-of-possession signature: {error}")
    })?;
    let key = KeyPair::from_pem(private_key_pem)?;
    anyhow::ensure!(
        csr.public_key.algorithm() == key.algorithm(),
        "CSR and private key algorithms differ"
    );
    let der = pem::parse(csr_pem)?;
    use x509_parser::prelude::FromDer;
    let (_, parsed) =
        x509_parser::certification_request::X509CertificationRequest::from_der(der.contents())
            .map_err(|e| anyhow::anyhow!("invalid PKCS#10 request: {e}"))?;
    anyhow::ensure!(
        parsed.certification_request_info.subject_pki.raw == key.public_key_der(),
        "CSR does not match persisted private key"
    );
    Ok(())
}

/// Validate a CSR's PKCS#10 signature, canonical node subject, supported key,
/// and approved SPKI fingerprint, then issue a node certificate bound to the
/// approved generation and address. CSR-requested SANs are ignored; the
/// administrator-approved address is used instead.
pub fn issue_node_certificate_from_csr(
    csr_pem: &str,
    expected_node_id: u64,
    generation: u64,
    approved_address: &str,
    approved_fingerprint: &str,
    ca_pem: &str,
    ca_key_pem: &str,
) -> anyhow::Result<IssuedNodeCertificate> {
    anyhow::ensure!(
        expected_node_id > 1 && generation > 0,
        "invalid node identity or generation"
    );
    let csr = rcgen::CertificateSigningRequestParams::from_pem(csr_pem).map_err(|error| {
        anyhow::anyhow!("invalid CSR or proof-of-possession signature: {error}")
    })?;
    let fingerprint = validate_node_csr(csr_pem, expected_node_id, approved_fingerprint)?;

    let ca_key = KeyPair::from_pem(ca_key_pem)
        .map_err(|e| anyhow::anyhow!("invalid cluster CA private key: {e}"))?;
    let ca_cert = load_ca_certificate(ca_pem, &ca_key)?;
    let name = format!("node-{expected_node_id}");
    let mut params = CertificateParams::default();
    params.distinguished_name = DistinguishedName::new();
    params.distinguished_name.push(DnType::CommonName, &name);
    params
        .distinguished_name
        .push(DnType::OrganizationName, "sparrow");
    params.subject_alt_names = node_subject_alt_names(&name, approved_address)?;
    params.subject_alt_names.push(rcgen::SanType::URI(
        format!("urn:sparrow:node:{expected_node_id}:generation:{generation}").try_into()?,
    ));
    params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyEncipherment,
    ];
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    params.is_ca = IsCa::NoCa;
    let cert = params.signed_by(&csr.public_key, &ca_cert, &ca_key)?;
    Ok(IssuedNodeCertificate {
        cert_pem: cert.pem(),
        public_key_sha256: fingerprint,
        generation,
    })
}

/// Validate PKCS#10 proof of possession, canonical node ID, P-256 algorithm,
/// and operator-approved SPKI fingerprint without signing a certificate.
pub fn validate_node_csr(
    csr_pem: &str,
    expected_node_id: u64,
    approved_fingerprint: &str,
) -> anyhow::Result<String> {
    anyhow::ensure!(expected_node_id > 1, "invalid node identity");
    let csr = rcgen::CertificateSigningRequestParams::from_pem(csr_pem).map_err(|error| {
        anyhow::anyhow!("invalid CSR or proof-of-possession signature: {error}")
    })?;
    anyhow::ensure!(
        csr.public_key.algorithm() == &PKCS_ECDSA_P256_SHA256,
        "CSR must use ECDSA P-256 with SHA-256"
    );
    anyhow::ensure!(
        csr_node_id(csr_pem)? == expected_node_id,
        "CSR node identity does not match approved node ID"
    );
    let fingerprint = csr_spki_sha256(csr_pem)?;
    anyhow::ensure!(
        approved_fingerprint.eq_ignore_ascii_case(&fingerprint),
        "CSR public key fingerprint differs from approved fingerprint"
    );
    Ok(fingerprint)
}

/// Confirm a previously persisted certificate carries the same approved host
/// SAN. Used for admission retries after a response was lost.
pub fn validate_issued_node_certificate_for_address(
    cert_pem: &str,
    node_id: u64,
    generation: u64,
    fingerprint: &str,
    address: &str,
) -> anyhow::Result<()> {
    validate_issued_node_certificate(cert_pem, node_id, generation, fingerprint)?;
    use x509_parser::prelude::FromDer;
    let pem = pem::parse(cert_pem)?;
    let (_, cert) = x509_parser::certificate::X509Certificate::from_der(pem.contents())
        .map_err(|e| anyhow::anyhow!("invalid node certificate: {e}"))?;
    let (host, ip) = certificate_host(address)?;
    let expected_ip = ip.map(|ip| match ip {
        IpAddr::V4(value) => value.octets().to_vec(),
        IpAddr::V6(value) => value.octets().to_vec(),
    });
    let san = cert
        .subject_alternative_name()?
        .ok_or_else(|| anyhow::anyhow!("certificate has no subjectAltName"))?;
    let matches = san
        .value
        .general_names
        .iter()
        .any(|name| match (name, expected_ip.as_deref()) {
            (x509_parser::extensions::GeneralName::IPAddress(bytes), Some(ip)) => *bytes == ip,
            (x509_parser::extensions::GeneralName::DNSName(value), None) => *value == host,
            _ => false,
        });
    anyhow::ensure!(
        matches,
        "certificate SAN does not match the approved node address"
    );
    Ok(())
}

/// Validate CSR proof of possession and return the canonical SPKI fingerprint.
pub fn csr_spki_sha256(csr_pem: &str) -> anyhow::Result<String> {
    use sha2::{Digest, Sha256};
    use x509_parser::prelude::FromDer;
    let pem = pem::parse(csr_pem).map_err(|e| anyhow::anyhow!("invalid CSR PEM: {e}"))?;
    anyhow::ensure!(
        pem.tag() == "CERTIFICATE REQUEST",
        "expected a PKCS#10 CERTIFICATE REQUEST"
    );
    let (_, csr) =
        x509_parser::certification_request::X509CertificationRequest::from_der(pem.contents())
            .map_err(|e| anyhow::anyhow!("invalid PKCS#10 request: {e}"))?;
    csr.verify_signature()
        .map_err(|e| anyhow::anyhow!("CSR proof-of-possession signature invalid: {e}"))?;
    let digest = Sha256::digest(csr.certification_request_info.subject_pki.raw);
    Ok(digest.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// Verify the identity fields that bind an issued leaf to replicated admission.
/// Chain validation is performed by the TLS client/server using the pinned CA.
pub fn validate_issued_node_certificate(
    cert_pem: &str,
    node_id: u64,
    generation: u64,
    fingerprint: &str,
) -> anyhow::Result<()> {
    use sha2::{Digest, Sha256};
    use x509_parser::prelude::FromDer;
    let pem =
        pem::parse(cert_pem).map_err(|e| anyhow::anyhow!("invalid node certificate PEM: {e}"))?;
    anyhow::ensure!(pem.tag() == "CERTIFICATE", "expected a certificate PEM");
    let (_, cert) = x509_parser::certificate::X509Certificate::from_der(pem.contents())
        .map_err(|e| anyhow::anyhow!("invalid node certificate: {e}"))?;
    let cn = cert
        .subject()
        .iter_common_name()
        .next()
        .and_then(|n| n.as_str().ok())
        .ok_or_else(|| anyhow::anyhow!("node certificate has no common name"))?;
    anyhow::ensure!(
        cn == format!("node-{node_id}"),
        "certificate node identity mismatch"
    );
    let san = cert
        .subject_alternative_name()
        .map_err(|e| anyhow::anyhow!("invalid certificate SAN: {e}"))?
        .ok_or_else(|| anyhow::anyhow!("node certificate has no SAN"))?;
    let expected_generation = format!("urn:sparrow:node:{node_id}:generation:{generation}");
    anyhow::ensure!(san.value.general_names.iter().any(|name| matches!(name, x509_parser::extensions::GeneralName::URI(uri) if *uri == expected_generation)), "certificate generation SAN mismatch");
    let digest = Sha256::digest(cert.tbs_certificate.subject_pki.raw);
    let actual: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    anyhow::ensure!(
        actual.eq_ignore_ascii_case(fingerprint),
        "certificate public key fingerprint mismatch"
    );
    Ok(())
}

/// Confirm that the configured leaf and private key are an exact operational
/// pair before a persisted Raft node is resumed.
pub fn validate_certificate_private_key(cert_pem: &str, key_pem: &str) -> anyhow::Result<()> {
    use x509_parser::prelude::FromDer;
    let cert_pem =
        pem::parse(cert_pem).map_err(|e| anyhow::anyhow!("invalid certificate PEM: {e}"))?;
    anyhow::ensure!(
        cert_pem.tag() == "CERTIFICATE",
        "expected a certificate PEM"
    );
    let (_, cert) = x509_parser::certificate::X509Certificate::from_der(cert_pem.contents())
        .map_err(|e| anyhow::anyhow!("invalid node certificate: {e}"))?;
    let key =
        KeyPair::from_pem(key_pem).map_err(|e| anyhow::anyhow!("invalid private key PEM: {e}"))?;
    anyhow::ensure!(
        cert.tbs_certificate.subject_pki.raw == key.public_key_der(),
        "node certificate does not match configured private key"
    );
    Ok(())
}

/// Verify that `cert_pem` is cryptographically signed by the cluster CA `ca_pem`.
pub fn verify_certificate_signed_by_ca(cert_pem: &str, ca_pem: &str) -> anyhow::Result<()> {
    use x509_parser::prelude::FromDer;
    let cert_der =
        pem::parse(cert_pem).map_err(|e| anyhow::anyhow!("invalid certificate PEM: {e}"))?;
    anyhow::ensure!(
        cert_der.tag() == "CERTIFICATE",
        "expected a certificate PEM"
    );
    let (_, cert) = x509_parser::certificate::X509Certificate::from_der(cert_der.contents())
        .map_err(|e| anyhow::anyhow!("invalid node certificate: {e}"))?;
    let ca_der = pem::parse(ca_pem).map_err(|e| anyhow::anyhow!("invalid cluster CA PEM: {e}"))?;
    anyhow::ensure!(
        ca_der.tag() == "CERTIFICATE",
        "cluster CA file is not a certificate"
    );
    let (_, ca) = x509_parser::certificate::X509Certificate::from_der(ca_der.contents())
        .map_err(|e| anyhow::anyhow!("invalid cluster CA certificate: {e}"))?;
    anyhow::ensure!(
        ca.is_ca(),
        "cluster CA certificate lacks CA basic constraints"
    );
    anyhow::ensure!(
        cert.issuer() == ca.subject(),
        "certificate issuer does not match cluster CA subject"
    );
    cert.verify_signature(Some(ca.public_key()))
        .map_err(|e| anyhow::anyhow!("certificate was not signed by the cluster CA: {e}"))?;
    anyhow::ensure!(
        cert.validity().is_valid(),
        "certificate is not within its validity window"
    );
    Ok(())
}

pub const MAX_ADMISSION_PROOF_TTL_SECS: u64 = 300;
pub const DEFAULT_ADMISSION_PROOF_TTL_SECS: u64 = 120;
pub const ADMISSION_OP_AUTHORIZE: &str = "admit_authorize";
pub const ADMISSION_OP_COMPLETE: &str = "admit_complete";
pub const ADMISSION_OP_RECOVER: &str = "admit_recover";
pub const LOCAL_ADMIN_ISSUER_NODE_ID: u64 = 0;

/// Signed administrative proof authorizing one specific node-admission step
/// (authorize or complete) bound to cluster CA, issuer identity, target node ID,
/// generation, approved SPKI fingerprint, CSR hash, address, expiry, and nonce.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionApprovalProof {
    pub operation: String,
    pub cluster_ca_sha256: String,
    pub issuer_node_id: u64,
    pub node_id: u64,
    pub generation: u64,
    pub approved_fingerprint: String,
    pub csr_sha256: String,
    pub address: String,
    pub issued_at_unix: u64,
    pub expires_at_unix: u64,
    pub nonce: String,
    pub signature_b64: String,
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

pub fn current_unix_timestamp() -> anyhow::Result<u64> {
    Ok(std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| anyhow::anyhow!("system clock precedes UNIX epoch: {e}"))?
        .as_secs())
}

fn validate_canonical_proof_field(value: &str, name: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        !value.is_empty() && !value.chars().any(|c| c.is_control() || c == '\0'),
        "invalid admission proof {name}"
    );
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "the ordered arguments map directly to the versioned signed claim encoding"
)]
fn canonical_admission_proof_bytes(
    operation: &str,
    cluster_ca_sha256: &str,
    issuer_node_id: u64,
    node_id: u64,
    generation: u64,
    approved_fingerprint: &str,
    csr_sha256: &str,
    address: &str,
    issued_at_unix: u64,
    expires_at_unix: u64,
    nonce: &str,
) -> anyhow::Result<Vec<u8>> {
    validate_canonical_proof_field(operation, "operation")?;
    validate_canonical_proof_field(cluster_ca_sha256, "cluster_ca_sha256")?;
    validate_canonical_proof_field(approved_fingerprint, "approved_fingerprint")?;
    validate_canonical_proof_field(csr_sha256, "csr_sha256")?;
    validate_canonical_proof_field(address, "address")?;
    validate_canonical_proof_field(nonce, "nonce")?;
    Ok(format!(
        "sparrow-admission-proof-v1\n{operation}\n{cluster_ca_sha256}\n{issuer_node_id}\n{node_id}\n{generation}\n{approved_fingerprint}\n{csr_sha256}\n{address}\n{issued_at_unix}\n{expires_at_unix}\n{nonce}"
    )
    .into_bytes())
}

#[expect(
    clippy::too_many_arguments,
    reason = "this public signing API accepts the explicit identity, CSR, address, TTL, and CA inputs"
)]
pub fn sign_admission_approval_proof(
    operation: &str,
    issuer_node_id: u64,
    node_id: u64,
    generation: u64,
    approved_fingerprint: &str,
    csr_pem: &str,
    address: &str,
    ttl_secs: u64,
    ca_pem: &str,
    ca_key_pem: &str,
) -> anyhow::Result<AdmissionApprovalProof> {
    use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
    install_crypto_provider();
    anyhow::ensure!(
        matches!(
            operation,
            ADMISSION_OP_AUTHORIZE | ADMISSION_OP_COMPLETE | ADMISSION_OP_RECOVER
        ),
        "unsupported admission proof operation '{operation}'"
    );
    anyhow::ensure!(
        node_id > 1 && generation > 0,
        "invalid target node ID or generation"
    );
    anyhow::ensure!(
        (1..=MAX_ADMISSION_PROOF_TTL_SECS).contains(&ttl_secs),
        "admission proof TTL must be between 1 and {MAX_ADMISSION_PROOF_TTL_SECS} seconds"
    );
    let fingerprint = validate_node_csr(csr_pem, node_id, approved_fingerprint)?;
    certificate_host(address)?;
    let ca_key = KeyPair::from_pem(ca_key_pem)
        .map_err(|e| anyhow::anyhow!("invalid cluster CA private key: {e}"))?;
    let _ = load_ca_certificate(ca_pem, &ca_key)?;
    let ca_der = pem::parse(ca_pem).map_err(|e| anyhow::anyhow!("invalid cluster CA PEM: {e}"))?;
    anyhow::ensure!(
        ca_der.tag() == "CERTIFICATE",
        "cluster CA file is not a certificate"
    );
    let cluster_ca_sha256 = sha256_hex(ca_der.contents());
    let csr_sha256 = sha256_hex(csr_pem.as_bytes());
    let issued_at_unix = current_unix_timestamp()?;
    let expires_at_unix = issued_at_unix
        .checked_add(ttl_secs)
        .ok_or_else(|| anyhow::anyhow!("admission proof expiry overflow"))?;
    let mut nonce_bytes = [0u8; 16];
    rustls::crypto::ring::default_provider()
        .secure_random
        .fill(&mut nonce_bytes)
        .map_err(|_| anyhow::anyhow!("failed to generate admission proof nonce"))?;
    let nonce = sha256_hex(&nonce_bytes);
    let canonical = canonical_admission_proof_bytes(
        operation,
        &cluster_ca_sha256,
        issuer_node_id,
        node_id,
        generation,
        &fingerprint,
        &csr_sha256,
        address,
        issued_at_unix,
        expires_at_unix,
        &nonce,
    )?;
    let ca_key_der = load_pem_private_key(ca_key_pem)?;
    let signing_key = rustls::crypto::ring::default_provider()
        .key_provider
        .load_private_key(ca_key_der)
        .map_err(|e| anyhow::anyhow!("load cluster CA signing key: {e}"))?;
    let signer = signing_key
        .choose_scheme(&[rustls::SignatureScheme::ECDSA_NISTP256_SHA256])
        .ok_or_else(|| anyhow::anyhow!("cluster CA key does not support ECDSA P-256 SHA-256"))?;
    let sig = signer
        .sign(&canonical)
        .map_err(|e| anyhow::anyhow!("sign admission approval proof: {e}"))?;
    Ok(AdmissionApprovalProof {
        operation: operation.to_owned(),
        cluster_ca_sha256,
        issuer_node_id,
        node_id,
        generation,
        approved_fingerprint: fingerprint,
        csr_sha256,
        address: address.to_owned(),
        issued_at_unix,
        expires_at_unix,
        nonce,
        signature_b64: B64.encode(sig),
    })
}

#[expect(
    clippy::too_many_arguments,
    reason = "this public verifier compares every signed identity claim with the authenticated request"
)]
pub fn verify_admission_approval_proof(
    proof: &AdmissionApprovalProof,
    ca_pem: &str,
    expected_operation: &str,
    expected_issuer_node_id: u64,
    node_id: u64,
    generation: u64,
    approved_fingerprint: &str,
    csr_pem: &str,
    address: &str,
    now_unix: u64,
) -> anyhow::Result<()> {
    use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
    use x509_parser::prelude::FromDer;
    install_crypto_provider();
    anyhow::ensure!(
        matches!(
            expected_operation,
            ADMISSION_OP_AUTHORIZE | ADMISSION_OP_COMPLETE | ADMISSION_OP_RECOVER
        ),
        "unsupported expected admission operation '{expected_operation}'"
    );
    anyhow::ensure!(
        proof.operation == expected_operation,
        "admission proof operation '{}' does not match required '{expected_operation}'",
        proof.operation
    );
    anyhow::ensure!(
        proof.issuer_node_id == expected_issuer_node_id,
        "admission proof issuer {} does not match authenticated caller {expected_issuer_node_id}",
        proof.issuer_node_id
    );
    anyhow::ensure!(
        proof.node_id == node_id && node_id > 1 && proof.generation == generation && generation > 0,
        "admission proof target identity does not match request"
    );
    anyhow::ensure!(
        proof.approved_fingerprint.len() == 64
            && proof
                .approved_fingerprint
                .bytes()
                .all(|b| b.is_ascii_hexdigit())
            && proof
                .approved_fingerprint
                .eq_ignore_ascii_case(approved_fingerprint),
        "admission proof fingerprint does not match approved fingerprint"
    );
    anyhow::ensure!(
        proof.address == address,
        "admission proof address '{}' does not match request '{address}'",
        proof.address
    );
    anyhow::ensure!(
        proof.csr_sha256 == sha256_hex(csr_pem.as_bytes()),
        "admission proof CSR digest does not match request CSR"
    );
    anyhow::ensure!(
        proof.nonce.len() >= 16
            && proof.nonce.len() <= 128
            && proof.nonce.bytes().all(|b| b.is_ascii_hexdigit()),
        "admission proof nonce is malformed"
    );
    anyhow::ensure!(
        proof.expires_at_unix > proof.issued_at_unix
            && proof.expires_at_unix - proof.issued_at_unix <= MAX_ADMISSION_PROOF_TTL_SECS,
        "admission proof validity window exceeds policy limit"
    );
    anyhow::ensure!(
        now_unix.saturating_add(30) >= proof.issued_at_unix,
        "admission proof is not valid yet"
    );
    anyhow::ensure!(
        now_unix <= proof.expires_at_unix,
        "administrative admission proof has expired"
    );

    let ca_der = pem::parse(ca_pem).map_err(|e| anyhow::anyhow!("invalid cluster CA PEM: {e}"))?;
    anyhow::ensure!(
        ca_der.tag() == "CERTIFICATE",
        "cluster CA file is not a certificate"
    );
    let expected_ca_sha = sha256_hex(ca_der.contents());
    anyhow::ensure!(
        proof.cluster_ca_sha256 == expected_ca_sha,
        "admission proof cluster CA digest mismatch"
    );
    let (_, ca) = x509_parser::certificate::X509Certificate::from_der(ca_der.contents())
        .map_err(|e| anyhow::anyhow!("invalid cluster CA certificate: {e}"))?;
    anyhow::ensure!(
        ca.is_ca(),
        "cluster CA certificate lacks CA basic constraints"
    );

    let canonical = canonical_admission_proof_bytes(
        &proof.operation,
        &proof.cluster_ca_sha256,
        proof.issuer_node_id,
        proof.node_id,
        proof.generation,
        &proof.approved_fingerprint.to_ascii_lowercase(),
        &proof.csr_sha256,
        &proof.address,
        proof.issued_at_unix,
        proof.expires_at_unix,
        &proof.nonce,
    )?;
    let sig_bytes = B64
        .decode(&proof.signature_b64)
        .map_err(|e| anyhow::anyhow!("invalid admission proof signature encoding: {e}"))?;
    let algs = rustls::crypto::ring::default_provider()
        .signature_verification_algorithms
        .mapping
        .iter()
        .find(|(scheme, _)| *scheme == rustls::SignatureScheme::ECDSA_NISTP256_SHA256)
        .map(|(_, algs)| *algs)
        .ok_or_else(|| anyhow::anyhow!("ECDSA P-256 verification algorithm unavailable"))?;
    let ca_pubkey = ca.public_key().subject_public_key.data.as_ref();
    let ok = algs.iter().any(|alg| {
        alg.verify_signature(ca_pubkey, &canonical, &sig_bytes)
            .is_ok()
    });
    anyhow::ensure!(
        ok,
        "administrative admission proof signature verification failed"
    );
    Ok(())
}

fn load_ca_certificate(ca_pem: &str, ca_key: &KeyPair) -> anyhow::Result<rcgen::Certificate> {
    use x509_parser::prelude::FromDer;
    let der = pem::parse(ca_pem).map_err(|e| anyhow::anyhow!("invalid cluster CA PEM: {e}"))?;
    anyhow::ensure!(
        der.tag() == "CERTIFICATE",
        "cluster CA file is not a certificate"
    );
    let (_, x509) = x509_parser::certificate::X509Certificate::from_der(der.contents())
        .map_err(|e| anyhow::anyhow!("invalid cluster CA certificate: {e}"))?;
    anyhow::ensure!(
        x509.tbs_certificate.subject_pki.raw == ca_key.public_key_der(),
        "CA signing key does not match the cluster CA certificate"
    );
    let mut params = CertificateParams::default();
    params.distinguished_name = DistinguishedName::new();
    for rdn in x509.subject().iter() {
        for attr in rdn.iter() {
            let ty = if attr.attr_type() == &x509_parser::oid_registry::OID_X509_COMMON_NAME {
                DnType::CommonName
            } else if attr.attr_type() == &x509_parser::oid_registry::OID_X509_ORGANIZATION_NAME {
                DnType::OrganizationName
            } else {
                anyhow::bail!("unsupported cluster CA subject attribute")
            };
            let value = attr
                .as_str()
                .map_err(|e| anyhow::anyhow!("invalid cluster CA subject: {e}"))?;
            params.distinguished_name.push(ty, value.to_owned());
        }
    }
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    let recovered = params.self_signed(ca_key)?;
    // Reconstructing a shadow CA must preserve the DER subject used as issuer.
    Ok(recovered)
}

fn csr_node_id(csr_pem: &str) -> anyhow::Result<u64> {
    use x509_parser::prelude::FromDer;
    let der = pem::parse(csr_pem)?;
    let (_, csr) =
        x509_parser::certification_request::X509CertificationRequest::from_der(der.contents())
            .map_err(|e| anyhow::anyhow!("invalid PKCS#10 request: {e}"))?;
    let cn = csr
        .certification_request_info
        .subject
        .iter_common_name()
        .next()
        .and_then(|n| n.as_str().ok())
        .ok_or_else(|| anyhow::anyhow!("CSR must contain a valid common name"))?;
    let id = cn
        .strip_prefix("node-")
        .ok_or_else(|| anyhow::anyhow!("CSR common name must be node-<id>"))?
        .parse::<u64>()?;
    anyhow::ensure!(
        id > 1 && cn == format!("node-{id}"),
        "CSR node identity is not canonical"
    );
    Ok(id)
}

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

/// Read the canonical node ID encoded in an already TLS-verified client
/// certificate's common name (`node-<id>`).
pub fn node_id_from_client_cert_der(cert_der: &[u8]) -> anyhow::Result<u64> {
    use x509_parser::prelude::FromDer;
    let (_, cert) = x509_parser::certificate::X509Certificate::from_der(cert_der)
        .map_err(|e| anyhow::anyhow!("invalid client certificate: {e}"))?;
    let common_name = cert
        .subject()
        .iter_common_name()
        .next()
        .and_then(|name| name.as_str().ok())
        .ok_or_else(|| anyhow::anyhow!("client certificate has no valid common name"))?;
    let node_id = common_name
        .strip_prefix("node-")
        .ok_or_else(|| anyhow::anyhow!("client certificate identity must be node-<id>"))?
        .parse::<u64>()
        .map_err(|_| anyhow::anyhow!("client certificate contains an invalid node id"))?;
    anyhow::ensure!(
        node_id > 0 && common_name == format!("node-{node_id}"),
        "non-canonical node certificate identity"
    );
    Ok(node_id)
}

/// Identity material used by the API acceptor after the CA has verified the
/// TLS peer. Non-founder certificates must carry the generation URI SAN that
/// is issued from the CSR admission flow. The founding node uses generation 1
/// and is pinned by its first committed identity entry.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TlsNodeIdentity {
    pub node_id: u64,
    pub generation: u64,
    pub public_key_sha256: String,
}

pub fn tls_node_identity_from_der(cert_der: &[u8]) -> anyhow::Result<TlsNodeIdentity> {
    use sha2::{Digest, Sha256};
    use x509_parser::prelude::FromDer;
    let (_, cert) = x509_parser::certificate::X509Certificate::from_der(cert_der)
        .map_err(|e| anyhow::anyhow!("invalid TLS peer certificate: {e}"))?;
    let node_id = node_id_from_client_cert_der(cert_der)?;
    let san = cert
        .subject_alternative_name()
        .map_err(|e| anyhow::anyhow!("invalid TLS certificate SAN: {e}"))?;
    let prefix = format!("urn:sparrow:node:{node_id}:generation:");
    let mut identity_uris = Vec::new();
    if let Some(san) = san {
        for uri in san.value.general_names.iter().filter_map(|name| {
            if let x509_parser::extensions::GeneralName::URI(uri) = name {
                Some(*uri)
            } else {
                None
            }
        }) {
            if uri.starts_with("urn:sparrow:node:") {
                anyhow::ensure!(
                    uri.starts_with(&prefix),
                    "TLS certificate identity URI does not match its node ID"
                );
                let value = uri.strip_prefix(&prefix).unwrap();
                let generation = value
                    .parse::<u64>()
                    .map_err(|_| anyhow::anyhow!("invalid TLS certificate generation URI"))?;
                anyhow::ensure!(
                    generation > 0 && value == generation.to_string(),
                    "non-canonical TLS certificate generation URI"
                );
                identity_uris.push(generation);
            }
        }
    }
    // Compatibility for pre-generation founder certificates is limited to
    // generation 1. Any explicit Sparrow identity URI must be canonical.
    let generation = if identity_uris.is_empty() && node_id == 1 {
        1
    } else {
        anyhow::ensure!(
            identity_uris.len() == 1,
            "node certificate must contain exactly one canonical identity generation SAN"
        );
        identity_uris[0]
    };
    let digest = Sha256::digest(cert.tbs_certificate.subject_pki.raw);
    Ok(TlsNodeIdentity {
        node_id,
        generation,
        public_key_sha256: digest.iter().map(|byte| format!("{byte:02x}")).collect(),
    })
}

pub fn tls_node_identity_from_pem(cert_pem: &[u8]) -> anyhow::Result<TlsNodeIdentity> {
    let pem = pem::parse(cert_pem)?;
    anyhow::ensure!(pem.tag() == "CERTIFICATE", "expected a certificate PEM");
    tls_node_identity_from_der(pem.contents())
}

/// Verify that a node-scoped certificate belongs to `node_id` and covers the
/// advertised listener host before the node persists or serves with it.
pub fn validate_node_cert_endpoint(cert_pem: &str, node_id: u64, addr: &str) -> anyhow::Result<()> {
    use x509_parser::prelude::FromDer;
    let der = load_pem_cert(cert_pem)?;
    anyhow::ensure!(
        node_id_from_client_cert_der(der.as_ref())? == node_id,
        "join token node id does not match certificate identity"
    );
    let (_, cert) = x509_parser::certificate::X509Certificate::from_der(der.as_ref())
        .map_err(|e| anyhow::anyhow!("invalid node certificate: {e}"))?;
    let (host, ip) = certificate_host(addr)?;
    let san = cert
        .subject_alternative_name()
        .map_err(|e| anyhow::anyhow!("invalid node certificate SAN: {e}"))?
        .ok_or_else(|| anyhow::anyhow!("node certificate has no subject alternative name"))?;
    let covered = san.value.general_names.iter().any(|name| match (name, ip) {
        (x509_parser::extensions::GeneralName::DNSName(dns), None) => {
            dns.eq_ignore_ascii_case(&host)
        }
        (x509_parser::extensions::GeneralName::IPAddress(bytes), Some(ip)) => match ip {
            IpAddr::V4(ip) => *bytes == ip.octets().as_slice(),
            IpAddr::V6(ip) => *bytes == ip.octets().as_slice(),
        },
        _ => false,
    });
    anyhow::ensure!(
        covered,
        "node certificate does not cover advertised host '{host}'"
    );
    Ok(())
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

/// Mint a node-scoped join token. It carries the CA certificate and this
/// node's leaf certificate/key; the CA signing key never leaves the leader.
/// Format: `SPARJOIN2.<node-id>.<ca-b64url>.<cert-b64url>.<key-b64url>`.
pub fn mint_join_token(
    node_id: u64,
    node_addr: &str,
    ca_pem: &str,
    ca_key_pem: &str,
) -> anyhow::Result<String> {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    anyhow::ensure!(node_id > 0, "join token node id must be non-zero");
    let node_name = format!("node-{node_id}");
    let (bundle, _) = mint_node_cert_from_ca_pem(ca_pem, ca_key_pem, &node_name, node_addr)?;
    Ok(format!(
        "SPARJOIN2.{node_id}.{}.{}.{}",
        URL_SAFE_NO_PAD.encode(bundle.ca_pem.as_bytes()),
        URL_SAFE_NO_PAD.encode(bundle.cert_pem.as_bytes()),
        URL_SAFE_NO_PAD.encode(bundle.key_pem.as_bytes())
    ))
}

/// Parse a node-scoped join credential. Legacy tokens containing the CA
/// private key are intentionally rejected.
pub fn parse_join_token(token: &str) -> anyhow::Result<(u64, String, String, String)> {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    let rest = token
        .strip_prefix("SPARJOIN2.")
        .ok_or_else(|| anyhow::anyhow!("join token must use the SPARJOIN2 format"))?;
    let mut parts = rest.splitn(4, '.');
    let (id_s, ca_b64, cert_b64, key_b64) =
        match (parts.next(), parts.next(), parts.next(), parts.next()) {
            (Some(a), Some(b), Some(c), Some(d)) => (a, b, c, d),
            _ => anyhow::bail!(
                "join token needs 4 fields: SPARROW2.<node-id>.<ca>.<node-cert>.<node-key>"
            ),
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
    let cert_pem =
        String::from_utf8(URL_SAFE_NO_PAD.decode(cert_b64).map_err(|e| {
            anyhow::anyhow!("join token node certificate is not valid base64: {e}")
        })?)
        .map_err(|_| anyhow::anyhow!("join token node certificate is not valid UTF-8"))?;
    let node_key_pem = String::from_utf8(
        URL_SAFE_NO_PAD
            .decode(key_b64)
            .map_err(|e| anyhow::anyhow!("join token node key is not valid base64: {e}"))?,
    )
    .map_err(|_| anyhow::anyhow!("join token node key is not valid UTF-8"))?;
    if !ca_pem.contains("BEGIN CERTIFICATE") {
        anyhow::bail!("join token CA cert is not a PEM certificate");
    }
    if !cert_pem.contains("BEGIN CERTIFICATE") {
        anyhow::bail!("join token node cert is not a PEM certificate");
    }
    let node_cert = load_pem_cert(&cert_pem)?;
    let (_, parsed_cert) = {
        use x509_parser::prelude::FromDer;
        x509_parser::certificate::X509Certificate::from_der(node_cert.as_ref())
            .map_err(|e| anyhow::anyhow!("join token node cert is invalid DER: {e}"))?
    };
    let expected_name = format!("node-{node_id}");
    let common_name = parsed_cert
        .subject()
        .iter_common_name()
        .next()
        .and_then(|name| name.as_str().ok())
        .ok_or_else(|| anyhow::anyhow!("join token node cert has no valid common name"))?;
    anyhow::ensure!(
        common_name == expected_name,
        "join token node id does not match its certificate identity"
    );
    load_pem_private_key(&node_key_pem)?;
    Ok((node_id, ca_pem, cert_pem, node_key_pem))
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
            } else if attr.attr_type() == &x509_parser::oid_registry::OID_X509_ORGANIZATION_NAME {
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
        .redirect(reqwest::redirect::Policy::none())
        .https_only(true)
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
        let token = mint_join_token(2, "node-2:7444", &ca_pem, &ca_key_pem).unwrap();
        let (_, token_ca_pem, joiner_cert, joiner_key) = parse_join_token(&token).unwrap();
        let joiner_bundle = NodeCertBundle {
            ca_pem: token_ca_pem,
            cert_pem: joiner_cert,
            key_pem: joiner_key,
        };

        let ca_der = load_pem_cert(&ca_pem).unwrap();
        let (_, ca_x509) = x509_parser::certificate::X509Certificate::from_der(ca_der.as_ref())
            .expect("generated CA certificate should parse");
        let joiner_der = load_pem_cert(&joiner_bundle.cert_pem).unwrap();
        let (_, joiner_x509) =
            x509_parser::certificate::X509Certificate::from_der(joiner_der.as_ref())
                .expect("generated joiner certificate should parse");
        assert_eq!(joiner_x509.issuer().as_raw(), ca_x509.subject().as_raw());

        let server_config =
            server_config_from_pem(&ca_pem, &leader_bundle.cert_pem, &leader_bundle.key_pem)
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
        use base64::Engine as _;
        let (ca_pem, ca_key, _, _) = generate_ca("test").unwrap();
        let tok = mint_join_token(3, "node-3:7444", &ca_pem, &ca_key).unwrap();
        assert!(tok.starts_with("SPARJOIN2.3."));
        assert!(!tok
            .contains(&base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(ca_key.as_bytes())));
        let (id, ca2, cert, key) = parse_join_token(&tok).unwrap();
        assert_eq!(id, 3);
        assert_eq!(ca2, ca_pem);
        assert!(cert.contains("BEGIN CERTIFICATE"));
        assert!(key.contains("PRIVATE KEY"));
        let forged = tok.replacen("SPARJOIN2.3.", "SPARJOIN2.4.", 1);
        assert!(parse_join_token(&forged)
            .unwrap_err()
            .to_string()
            .contains("identity"));
    }

    #[test]
    fn reject_bad_tokens() {
        assert!(parse_join_token("garbage").is_err());
        assert!(parse_join_token("SPARJOIN.abc.eG9.eyJ9").is_err());
        assert!(parse_join_token("SPARJOIN.1.eG9.eyJ9").is_err());
        assert!(parse_join_token("SPARJOIN.0.eG9.eyJ9").is_err());
        assert!(parse_join_token("SPARJOIN2.2.old-format").is_err());
    }

    #[test]
    fn node_certificate_identity_is_canonical_and_bound_to_address() {
        let (ca_pem, ca_key_pem, ca_cert, ca_key) = generate_ca("test").unwrap();
        let bundle =
            generate_node_cert(&ca_cert, &ca_key, "node-7", "node-7.example:7444", &ca_pem)
                .unwrap();
        assert!(validate_certificate_private_key(&bundle.cert_pem, &bundle.key_pem).is_ok());
        let other_key =
            generate_node_cert(&ca_cert, &ca_key, "node-7", "node-7.example:7444", &ca_pem)
                .unwrap();
        assert!(validate_certificate_private_key(&bundle.cert_pem, &other_key.key_pem).is_err());
        let der = load_pem_cert(&bundle.cert_pem).unwrap();
        assert_eq!(node_id_from_client_cert_der(der.as_ref()).unwrap(), 7);
        assert!(validate_node_cert_endpoint(&bundle.cert_pem, 7, "node-7.example:7444").is_ok());
        assert!(validate_node_cert_endpoint(&bundle.cert_pem, 8, "node-7.example:7444").is_err());
        assert!(validate_node_cert_endpoint(&bundle.cert_pem, 7, "node-8.example:7444").is_err());

        let token = mint_join_token(8, "node-8.example:7444", &ca_pem, &ca_key_pem).unwrap();
        let forged_claim = token.replacen("SPARJOIN2.8.", "SPARJOIN2.7.", 1);
        assert!(parse_join_token(&forged_claim).is_err());
    }

    #[test]
    fn generated_operational_key_csr_proves_possession_and_issues_generation_bound_cert() {
        let (ca_pem, ca_key_pem, _, _) = generate_ca("test").unwrap();
        let prepared = prepare_node_csr(7, "node-7.example:7444").unwrap();
        assert!(validate_csr_private_key(&prepared.csr_pem, &prepared.private_key_pem).is_ok());
        let other = prepare_node_csr(7, "node-7.example:7444").unwrap();
        assert!(validate_csr_private_key(&prepared.csr_pem, &other.private_key_pem).is_err());

        let issued = issue_node_certificate_from_csr(
            &prepared.csr_pem,
            7,
            3,
            "node-7.example:7444",
            &prepared.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        assert_eq!(issued.generation, 3);
        assert!(validate_issued_node_certificate(
            &issued.cert_pem,
            7,
            3,
            &prepared.public_key_sha256
        )
        .is_ok());
        assert!(verify_certificate_signed_by_ca(&issued.cert_pem, &ca_pem).is_ok());
        let (other_ca_pem, other_ca_key_pem, _, _) = generate_ca("other-ca").unwrap();
        assert!(verify_certificate_signed_by_ca(&issued.cert_pem, &other_ca_pem).is_err());
        assert!(issue_node_certificate_from_csr(
            &prepared.csr_pem,
            7,
            3,
            "node-7.example:7444",
            &prepared.public_key_sha256,
            &ca_pem,
            &other_ca_key_pem,
        )
        .is_err());
        assert!(validate_issued_node_certificate(
            &issued.cert_pem,
            7,
            4,
            &prepared.public_key_sha256
        )
        .is_err());
        assert!(issue_node_certificate_from_csr(
            &prepared.csr_pem,
            7,
            3,
            "node-7.example:7444",
            &"0".repeat(64),
            &ca_pem,
            &ca_key_pem,
        )
        .is_err());

        let mut tampered = prepared.csr_pem.clone().into_bytes();
        let pos = tampered
            .iter()
            .position(|b| *b == b'A')
            .expect("base64 byte");
        tampered[pos] = b'B';
        let tampered = String::from_utf8(tampered).unwrap();
        assert!(csr_spki_sha256(&tampered).is_err());
        assert!(issue_node_certificate_from_csr(
            &tampered,
            7,
            3,
            "node-7.example:7444",
            &prepared.public_key_sha256,
            &ca_pem,
            &ca_key_pem,
        )
        .is_err());
    }

    #[test]
    fn admission_approval_proof_binds_operation_issuer_csr_address_and_expiry() {
        let (ca_pem, ca_key_pem, _, _) = generate_ca("proof-ca").unwrap();
        let (other_ca_pem, other_ca_key_pem, _, _) = generate_ca("other-proof-ca").unwrap();
        let prepared = prepare_node_csr(5, "127.0.0.1:7444").unwrap();
        let proof = sign_admission_approval_proof(
            ADMISSION_OP_AUTHORIZE,
            1,
            5,
            1,
            &prepared.public_key_sha256,
            &prepared.csr_pem,
            "127.0.0.1:7444",
            60,
            &ca_pem,
            &ca_key_pem,
        )
        .unwrap();
        let now = proof.issued_at_unix;
        verify_admission_approval_proof(
            &proof,
            &ca_pem,
            ADMISSION_OP_AUTHORIZE,
            1,
            5,
            1,
            &prepared.public_key_sha256,
            &prepared.csr_pem,
            "127.0.0.1:7444",
            now,
        )
        .unwrap();

        // Wrong operation, issuer, address, node, CA, or expired timestamp must fail.
        assert!(verify_admission_approval_proof(
            &proof,
            &ca_pem,
            ADMISSION_OP_COMPLETE,
            1,
            5,
            1,
            &prepared.public_key_sha256,
            &prepared.csr_pem,
            "127.0.0.1:7444",
            now,
        )
        .is_err());
        assert!(verify_admission_approval_proof(
            &proof,
            &ca_pem,
            ADMISSION_OP_AUTHORIZE,
            3,
            5,
            1,
            &prepared.public_key_sha256,
            &prepared.csr_pem,
            "127.0.0.1:7444",
            now,
        )
        .is_err());
        assert!(verify_admission_approval_proof(
            &proof,
            &ca_pem,
            ADMISSION_OP_AUTHORIZE,
            1,
            5,
            1,
            &prepared.public_key_sha256,
            &prepared.csr_pem,
            "127.0.0.1:9999",
            now,
        )
        .is_err());
        assert!(verify_admission_approval_proof(
            &proof,
            &other_ca_pem,
            ADMISSION_OP_AUTHORIZE,
            1,
            5,
            1,
            &prepared.public_key_sha256,
            &prepared.csr_pem,
            "127.0.0.1:7444",
            now,
        )
        .is_err());
        assert!(verify_admission_approval_proof(
            &proof,
            &ca_pem,
            ADMISSION_OP_AUTHORIZE,
            1,
            5,
            1,
            &prepared.public_key_sha256,
            &prepared.csr_pem,
            "127.0.0.1:7444",
            proof.expires_at_unix + 1,
        )
        .is_err());
        assert!(sign_admission_approval_proof(
            ADMISSION_OP_AUTHORIZE,
            1,
            5,
            1,
            &prepared.public_key_sha256,
            &prepared.csr_pem,
            "127.0.0.1:7444",
            60,
            &ca_pem,
            &other_ca_key_pem,
        )
        .is_err());
    }
}
