#![allow(deprecated)] // ring provider is deprecated in favour of aws-lc-rs (needs cmake); ring keeps the build simple
//! TLS with ed25519 device certificates (rustls mTLS).
//!
//! Each device self-signs an X.509 certificate with its ed25519 identity key
//! and presents it to the peer. Our verifiers:
//!   * parse the certificate,
//!   * require ed25519 SPKI and ed25519 signature algorithm,
//!   * verify the self-signature with the certificate's own public key,
//!   * enforce the validity window.
//!
//! A certificate that fails any check is rejected at the TLS layer — there is
//! no "skip certificate check" relaxation option anywhere.
//! The session layer additionally pins the certificate's public key to the
//! peer's `device_id` and checks folder ACLs.

use std::sync::Arc;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::{DigitallySignedStruct, DistinguishedName, Error as RustlsError, SignatureScheme};
use tide_core::error::{Result, TideError};
use tide_core::identity::{verify_signature, Identity};
use x509_parser::prelude::{FromDer, X509Certificate};

const ED25519_OID: &str = "1.3.101.112";

/// Parse a certificate and verify it is a valid, self-signed ed25519 cert.
/// Returns the raw 32-byte ed25519 public key.
pub fn verify_self_signed_ed25519(cert_der: &[u8]) -> std::result::Result<[u8; 32], String> {
    let (_, cert) = X509Certificate::from_der(cert_der).map_err(|e| format!("x509 parse: {e}"))?;

    let sig_oid = cert.signature_algorithm.algorithm.to_id_string();
    if sig_oid != ED25519_OID {
        return Err(format!(
            "unsupported certificate signature algorithm {sig_oid}"
        ));
    }
    let spki_oid = cert.public_key().algorithm.algorithm.to_id_string();
    if spki_oid != ED25519_OID {
        return Err(format!(
            "unsupported certificate public key algorithm {spki_oid}"
        ));
    }
    let pk_bytes = cert.public_key().subject_public_key.data.as_ref();
    let pubkey: [u8; 32] = pk_bytes
        .try_into()
        .map_err(|_| "ed25519 public key must be 32 bytes".to_string())?;
    let sig_bytes = cert.signature_value.data.as_ref();
    let tbs = cert.tbs_certificate.as_ref();
    if !verify_signature(&pubkey, tbs, sig_bytes) {
        return Err("certificate self-signature is invalid".to_string());
    }
    let not_before = cert.validity().not_before.timestamp();
    let not_after = cert.validity().not_after.timestamp();
    let now = tide_core::now_secs();
    if now + 300 < not_before || now - 300 > not_after {
        return Err("certificate is outside its validity window".to_string());
    }
    Ok(pubkey)
}

fn provider_schemes() -> Vec<SignatureScheme> {
    rustls::crypto::ring::default_provider()
        .signature_verification_algorithms
        .supported_schemes()
}

#[derive(Debug)]
pub struct TideServerCertVerifier;

impl ServerCertVerifier for TideServerCertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, RustlsError> {
        verify_self_signed_ed25519(end_entity.as_ref())
            .map(|_| ServerCertVerified::assertion())
            .map_err(RustlsError::General)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, RustlsError> {
        let p = rustls::crypto::ring::default_provider();
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &p.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, RustlsError> {
        let p = rustls::crypto::ring::default_provider();
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &p.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        provider_schemes()
    }
}

#[derive(Debug)]
pub struct TideClientCertVerifier;

impl ClientCertVerifier for TideClientCertVerifier {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> std::result::Result<ClientCertVerified, RustlsError> {
        verify_self_signed_ed25519(end_entity.as_ref())
            .map(|_| ClientCertVerified::assertion())
            .map_err(RustlsError::General)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, RustlsError> {
        let p = rustls::crypto::ring::default_provider();
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &p.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, RustlsError> {
        let p = rustls::crypto::ring::default_provider();
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &p.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        provider_schemes()
    }

    fn client_auth_mandatory(&self) -> bool {
        true
    }
}

/// Build the self-signed ed25519 certificate and private key for this identity.
pub fn build_identity_cert(
    identity: &Identity,
) -> Result<(CertificateDer<'static>, PrivateKeyDer<'static>)> {
    use rcgen::{CertificateParams, DnType, KeyPair, PKCS_ED25519};

    let pkcs8 = identity.pkcs8_der();
    let key_pair = KeyPair::from_pkcs8_der_and_sign_algo(
        &PrivatePkcs8KeyDer::from(pkcs8.clone()),
        &PKCS_ED25519,
    )
    .map_err(|e| TideError::crypto(format!("rcgen keypair: {e}")))?;
    let mut params = CertificateParams::new(vec!["tide".to_string()])
        .map_err(|e| TideError::crypto(format!("rcgen params: {e}")))?;
    params
        .distinguished_name
        .push(DnType::CommonName, format!("tide-{}", identity.short_id()));
    let cert = params
        .self_signed(&key_pair)
        .map_err(|e| TideError::crypto(format!("rcgen self_signed: {e}")))?;
    let cert_der = cert.der().clone();
    let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(pkcs8));
    Ok((cert_der, key_der))
}

/// Server (listener) TLS config: requires and verifies a client ed25519 cert.
pub fn server_config(identity: &Identity) -> Result<Arc<rustls::ServerConfig>> {
    let (cert, key) = build_identity_cert(identity)?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| TideError::crypto(format!("tls versions: {e}")))?
        .with_client_cert_verifier(Arc::new(TideClientCertVerifier))
        .with_single_cert(vec![cert], key)
        .map_err(|e| TideError::crypto(format!("tls server cert: {e}")))?;
    Ok(Arc::new(cfg))
}

/// Client (dialer) TLS config: presents our cert and verifies the server's.
pub fn client_config(identity: &Identity) -> Result<Arc<rustls::ClientConfig>> {
    let (cert, key) = build_identity_cert(identity)?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| TideError::crypto(format!("tls versions: {e}")))?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(TideServerCertVerifier))
        .with_client_auth_cert(vec![cert], key)
        .map_err(|e| TideError::crypto(format!("tls client cert: {e}")))?;
    Ok(Arc::new(cfg))
}

/// Server name used for SNI (verification ignores it; cert is pinned to the
/// ed25519 device id at the session layer).
pub fn server_name() -> ServerName<'static> {
    ServerName::try_from("tide.local").expect("static server name")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_cert_is_valid_self_signed_ed25519() {
        let id = Identity::generate();
        let (cert, _key) = build_identity_cert(&id).unwrap();
        let pk = verify_self_signed_ed25519(cert.as_ref()).unwrap();
        assert_eq!(pk, id.public_key_bytes());
        assert_eq!(hex::encode(pk), id.device_id());
    }

    #[test]
    fn garbage_cert_rejected() {
        assert!(verify_self_signed_ed25519(b"not a certificate").is_err());
        assert!(verify_self_signed_ed25519(&[]).is_err());
    }

    #[test]
    fn tampered_cert_rejected() {
        let id = Identity::generate();
        let (cert, _) = build_identity_cert(&id).unwrap();
        let mut der = cert.as_ref().to_vec();
        let mid = der.len() / 2;
        der[mid] ^= 0x01;
        assert!(verify_self_signed_ed25519(&der).is_err());
    }
}
