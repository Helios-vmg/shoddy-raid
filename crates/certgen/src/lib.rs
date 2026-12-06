use anyhow::Result;
use rcgen::{CertificateParams, KeyPair, PKCS_ECDSA_P256_SHA256};
use time::OffsetDateTime;

/// Generates a self-signed X.509 certificate and private key pair.
/// Returns (cert_pem, key_pem) as strings.
///
/// # Arguments
/// * `subject_name` - The common name (CN) for the certificate subject.
/// * `validity_days` - The validity duration in days.
pub fn generate_self_signed_cert(subject_name: &str, validity_days: u32) -> Result<(String, String)> {
    let key_pair = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)
        .map_err(|e| anyhow::anyhow!("Failed to generate key pair: {}", e))?;

    let mut params = CertificateParams::new(vec![subject_name.to_string()])
        .map_err(|e| anyhow::anyhow!("Failed to create certificate params: {}", e))?;

    params.not_before = OffsetDateTime::now_utc();
    params.not_after = OffsetDateTime::now_utc() + time::Duration::days(validity_days as i64);

    let cert = params
        .self_signed(&key_pair)
        .map_err(|e| anyhow::anyhow!("Failed to self-sign certificate: {}", e))?;

    let cert_pem = cert.pem();
    let key_pem = key_pair.serialize_pem();

    Ok((cert_pem, key_pem))
}