use anyhow::Result;
use rcgen::{CertificateParams, DnType, KeyPair, PKCS_ECDSA_P256_SHA256};
use time::OffsetDateTime;

/// Generates a self-signed X.509 certificate and private key pair.
/// Returns (cert_pem, key_pem) as strings.
///
/// The subject name becomes the CN AND a SAN entry; "localhost" and 127.0.0.1
/// are added as extra SANs so local clients can verify against either host
/// form, plus any caller-supplied names (e.g. the daemon's outbound IP).
/// Modern TLS clients (rustls/aws-lc-rs) verify against SANs only, so without
/// them every hostname check fails even with the cert trusted as CA.
///
/// # Arguments
/// * `subject_name` - the common name (CN) for the certificate subject.
/// * `validity_days` - the validity duration in days.
/// * `extra_sans` - additional SAN entries (DNS names or IP addresses).
pub fn generate_self_signed_cert(
    subject_name: &str,
    validity_days: u32,
    extra_sans: &[String],
) -> Result<(String, String)> {
    let key_pair = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)
        .map_err(|e| anyhow::anyhow!("Failed to generate key pair: {}", e))?;

    // rcgen 0.14's `new()` turns every string into a SAN (IP if it parses as
    // one, DNS name otherwise), so pass the subject plus local host forms.
    let mut names = vec!["localhost".to_string(), "127.0.0.1".to_string()];
    if !subject_name.is_empty() {
        names.push(subject_name.to_string());
    }
    for s in extra_sans {
        if !names.contains(s) {
            names.push(s.clone());
        }
    }
    let mut params = CertificateParams::new(names)
        .map_err(|e| anyhow::anyhow!("Failed to create certificate params: {}", e))?;

    // rcgen 0.14's `new()` leaves the subject at its default, so set the CN
    // explicitly (older clients still check it).
    if !subject_name.is_empty() {
        params.distinguished_name.push(DnType::CommonName, subject_name);
    }

    params.not_before = OffsetDateTime::now_utc();
    params.not_after = OffsetDateTime::now_utc() + time::Duration::days(validity_days as i64);

    let cert = params
        .self_signed(&key_pair)
        .map_err(|e| anyhow::anyhow!("Failed to self-sign certificate: {}", e))?;

    let cert_pem = cert.pem();
    let key_pem = key_pair.serialize_pem();

    Ok((cert_pem, key_pem))
}