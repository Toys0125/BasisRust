//! Wire-format shared with BasisVR's BasisDidLoginTranscript (protocol 56).
use hkdf::Hkdf;
use sha2::{Digest, Sha256};

const DOMAIN: &[u8] = b"basis-did-login-v2";
pub const EPHEMERAL_KEY_SIZE: usize = 32;
pub const MIN_NONCE_SIZE: usize = 32;

pub fn connection_payload_hash(payload_after_auth: &[u8]) -> [u8; 32] {
    Sha256::digest(payload_after_auth).into()
}

/// Derive the v56 client-to-server sealing key from the X25519 shared secret.
/// Both endpoints use the client's public key first in the HKDF salt.
pub fn derive_uplink_key(
    shared_secret: &[u8; 32],
    client_public_key: &[u8; 32],
    server_public_key: &[u8; 32],
) -> anyhow::Result<[u8; 32]> {
    anyhow::ensure!(shared_secret != &[0; 32], "invalid X25519 shared secret");
    let mut salt = [0u8; 64];
    salt[..32].copy_from_slice(client_public_key);
    salt[32..].copy_from_slice(server_public_key);
    let mut key = [0u8; 32];
    Hkdf::<Sha256>::new(Some(&salt), shared_secret)
        .expand(b"basis-server-link-v1-c2s", &mut key)
        .map_err(|_| anyhow::anyhow!("cannot derive sealed client uplink key"))?;
    Ok(key)
}

/// Signs exactly the same fields in the same order as BasisVR. Lengths are raw
/// little-endian u16 (not LiteNetLib's string length plus one).
pub fn did_login_transcript(
    client_did: &str,
    server_id: &str,
    nonce: &[u8],
    client_public_key: &[u8; 32],
    server_public_key: &[u8; 32],
    payload_hash: &[u8; 32],
) -> anyhow::Result<Vec<u8>> {
    let fields: [&[u8]; 6] = [
        client_did.as_bytes(),
        server_id.as_bytes(),
        nonce,
        client_public_key,
        server_public_key,
        payload_hash,
    ];
    let mut out =
        Vec::with_capacity(DOMAIN.len() + fields.iter().map(|f| 2 + f.len()).sum::<usize>());
    out.extend_from_slice(DOMAIN);
    for field in fields {
        let length = u16::try_from(field.len())?;
        out.extend_from_slice(&length.to_le_bytes());
        out.extend_from_slice(field);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uplink_key_matches_dotnet_hkdf_sha256() {
        // System.Security.Cryptography.HKDF.DeriveKey with IKM 01..20,
        // salt 21..60 (hex) and ASCII info "basis-server-link-v1-c2s".
        let shared = std::array::from_fn(|i| 1 + i as u8);
        let client = std::array::from_fn(|i| 33 + i as u8);
        let server = std::array::from_fn(|i| 65 + i as u8);
        let expected = [
            0x70, 0xac, 0x9f, 0x9e, 0x05, 0x83, 0x26, 0xe4, 0xc1, 0x9e, 0x29, 0xa9, 0xf0, 0x95,
            0xef, 0x49, 0xe2, 0x2a, 0x8d, 0xec, 0x12, 0x88, 0x3a, 0x21, 0x3f, 0x60, 0xd3, 0xae,
            0xba, 0x12, 0x7d, 0xe8,
        ];
        assert_eq!(
            derive_uplink_key(&shared, &client, &server).unwrap(),
            expected
        );
        assert_ne!(
            derive_uplink_key(&shared, &server, &client).unwrap(),
            expected
        );
        assert!(derive_uplink_key(&[0; 32], &client, &server).is_err());
    }

    #[test]
    fn transcript_matches_csharp_field_encoding() {
        let client = [7; 32];
        let server = [8; 32];
        let hash = connection_payload_hash(b"payload");
        let transcript = did_login_transcript(
            "did:key:zX",
            "server-uuid",
            &[3; 32],
            &client,
            &server,
            &hash,
        )
        .unwrap();
        assert!(transcript
            .starts_with(b"basis-did-login-v2\x0a\x00did:key:zX\x0b\x00server-uuid\x20\x00"));
        assert!(transcript.ends_with(&hash));
        assert_ne!(
            connection_payload_hash(b"payload"),
            connection_payload_hash(b"payloaD")
        );
    }
}
