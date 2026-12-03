//! Derive the legacy BEE per-section keys without transmitting the password.
use anyhow::{ensure, Context, Result};
use basis_protocol::content_keys as wire;
use cbc::cipher::{block_padding::Pkcs7, BlockDecryptMut, KeyIvInit};
use std::{
    net::{IpAddr, SocketAddr},
    time::Duration,
};

fn public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v) => {
            let [a, b, c, _] = v.octets();
            !v.is_private()
                && !v.is_loopback()
                && !v.is_link_local()
                && !v.is_unspecified()
                && !v.is_multicast()
                && !v.is_broadcast()
                && a != 0
                && a < 224
                && !(a == 100 && (64..=127).contains(&b))
                && !(a == 192 && b == 0 && c <= 2)
                && !(a == 198 && (b == 18 || b == 19 || (b == 51 && c == 100)))
                && !(a == 203 && b == 0 && c == 113)
        }
        IpAddr::V6(v) => v
            .to_ipv4_mapped()
            .map(|a| public_ip(a.into()))
            .unwrap_or_else(|| {
                let s = v.segments();
                // Limit outbound content requests to global-unicast destinations.
                s[0] & 0xe000 == 0x2000
                    && !(s[0] == 0x2001 && s[1] <= 0x01ff)
                    && !(s[0] == 0x2001 && s[1] == 0x0db8)
                    && s[0] != 0x2002
            }),
    }
}
async fn range(url: &reqwest::Url, start: u64, length: usize) -> Result<Vec<u8>> {
    let end = start
        .checked_add(length as u64)
        .context("BEE range overflow")?
        - 1;
    let mut url = url.clone();
    for _ in 0..5 {
        ensure!(
            matches!(url.scheme(), "http" | "https"),
            "unsupported content URL scheme"
        );
        ensure!(
            url.username().is_empty() && url.password().is_none(),
            "URL userinfo not allowed"
        );
        let host = url
            .host_str()
            .context("missing content host")?
            .trim_matches(['[', ']'])
            .to_owned();
        let port = url.port_or_known_default().context("missing port")?;
        let addresses: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), port))
            .await?
            .collect();
        ensure!(
            !addresses.is_empty() && addresses.iter().all(|a| public_ip(a.ip())),
            "content host must resolve to public IP addresses"
        );
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(20))
            .resolve_to_addrs(&host, &addresses)
            .user_agent("BasisServer/1.0 (Basis content keys) UnityPlayer/6000.7.0b11")
            .build()?;
        let mut response = client
            .get(url.clone())
            .header(reqwest::header::RANGE, format!("bytes={start}-{end}"))
            .header(reqwest::header::ACCEPT_ENCODING, "identity")
            .send()
            .await?;
        if response.status().is_redirection() {
            let target = response
                .headers()
                .get(reqwest::header::LOCATION)
                .context("missing redirect location")?
                .to_str()?;
            url = url.join(target)?;
            continue;
        }
        let mut skip = if response.status() == reqwest::StatusCode::PARTIAL_CONTENT {
            let content_range = response
                .headers()
                .get(reqwest::header::CONTENT_RANGE)
                .context("missing content range")?
                .to_str()?;
            ensure!(
                content_range.starts_with(&format!("bytes {start}-{end}/")),
                "unexpected content range"
            );
            0
        } else {
            ensure!(
                response.status() == reqwest::StatusCode::OK,
                "content request failed"
            );
            ensure!(start <= 512 * 1024 * 1024, "host lacks range support");
            start
        };
        let mut data = Vec::with_capacity(length);
        while let Some(chunk) = response.chunk().await? {
            let ignored = skip.min(chunk.len() as u64) as usize;
            skip -= ignored as u64;
            let remain = length - data.len();
            data.extend_from_slice(&chunk[ignored..][..remain.min(chunk.len() - ignored)]);
            if data.len() == length {
                return Ok(data);
            }
        }
        anyhow::bail!("truncated content");
    }
    anyhow::bail!("too many content redirects")
}
fn key(password: &str, salt: &[u8]) -> [u8; 32] {
    let mut key = [0; 32];
    pbkdf2::pbkdf2_hmac::<sha1::Sha1>(password.as_bytes(), salt, 10_000, &mut key);
    key
}
fn offsets(password: &str, mut connector: Vec<u8>) -> Result<([u8; 16], Vec<u64>)> {
    ensure!(connector.len() > 32, "invalid connector");
    let salt: [u8; 16] = connector[..16].try_into()?;
    let iv: [u8; 16] = connector[16..32].try_into()?;
    let mut derived = key(password, &salt);
    let plain = cbc::Decryptor::<aes::Aes256>::new((&derived).into(), (&iv).into())
        .decrypt_padded_mut::<Pkcs7>(&mut connector[32..])
        .map_err(|_| anyhow::anyhow!("invalid BEE password or connector"))?;
    derived.fill(0);
    let root: serde_json::Value = serde_json::from_slice(plain)?;
    let root = root.get("Value").unwrap_or(&root);
    let sections = root
        .get("BasisBundleGenerated")
        .and_then(|v| v.as_array())
        .context("missing bundle sections")?;
    ensure!(!sections.is_empty(), "empty bundle sections");
    let mut start = connector.len() as u64 + 8;
    let mut offsets = Vec::new();
    for section in sections {
        let size = section
            .get("EndByte")
            .and_then(|v| v.as_u64())
            .filter(|n| *n > 0)
            .context("invalid section size")?;
        offsets.push(start);
        if offsets.len() >= wire::MAX_GRANT_ENTRIES - 1 {
            break;
        }
        if let Some(payloads) = section
            .get("GraphicsStatePayloads")
            .and_then(|v| v.as_array())
        {
            for p in payloads {
                let Some(offset) = p
                    .get("Offset")
                    .and_then(|v| v.as_u64())
                    .filter(|n| *n > 0 && *n < size)
                else {
                    continue;
                };
                if p.get("Length")
                    .and_then(|v| v.as_u64())
                    .is_some_and(|n| n > 0)
                {
                    offsets.push(
                        start
                            .checked_add(offset)
                            .context("payload offset overflow")?,
                    );
                    if offsets.len() >= wire::MAX_GRANT_ENTRIES - 1 {
                        break;
                    }
                }
            }
        }
        if offsets.len() >= wire::MAX_GRANT_ENTRIES - 1 {
            break;
        }
        start = start.checked_add(size).context("section offset overflow")?;
    }
    Ok((salt, offsets))
}
pub(crate) async fn derive(url: String, password: String) -> Result<Vec<u8>> {
    let url = reqwest::Url::parse(&url)?;
    let header = range(&url, 0, 8).await?;
    let len = u64::from_le_bytes(header.try_into().unwrap());
    ensure!(
        len > 32 && len <= 64 * 1024 * 1024,
        "invalid connector length"
    );
    let connector = range(&url, 8, len as usize).await?;
    let pass = password.clone();
    let (salt, offsets) = tokio::task::spawn_blocking(move || offsets(&pass, connector)).await??;
    let mut salts = vec![salt];
    for offset in offsets {
        salts.push(range(&url, offset, 16).await?.try_into().unwrap());
    }
    tokio::task::spawn_blocking(move || {
        let mut grant = (salts.len() as u16).to_le_bytes().to_vec();
        for salt in salts {
            grant.extend_from_slice(&salt);
            let mut derived = key(&password, &salt);
            grant.extend_from_slice(&derived);
            derived.fill(0);
        }
        grant
    })
    .await
    .context("deriving BEE section keys")
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn blocks_private_and_special_destinations() {
        for address in [
            "127.0.0.1",
            "169.254.169.254",
            "10.0.0.1",
            "100.64.0.1",
            "::1",
            "::ffff:127.0.0.1",
            "fd00::1",
            "fe80::1",
        ] {
            assert!(!public_ip(address.parse().unwrap()), "{address}");
        }
        assert!(public_ip("8.8.8.8".parse().unwrap()));
        assert!(public_ip("2606:4700:4700::1111".parse().unwrap()));
    }
}
