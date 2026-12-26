//! LiteNetLib NAT introduction messages and endpoint encoding.
use crate::wire::PacketProperty;
use crate::{Result, TransportHandle};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

pub(crate) const NAT_INTRODUCE_REQUEST_HASH: u64 =
    fnv1_64("LiteNetLib.NatPunchModule+NatIntroduceRequestPacket");

const NAT_INTRODUCE_RESPONSE_HASH: u64 =
    fnv1_64("LiteNetLib.NatPunchModule+NatIntroduceResponsePacket");

const fn fnv1_64(text: &str) -> u64 {
    let bytes = text.as_bytes();
    let mut hash = 14_695_981_039_346_656_037u64;
    let mut index = 0usize;
    while index < bytes.len() {
        hash ^= bytes[index] as u64;
        hash = hash.wrapping_mul(1_099_511_628_211u64);
        index += 1;
    }
    hash
}

pub(crate) fn parse_nat_introduce_request(bytes: &[u8]) -> Option<(SocketAddr, String)> {
    if bytes.len() < 8 {
        return None;
    }
    let hash = u64::from_le_bytes(bytes[0..8].try_into().ok()?);
    if hash != NAT_INTRODUCE_REQUEST_HASH {
        return None;
    }
    let mut position = 8usize;
    let local_addr = read_litenet_endpoint(bytes, &mut position)?;
    let token = read_litenet_string(bytes, &mut position)?;
    Some((local_addr, token))
}

pub(crate) fn build_nat_introduce_response(
    internal: SocketAddr,
    external: SocketAddr,
    token: &str,
    prediction_count: u8,
) -> Vec<u8> {
    let mut packet = Vec::with_capacity(1 + 8 + 2 * 19 + token.len() + 2);
    packet.push(PacketProperty::NatMessage as u8);
    packet.extend_from_slice(&NAT_INTRODUCE_RESPONSE_HASH.to_le_bytes());
    write_litenet_endpoint(&mut packet, internal);
    write_litenet_endpoint(&mut packet, external);
    write_litenet_string(&mut packet, token);
    // Current LiteNetLib appends NatIntroduceResponsePacket.PredictionCount.
    packet.push(prediction_count);
    packet
}

fn read_litenet_endpoint(bytes: &[u8], position: &mut usize) -> Option<SocketAddr> {
    let family = *bytes.get(*position)?;
    *position += 1;
    match family {
        0 => {
            let octets: [u8; 4] = bytes.get(*position..*position + 4)?.try_into().ok()?;
            *position += 4;
            let port = u16::from_le_bytes(bytes.get(*position..*position + 2)?.try_into().ok()?);
            *position += 2;
            Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::from(octets)), port))
        }
        1 => {
            let octets: [u8; 16] = bytes.get(*position..*position + 16)?.try_into().ok()?;
            *position += 16;
            let port = u16::from_le_bytes(bytes.get(*position..*position + 2)?.try_into().ok()?);
            *position += 2;
            Some(SocketAddr::new(IpAddr::V6(Ipv6Addr::from(octets)), port))
        }
        _ => None,
    }
}

pub(crate) fn write_litenet_endpoint(packet: &mut Vec<u8>, endpoint: SocketAddr) {
    // Dual-stack receives map IPv4 peers to IPv6; advertise their actual family so
    // clients with separate IPv4 and IPv6-only sockets choose the IPv4 send socket.
    match endpoint.ip().to_canonical() {
        IpAddr::V4(addr) => {
            packet.push(0);
            packet.extend_from_slice(&addr.octets());
        }
        IpAddr::V6(addr) => {
            packet.push(1);
            packet.extend_from_slice(&addr.octets());
        }
    }
    packet.extend_from_slice(&endpoint.port().to_le_bytes());
}

fn read_litenet_string(bytes: &[u8], position: &mut usize) -> Option<String> {
    let size = u16::from_le_bytes(bytes.get(*position..*position + 2)?.try_into().ok()?) as usize;
    *position += 2;
    if size == 0 {
        return Some(String::new());
    }
    let len = size.checked_sub(1)?;
    let raw = bytes.get(*position..*position + len)?;
    *position += len;
    std::str::from_utf8(raw).ok().map(str::to_owned)
}

pub(crate) fn write_litenet_string(packet: &mut Vec<u8>, value: &str) {
    if value.is_empty() {
        packet.extend_from_slice(&0u16.to_le_bytes());
        return;
    }
    let bytes = value.as_bytes();
    let len_plus = (bytes.len() + 1).min(u16::MAX as usize) as u16;
    packet.extend_from_slice(&len_plus.to_le_bytes());
    packet.extend_from_slice(&bytes[..len_plus as usize - 1]);
}

impl TransportHandle {
    #[allow(clippy::too_many_arguments)]
    pub async fn send_nat_introduce(
        &self,
        host_internal: SocketAddr,
        host_external: SocketAddr,
        host_prediction_count: u8,
        client_internal: SocketAddr,
        client_external: SocketAddr,
        client_prediction_count: u8,
        token: &str,
    ) -> Result<()> {
        let to_client = build_nat_introduce_response(
            host_internal,
            host_external,
            token,
            host_prediction_count,
        );
        let to_host = build_nat_introduce_response(
            client_internal,
            client_external,
            token,
            client_prediction_count,
        );
        // Both endpoints need the introduction even if one send blocks or fails.
        let (client, host) = tokio::join!(
            self.send_raw_to(&to_client, client_external),
            self.send_raw_to(&to_host, host_external),
        );
        client.and(host)
    }
}

#[cfg(test)]
mod tests;
