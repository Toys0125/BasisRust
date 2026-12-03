//! Best-effort router forwarding for the configured UDP listener. A finite lease
//! and a per-run PCP nonce avoid permanent forwards after an unclean exit.
use igd_next::{
    aio::{
        tokio::{search_gateway, Tokio},
        Gateway,
    },
    PortMappingProtocol, SearchOptions,
};
use rand::RngCore;
use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::net::UdpSocket;
use tracing::{info, warn};

const LEASE: u32 = 3600;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
const RETRY: Duration = Duration::from_secs(30);
const IDLE_RETRY: Duration = Duration::from_secs(600);

enum Mapping {
    Pcp {
        gateway: Ipv4Addr,
        local: Ipv4Addr,
        nonce: [u8; 12],
        external: u16,
        lifetime: u32,
    },
    Pmp {
        gateway: Ipv4Addr,
        local: Ipv4Addr,
        external: u16,
        lifetime: u32,
    },
    Upnp {
        gateway: Gateway<Tokio>,
        local: Ipv4Addr,
    },
}
impl Mapping {
    fn renewal(&self) -> Duration {
        let life = match self {
            Self::Pcp { lifetime, .. } | Self::Pmp { lifetime, .. } => *lifetime,
            Self::Upnp { .. } => LEASE,
        };
        Duration::from_secs(u64::from((life / 2).max(1)))
    }
}

fn pcp_request(
    local: Ipv4Addr,
    port: u16,
    external: u16,
    nonce: [u8; 12],
    lifetime: u32,
) -> [u8; 60] {
    let mut packet = [0; 60];
    packet[0] = 2;
    packet[1] = 1;
    packet[4..8].copy_from_slice(&lifetime.to_be_bytes());
    packet[8..24].copy_from_slice(&local.to_ipv6_mapped().octets());
    packet[24..36].copy_from_slice(&nonce);
    packet[36] = 17;
    packet[40..42].copy_from_slice(&port.to_be_bytes());
    packet[42..44].copy_from_slice(&external.to_be_bytes());
    packet
}
fn pcp_response(packet: &[u8], port: u16, nonce: [u8; 12]) -> Option<(u16, u32)> {
    if packet.len() < 60
        || packet[..2] != [2, 0x81]
        || packet[3] != 0
        || packet[24..36] != nonce
        || packet[36] != 17
        || packet[40..42] != port.to_be_bytes()
    {
        return None;
    }
    let lifetime = u32::from_be_bytes(packet[4..8].try_into().ok()?);
    let external = u16::from_be_bytes(packet[42..44].try_into().ok()?);
    (lifetime > 0 && external > 0).then_some((external, lifetime))
}
fn pmp_request(port: u16, external: u16, lifetime: u32) -> [u8; 12] {
    let mut packet = [0; 12];
    packet[1] = 1;
    packet[4..6].copy_from_slice(&port.to_be_bytes());
    packet[6..8].copy_from_slice(&external.to_be_bytes());
    packet[8..12].copy_from_slice(&lifetime.to_be_bytes());
    packet
}
fn pmp_response(packet: &[u8], port: u16) -> Option<(u16, u32)> {
    if packet.len() < 16 || packet[..4] != [0, 129, 0, 0] || packet[8..10] != port.to_be_bytes() {
        return None;
    }
    let external = u16::from_be_bytes(packet[10..12].try_into().ok()?);
    let lifetime = u32::from_be_bytes(packet[12..16].try_into().ok()?);
    (lifetime > 0 && external > 0).then_some((external, lifetime))
}
async fn udp_socket(local: Ipv4Addr, gateway: Ipv4Addr) -> std::io::Result<UdpSocket> {
    let socket = UdpSocket::bind((local, 0)).await?;
    socket.connect((gateway, 5351)).await?;
    Ok(socket)
}
async fn request(local: Ipv4Addr, gateway: Ipv4Addr, packet: &[u8]) -> Option<Vec<u8>> {
    let socket = udp_socket(local, gateway).await.ok()?;
    socket.send(packet).await.ok()?;
    let mut buffer = [0; 1100];
    let n = tokio::time::timeout(REQUEST_TIMEOUT, socket.recv(&mut buffer))
        .await
        .ok()?
        .ok()?;
    Some(buffer[..n].to_vec())
}
fn lan_address(bind: IpAddr) -> Option<Ipv4Addr> {
    if bind.is_loopback() {
        return None;
    }
    let socket = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    // UDP connect chooses a route without sending a packet.
    socket.connect((Ipv4Addr::new(198, 51, 100, 1), 9)).ok()?;
    let IpAddr::V4(local) = socket.local_addr().ok()?.ip() else {
        return None;
    };
    if !bind.is_unspecified() && bind != IpAddr::V4(local) {
        return None;
    }
    (local.is_private() || local.is_link_local()).then_some(local)
}
async fn discover(local: Ipv4Addr, port: u16) -> Option<Mapping> {
    let gateway =
        tokio::task::spawn_blocking(|| netdev::get_default_gateway().ok()?.ipv4.first().copied())
            .await
            .ok()
            .flatten();
    if let Some(gateway) = gateway {
        let mut nonce = [0; 12];
        rand::rngs::OsRng.fill_bytes(&mut nonce);
        if let Some((external, lifetime)) = request(
            local,
            gateway,
            &pcp_request(local, port, port, nonce, LEASE),
        )
        .await
        .and_then(|p| pcp_response(&p, port, nonce))
        {
            info!("UDP port {port} forwarded as {external} using PCP");
            return Some(Mapping::Pcp {
                gateway,
                local,
                nonce,
                external,
                lifetime,
            });
        }
        if let Some((external, lifetime)) = request(local, gateway, &pmp_request(port, port, LEASE))
            .await
            .and_then(|p| pmp_response(&p, port))
        {
            info!("UDP port {port} forwarded as {external} using NAT-PMP");
            return Some(Mapping::Pmp {
                gateway,
                local,
                external,
                lifetime,
            });
        }
    }
    let mut options = SearchOptions::default();
    options.bind_addr = (local, 0).into();
    options.timeout = Some(Duration::from_secs(3));
    options.single_search_timeout = Some(Duration::from_secs(2));
    let gateway = tokio::time::timeout(Duration::from_secs(4), search_gateway(options))
        .await
        .ok()?
        .ok()?;
    tokio::time::timeout(
        REQUEST_TIMEOUT,
        gateway.add_port(
            PortMappingProtocol::UDP,
            port,
            (local, port).into(),
            LEASE,
            "Basis server",
        ),
    )
    .await
    .ok()?
    .ok()?;
    info!("UDP port {port} forwarded using UPnP");
    Some(Mapping::Upnp { gateway, local })
}
async fn renew(mapping: &mut Mapping, port: u16) -> bool {
    match mapping {
        Mapping::Pcp {
            gateway,
            local,
            nonce,
            external,
            lifetime,
        } => {
            if let Some((p, life)) = request(
                *local,
                *gateway,
                &pcp_request(*local, port, *external, *nonce, LEASE),
            )
            .await
            .and_then(|p| pcp_response(&p, port, *nonce))
            {
                *external = p;
                *lifetime = life;
                true
            } else {
                false
            }
        }
        Mapping::Pmp {
            gateway,
            local,
            external,
            lifetime,
        } => {
            if let Some((p, life)) = request(*local, *gateway, &pmp_request(port, *external, LEASE))
                .await
                .and_then(|p| pmp_response(&p, port))
            {
                *external = p;
                *lifetime = life;
                true
            } else {
                false
            }
        }
        Mapping::Upnp { gateway, local } => tokio::time::timeout(
            REQUEST_TIMEOUT,
            gateway.add_port(
                PortMappingProtocol::UDP,
                port,
                (*local, port).into(),
                LEASE,
                "Basis server",
            ),
        )
        .await
        .is_ok_and(|r| r.is_ok()),
    }
}
async fn remove(mapping: Mapping, port: u16) {
    match mapping {
        Mapping::Pcp {
            gateway,
            local,
            nonce,
            external,
            ..
        } => {
            if let Ok(socket) = udp_socket(local, gateway).await {
                let _ = socket
                    .send(&pcp_request(local, port, external, nonce, 0))
                    .await;
            }
        }
        Mapping::Pmp {
            gateway,
            local,
            external,
            ..
        } => {
            if let Ok(socket) = udp_socket(local, gateway).await {
                let _ = socket.send(&pmp_request(port, external, 0)).await;
            }
        }
        Mapping::Upnp { gateway, .. } => {
            let _ = tokio::time::timeout(
                REQUEST_TIMEOUT,
                gateway.remove_port(PortMappingProtocol::UDP, port),
            )
            .await;
        }
    }
}
async fn wait(shutdown: &AtomicBool, duration: Duration) {
    let until = tokio::time::Instant::now() + duration;
    while !shutdown.load(Ordering::Acquire) && tokio::time::Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
pub(crate) fn spawn(bind: SocketAddr, shutdown: Arc<AtomicBool>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let Some(local) = lan_address(bind.ip()) else {
            return;
        };
        let port = bind.port();
        let mut mapping: Option<Mapping> = None;
        let mut failures = 0;
        while !shutdown.load(Ordering::Acquire) {
            if let Some(current) = mapping.as_mut() {
                if !renew(current, port).await {
                    if let Some(old) = mapping.take() {
                        remove(old, port).await;
                    }
                }
            }
            if mapping.is_none() && !shutdown.load(Ordering::Acquire) {
                mapping = discover(local, port).await;
            }
            let delay = if let Some(current) = &mapping {
                failures = 0;
                current.renewal()
            } else {
                failures += 1;
                if failures == 1 {
                    warn!("No PCP, NAT-PMP or UPnP forward for UDP port {port}; manual forwarding may be needed");
                }
                if failures < 3 {
                    RETRY
                } else {
                    IDLE_RETRY
                }
            };
            wait(&shutdown, delay).await;
        }
        if let Some(mapping) = mapping {
            remove(mapping, port).await;
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_pcp_nonce_port_and_protocol() {
        let local = Ipv4Addr::new(192, 168, 1, 12);
        let nonce = [7; 12];
        let mut packet = pcp_request(local, 4296, 4296, nonce, LEASE);
        assert_eq!(&packet[8..24], &local.to_ipv6_mapped().octets());
        assert_eq!(&packet[40..44], &[0x10, 0xc8, 0x10, 0xc8]);
        packet[1] = 0x81;
        assert_eq!(pcp_response(&packet, 4296, nonce), Some((4296, LEASE)));
        assert!(pcp_response(&packet, 4296, [8; 12]).is_none());
        packet[36] = 6;
        assert!(pcp_response(&packet, 4296, nonce).is_none());
    }
    #[test]
    fn nat_pmp_response_matches_requested_port() {
        let mut packet = [0; 16];
        packet[1] = 129;
        packet[8..10].copy_from_slice(&4296u16.to_be_bytes());
        packet[10..12].copy_from_slice(&5000u16.to_be_bytes());
        packet[12..16].copy_from_slice(&LEASE.to_be_bytes());
        assert_eq!(pmp_response(&packet, 4296), Some((5000, LEASE)));
        assert!(pmp_response(&packet, 4297).is_none());
        assert_eq!(pmp_request(4296, 5000, 0)[8..], [0; 4]);
    }
}
