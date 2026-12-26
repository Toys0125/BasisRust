use crate::transport::LITENETLIB_MAX_MTU;
use crate::transport::{SOCKET_BUFFER_SIZE, SOCKET_TTL};
use anyhow::{anyhow, Result};
use basis_transport::PacketProperty;
use basis_transport::LITENETLIB_INITIAL_MTU;
use socket2::{Domain, Protocol, Socket, Type};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, ToSocketAddrs};
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use tokio::net::UdpSocket;

pub(crate) fn resolve_addr(ip: &str, port: u16) -> Result<SocketAddr> {
    (ip, port)
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| anyhow!("failed to resolve {ip}:{port}"))
}

pub(crate) fn any_local_addr(remote: SocketAddr) -> SocketAddr {
    match remote {
        SocketAddr::V4(_) => SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
        SocketAddr::V6(_) => SocketAddr::new(IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED), 0),
    }
}

pub(crate) fn mtu_probe_reply(packet: &[u8], connection_number: u8) -> Option<Vec<u8>> {
    // Match Linux's shared receiver: only echo a complete LiteNetLib probe so
    // the server can safely increase its per-peer datagram packing limit.
    if !(LITENETLIB_INITIAL_MTU..=LITENETLIB_MAX_MTU).contains(&packet.len())
        || packet[0] != (PacketProperty::MtuCheck as u8 | (connection_number << 5))
    {
        return None;
    }
    let mtu = i32::from_le_bytes(packet[1..5].try_into().ok()?);
    if usize::try_from(mtu).ok() != Some(packet.len())
        || packet[13..packet.len() - 4].iter().any(|&byte| byte != 0)
        || packet[packet.len() - 4..] != packet[1..5]
    {
        return None;
    }
    let mut reply = packet.to_vec();
    reply[0] = (reply[0] & 0xe0) | PacketProperty::MtuOk as u8;
    Some(reply)
}

pub(crate) fn bind_udp_socket(addr: SocketAddr) -> std::io::Result<UdpSocket> {
    let domain = match addr {
        SocketAddr::V4(_) => Domain::IPV4,
        SocketAddr::V6(_) => Domain::IPV6,
    };
    let socket = Socket::new(domain, Type::DGRAM, Some(Protocol::UDP))?;
    if matches!(addr, SocketAddr::V6(_)) {
        let _ = socket.set_only_v6(false);
    }
    let _ = socket.set_recv_buffer_size(SOCKET_BUFFER_SIZE);
    let _ = socket.set_send_buffer_size(SOCKET_BUFFER_SIZE);
    let _ = socket.set_ttl(SOCKET_TTL);
    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    UdpSocket::from_std(socket.into())
}

/// Linux receive ownership and BPF filtering are separate decisions. An
/// unfiltered sink can still use the shared receiver after authentication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReceivePolicy {
    Dedicated,
    SharedUnfiltered,
    SharedFiltered { receive_voice: bool },
}

#[cfg(target_os = "linux")]
pub(crate) fn configure_load_sink_socket(
    socket: &UdpSocket,
    policy: ReceivePolicy,
) -> std::io::Result<()> {
    let ReceivePolicy::SharedFiltered { receive_voice } = policy else {
        return Ok(());
    };
    // Drop only standalone unreliable fanout for non-observer load sinks.
    // Both merged formats can also carry raw reliable messages and ACKs, so
    // userspace must retain their control entries before discarding bulk data.
    // The connected UDP socket's filter view includes its 8-byte UDP header.
    const BPF_LD_B_ABS: u16 = 0x30;
    const BPF_ALU_AND_K: u16 = 0x54;
    const BPF_JMP_JEQ_K: u16 = 0x15;
    const BPF_RET_K: u16 = 0x06;
    const ACCEPT_ALL: u32 = u32::MAX;

    let instruction = |code, k| libc::sock_filter {
        code,
        jt: 0,
        jf: 0,
        k,
    };
    let equals = |k, skip| libc::sock_filter {
        code: BPF_JMP_JEQ_K,
        jt: skip,
        jf: 0,
        k,
    };
    let mut filters = vec![
        instruction(BPF_LD_B_ABS, 8),
        instruction(BPF_ALU_AND_K, 0x1f),
        equals(PacketProperty::Unreliable as u32, 1),
        instruction(BPF_RET_K, ACCEPT_ALL),
    ];
    if receive_voice {
        use basis_protocol::channels;
        // A bare voice frame has its channel immediately after the transport
        // header. Keep it under the same receipt accounting as merged voice.
        filters.extend([
            instruction(BPF_LD_B_ABS, 9),
            equals(u32::from(channels::VOICE), 3),
            equals(u32::from(channels::VOICE_LARGE), 2),
            equals(u32::from(channels::SHOUT_VOICE), 1),
        ]);
    }
    filters.push(instruction(BPF_RET_K, 0));
    if receive_voice {
        filters.push(instruction(BPF_RET_K, ACCEPT_ALL));
    }
    let program = libc::sock_fprog {
        len: filters.len() as u16,
        filter: filters.as_mut_ptr(),
    };
    let fd = socket.as_raw_fd();
    let rc = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_ATTACH_FILTER,
            (&program as *const libc::sock_fprog).cast(),
            std::mem::size_of::<libc::sock_fprog>() as libc::socklen_t,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }

    if receive_voice {
        // Retain the normal receive buffer for room-wide voice fanout.
        return Ok(());
    }

    // A merged datagram can carry reliable join data. Leave room for a full
    // receive window while the shared worker services other filtered sockets.
    let socket = socket2::SockRef::from(socket);
    socket.set_recv_buffer_size(256 * 1024)?;
    socket.set_send_buffer_size(64 * 1024)
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn configure_load_sink_socket(
    _socket: &UdpSocket,
    _policy: ReceivePolicy,
) -> std::io::Result<()> {
    Ok(())
}

pub(crate) fn socket_address_bytes(addr: SocketAddr) -> Vec<u8> {
    match addr {
        SocketAddr::V4(v4) => {
            let mut bytes = vec![0u8; 16];
            bytes[0] = 2;
            bytes[1] = 0;
            bytes[2..4].copy_from_slice(&v4.port().to_be_bytes());
            bytes[4..8].copy_from_slice(&v4.ip().octets());
            bytes
        }
        SocketAddr::V6(v6) => {
            let mut bytes = vec![0u8; 28];
            bytes[0] = 23;
            bytes[1] = 0;
            bytes[2..4].copy_from_slice(&v6.port().to_be_bytes());
            bytes[8..24].copy_from_slice(&v6.ip().octets());
            bytes
        }
    }
}
